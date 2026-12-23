import asyncio
import base64
import hashlib
from io import BytesIO
import json
from pathlib import Path
import re
import time
from typing import ClassVar

from nonebot.adapters import Bot
from nonebot_plugin_alconna import Image, Reply, Segment, UniMessage
from PIL import Image as PILImage
from tortoise.exceptions import IntegrityError
from tortoise.expressions import F
from tortoise.timezone import localtime

from zhenxun.configs import path_config
from zhenxun.configs.config import Config
from zhenxun.models.ai_sticker import AISticker
from zhenxun.models.ai_sticker_block import AIStickerBlock
from zhenxun.services.ai.run.context import RunContext
from zhenxun.services.ai.utils.utils import MediaFetchError, fetch_media
from zhenxun.services.log import logger
from zhenxun.utils.platform import PlatformUtils

from ._data_source import MODULE
from ._send import REPLY_CLOSED, Scene, SendQuota, reply_completion

STICKER_MAX_BYTES = 15 * 1024 * 1024
"""单个表情的大小上限（15MB）"""
STICKER_MAX_PIXELS = 4096 * 4096
"""单个表情的像素上限，避免解码超大尺寸的图片"""
STICKER_FULL = "表情库已满（{limit} 个），请先调整上限或清理表情。"
THUMB_SIZE = (160, 160)
"""WebUI 缩略图尺寸"""
TOP_RELEVANT = 5
"""提醒中按当前对话内容匹配出的相关表情数"""
TOP_USED = 3
"""提醒中列出的最常用表情数"""
TOP_EXPLORE = 4
"""提醒中轮换展示的新收藏/未使用表情数（打破只发老表情的马太效应）"""
RECENT_MINUTES = 30
"""最近这么多分钟内发过的表情不列入提醒"""
MARKER = re.compile(r"[\[【]\s*表情\s*[:：]\s*#?(\d+)\s*[\]】]")
"""回复中的表情标记 [表情:#id]"""
HEAD_MARKER = re.compile(
    r"\A[ \t]*[\[【][ \t]*表情[ \t]*[:：]?[ \t]*#[ \t]*([0-9]{1,18})(?![0-9])"
    r"[^\[\]【】\r\n`]{0,80}[\]】][ \t]*\r?\n?"
)
LINE_MARKER = re.compile(
    r"(?m)^[ \t]*[\[【][ \t]*表情[ \t]*[:：]?[ \t]*#[ \t]*([0-9]{1,18})(?![0-9])"
    r"[^\[\]【】\r\n`]{0,80}[\]】][ \t]*\r?\n?"
)
TAIL_MARKER = re.compile(
    r"[\[【][ \t]*表情[ \t]*[:：]?[ \t]*#[ \t]*([0-9]{1,18})(?![0-9])"
    r"[^\[\]【】\r\n`]{0,80}[\]】][ \t]*\Z"
)
FIELD_WEIGHTS = (3.0, 2.5, 2.0)
"""搜索时备注、标签、适用场合的权重"""
DESCRIBE_PROMPT = (
    "你正在整理自己的聊天表情库。请仔细看这张表情包（画面、文字、情绪和梗），"
    "写出方便以后聊天检索与选用的说明。只输出 JSON："
    '{"remark": "2到10字精炼写它表达的情绪或梗", '
    '"tags": ["3到5个高频情绪/场景/角色关键词"], '
    '"usage": "一句话写具体适合在什么聊天场合发送"}'
)
_FORMATS = {"PNG": "png", "JPEG": "jpg", "GIF": "gif", "WEBP": "webp"}
SORTS = {
    "used": ("-use_count", "-id"),
    "new": ("-id",),
    "recent": ("-last_used_at", "-id"),
}
"""WebUI 表情列表的排序：最常用、最新收藏、最近使用"""


def _clean(text: str | None, size: int) -> str:
    """把模型或用户给的说明整理为单行并截断"""
    return " ".join((text or "").split())[:size]


def _grams(text: str) -> set[str]:
    """文字的二元组，单字时为其本身

    参数:
        text: 文字

    返回:
        set[str]: 二元组
    """
    grams: set[str] = set()
    for word in text.lower().split():
        grams |= {word[i : i + 2] for i in range(len(word) - 1)} or {word}
    return grams


class Stickers:
    """表情库：图片存于 data/ai_chat/stickers/，按 md5 去重"""

    _add_lock: ClassVar[asyncio.Lock] = asyncio.Lock()
    _describing: ClassVar[set[asyncio.Task]] = set()
    _describe_slot: ClassVar[asyncio.Semaphore | None] = None
    _analyze_task: ClassVar[asyncio.Task | None] = None
    _analyze_state: ClassVar[dict[str, object]] = {
        "running": False,
        "total": 0,
        "done": 0,
        "succeeded": 0,
        "failed": 0,
        "last_error": "",
    }

    @classmethod
    def folder(cls) -> Path:
        """表情文件目录"""
        return path_config.DATA_PATH / "ai_chat" / "stickers"

    @classmethod
    def path(cls, sticker: AISticker) -> Path:
        """表情图片文件

        参数:
            sticker: 表情

        返回:
            Path: 文件路径
        """
        return cls.folder() / sticker.file

    @classmethod
    def thumb_path(cls, sticker: AISticker) -> Path:
        """表情缩略图文件

        参数:
            sticker: 表情

        返回:
            Path: 文件路径
        """
        return cls.folder() / f"{sticker.md5}.thumb.png"

    @staticmethod
    async def full_limit() -> int:
        """表情库满时返回生效的上限，未满或不限时返回 0。"""
        limit = int(Config.get_config(MODULE, "STICKER_LIMIT") or 0)
        return limit if limit > 0 and await AISticker.all().count() >= limit else 0

    @classmethod
    async def add(
        cls,
        data: bytes,
        remark: str = "",
        tags: list[str] | None = None,
        usage: str = "",
        source: str = "ai",
        group_id: str | None = None,
        user_id: str | None = None,
    ) -> tuple[AISticker, bool]:
        """收藏一张表情，已收藏过时返回原表情；设为不再收集的图片只能从 WebUI 上传，
        上传后解除不再收集。没有备注且开启 STICKER_AUTO_DESCRIBE 时在后台用视觉模型
        补写说明

        参数:
            data: 图片内容
            remark: 备注
            tags: 标签
            usage: 适用场合
            source: 来源
            group_id: 所在群
            user_id: 原图发送者

        返回:
            tuple[AISticker, bool]: 表情, 是否新收藏

        异常:
            ValueError: 图片过大、格式不支持、已设为不再收集或表情库已满
        """
        if len(data) > STICKER_MAX_BYTES:
            raise ValueError("图片超过 15MB。")
        unsupported = "不是支持的图片格式（png / jpg / gif / webp）。"
        try:
            image = PILImage.open(BytesIO(data))
            ext = _FORMATS[str(image.format)]
        except Exception as e:
            raise ValueError(unsupported) from e
        if image.width * image.height > STICKER_MAX_PIXELS:
            raise ValueError("图片尺寸过大。")
        md5 = hashlib.md5(data).hexdigest()

        def thumbnail() -> BytesIO:
            frame = image.convert("RGBA")
            frame.thumbnail(THUMB_SIZE)
            thumb = BytesIO()
            frame.save(thumb, "PNG")
            return thumb

        folder = cls.folder()

        def write() -> None:
            folder.mkdir(parents=True, exist_ok=True)
            (folder / f"{md5}.{ext}").write_bytes(data)
            (folder / f"{md5}.thumb.png").write_bytes(thumb.getvalue())

        async with cls._add_lock:
            if existing := await AISticker.get_or_none(md5=md5):
                return existing, False
            if source != "webui" and await AIStickerBlock.exists(md5=md5):
                raise ValueError("这张图片已设为不再收集。")
            if limit := await cls.full_limit():
                raise ValueError(STICKER_FULL.format(limit=limit))
            try:
                thumb = await asyncio.to_thread(thumbnail)
            except Exception as e:
                raise ValueError(unsupported) from e
            await asyncio.to_thread(write)
            try:
                sticker = await AISticker.create(
                    md5=md5,
                    file=f"{md5}.{ext}",
                    remark=_clean(remark, 64),
                    tags=[_clean(t, 16) for t in tags or [] if _clean(t, 16)][:10],
                    usage=_clean(usage, 255),
                    source=source,
                    group_id=group_id,
                    user_id=user_id,
                )
            except IntegrityError:
                return await AISticker.get(md5=md5), False
            if source == "webui":
                await AIStickerBlock.filter(md5=md5).delete()
        if not sticker.remark and Config.get_config(
            MODULE, "STICKER_AUTO_DESCRIBE", False
        ):
            task = asyncio.create_task(cls.auto_describe(sticker.id))
            cls._describing.add(task)
            task.add_done_callback(cls._describing.discard)
        return sticker, True

    @classmethod
    async def known(cls, data: bytes) -> bool:
        """图片是否已收藏或已设为不再收集

        参数:
            data: 图片内容

        返回:
            bool: 是否已知
        """
        md5 = hashlib.md5(data).hexdigest()
        return await AISticker.exists(md5=md5) or await AIStickerBlock.exists(md5=md5)

    @classmethod
    async def describe_bytes(cls, data: bytes) -> dict[str, object]:
        """调用视觉模型分析表情包图片，返回规范化后的 remark、tags、usage

        参数:
            data: 图片原始字节

        返回:
            dict[str, object]: {"remark": str, "tags": list[str], "usage": str}

        异常:
            ValueError: 模型未配置或未返回有效 JSON 说明
        """
        from zhenxun.services.ai.core.messages.parts import ImagePart, TextPart
        from zhenxun.services.ai.llm.api import chat
        from zhenxun.services.ai.llm.manager import get_default_model

        model = get_default_model("vision") or get_default_model("chat")
        if not model:
            raise ValueError("未配置可用的视觉或对话模型。")
        response = await chat(
            [TextPart(text=DESCRIBE_PROMPT), ImagePart(raw=data)],
            model=model,
            timeout=60,
        )
        match = re.search(r"\{.*\}", response.text or "", re.S)
        try:
            result = json.loads(match.group(0)) if match else {}
        except ValueError as exc:
            raise ValueError("模型未返回有效 JSON 说明。") from exc
        if not isinstance(result, dict) or not str(result.get("remark") or "").strip():
            raise ValueError("模型未返回有效备注。")
        raw_tags = result.get("tags")
        if isinstance(raw_tags, list):
            tags = [str(t).strip() for t in raw_tags if str(t).strip()]
        elif isinstance(raw_tags, str) and raw_tags.strip():
            tags = [t.strip() for t in re.split(r"[,，、\s]+", raw_tags) if t.strip()]
        else:
            tags = []
        return {
            "remark": _clean(str(result["remark"]), 64),
            "tags": [_clean(t, 16) for t in tags if _clean(t, 16)][:10],
            "usage": _clean(str(result.get("usage") or ""), 255),
        }

    @classmethod
    async def auto_describe(
        cls, sticker_id: int, *, force: bool = False
    ) -> AISticker | None:
        """用视觉模型为指定表情生成备注、标签和适用场合

        参数:
            sticker_id: 表情 id
            force: 为 True 时覆盖已有说明；为 False 时仅补写无备注的表情

        返回:
            AISticker | None: 更新后的表情，未更新或失败时返回 None
        """
        if cls._describe_slot is None:
            cls._describe_slot = asyncio.Semaphore(2)
        async with cls._describe_slot:
            sticker = await AISticker.get_or_none(id=sticker_id)
            if sticker is None or (not force and sticker.remark):
                return None
            try:
                data = await asyncio.to_thread(cls.path(sticker).read_bytes)
                note = await cls.describe_bytes(data)
            except Exception as e:
                logger.debug(f"表情 #{sticker_id} AI 分析失败: {e}", MODULE)
                if force:
                    raise
                return None
            return await cls.update(
                sticker_id,
                str(note["remark"]),
                list(note["tags"]),
                str(note["usage"]),
            )

    @classmethod
    def analyze_status(cls) -> dict[str, object]:
        """返回批量 AI 分析表情包的实时进度"""
        running = bool(cls._analyze_task and not cls._analyze_task.done())
        return {**cls._analyze_state, "running": running}

    @classmethod
    async def start_analyze(
        cls, ids: list[int] | None = None, *, overwrite: bool = False
    ) -> dict[str, object]:
        """启动后台批量 AI 分析任务，为全部或指定表情生成备注、标签和适用场合

        参数:
            ids: 指定的表情 id 列表，为空时针对全库
            overwrite: 是否覆盖已有完整说明的表情

        返回:
            dict[str, object]: 当前任务状态

        异常:
            ValueError: 已有分析任务在运行或没有需要分析的表情
        """
        if cls._analyze_task and not cls._analyze_task.done():
            raise ValueError("已有表情分析任务正在进行中。")
        query = AISticker.filter(id__in=ids) if ids else AISticker.all()
        all_rows = await query.order_by("-id")
        if overwrite:
            targets = [s.id for s in all_rows]
        else:
            targets = [s.id for s in all_rows if not (s.remark and s.tags and s.usage)]
        if not targets:
            raise ValueError(
                "没有需要分析的表情（若要重新分析已有说明的表情，请选择覆盖模式）。"
            )
        cls._analyze_state = {
            "running": True,
            "total": len(targets),
            "done": 0,
            "succeeded": 0,
            "failed": 0,
            "last_error": "",
        }

        async def _worker() -> None:
            try:
                for sid in targets:
                    try:
                        updated = await cls.auto_describe(sid, force=True)
                        if updated is not None:
                            cls._analyze_state["succeeded"] = (
                                int(cls._analyze_state["succeeded"]) + 1
                            )
                        else:
                            cls._analyze_state["failed"] = (
                                int(cls._analyze_state["failed"]) + 1
                            )
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        cls._analyze_state["failed"] = (
                            int(cls._analyze_state["failed"]) + 1
                        )
                        cls._analyze_state["last_error"] = str(exc)[:200]
                    finally:
                        cls._analyze_state["done"] = int(cls._analyze_state["done"]) + 1
            finally:
                cls._analyze_state["running"] = False

        cls._analyze_task = asyncio.create_task(_worker())
        return cls.analyze_status()

    @classmethod
    def stop_analyze(cls) -> dict[str, object]:
        """停止正在运行的批量 AI 分析任务"""
        if cls._analyze_task and not cls._analyze_task.done():
            cls._analyze_task.cancel()
        cls._analyze_state["running"] = False
        return cls.analyze_status()

    @classmethod
    async def push_qq(cls, bot: Bot, data: bytes, remark: str) -> None:
        """STICKER_QQ_SYNC 开启时把新收藏的表情加入 Bot 账号的 QQ 收藏表情，
        需要协议端支持 add_custom_face，失败时忽略

        参数:
            bot: Bot
            data: 图片内容
            remark: 备注
        """
        if not Config.get_config(MODULE, "STICKER_QQ_SYNC", False):
            return
        if PlatformUtils.get_platform_scope(bot) != "qq_client":
            return
        try:
            result = await bot.call_api(
                "add_custom_face", file=f"base64://{base64.b64encode(data).decode()}"
            )
            emoji_id = result.get("emoji_id") if isinstance(result, dict) else None
            if emoji_id and remark:
                await bot.call_api("modify_custom_face", emoji_id=emoji_id, desc=remark)
        except Exception as e:
            logger.debug(f"表情同步到 QQ 收藏失败，协议端可能不支持: {e}", MODULE)

    @classmethod
    async def import_qq(cls, bot: Bot, count: int = 100) -> tuple[int, int]:
        """把 Bot 账号的 QQ 收藏表情导入表情库：优先用 fetch_custom_face_detail
        （带备注），协议端不支持时用 fetch_custom_face（只有地址）

        参数:
            bot: Bot
            count: 最多读取的数量

        返回:
            tuple[int, int]: 新增数, 读取到的表情数

        异常:
            ValueError: 不是 OneBot V11 协议端或协议端不支持读取收藏表情
        """
        if PlatformUtils.get_platform_scope(bot) != "qq_client":
            raise ValueError("只有 OneBot V11 协议端能读取 QQ 收藏表情。")
        if limit := await cls.full_limit():
            raise ValueError(STICKER_FULL.format(limit=limit))
        try:
            data = await bot.call_api("fetch_custom_face_detail", count=count)
            items = [
                (str(item.get("url") or ""), str(item.get("desc") or ""))
                for item in data or []
                if isinstance(item, dict)
            ]
        except Exception:
            try:
                data = await bot.call_api("fetch_custom_face", count=count)
            except Exception as e:
                raise ValueError("协议端不支持读取 QQ 收藏表情。") from e
            items = [(url, "") for url in data or [] if isinstance(url, str)]
        added = 0
        for url, desc in items[:count]:
            if not url.startswith(("http://", "https://")):
                continue
            try:
                raw = await fetch_media(
                    url, max_bytes=STICKER_MAX_BYTES, allow_private=True
                )
                _, created = await cls.add(raw, desc, source="qq")
            except MediaFetchError as e:
                logger.debug(f"下载 QQ 收藏表情失败: {e}", MODULE)
                continue
            except ValueError as e:
                if str(e).startswith("表情库已满"):
                    break
                continue
            added += created
            if created and await cls.full_limit():
                break
        return added, len(items)

    @classmethod
    async def search(
        cls, query: str = "", limit: int | None = 20, source: str = ""
    ) -> list[AISticker]:
        """按备注、标签和适用场合搜索表情：按二元组重合度加字段权重打分，
        相关度高的在前，相同时常用的在前

        参数:
            query: 关键词，为空时返回最常用的
            limit: 条数，为空时不截断
            source: 来源，为空时不限

        返回:
            list[AISticker]: 表情
        """
        rows = AISticker.filter(source=source) if source else AISticker.all()
        stickers = await rows.order_by("-use_count", "-id")
        grams = _grams(query)
        if not grams:
            return stickers[:limit]
        scored = []
        for s in stickers:
            texts = (s.remark, " ".join(s.tags or []), s.usage)
            score = sum(
                weight * len(grams & _grams(text)) / len(grams)
                for text, weight in zip(texts, FIELD_WEIGHTS)
            )
            if query.strip().lower() in s.remark.lower():
                score += 3
            if score > 0:
                scored.append((score, s))
        scored.sort(key=lambda item: -item[0])
        return [s for _, s in scored[:limit]]

    @classmethod
    async def listing(
        cls, query: str = "", source: str = "", sort: str = "used"
    ) -> list[AISticker]:
        """WebUI 的表情列表：按关键词搜索时按相关度排列，否则按指定方式排序

        参数:
            query: 关键词
            source: 来源，为空时不限
            sort: 排序，见 SORTS

        返回:
            list[AISticker]: 表情
        """
        if query.strip():
            stickers = await cls.search(query, limit=10000)
            return [s for s in stickers if not source or s.source == source]
        rows = AISticker.filter(source=source) if source else AISticker.all()
        return await rows.order_by(*SORTS.get(sort, SORTS["used"]))

    @classmethod
    async def listing_page(
        cls,
        query: str = "",
        source: str = "",
        sort: str = "used",
        page: int = 1,
        page_size: int = 30,
    ) -> tuple[list[AISticker], int]:
        """读取表情列表的一页与筛选后的总数

        参数:
            query: 关键词
            source: 来源，为空时不限
            sort: 排序方式
            page: 页码，从 1 开始
            page_size: 每页数量，最多 100

        返回:
            tuple[list[AISticker], int]: 当前页表情与匹配总数
        """
        page_size = min(100, max(1, page_size))
        offset = (max(1, page) - 1) * page_size
        if query.strip():
            stickers = await cls.search(query, limit=None, source=source)
            return stickers[offset : offset + page_size], len(stickers)
        rows = AISticker.filter(source=source) if source else AISticker.all()
        count = await rows.count()
        stickers = (
            await rows.order_by(*SORTS.get(sort, SORTS["used"]))
            .offset(offset)
            .limit(page_size)
        )
        return stickers, count

    @classmethod
    async def candidates(cls, query: str = "") -> list[AISticker]:
        """提醒中列出的表情：结合当前对话语义匹配、最常用与待探索的新/手动表情

        参数:
            query: 当前对话文本，用于召回与本轮语境最贴切的表情

        返回:
            list[AISticker]: 去重后的候选表情列表
        """
        import random

        since = time.time() - RECENT_MINUTES * 60
        available = [
            s
            for s in await AISticker.all().order_by("-use_count", "-id")
            if not s.last_used_at or s.last_used_at.timestamp() < since
        ]
        if not available:
            return []
        picked: list[AISticker] = []
        seen: set[int] = set()

        def _add(items: list[AISticker], limit: int) -> None:
            added = 0
            for s in items:
                if s.id in seen:
                    continue
                seen.add(s.id)
                picked.append(s)
                added += 1
                if added >= limit:
                    break

        # 1. 按当前对话内容优先召回语义/关键词最匹配的表情（含手动导入与 0 次使用的）
        grams = _grams(query)
        if grams:
            scored = []
            for s in available:
                texts = (s.remark, " ".join(s.tags or []), s.usage)
                score = sum(
                    weight * len(grams & _grams(text)) / len(grams)
                    for text, weight in zip(texts, FIELD_WEIGHTS)
                )
                if score > 0:
                    scored.append((score, s))
            scored.sort(key=lambda item: (-item[0], -item[1].id))
            _add([s for _, s in scored], TOP_RELEVANT)

        # 2. 补充最常用的表情
        _add(available, TOP_USED)

        # 3. 轮换展示未使用/较少使用的新表情（优先手动上传与未用过的）
        remaining = [s for s in available if s.id not in seen]
        fresh = [s for s in remaining if s.use_count == 0 or s.source == "webui"]
        pool = fresh or remaining
        if len(pool) > TOP_EXPLORE:
            newest_half = sorted(pool, key=lambda s: -s.id)[: TOP_EXPLORE // 2]
            others = [s for s in pool if s not in newest_half]
            sampled = random.sample(
                others, min(TOP_EXPLORE - len(newest_half), len(others))
            )
            _add(newest_half + sampled, TOP_EXPLORE)
        else:
            _add(sorted(pool, key=lambda s: -s.id), TOP_EXPLORE)
        return picked

    @classmethod
    def describe(cls, sticker: AISticker, *, marker: bool = False) -> str:
        """表情的一行说明

        参数:
            sticker: 表情
            marker: 使用可直接发送的数字标记

        返回:
            str: 说明
        """
        text = sticker.remark or "无备注"
        if sticker.tags:
            text += f" [{'、'.join(sticker.tags)}]"
        if sticker.usage:
            text += f" 适合：{sticker.usage}"
        label = f"发送标记：[表情:#{sticker.id}]" if marker else f"#{sticker.id}"
        return f"{label} {MARKER.sub('', text)}"

    @staticmethod
    async def _send_allowed(context: RunContext) -> bool:
        """标记与直接调用共用当前工具身份、执行端清单和实时权限。"""
        from zhenxun.services.ai.utils.runtime import PermissionUtils

        PermissionUtils.ensure_current(context)
        identity = context.state.get("_sticker_send_identity")
        bridge = context.state.get("_dsh_chat_tools")
        ceiling = context.run.tool_ceiling
        if (
            not identity
            or identity not in context.run.bound_tools
            or (ceiling is not None and identity not in ceiling)
            or identity in context.run.operations.get("uncertain_tools", ())
            or "send_sticker" in context.state.get("_disabled_tools", ())
            or ("_dsh_binding" in context.state and bridge is None)
            or (bridge is not None and not bridge.permits("send_sticker", identity))
        ):
            return False
        restricted = await PermissionUtils.tool_restrictions(context)
        return restricted is not None and identity not in restricted

    @classmethod
    async def send(
        cls,
        scene: Scene,
        sticker_id: int,
        reply_to: str = "",
        *,
        context: RunContext,
    ) -> str | None:
        """向当前会话发送表情，登记投递收据、发送配额与使用记录

        参数:
            scene: 会话
            sticker_id: 表情 id
            reply_to: 引用的消息 id
            context: 本轮调用上下文

        返回:
            str | None: 发送失败的原因，成功时为空
        """
        from ._reply import DeliveryResult, delivery_record
        from ._send import deliver_tool_message

        control = reply_completion(context)
        if control.closed:
            return REPLY_CLOSED
        if not Config.get_config(MODULE, "SEND_TOOLS", True):
            return "发送工具已关闭。"
        if not await cls._send_allowed(context):
            return "本轮不能发送表情。"
        expected = context.state.get("_sticker_candidates", {}).get(
            sticker_id
        ) or context.state.get("_sticker_found", {}).get(sticker_id)
        if not expected:
            return f"表情 #{sticker_id} 不在本轮候选或搜索结果里。"
        record = delivery_record(context)
        if record["uncertain"] or record.get("tool_delivery_failure"):
            return "本轮有未确认的发送，不再补发。"
        media_key = ("sticker", sticker_id, expected)
        if (control.epoch, "media", media_key) in record["requests"]:
            record["deduplicated"] += 1
            return None
        if context.state.get("_sticker_only") and record.get("sticker_ids"):
            return "本轮已发表情，不要重复发送。"
        sticker = await AISticker.get_or_none(id=sticker_id, md5=expected)
        if sticker is None:
            return f"表情 #{sticker_id} 已失效，未发送。"
        try:
            data = await asyncio.to_thread(cls.path(sticker).read_bytes)
        except OSError:
            return "无法读取表情文件。"
        if hashlib.md5(data).hexdigest() != expected:
            return "表情文件与候选不一致。"
        segments: list[Segment] = [Reply(reply_to)] if reply_to else []
        segments.append(Image(raw=data))
        result = DeliveryResult()
        if reason := SendQuota.take(scene.key, hint="本轮不要再补发表情。"):
            return reason
        history_label = (
            f"[发了表情：{sticker.remark}]" if sticker.remark else "[发了表情]"
        )
        try:
            result = await deliver_tool_message(
                context,
                UniMessage(segments),
                history_label,
                media_key=media_key,
                result=result,
            )
        finally:
            if not result.attempted:
                SendQuota.refund(scene.key, 1)
        if result.status != "sent":
            return result.error or "表情未确认发送，不能重发。"
        if result.reused:
            return None
        result.receipts[0]["sticker_id"] = sticker.id
        record.get("sticker_partial", {}).pop((control.epoch, sticker.id), None)
        record.setdefault("sticker_ids", []).append(sticker.id)
        context.state["_chat_sticker_sent"] = True
        try:
            await cls.mark_used(sticker)
        except Exception as exc:
            logger.warning(f"表情已发送，计数更新失败: {type(exc).__name__}", MODULE)
        scene.note(history_label)
        return None

    @classmethod
    async def update(
        cls,
        sticker_id: int,
        remark: str | None = None,
        tags: list[str] | None = None,
        usage: str | None = None,
    ) -> AISticker | None:
        """修改表情的备注、标签或适用场合，参数为空的不修改

        参数:
            sticker_id: 表情 id
            remark: 备注
            tags: 标签
            usage: 适用场合

        返回:
            AISticker | None: 修改后的表情，不存在时为 None
        """
        sticker = await AISticker.get_or_none(id=sticker_id)
        if sticker is None:
            return None
        if remark is not None:
            sticker.remark = _clean(remark, 64)
        if tags is not None:
            sticker.tags = [_clean(t, 16) for t in tags if _clean(t, 16)][:10]
        if usage is not None:
            sticker.usage = _clean(usage, 255)
        await sticker.save(update_fields=["remark", "tags", "usage"])
        return sticker

    @classmethod
    async def remove(cls, sticker_id: int, block: bool = False) -> bool:
        """删除表情及其文件

        参数:
            sticker_id: 表情 id
            block: 是否同时设为不再收集

        返回:
            bool: 是否删除
        """
        return bool(await cls.remove_many([sticker_id], block))

    @classmethod
    async def remove_many(cls, sticker_ids: list[int], block: bool = False) -> int:
        """批量删除表情及其文件

        参数:
            sticker_ids: 表情 id
            block: 是否同时设为不再收集，之后 AI 和自动收集都不会再收藏这些图片

        返回:
            int: 删除数
        """
        stickers = await AISticker.filter(id__in=sticker_ids)
        for sticker in stickers:
            await sticker.delete()
            if block:
                await AIStickerBlock.get_or_create(md5=sticker.md5)
            for path in (cls.path(sticker), cls.thumb_path(sticker)):
                path.unlink(missing_ok=True)
        return len(stickers)

    @classmethod
    async def merge(cls, keep_id: int, other_ids: list[int]) -> AISticker | None:
        """把重复的表情合并到一个：标签取并集，备注和适用场合为空时取被合并的，
        使用次数相加；被合并的表情删除并设为不再收集

        参数:
            keep_id: 保留的表情 id
            other_ids: 被合并的表情 id

        返回:
            AISticker | None: 合并后的表情，保留的表情不存在时为 None
        """
        keep = await AISticker.get_or_none(id=keep_id)
        if keep is None:
            return None
        others = await AISticker.filter(id__in=[i for i in other_ids if i != keep_id])
        tags = list(keep.tags or [])
        for other in others:
            keep.remark = keep.remark or other.remark
            keep.usage = keep.usage or other.usage
            keep.use_count += other.use_count
            if other.last_used_at and (
                not keep.last_used_at or other.last_used_at > keep.last_used_at
            ):
                keep.last_used_at = other.last_used_at
            tags += [t for t in other.tags or [] if t not in tags]
        keep.tags = tags[:10]
        await keep.save(
            update_fields=["remark", "usage", "use_count", "last_used_at", "tags"]
        )
        await cls.remove_many([o.id for o in others], block=True)
        return keep

    @classmethod
    async def mark_used(cls, sticker: AISticker) -> None:
        """记录一次发送

        参数:
            sticker: 表情
        """
        await AISticker.filter(id=sticker.id).update(
            use_count=F("use_count") + 1, last_used_at=localtime()
        )


def split_sticker(text: str) -> tuple[str, int | None]:
    """去掉回复中的表情标记 [表情:#id]，取第一个标记的表情

    参数:
        text: 回复

    返回:
        tuple[str, int | None]: 去掉标记后的文字, 表情 id
    """
    from ._reply import _INLINE_CODE, _segments

    result, sticker_id = [], None
    blocks = _segments(text.rstrip())
    for index, (code, block) in enumerate(blocks):
        if index:
            result.append("\n")
        if code:
            result.append(block)
            continue
        parts = _INLINE_CODE.split(block)
        for i, part in enumerate(parts):
            if not i % 2:
                if index == 0 and i == 0:
                    if head := HEAD_MARKER.search(part):
                        part = f"[表情:#{head[1]}]" + part[head.end() :]
                part = LINE_MARKER.sub(lambda m: f"[表情:#{m[1]}]", part)
                if index == len(blocks) - 1 and i == len(parts) - 1:
                    if tail := TAIL_MARKER.search(part):
                        part = part[: tail.start()] + f"[表情:#{tail[1]}]"
                match = MARKER.search(part)
                if match and sticker_id is None and len(match[1]) <= 19:
                    sticker_id = int(match[1])
                part = MARKER.sub("", part)
            result.append(part)
    return "".join(result).strip(), sticker_id


def sticker_issue(context: RunContext, sticker_id: int, reason: str) -> None:
    """记录未发原因；同段文字已确认时，合并发送和分步发送都记作部分送达。"""
    from ._reply import delivery_record

    record = delivery_record(context)
    issues = record.setdefault("sticker_issues", [])
    issue = {"id": sticker_id, "reason": reason}
    if issue not in issues:
        issues.append(issue)
    control = context.run.reply_control
    if (
        control
        and not control.closed
        and any(
            entry.get("reply_epoch", 0) == control.epoch
            and entry["receipt"].get("accepted")
            and "sticker_id" not in entry["receipt"]
            for entry in record["entries"]
        )
    ):
        record.setdefault("sticker_partial", {})[control.epoch, sticker_id] = reason


async def send_marked(
    context: RunContext, sticker_id: int, *, reply_to: str = ""
) -> str | None:
    """发送本轮选择的表情并记录未发送的原因

    参数:
        context: 运行上下文
        sticker_id: 表情 id
        reply_to: 要引用的消息

    返回:
        str | None: 未发送的原因，发送成功时为空
    """
    from zhenxun.services.ai.core.exceptions import RunInterrupted

    scene = Scene.of(context)
    if scene is None:
        return "当前不在会话中。"
    try:
        reason = await Stickers.send(scene, sticker_id, reply_to, context=context)
    except RunInterrupted:
        sticker_issue(context, sticker_id, "表情发送结果未确认，不自动补发。")
        raise
    if reason:
        sticker_issue(context, sticker_id, reason)
        logger.debug(f"未发送标记的表情 #{sticker_id}: {reason}", MODULE)
    return reason
