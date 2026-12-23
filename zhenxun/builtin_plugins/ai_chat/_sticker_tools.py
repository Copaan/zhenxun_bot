"""AI 聊天的表情包工具：收藏、搜索、修改、合并、删除、发送"""

from functools import partial
import re
from typing import Literal

from nonebot_plugin_alconna import Segment
from pydantic import BaseModel, Field

from zhenxun.configs.config import Config
from zhenxun.models.ai_sticker import AISticker
from zhenxun.services.ai.core.templates import wrap_untrusted
from zhenxun.services.ai.run.context import RunContext
from zhenxun.services.ai.tools.core.decorators import tool
from zhenxun.services.ai.tools.core.toolkit import BaseToolkit
from zhenxun.services.ai.tools.models import (
    ResolvedToolPayload,
    ToolOptions,
    ToolReminder,
    ToolResult,
)
from zhenxun.services.ai.utils.utils import MediaFetchError
from zhenxun.services.log import logger
from zhenxun.utils.pydantic_compat import model_validate

from ._data_source import MODULE
from ._send import Scene, SendQuota, reply_completion
from ._stickers import STICKER_FULL, STICKER_MAX_BYTES, Stickers, send_marked
from ._tools import (
    MAX_IMAGES,
    fetch_image,
    image_source,
    locate_images,
    pick_images,
)

MANAGE_TOOLS = {"delete_stickers", "merge_stickers", "update_sticker"}
"""只在超级用户的对话中提供的表情整理工具"""
_STICKER_PROTOCOL = re.compile(
    r"(?<![a-zA-Z0-9_])(?:"
    r"(?:list_stickers|get_sticker_image|sticker_note)(?![a-zA-Z0-9_])"
    r"(?:[ \t]*[(（][^()（）\n]*[)）])?"
    r"|(?:send_sticker|collect_sticker|find_stickers|update_sticker)"
    r"[ \t]*[(（][^()（）\n]*[)）])",
    re.IGNORECASE,
)


def persona_style(text: str) -> str:
    """保留人设中的表情偏好，工具名和调用参数由本轮工具清单提供。"""
    text, count = _STICKER_PROTOCOL.subn("本轮可用的表情工具", text)
    if count:
        text += "\n表情偏好仅用于风格，实际操作以本轮可用工具及发送说明为准。"
    return text


def _sticker_instructions(names: frozenset[str], hint: str, only: bool) -> list[str]:
    """按确认可用的工具说明表情的选择、发送和收藏方式。"""
    lines = []
    if "send_sticker" in names:
        source = "本轮候选"
        if "find_stickers" in names:
            source += "或本轮 find_stickers 搜索结果"
        lines.append(
            f"只从{source}选一张。发送标记：[表情:#id]，id 换成数字，"
            "不加反引号、空格或备注。不要提及、评价候选列表或念出编号和备注。"
        )
        if only:
            lines.append("斗图只输出一个发送标记或 [SILENT]，不要文字和收藏提示。")
        else:
            lines.append(
                "标记放在回复末尾，自动先文后图，不重复调用工具。没有合适的就不发。"
                + hint
            )
            if {"send_message", "finish_reply"} <= names:
                lines.append(
                    "分步：send_message(messages=[正文], purpose=progress) → "
                    "send_sticker(sticker_id=编号) → finish_reply。"
                    "禁止在 purpose=final 后补图。"
                )
    if "collect_sticker" in names:
        lines.append(
            "仅应用户要求调用 collect_sticker，按回执区分新增、已有或失败，不报备注。"
        )
    return ["## 表情包\n" + "\n".join(lines)] if lines else []


async def _candidate_data(context: RunContext) -> ToolReminder | None:
    """准备本轮候选，执行端确定可用空间后再绑定实际呈现的表情。"""
    context.state.pop("_sticker_candidates", None)
    query = context.state.get(
        "_sticker_query", context.state.get("_retrieval_query", "")
    )
    rows = [
        (s.id, s.md5, Stickers.describe(s, marker=True))
        for s in await Stickers.candidates(query)
    ]
    if not rows:
        return None

    def block(items: list[tuple[int, str, str]]) -> str:
        return "本轮候选表情（仅供选择，勿复述）：" + wrap_untrusted(
            "；".join(item[2] for item in items), "stickers"
        )

    def render(budget: int | None) -> str | None:
        """不截断标记或说明，放不下的条目不参与本轮发送。"""
        offered, text = rows, block(rows)
        if budget is not None and len(text.encode()) > budget:
            offered, text = [], ""
            for row in rows:
                trial = block([*offered, row])
                if len(trial.encode()) <= budget:
                    offered.append(row)
                    text = trial
        context.state["_sticker_candidates"] = {i: md5 for i, md5, _ in offered}
        return text or None

    return render


class StickerNote(BaseModel):
    """收藏一张表情时的说明"""

    index: int = Field(
        default=0, description="第几张图片，从 1 开始，为 0 时按列表顺序"
    )
    remark: str = Field(default="", description="几个字写表情的意思")
    tags: list[str] | None = Field(default=None, description="关键词")
    usage: str = Field(default="", description="适合在什么场合用")


class StickerToolkit(BaseToolkit):
    """AI 聊天的表情包工具：收藏、搜索、发送，超级用户还能修改说明、删除与合并"""

    manage_instructions = (
        "## 表情库整理\n当前对话者是超级用户，可以整理表情库：说明不准的用 "
        "`update_sticker` 修改，重复的用 `merge_stickers` 合并，不好用的用 "
        "`delete_stickers` 删除，删除前先用 `find_stickers` 确认 id。"
    )

    async def resolve(self, context: RunContext | None = None) -> ResolvedToolPayload:
        payload = await super().resolve(context)
        hidden = set()
        scene = Scene.of(context) if context else None
        if not Config.get_config(MODULE, "SEND_TOOLS", True) or (context and not scene):
            hidden.add("send_sticker")
        if not Config.get_config(MODULE, "STICKER_COLLECT", True) or (
            context and (not scene or (not scene.group_id and not context.get_event()))
        ):
            hidden.add("collect_sticker")
        manage = bool(context) and await self._manager(context)
        if not manage:
            hidden |= MANAGE_TOOLS
        frequency = Config.get_config(MODULE, "STICKER_FREQUENCY", "balanced")
        hints = {
            "high": (
                "聊天场景合适时积极使用贴切的表情接梗、表达情绪，"
                "但不要机械地每次都发。"
            ),
            "balanced": "接梗、斗图或表达情绪时，自然选一张贴切的表情，不必每次都发。",
            "low": "大多数回复只用文字；仅在表情特别贴切或用户明确要求时发送。",
        }
        payload.tools = [t for t in payload.tools if t.name not in hidden]
        send_tool = next((t for t in payload.tools if t.name == "send_sticker"), None)
        if context and send_tool:
            if scene and not scene.can_select_quote(context):
                definition = await send_tool.get_definition(context)
                definition.description = (
                    "发送本轮候选或搜索结果中的一张表情，不可在最终答复后调用。"
                )
                props = dict(definition.parameters.get("properties", {}))
                props.pop("reply_to", None)
                definition.parameters = {**definition.parameters, "properties": props}
            context.state["_sticker_send_identity"] = send_tool.identity
            payload.tool_reminders[send_tool.identity] = partial(
                _candidate_data, context
            )
        hint = hints.get(frequency, hints["balanced"])
        only = bool(context and context.state.get("_sticker_only"))
        payload.instruction_builders.append(
            lambda names: _sticker_instructions(names, hint, only)
        )
        if manage:
            payload.instruction_builders.append(
                lambda names: [self.manage_instructions]
                if MANAGE_TOOLS <= names and "find_stickers" in names
                else []
            )
        return payload

    @tool(
        name="collect_sticker",
        description=(
            f"收藏图片或表情。每次同一消息最多 {MAX_IMAGES} 张，超出按原编号分批。"
            "message_id 留空取当前或引用消息；images 每项对应一张图。"
        ),
    )
    async def collect_sticker(
        self,
        context: RunContext,
        images: list[StickerNote],
        message_id: str = "",
    ) -> ToolResult:
        context.state["_sticker_collected"] = None
        scene = Scene.of(context)
        if scene is None:
            return ToolResult(output="当前不在会话中。").as_error()
        if not Config.get_config(MODULE, "STICKER_COLLECT", True):
            return ToolResult(output="表情收藏已关闭。").as_error(False)
        located = await locate_images(context, message_id.strip())
        if isinstance(located, str):
            return ToolResult(output=located).as_error()
        segments, owner = located
        notes = []
        for i, item in enumerate(images or [StickerNote()], 1):
            note = model_validate(StickerNote, item)
            note.index = note.index or i
            notes.append(note)
        picked = pick_images(segments, [note.index for note in notes])
        if isinstance(picked, str):
            return ToolResult(output=picked).as_error()
        by_index = {note.index: note for note in notes}
        lines, succeeded = [], 0
        for index, segment in picked:
            line, status = await self._collect_one(
                scene, segment, by_index[index], owner, len(picked) > 1
            )
            if status == "limited":
                lines.append(line)
                break
            lines.append(f"第 {index} 张：{line}" if len(picked) > 1 else line)
            succeeded += status in {"created", "existing"}
        result = ToolResult(
            output="\n".join(lines),
            outcome="partial" if 0 < succeeded < len(picked) else None,
        )
        if succeeded:
            context.state["_sticker_collected"] = reply_completion(context).epoch
        return result if succeeded else result.as_error(False)

    @staticmethod
    async def _collect_one(
        scene: Scene, segment: Segment, note: StickerNote, owner: str | None, many: bool
    ) -> tuple[str, Literal["created", "existing", "failed", "limited"]]:
        """收藏一张图片

        参数:
            scene: 当前会话
            segment: 图片消息段
            note: 备注、标签与适用场合
            owner: 原图发送者
            many: 是否一次收藏多张

        返回:
            结果说明与单张图片的收藏状态
        """
        raw, url, summary = image_source(segment)
        if raw is None and not url:
            return "读取不到这张图片。", "failed"
        if raw is None and (limit := await Stickers.full_limit()):
            return STICKER_FULL.format(limit=limit), "failed"
        key = ("collect", scene.key[1])
        if reason := SendQuota.take(
            key,
            1,
            int(Config.get_config(MODULE, "STICKER_PER_MINUTE") or 0),
            int(Config.get_config(MODULE, "STICKER_PER_HOUR") or 0),
            unit="张",
            hint="本轮不要等待或重试，直接回复，告诉对方稍后再来。",
        ):
            return (f"剩下的图片没有收藏：{reason}" if many else reason), "limited"
        try:
            if raw is None:
                raw = await fetch_image(scene.bot, segment, STICKER_MAX_BYTES)
            sticker, created = await Stickers.add(
                raw,
                note.remark or summary,
                note.tags,
                note.usage,
                group_id=scene.group_id,
                user_id=owner,
            )
        except MediaFetchError as e:
            SendQuota.refund(key, 1)
            logger.debug(f"下载表情失败: {e}", MODULE)
            reason = "图片超过 15MB。" if e.too_large else "图片下载失败。"
            return reason, "failed"
        except ValueError as e:
            SendQuota.refund(key, 1)
            return str(e), "failed"
        except BaseException:
            SendQuota.refund(key, 1)
            raise
        if not created:
            SendQuota.refund(key, 1)
            return f"已经收藏过了：{Stickers.describe(sticker)}", "existing"
        await Stickers.push_qq(scene.bot, raw, sticker.remark)
        return f"已收藏：{Stickers.describe(sticker)}", "created"

    @tool(
        name="find_stickers",
        rules=ToolOptions(metadata={"read_only": True}),
        description="按想表达的情绪、动作或态度搜索表情，关键词留空时列出常用表情。",
    )
    async def find_stickers(self, context: RunContext, query: str = "") -> ToolResult:
        stickers = await Stickers.search(query)
        if not stickers:
            if not query.strip() or not await AISticker.all().exists():
                return ToolResult(output="表情库为空，本轮无需再搜索。")
            return ToolResult(output="没有匹配该关键词的表情。")
        lines = [Stickers.describe(s) for s in stickers]
        text = wrap_untrusted("\n".join(lines), "stickers")
        limit = context.tool_output_limit
        if limit and len(text) > limit:
            note = "\n（部分表情已省略，请缩小搜索范围。）"
            left = limit - len(wrap_untrusted("", "stickers")) - len(note)
            visible = []
            for sticker, line in zip(stickers, lines):
                cost = len(line) + bool(visible)
                if cost <= left:
                    left -= cost
                    visible.append((sticker, line))
            if not visible:
                return ToolResult(output="表情结果超出长度限制，未展示。")
            stickers = [s for s, _ in visible]
            text = (
                wrap_untrusted("\n".join(line for _, line in visible), "stickers")
                + note
            )
        context.state.setdefault("_sticker_found", {}).update(
            {s.id: s.md5 for s in stickers}
        )
        return ToolResult(output=text)

    @tool(
        name="update_sticker",
        description="修改表情的备注、标签或适用场合，不填的不修改。",
    )
    async def update_sticker(
        self,
        context: RunContext,
        sticker_id: int,
        remark: str | None = None,
        tags: list[str] | None = None,
        usage: str | None = None,
    ) -> ToolResult:
        if not await self._manager(context):
            return ToolResult(output="只有超级用户可以修改全局表情说明。").as_error(
                False
            )
        sticker = await Stickers.update(sticker_id, remark, tags, usage)
        if sticker is None:
            return ToolResult(output="没有这个表情。").as_error()
        return ToolResult(output=f"已修改：{Stickers.describe(sticker)}")

    @tool(
        name="send_sticker",
        rules=ToolOptions(metadata={"reply_action": "media"}),
        description=(
            "发送本轮候选或搜索结果中的一张表情，reply_to 可引用本群消息。"
            "普通回复末尾用 [表情:#id] 即可。不可在最终答复后调用。"
        ),
    )
    async def send_sticker(
        self, context: RunContext, sticker_id: int, reply_to: str = ""
    ) -> ToolResult:
        from ._reply import delivery_record

        scene = Scene.of(context)
        if scene is None:
            return ToolResult(output="当前不在会话中。").as_error()
        quote = await scene.quote_id(reply_to, context)
        if isinstance(quote, ToolResult):
            return quote
        record = delivery_record(context)
        before = len(record["entries"])
        if reason := await send_marked(context, sticker_id, reply_to=quote):
            return ToolResult(output=reason).as_error(
                "不在本轮" in reason, uncertain=record["uncertain"]
            )
        return reply_completion(context).progress(
            context, len(record["entries"]) - before, media="表情"
        )

    @tool(
        name="delete_stickers",
        description=(
            "从表情库删除表情（只在超级用户要求或确认时使用）。"
            "block 为 true 时同时设为不再收集，之后不会再收藏这些图片。"
        ),
    )
    async def delete_stickers(
        self, context: RunContext, sticker_ids: list[int], block: bool = False
    ) -> ToolResult:
        if not await self._manager(context):
            return ToolResult(output="只有超级用户可以删除表情。").as_error(False)
        count = await Stickers.remove_many(sticker_ids[:50], block)
        if not count:
            return ToolResult(output="没有这些表情。").as_error()
        return ToolResult(output=f"已删除 {count} 个表情。")

    @tool(
        name="merge_stickers",
        description=(
            "把重复的表情合并到 keep_id：标签取并集、使用次数相加，"
            "other_ids 中的表情删除并设为不再收集。"
        ),
    )
    async def merge_stickers(
        self, context: RunContext, keep_id: int, other_ids: list[int]
    ) -> ToolResult:
        if not await self._manager(context):
            return ToolResult(output="只有超级用户可以合并表情。").as_error(False)
        sticker = await Stickers.merge(keep_id, other_ids[:50])
        if sticker is None:
            return ToolResult(output="没有要保留的这个表情。").as_error()
        return ToolResult(output=f"已合并：{Stickers.describe(sticker)}")

    @staticmethod
    async def _manager(context: RunContext) -> bool:
        """当前对话者是否为超级用户

        参数:
            context: 运行上下文

        返回:
            bool: 是否为超级用户
        """
        from zhenxun.services.ai.utils.runtime import PermissionUtils

        from ._agent import source_policy

        return bool(
            source_policy(context)["privileged"]
            and await PermissionUtils.check_superuser(context)
        )
