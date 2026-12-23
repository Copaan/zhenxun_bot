import asyncio
import base64
import binascii
import re
import time
from typing import Any
from urllib.parse import urlsplit

from nonebot.adapters import Bot
from nonebot_plugin_alconna import Image, Other, Reply, Segment, UniMessage

from zhenxun.models.chat_history import ChatHistory
from zhenxun.models.group_member_info import GroupInfoUser
from zhenxun.services.ai.core.messages import TextPart
from zhenxun.services.ai.core.templates import wrap_untrusted
from zhenxun.services.ai.message_builder import MessageBuilder
from zhenxun.services.ai.run.context import RunContext
from zhenxun.services.ai.tools.core.decorators import tool
from zhenxun.services.ai.tools.core.toolkit import BaseToolkit
from zhenxun.services.ai.tools.models import (
    ResolvedToolPayload,
    ToolOptions,
    ToolResult,
)
from zhenxun.services.ai.utils.utils import MediaFetchError, fetch_media
from zhenxun.services.business_identity import official_linked_qq
from zhenxun.services.hot_query_cache import get_member_names
from zhenxun.services.log import logger
from zhenxun.utils.message import MessageUtils
from zhenxun.utils.platform import PlatformUtils

from ._buffer import ChatBuffer, ChatLine, speaker_id, summarize
from ._data_source import MODULE

HISTORY_MAX = 50
"""单次读取聊天记录的最多条数"""
_ROLES = {"owner": "群主", "admin": "管理员", "member": "成员"}
_SEX = {"male": "男", "female": "女"}
_MEMBER_FIELDS = {
    "card": "群名片",
    "nickname": "昵称",
    "title": "头衔",
    "level": "群等级",
    "qq_level": "QQ 等级",
    "age": "年龄",
    "area": "地区",
}
MEMBER_QUERY_FAILED = "成员资料查询失败，无法确认身份或在群状态，原因未知。"
_MEMBER_SKIP = {
    "group_id",
    "user_id",
    "role",
    "sex",
    "join_time",
    "last_sent_time",
    "title_expire_time",
    "shut_up_timestamp",
    "unfriendly",
    "is_robot",
    "card_changeable",
}


def _format_time(value: object, fmt: str = "%Y-%m-%d %H:%M") -> str:
    """把时间戳格式化为日期时间，无效时返回未知

    参数:
        value: 秒级时间戳
        fmt: 格式

    返回:
        str: 日期时间
    """
    if not isinstance(value, int | float) or value <= 0:
        return "未知"
    return time.strftime(fmt, time.localtime(value))


def _v11(bot: Bot | None) -> Any:
    """返回 OneBot V11 的 Bot，其他平台返回 None"""
    from nonebot.adapters.onebot.v11 import Bot as V11Bot

    return bot if isinstance(bot, V11Bot) else None


def _message_id(bot: Bot, value: str) -> str | None:
    """解析聊天记录里的消息编号，保留官方适配器的非数字标识。"""
    value = value.strip().removeprefix("#").strip()
    if not value or value.startswith("#") or any(c.isspace() for c in value):
        return None
    if _v11(bot):
        return str(int(value)) if re.fullmatch(r"-?[0-9]{1,20}", value) else None
    return value


def format_lines(lines: list[ChatLine]) -> str:
    """把聊天记录格式化为带消息 id 的文本

    参数:
        lines: 聊天记录

    返回:
        str: 文本
    """
    return "\n".join(
        f"[{_format_time(line.at, '%m-%d %H:%M')}] "
        f"{'你' if line.is_bot else line.name}({speaker_id(line)})"
        f"{f' #{line.message_id}' if line.message_id else ''}: {line.text}"
        for line in lines
    )


def _merge(lines: list[ChatLine], count: int, before: str | None) -> list[ChatLine]:
    """按消息 id 去重、按时间排序后取锚点之前的最后 count 条"""
    seen: set[str] = set()
    result = []
    for line in sorted(lines, key=lambda x: x.at):
        if before and line.message_id == before:
            break
        if line.message_id:
            if line.message_id in seen:
                continue
            seen.add(line.message_id)
        result.append(line)
    return result[-count:]


class GroupHistory:
    """群聊天记录：协议端历史优先，其次内存缓冲与 chat_history 表"""

    @classmethod
    def from_onebot(cls, bot_id: str, item: dict) -> ChatLine:
        """把协议端返回的消息事件转为聊天记录

        参数:
            bot_id: Bot id
            item: 消息事件

        返回:
            ChatLine: 聊天记录
        """
        sender = item.get("sender") or {}
        user_id = str(item.get("user_id") or sender.get("user_id") or "")
        return ChatLine(
            str(item["message_id"]) if item.get("message_id") is not None else None,
            user_id,
            sender.get("card") or sender.get("nickname") or user_id,
            summarize(MessageUtils.from_onebot(item.get("message"))),
            float(item.get("time") or 0),
            is_bot=user_id == bot_id,
        )

    @classmethod
    async def from_protocol(
        cls, bot: Bot, group_id: str, count: int, before: str | None
    ) -> list[ChatLine] | None:
        """调用协议端 get_group_msg_history，不支持或失败时返回 None

        参数:
            bot: Bot
            group_id: 群号
            count: 条数
            before: 从这条消息往前读

        返回:
            list[ChatLine] | None: 聊天记录
        """
        params: dict[str, Any] = {"group_id": int(group_id), "count": count}
        if before:
            if not (before := _message_id(bot, before)):
                return None
            params["message_seq"] = int(before)
            params["message_id"] = int(before)
        try:
            data = await bot.call_api("get_group_msg_history", **params)
        except Exception as e:
            logger.debug(f"协议端不支持读取群历史消息: {e}", MODULE)
            return None
        messages = data.get("messages") if isinstance(data, dict) else None
        if not isinstance(messages, list):
            return None
        lines = [
            cls.from_onebot(bot.self_id, item)
            for item in messages
            if isinstance(item, dict)
            and str(item.get("group_id", group_id)) == group_id
        ]
        return _merge(lines, count, before)

    @classmethod
    async def from_records(
        cls, bot: Bot, group_id: str, limit: int, before: str | None = None
    ) -> list[ChatLine] | None:
        """读取 chat_history 表中本群最近的记录

        参数:
            bot: Bot
            group_id: 群号
            limit: 条数
            before: 先在本群定位锚点，连同锚点读取以便合并未落库消息

        返回:
            list[ChatLine] | None: 按写入顺序排列的聊天记录，查询失败返回 None
        """
        try:
            query = ChatHistory.session_rows(
                PlatformUtils.get_storage_bot_id(bot),
                group_id,
                PlatformUtils.get_platform_scope(bot),
            )
            if before:
                anchor = await (
                    query.filter(message_id=before)
                    .order_by("-id")
                    .limit(1)
                    .values_list("id", flat=True)
                )
                if anchor:
                    query = query.filter(id__lte=anchor[0])
                elif not any(
                    row.message_id == before
                    for row in ChatBuffer._lines.get((bot.self_id, group_id), ())
                ):
                    return []
            rows = (
                await query.order_by("-id")
                .limit(limit)
                .only(
                    "id",
                    "user_id",
                    "message_id",
                    "is_bot",
                    "plain_text",
                    "segments",
                    "create_time",
                )
            )[::-1]
        except Exception as e:
            logger.debug(f"读取聊天记录失败: {e}", MODULE)
            return None
        names = await get_member_names(
            {row.user_id for row in rows if not row.is_bot}, group_id
        )
        linked = {}
        if PlatformUtils.get_platform_scope(bot) == "qq_api":
            for user_id in {row.user_id for row in rows if not row.is_bot}:
                linked[user_id] = await official_linked_qq(str(bot.self_id), user_id)
        lines = []
        for row in rows:
            text = row.plain_text or ""
            if isinstance(row.segments, list):
                try:
                    text = summarize(UniMessage.load(row.segments))
                except Exception:
                    pass
            lines.append(
                ChatLine(
                    row.message_id,
                    row.user_id,
                    names.get(row.user_id) or row.user_id,
                    text,
                    row.create_time.timestamp(),
                    is_bot=row.is_bot,
                    qq=linked.get(row.user_id),
                )
            )
        return lines

    @classmethod
    async def read(
        cls,
        context: RunContext,
        bot: Bot,
        group_id: str,
        count: int,
        before: str | None,
    ) -> list[ChatLine] | None:
        """同一输入段的不同筛选共享最近两页，追加输入或群记录变化后重读。"""
        group = (bot.self_id, group_id)
        pages = context.state.setdefault("_history_pages", {})
        async with context.state.setdefault("_history_lock", asyncio.Lock()):
            buffered = ChatBuffer._lines.get(group)
            key = (
                context.run.run_id,
                group,
                getattr(context.run.reply_control, "epoch", 0),
                ChatBuffer.boundary(*group),
                buffered[-1].sequence if buffered else 0,
                ChatBuffer.withdrawn_ids(*group),
                before,
            )
            # 协议可能把锚点算进条数，按请求页长复用，不按去重后的条数。
            size, lines = pages.get(key, (0, []))
            if size < count:
                protocol = _v11(bot) is not None and group_id.isdigit()
                fetch = cls.from_protocol if protocol else cls._local_page
                lines = await fetch(bot, group_id, count, before)
                if lines:
                    pages[key] = (count, lines)
                    if len(pages) > 2:
                        pages.pop(next(iter(pages)))
                elif protocol:
                    # 协议失败时回退，但不把失败或空页固定在本轮。
                    local = await cls._local_page(bot, group_id, count, before)
                    if local is not None:
                        lines = local
            if lines is None:
                return None
            withdrawn = ChatBuffer.withdrawn_ids(*group)
            return [x for x in lines if x.message_id not in withdrawn][-count:]

    @classmethod
    async def _local_page(
        cls, bot: Bot, group_id: str, count: int, before: str | None
    ) -> list[ChatLine] | None:
        """协议端没有记录时回退到本群存档和缓冲。"""
        records = await cls.from_records(bot, group_id, count + HISTORY_MAX, before)
        lines = [*(records or []), *ChatBuffer._lines.get((bot.self_id, group_id), ())]
        if before and not any(x.message_id == before for x in lines):
            return None if records is None else []
        page = _merge(lines, count, before)
        return page if page or records is not None else None

    @classmethod
    async def search(
        cls,
        context: RunContext,
        bot: Bot,
        group_id: str,
        count: int,
        before: str | None,
        keyword: str,
        sender: str,
    ) -> str | None:
        """最多检查两页，说明实际覆盖范围，不把局部未命中当成全群没有。"""
        keyword = keyword.casefold()
        sender_name = sender.casefold()

        def matches_sender(line: ChatLine) -> bool:
            return (
                not sender
                or sender in (line.user_id, line.qq)
                or (not sender.isdigit() and sender_name in line.name.casefold())
            )

        def select(lines: list[ChatLine]) -> tuple[int, list[ChatLine]]:
            selected = [line for line in lines if matches_sender(line)]
            hits = [line for line in selected if keyword in line.text.casefold()]
            return len(selected), hits

        lines = await cls.read(context, bot, group_id, HISTORY_MAX, before)
        if lines is None:
            return None
        if not lines:
            return ""
        sender_count, hits = select(lines)
        incomplete = False
        # 协议可能回传锚点或重复消息，页长不足不能证明已到底。
        if len(hits) < count and (anchor := lines[0].message_id):
            older = await cls.read(context, bot, group_id, HISTORY_MAX, anchor)
            incomplete = older is None
            # 等待下一页时，第一页的消息也可能已被撤回。
            withdrawn = ChatBuffer.withdrawn_ids(bot.self_id, group_id)
            lines = _merge(
                [x for x in (older or []) + lines if x.message_id not in withdrawn],
                2 * HISTORY_MAX,
                None,
            )
            sender_count, hits = select(lines)
        scope = f"已检查本群 {len(lines)} 条记录"
        if lines and lines[0].message_id and lines[-1].message_id:
            scope += f"（从 #{lines[0].message_id} 到 #{lines[-1].message_id}）"
        if incomplete:
            scope += "，更早一页读取失败"
        if sender:
            scope += f"，其中指定发送者 {sender_count} 条"
        if not hits:
            return wrap_untrusted(scope + "，范围内未找到匹配内容。", "group_chat")
        scope += f"，匹配 {len(hits)} 条"
        if len(hits) > count:
            scope += f"，仅列最近 {count} 条"
        elif sender and len(hits) == sender_count:
            scope += "，已列全该范围内此人的发言，换词不会增加其发言"
        else:
            scope += "，已列全匹配原文"
        return wrap_untrusted(
            scope + "：\n" + format_lines(hits[-count:]), "group_chat"
        )

    @classmethod
    async def find(cls, bot: Bot, group_id: str, message_id: str) -> Any:
        """在缓冲区和 chat_history 表中按消息 id 查找本群的消息

        参数:
            bot: Bot
            group_id: 群号
            message_id: 消息 id

        返回:
            ChatLine | ChatHistory | None: 找到的消息
        """
        for line in ChatBuffer._lines.get((bot.self_id, group_id), ()):
            if line.message_id == message_id:
                return line
        return await ChatHistory.message_by_id(
            PlatformUtils.get_storage_bot_id(bot),
            group_id,
            PlatformUtils.get_platform_scope(bot),
            message_id,
        )

    @classmethod
    async def message(
        cls, bot: Bot, group_id: str, message_id: str
    ) -> tuple[str, str, float, UniMessage] | ToolResult:
        """读取本群消息，区分查询无结果与读取失败

        参数:
            bot: Bot
            group_id: 群号
            message_id: 消息 id

        返回:
            tuple | ToolResult: 发送者名字、发送者 id、时间、消息，或查询回执
        """
        message_id = _message_id(bot, message_id) or ""
        if not message_id:
            return ToolResult(output="无效的消息编号。").as_error()
        missing = ToolResult(
            output=f"本群未查到消息 #{message_id}，原因未知。"
            "其他内容不能代替原文，请用户提供原消息。"
        )
        group = (bot.self_id, group_id)
        try:
            local = await cls.find(bot, group_id, message_id)
        except Exception:
            local = None
            missing = ToolResult(
                output=f"消息 #{message_id} 的存档读取失败。"
            ).as_error()
        if message_id in ChatBuffer.withdrawn_ids(*group):
            return ToolResult(output=f"消息 #{message_id} 已撤回，无法读取。")
        if _v11(bot):
            try:
                data = await bot.call_api("get_msg", message_id=int(message_id))
            except Exception as e:
                logger.debug(f"读取消息 {message_id} 失败: {e}", MODULE)
                data = None
                missing = ToolResult(
                    output=f"协议端未能读取消息 #{message_id}，本群也没有可用存档。"
                    "其他编号不能代替原文。"
                ).as_error()
            if message_id in ChatBuffer.withdrawn_ids(*group):
                return ToolResult(output=f"消息 #{message_id} 已撤回，无法读取。")
            if isinstance(data, dict):
                owner = data.get("group_id")
                if owner and str(owner) != group_id:
                    return missing.as_error()
                if str(data.get("message_id", message_id)) != message_id:
                    return missing.as_error()
                if data.get("message"):
                    if not owner and local is None:
                        return missing.as_error()
                    line = cls.from_onebot(bot.self_id, data)
                    message = MessageUtils.from_onebot(data.get("message"))
                    return line.name, line.user_id, line.at, message
                if owner and not missing.is_error:
                    missing.output = f"消息 #{message_id} 没有可读取的内容。"
            elif data is not None:
                missing = ToolResult(output="协议端返回的消息格式异常。").as_error()
        if isinstance(local, ChatHistory):
            name = (await get_member_names([local.user_id], group_id)).get(
                local.user_id
            )
            message = (
                UniMessage.load(local.segments)
                if isinstance(local.segments, list)
                else UniMessage(local.plain_text or "")
            )
            return (
                name or local.user_id,
                local.user_id,
                local.create_time.timestamp(),
                message,
            )
        if isinstance(local, ChatLine):
            return local.name, local.user_id, local.at, UniMessage(local.text)
        return missing

    @staticmethod
    async def protocol_member(bot: Bot, group_id: str, user_id: str) -> dict | None:
        """查询 OneBot 群成员，接口不可用或回包不匹配时不能断言成员不存在。"""
        try:
            info = await bot.call_api(
                "get_group_member_info",
                group_id=int(group_id),
                user_id=int(user_id),
                no_cache=True,
            )
        except Exception as exc:
            logger.debug(f"查询群成员资料失败: {type(exc).__name__}", MODULE)
            return None
        if (
            not isinstance(info, dict)
            or str(info.get("user_id")) != user_id
            or str(info.get("group_id", group_id)) != group_id
        ):
            return None
        return info

    @classmethod
    async def member(cls, bot: Bot, group_id: str, user_id: str) -> list[str] | None:
        """用本地记录整理群成员资料，用于不能查询成员资料的平台（如 QQ 官方）

        参数:
            bot: Bot
            group_id: 群号
            user_id: 用户 id

        返回:
            list[str] | None: 资料，没有任何记录时为空，读取失败且无缓冲时为 None
        """
        buffered = [
            line
            for line in ChatBuffer._lines.get((bot.self_id, group_id), ())
            if line.user_id == user_id and not line.is_bot
        ]
        try:
            member = await GroupInfoUser.filter(
                user_id=user_id, group_id=group_id
            ).first()
            query = ChatHistory.filter(
                group_id=group_id,
                user_id=user_id,
                bot_id=PlatformUtils.get_storage_bot_id(bot),
                is_bot=False,
            )
            count = await query.count()
            last = await query.order_by("-id").first()
        except Exception as e:
            logger.debug(f"读取群成员记录失败: {e}", MODULE, session=user_id)
            if not buffered:
                return None
            member, count, last = None, None, None
        if not (member or count or buffered):
            return []
        name = (member.user_name if member else "") or (
            buffered[-1].name if buffered else ""
        )
        last_at = max(
            [line.at for line in buffered]
            + ([last.create_time.timestamp()] if last else []),
            default=None,
        )
        lines = [f"用户 id：{user_id}"]
        if name and name != user_id:
            lines.append(f"群名片：{name}")
        if member and member.user_join_time:
            lines.append(f"入群时间：{member.user_join_time:%Y-%m-%d %H:%M}")
        if last_at is not None:
            lines.append(f"最后发言：{_format_time(last_at)}")
        lines += [
            f"已记录的发言：{max(count, len(buffered))} 条"
            if count is not None
            else f"存档读取失败，仅缓冲中有 {len(buffered)} 条发言。",
            "（当前平台不提供成员资料，以上来自本地记录）",
        ]
        return lines


MAX_IMAGES = 9
"""一次工具调用最多处理的图片数"""


def image_source(segment: Segment) -> tuple[bytes | None, str | None, str]:
    """取图片或商城表情消息段的内容、地址和自带说明"""
    if isinstance(segment, Image):
        raw = segment.raw if isinstance(segment.raw, bytes) else None
        return raw, segment.url, ""
    origin = getattr(segment, "origin", None)
    data = getattr(origin, "data", None) or {}
    return None, data.get("url"), str(data.get("summary") or "").strip("[]")


def _http_url(url: Any) -> bool:
    """是否为带主机名的 http/https 地址"""
    if not isinstance(url, str):
        return False
    parts = urlsplit(url)
    return parts.scheme in ("http", "https") and bool(parts.hostname)


async def fetch_image(bot: Bot | None, segment: Segment, max_bytes: int) -> bytes:
    """读取图片或商城表情消息段的内容

    协议端给出的地址不是完整的 http/https 地址时，用图片的 file 标识向 OneBot V11
    协议端查询可用地址或内容。

    参数:
        bot: Bot，用于向协议端查询
        segment: 图片或商城表情消息段
        max_bytes: 允许的最大字节数

    返回:
        bytes: 图片内容

    异常:
        MediaFetchError: 没有可用地址、下载失败或超过大小上限
    """
    raw, url, _ = image_source(segment)
    if raw is not None:
        return raw
    data = getattr(getattr(segment, "origin", None), "data", None) or {}
    if data:
        url = data.get("url")
    if _http_url(url):
        return await fetch_media(str(url), max_bytes=max_bytes, allow_private=True)
    file = data.get("file")
    if bot is None or not file or bot.adapter.get_name() != "OneBot V11":
        raise MediaFetchError(f"图片地址无效: {str(url)[:80]}")
    try:
        found = await bot.call_api("get_image", file=str(file))
    except Exception as error:
        raise MediaFetchError(f"协议端查询图片失败: {error}") from error
    found = found if isinstance(found, dict) else {}
    if _http_url(found.get("url")):
        return await fetch_media(found["url"], max_bytes=max_bytes, allow_private=True)
    if encoded := found.get("base64"):
        if len(encoded) > max_bytes * 4 // 3 + 4:
            raise MediaFetchError("图片超过大小上限", too_large=True)
        try:
            content = base64.b64decode(str(encoded).removeprefix("base64://"))
        except (binascii.Error, ValueError) as error:
            raise MediaFetchError("协议端返回的图片内容无效") from error
        if len(content) > max_bytes:
            raise MediaFetchError("图片超过大小上限", too_large=True)
        return content
    raise MediaFetchError(f"协议端没有提供可用的图片地址: {str(url)[:80]}")


def _find_images(message: UniMessage) -> list[Segment]:
    """找出消息中的全部图片与商城表情"""
    return [
        seg
        for seg in message
        if isinstance(seg, Image)
        or (isinstance(seg, Other) and getattr(seg.origin, "type", "") == "mface")
    ]


async def locate_images(
    context: RunContext, message_id: str
) -> tuple[list[Segment], str | None] | str:
    """找到要处理的图片：指定消息、当前消息或当前消息引用的消息中的全部图片

    参数:
        context: 运行上下文
        message_id: 消息 id，为空时用当前消息

    返回:
        tuple[list[Segment], str | None] | str: 图片消息段与发送者，找不到时为原因
    """
    bot, group_id = context.get_bot(), context.get_group_id()
    if bot is None:
        return "当前不在会话中。"
    candidates: list[tuple[UniMessage, str | None]] = []
    missing = "这条消息里没有图片。"
    if message_id:
        if not group_id:
            return "私聊中只能处理当前消息里的图片。"
        found = await GroupHistory.message(bot, group_id, message_id)
        if isinstance(found, ToolResult):
            return found.output
        candidates.append((found[3], found[1]))
    elif event := context.get_event():
        message = UniMessage.of(event.get_message(), bot)
        candidates.append((message, context.get_user_id()))
        reply = getattr(event, "reply", None)
        if reply is not None:
            from nonebot.adapters.qq.message import Message as QQMessage
            from nonebot.adapters.qq.models.guild import Message as GuildMessage
            from nonebot.adapters.qq.models.qq import QQReplyMessage

            sender = getattr(getattr(reply, "sender", None), "user_id", None)
            if isinstance(reply, QQReplyMessage):
                quoted = QQMessage.from_qq_message(reply)
            elif isinstance(reply, GuildMessage):
                quoted = QQMessage.from_guild_message(reply)
            else:
                quoted = getattr(reply, "message", None)
            if quoted is not None:
                candidates.append(
                    (UniMessage.of(quoted, bot), str(sender) if sender else None)
                )
        else:
            replied = next((s for s in candidates[0][0] if isinstance(s, Reply)), None)
            if replied and group_id:
                found = await GroupHistory.message(bot, group_id, str(replied.id))
                if isinstance(found, ToolResult):
                    missing = found.output
                else:
                    candidates.append((found[3], found[1]))
    for message, owner in candidates:
        if segments := _find_images(message):
            return segments, owner
    return missing


def pick_images(
    segments: list[Segment], numbers: list[int] | None
) -> list[tuple[int, Segment]] | str:
    """按编号选出图片，编号从 1 开始，为空时取前 MAX_IMAGES 张

    参数:
        segments: 消息中的图片
        numbers: 图片编号

    返回:
        list[tuple[int, Segment]] | str: 编号与图片，编号超出范围时为原因
    """
    numbers = list(
        dict.fromkeys(numbers or range(1, min(MAX_IMAGES, len(segments)) + 1))
    )
    if bad := [n for n in numbers if not 1 <= n <= len(segments)]:
        return (
            f"这条消息里只有 {len(segments)} 张图片，没有第 "
            f"{'、'.join(map(str, bad))} 张。"
        )
    if len(numbers) > MAX_IMAGES:
        return f"每次最多处理 {MAX_IMAGES} 张图片，请按原编号分批选择；本次未处理。"
    return [(n, segments[n - 1]) for n in numbers]


class QQToolkit(BaseToolkit):
    """AI 聊天的 QQ 群工具：聊天记录、消息详情、活跃成员、成员资料、等待新消息"""

    async def resolve(self, context: RunContext | None = None) -> ResolvedToolPayload:
        if context is None or not context.get_group_id() or context.get_bot() is None:
            return ResolvedToolPayload()
        payload = await super().resolve(context)
        if not _v11(context.get_bot()):
            member = next(
                (t for t in payload.tools if t.name == "get_group_member_info"), None
            )
            if member:
                definition = await member.get_definition(context)
                definition.description = (
                    "按当前群的成员标识查询已记录的成员资料，字段取决于平台。"
                )
        return payload

    @tool(
        name="get_group_history",
        rules=ToolOptions(metadata={"read_only": True}),
        description=(
            "查本群发言原文。已知谁说的优先用 sender（昵称或完整用户号），"
            "否则用 keyword 原文短词。筛查最近两页，最多返回 count 条（上限 50）。"
            "同一范围原文足够就直接作答；需要更早记录时用 before_id 翻页。"
        ),
    )
    async def get_group_history(
        self,
        context: RunContext,
        count: int = 30,
        before_id: str = "",
        keyword: str = "",
        sender: str = "",
    ) -> ToolResult:
        bot, group_id = context.get_bot(), context.get_group_id()
        if bot is None or not group_id:
            return ToolResult(output="当前不在群聊中。").as_error()
        before = _message_id(bot, before_id)
        if before_id and not before:
            return ToolResult(
                output="无效的消息编号，请填写群记录里的消息 id。"
            ).as_error()
        keyword, sender = keyword.strip(), sender.strip()
        count = max(1, min(count, HISTORY_MAX))
        if keyword or sender:
            output = await GroupHistory.search(
                context, bot, group_id, count, before, keyword, sender
            )
        else:
            lines = await GroupHistory.read(context, bot, group_id, count, before)
            output = None if lines is None else ""
            if lines:
                output = wrap_untrusted(format_lines(lines), "group_chat")
        if output is None:
            return ToolResult(output="群历史读取失败，无法核实记录。").as_error(False)
        if not output:
            output = (
                "没有找到这条消息之前的记录。"
                if before
                else "暂时没有这个群的聊天记录。"
            )
        return ToolResult(output=output)

    @tool(
        name="get_message_detail",
        rules=ToolOptions(metadata={"read_only": True}),
        description=(
            "按指定编号查本群消息原文、图片、表情、合并转发和引用。"
            "发言人后的 #编号 是该条消息本身，不是引用。"
        ),
    )
    async def get_message_detail(
        self, context: RunContext, message_id: str
    ) -> ToolResult:
        bot, group_id = context.get_bot(), context.get_group_id()
        if bot is None or not group_id:
            return ToolResult(output="当前不在群聊中。").as_error()
        found = await GroupHistory.message(bot, group_id, message_id)
        if isinstance(found, ToolResult):
            return found
        name, user_id, at, message = found
        message_id = _message_id(bot, message_id)
        parts = await MessageBuilder.unimsg_to_llm_parts(message)
        text = "".join(p.text for p in parts if isinstance(p, TextPart))
        media = [p for p in parts if not isinstance(p, TextPart)]
        if not text.strip() and not media:
            return ToolResult(output=f"消息 #{message_id} 没有可读取的内容。")
        header = f"消息 #{message_id}，{name}({user_id}) 发于 {_format_time(at)}："
        return ToolResult(
            output=[
                TextPart(text=wrap_untrusted(f"{header}\n{text}", "message")),
                *media,
            ]
        )

    @tool(
        name="get_active_members",
        rules=ToolOptions(metadata={"read_only": True}),
        description=(
            "本群近 minutes 分钟（最多 1440）发言前 20 人，仅抽样最近 500 条和缓冲。"
        ),
    )
    async def get_active_members(
        self, context: RunContext, minutes: int = 60
    ) -> ToolResult:
        bot, group_id = context.get_bot(), context.get_group_id()
        if bot is None or not group_id:
            return ToolResult(output="当前不在群聊中。").as_error()
        minutes = max(1, min(minutes, 1440))
        since = time.time() - minutes * 60
        buffered = list(ChatBuffer._lines.get((bot.self_id, group_id), ()))
        records = await GroupHistory.from_records(bot, group_id, 500)
        if records is None and not buffered:
            return ToolResult(output="群历史读取失败，无法统计发言。").as_error(False)
        withdrawn = ChatBuffer.withdrawn_ids(bot.self_id, group_id)
        stats: dict[str, list] = {}
        for line in _merge([*(records or []), *buffered], 10**6, None):
            if line.is_bot or line.at < since or line.message_id in withdrawn:
                continue
            item = stats.setdefault(line.user_id, [line.name, 0, 0.0])
            item[0], item[1], item[2] = line.name, item[1] + 1, line.at
        source = (
            "存档读取失败，仅当前缓冲"
            if records is None
            else "最近 500 条记录和当前缓冲"
        )
        scope = (
            f"近 {minutes} 分钟抽样：{source}，按消息编号去重，"
            f"不含机器人；样本中有 {len(stats)} 人发言，最多列前 20 人。"
        )
        if not stats:
            return ToolResult(output=scope)
        ranked = sorted(stats.items(), key=lambda x: (-x[1][1], -x[1][2]))[:20]
        body = "\n".join(
            f"{name}({uid})：{count} 条，最后发言 {_format_time(at, '%H:%M')}"
            for uid, (name, count, at) in ranked
        )
        return ToolResult(output=scope + "\n" + wrap_untrusted(body, "active_members"))

    @tool(
        name="get_group_member_info",
        rules=ToolOptions(metadata={"read_only": True}),
        description=(
            "查本群成员资料：名片、昵称、身份、头衔、等级、性别、年龄、地区、"
            "入群与发言时间、禁言等。"
        ),
    )
    async def get_group_member_info(
        self, context: RunContext, user_id: str
    ) -> ToolResult:
        bot, group_id = context.get_bot(), context.get_group_id()
        if bot is None or not group_id:
            return ToolResult(output="当前不在群聊中。").as_error()
        if not _v11(bot):
            lines = await GroupHistory.member(bot, group_id, user_id)
            if lines is None:
                return ToolResult(output="本地群成员记录读取失败，无法核实。").as_error(
                    False
                )
            if not lines:
                return ToolResult(output="没有这位群成员的记录。").as_error()
            return ToolResult(output=wrap_untrusted("\n".join(lines), "member_info"))
        if not user_id.isdigit() or not group_id.isdigit():
            return ToolResult(output="用户 id 应为 QQ 号。").as_error()
        info = await GroupHistory.protocol_member(bot, group_id, user_id)
        if info is None:
            return ToolResult(output=MEMBER_QUERY_FAILED).as_error()
        lines = [
            f"QQ：{user_id}",
            f"身份：{_ROLES.get(str(info.get('role')), '未知')}",
            f"性别：{_SEX.get(str(info.get('sex')), '未知')}",
        ]
        lines += [
            f"{label}：{info[key]}"
            for key, label in _MEMBER_FIELDS.items()
            if info.get(key) not in (None, "", 0)
        ]
        lines += [
            f"入群时间：{_format_time(info.get('join_time'))}",
            f"最后发言：{_format_time(info.get('last_sent_time'))}",
        ]
        expire = info.get("title_expire_time")
        if info.get("title") and isinstance(expire, int) and expire > 0:
            lines.append(f"头衔到期：{_format_time(expire)}")
        shut_up = info.get("shut_up_timestamp")
        if isinstance(shut_up, int) and shut_up > time.time():
            lines.append(f"禁言至：{_format_time(shut_up)}")
        if info.get("unfriendly"):
            lines.append("有不良记录")
        if info.get("is_robot"):
            lines.append("是 QQ 机器人")
        lines += [
            f"{key}：{value}"
            for key, value in info.items()
            if key not in _MEMBER_SKIP
            and key not in _MEMBER_FIELDS
            and isinstance(value, str | int | float)
            and value not in ("", 0)
        ]
        return ToolResult(output=wrap_untrusted("\n".join(lines), "member_info"))

    @tool(
        name="wait_for_messages",
        rules=ToolOptions(metadata={"read_only": True}),
        description=(
            "对方没说完时等待本群新消息，收到 count 条（最多 20）或等满 seconds 秒"
            "（最多 60）即返回。"
        ),
    )
    async def wait_for_messages(
        self, context: RunContext, seconds: int = 30, count: int = 3
    ) -> ToolResult:
        from ._proactive import Proactive

        bot, group_id = context.get_bot(), context.get_group_id()
        if bot is None or not group_id:
            return ToolResult(output="当前不在群聊中。").as_error()
        st = Proactive.state(
            bot.self_id, group_id, PlatformUtils.get_platform_scope(bot)
        )
        since = time.time()
        deadline = since + max(1, min(seconds, 60))
        count = max(1, min(count, 20))
        new: list[ChatLine] = []
        while True:
            new = [
                line
                for line in ChatBuffer._lines.get((bot.self_id, group_id), ())
                if not line.is_bot and line.at > since
            ]
            remaining = deadline - time.time()
            if len(new) >= count or remaining <= 0:
                break
            try:
                await asyncio.wait_for(st.arrived.wait(), remaining)
            except asyncio.TimeoutError:
                break
        if not new:
            return ToolResult(output="等待期间没有新消息。")
        return ToolResult(output=wrap_untrusted(format_lines(new), "group_chat"))
