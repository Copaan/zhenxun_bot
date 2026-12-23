"""群聊上下文：最近群消息的内存缓冲、消息摘要与空 @ 等待"""

import asyncio
from collections import deque
from contextvars import ContextVar
from dataclasses import dataclass, replace
import re
import time
from typing import Any, ClassVar
import uuid

from nonebot.adapters import Event
from nonebot_plugin_alconna import At, Other, Reply, Text, UniMessage

from zhenxun.configs.config import BotConfig
from zhenxun.services.ai.core.engine.token_counter import token_counter
from zhenxun.services.ai.core.templates import strip_group_background, wrap_untrusted

AI_SEND: ContextVar[bool] = ContextVar("ai_chat_send", default=False)

_PLACEHOLDERS = {
    "image": "图片",
    "emoji": "表情",
    "voice": "语音",
    "audio": "语音",
    "video": "视频",
    "file": "文件",
    "reference": "合并转发",
    "hyper": "卡片",
    "at_all": "@全体成员",
}


@dataclass
class ChatLine:
    """群聊缓冲中的一条消息"""

    message_id: str | None
    user_id: str
    name: str
    text: str
    at: float
    is_bot: bool = False
    is_ai: bool = False
    sequence: int = 0
    cancelled_input: bool = False
    reply_to: str | None = None
    withdrawn: bool = False
    message_index: str | None = None
    native_user: str | None = None
    qq: str | None = None
    """官方用户关联的 QQ 号"""


def speaker_id(line: ChatLine) -> str:
    """发言者标识，官方用户关联了 QQ 号时附上 QQ 号

    参数:
        line: 消息

    返回:
        str: 用户id，关联时为 `用户id, QQ 号码`
    """
    return f"{line.user_id}, QQ {line.qq}" if line.qq else line.user_id


@dataclass(frozen=True)
class BackgroundSnapshot:
    """本轮实际读取的背景锚点，只有对应历史结算后才能确认。"""

    claim: str
    key: tuple[str, str]
    run_id: str
    revision: int
    epoch: int
    anchor: int
    sequences: tuple[int, ...]
    text: str | None
    truncated: bool = False


def source_message_id(event: Event) -> str | None:
    """取得 OneBot 或 QQ 官方适配器的原始消息号。"""
    if address := getattr(event, "_zx_ai_address", None):
        from zhenxun.services.ai.utils.runtime import ChatAddress

        if isinstance(address, ChatAddress):
            return address.message_id
    value = getattr(event, "message_id", None)
    if value is None:
        value = getattr(event, "id", None)
    return str(value) if value is not None else None


def sender_name(event: Event, user_id: str) -> str:
    """消息发送者的群名片或昵称，取不到时用用户id；去掉换行、半角括号与 #，
    最长 32 字，避免伪造发送者头

    参数:
        event: 事件
        user_id: 用户id

    返回:
        str: 名称
    """
    sender = getattr(event, "sender", None)
    name = (
        getattr(sender, "card", None)
        or getattr(sender, "nickname", None)
        or getattr(getattr(event, "member", None), "nick", None)
        or getattr(getattr(event, "author", None), "username", None)
        or ""
    )
    name = " ".join(str(name).split()).translate(_NAME_TABLE)[:32].strip()
    return name or user_id


def mentioned_users(event: Event | None) -> list[str]:
    """消息里 @ 到的人和被回复消息的发送者，用于按人召回记忆

    参数:
        event: 事件

    返回:
        list[str]: 用户id，去重保序
    """
    if event is None:
        return []
    users = []
    try:
        message = event.get_message()
    except Exception:
        message = []
    for seg in message:
        if getattr(seg, "type", "") == "at":
            target = str(seg.data.get("qq") or seg.data.get("user_id") or "")
            if target.isdigit():
                users.append(target)
    users.extend(
        str(m.member_openid)
        for m in getattr(event, "mentions", ()) or ()
        if getattr(m, "member_openid", None) and not getattr(m, "bot", False)
    )
    reply = getattr(event, "reply", None)
    if sender := getattr(getattr(reply, "sender", None), "user_id", None):
        users.append(str(sender))
    author = getattr(reply, "author", None)
    if author and not getattr(author, "bot", False):
        target = getattr(author, "member_openid", None) or getattr(author, "id", None)
        if target:
            users.append(str(target))
    return list(dict.fromkeys(users))


_NAME_TABLE = str.maketrans({"(": "（", ")": "）", "#": "＃", ":": "："})


_INLINE_CQ = re.compile(r"(?:\[|&#91;)CQ:(image|record|video|file)(?:,|&#44;)", re.I)
_CQ_BOUNDARY = re.compile(r"[\[\]]|&#9[13];")
_INLINE_MEDIA = re.compile(r"(?:base64://|data:[\w.+/-]+;base64,)", re.I)


def media_summary(text: str) -> str:
    """把文本化 CQ 媒体的内联数据换为占位，不处理普通链接和独立编码文本。"""
    if "cq:" not in text.lower() or "base64" not in text.lower():
        return text

    parts = []
    cursor = 0
    for match in _INLINE_CQ.finditer(text):
        if match.start() < cursor:
            continue
        boundary = _CQ_BOUNDARY.search(text, match.end())
        end = boundary.start() if boundary else len(text)
        if not _INLINE_MEDIA.search(text, match.end(), end):
            continue
        parts.append(text[cursor : match.start()])
        parts.append("[" + _PLACEHOLDERS.get(match[1].lower(), "语音") + "]")
        cursor = boundary.end() if boundary and boundary[0] in {"]", "&#93;"} else end
    return "".join([*parts, text[cursor:]]) if parts else text


def history_text(text: str) -> str:
    """去掉旧 DSH 历史中已渲染的群背景，保留原始输入。"""
    return media_summary(strip_group_background(text))


def summarize(message: UniMessage) -> str:
    """把消息转为供群聊背景使用的简短文本，媒体用占位表示

    参数:
        message: 消息

    返回:
        str: 文本
    """
    parts = []
    for seg in message:
        if isinstance(seg, Text):
            parts.append(media_summary(seg.text))
        elif isinstance(seg, At):
            parts.append(f"@{seg.target}")
        elif isinstance(seg, Reply):
            parts.append(f"[回复 #{seg.id}] ")
        elif isinstance(seg, Other) and seg.origin.type == "mface":
            summary = str(seg.origin.data.get("summary") or "").strip("[]")
            parts.append(f"[表情:{summary}]" if summary else "[表情]")
        else:
            parts.append(f"[{_PLACEHOLDERS.get(seg.type, seg.type)}]")
    return "".join(parts).strip()


class _GroupLines(deque[ChatLine]):
    """群缓冲只额外保留最近两页容量的撤回编号，不保留撤回正文。"""

    def __init__(self, size: int):
        super().__init__(maxlen=size)
        self.recalled: deque[str] = deque(maxlen=2 * size)


class ChatBuffer:
    """每个群最近消息的内存环形缓冲（含 Bot 自己的发言）"""

    _lines: ClassVar[dict[tuple[str, str], _GroupLines]] = {}
    _cursors: ClassVar[dict[tuple[str, str], int]] = {}
    _sequence: ClassVar[int] = 0
    _epochs: ClassVar[dict[tuple[str, str], int]] = {}
    _evicted: ClassVar[dict[tuple[str, str], int]] = {}
    MAX_LINES = 50
    BACKGROUND_TOKENS = 3000

    @classmethod
    def record(cls, bot_id: str, group_id: str, line: ChatLine) -> bool:
        """记录一条群消息；空消息或重复上报沿用原边界，不计作新发言

        参数:
            bot_id: Bot id
            group_id: 群号
            line: 消息
        """
        if not line.text:
            return False
        key = (bot_id, group_id)
        if key not in cls._lines:
            cls._lines[key] = _GroupLines(cls.MAX_LINES)
        if line.message_id:
            if line.message_id in cls._lines[key].recalled:
                return False
            for row in reversed(cls._lines[key]):
                if row.message_id == line.message_id:
                    line.sequence = row.sequence
                    return False
        line.text = media_summary(line.text)[:4096]
        cls._sequence += 1
        line.sequence = cls._sequence
        if len(cls._lines[key]) == cls.MAX_LINES:
            cls._evicted[key] = cls._lines[key][0].sequence
        cls._lines[key].append(line)
        return True

    @staticmethod
    def message_index(event) -> str | None:
        """读取消息自身的引用索引，忽略冲突的地址。"""
        indices = {
            ext.partition("=")[2]
            for ext in (getattr(getattr(event, "message_scene", None), "ext", ()) or ())
            if ext.startswith("msg_idx=") and ext.partition("=")[2]
        }
        if index := getattr(event, "msg_idx", None):
            indices.add(index)
        return indices.pop() if len(indices) == 1 else None

    @classmethod
    def quote_ref(cls, bot_id: str, group: str, message_id: str | None) -> str | None:
        """普通引用使用消息号，QQ 官群引用必须转换成同群唯一索引。"""
        if not message_id or not group.startswith(f"qq_api:{bot_id}:group:"):
            return message_id
        rows = cls._lines.get((bot_id, group), ())
        matches = [row for row in rows if row.message_id == message_id]
        if len(matches) != 1 or matches[0].withdrawn:
            return None
        index = matches[0].message_index
        return (
            index
            if index and sum(r.message_index == index for r in rows) == 1
            else None
        )

    @classmethod
    def reply_id(
        cls, bot_id: str, group: str, event: Event, message: UniMessage
    ) -> str | None:
        """官方群引用索引只在同一群的有界记录中解析，不与消息 ID 混用。"""
        from nonebot.adapters.qq.event import GroupMessageCreateEvent

        if isinstance(event, GroupMessageCreateEvent):
            index = getattr(getattr(event, "reply", None), "msg_idx", None)
            if not index:
                return None
            matches = [
                r
                for r in cls._lines.get((bot_id, group), ())
                if r.message_index == index
            ]
            return (
                matches[0].message_id
                if len(matches) == 1 and not matches[0].withdrawn
                else None
            )
        return next(
            (str(s.id) for s in message if isinstance(s, Reply)),
            getattr(getattr(event, "message_reference", None), "message_id", None),
        )

    @classmethod
    def record_bot_send(cls, bot_id: str, data: dict[str, Any], result: Any) -> None:
        """记录 Bot 发出的群消息（OneBot 的 send_msg / send_group_msg，
        QQ 官方的群消息由调用方整理为同样的参数）

        参数:
            bot_id: Bot id
            data: 接口参数
            result: 接口返回
        """
        group_id = data.get("group_id")
        if not group_id:
            return
        message = data.get("message", "")
        if hasattr(message, "extract_plain_text"):
            text = message.extract_plain_text()
        elif isinstance(message, list):
            text = "".join(
                str(seg.get("data", {}).get("text", ""))
                if seg.get("type") == "text"
                else "[图片]"
                if seg.get("type") == "image"
                else ""
                for seg in message
                if isinstance(seg, dict)
            )
        else:
            text = str(message)
        message_id = (
            (result.get("message_id") or result.get("id"))
            if isinstance(result, dict)
            else getattr(result, "id", None)
        )
        nickname = BotConfig.self_nickname or "Bot"
        cls.record(
            bot_id,
            str(group_id),
            ChatLine(
                str(message_id) if message_id else None,
                bot_id,
                nickname,
                text.strip(),
                time.time(),
                is_bot=True,
                is_ai=AI_SEND.get(),
            ),
        )

    @classmethod
    def reset(cls, bot_id: str, group_id: str) -> None:
        """群聊会话不再看到此刻之前的群消息

        参数:
            bot_id: Bot id
            group_id: 群号
        """
        key = (bot_id, group_id)
        cls._sequence += 1
        cls._epochs[key] = cls._cursors[key] = cls._sequence
        from ._proactive import Proactive

        Proactive.reset_background(bot_id, group_id)

    @classmethod
    def boundary(cls, bot: str, group: str) -> int:
        """本群最近一次重置的序号，不随普通聊天消费背景而改变。"""
        return cls._epochs.get((bot, group), 0)

    @staticmethod
    def _format(lines: list[ChatLine]) -> str:
        """把消息排成带时间、发送者和消息id的文本，不是当天的消息标出日期

        参数:
            lines: 消息

        返回:
            str: 文本
        """
        today = time.strftime("%Y%m%d")

        def stamp(at: float) -> str:
            local = time.localtime(at)
            same_day = time.strftime("%Y%m%d", local) == today
            return time.strftime("%H:%M" if same_day else "%m-%d %H:%M", local)

        def speaker(line):
            return (
                ("你（其他功能）" if not line.is_ai else "你")
                if line.is_bot
                else line.name
            )

        return "\n".join(
            f"[{stamp(line.at)}] "
            f"{speaker(line)}({speaker_id(line)})"
            f"{f' #{line.message_id}' if line.message_id else ''}: {line.text}"
            for line in lines
        )

    @classmethod
    def recent(
        cls, bot: str, group: str, size: int, *, since: float = 0, through: int = 0
    ) -> list[ChatLine]:
        """按时间下限和消息序号上限取得最近可见的群记录。"""
        if size <= 0:
            return []
        boundary = cls.boundary(bot, group)
        return [
            line
            for line in cls._lines.get((bot, group), ())
            if line.sequence > boundary
            and line.at >= since
            and (not through or line.sequence <= through)
            and not line.cancelled_input
            and not line.withdrawn
        ][-size:]

    @classmethod
    def withdraw(cls, bot: str, group: str, message_id: str) -> None:
        """撤回也可能指向已经离开缓冲、仍在本轮历史页里的消息。"""
        key = (bot, group)
        if key not in cls._lines:
            cls._lines[key] = _GroupLines(cls.MAX_LINES)
        rows = cls._lines[key]
        rows.recalled.append(message_id)
        for line in reversed(rows):
            if line.message_id == message_id:
                line.withdrawn = True
                return

    @classmethod
    def withdrawn_ids(cls, bot: str, group: str) -> frozenset[str]:
        """用于历史页失效与协议、存档结果过滤。"""
        rows = cls._lines.get((bot, group))
        if rows is None:
            return frozenset()
        return frozenset(rows.recalled).union(
            row.message_id for row in rows if row.withdrawn and row.message_id
        )

    @classmethod
    def fit_background(
        cls, lines: list[ChatLine], prefix: str = "", *, budget: int = BACKGROUND_TOKENS
    ) -> tuple[list[ChatLine], str | None, bool]:
        """从最近的消息向前取连续背景；仅当最新一条也放不下时节选正文。"""
        if not lines or budget <= 0:
            return [], None, bool(lines)

        def render(rows: list[ChatLine]) -> str:
            return prefix + wrap_untrusted(cls._format(rows), "group_chat")

        # 先试完整窗口，超过预算时只保留能放下的最新一段，仍按发言顺序展示。
        text = render(lines)
        if token_counter._count_text(text) <= budget:
            return lines, text, False
        low, high = 0, len(lines)
        best = None
        while low + 1 < high:
            mid = (low + high) // 2
            candidate = render(lines[-mid:])
            if token_counter._count_text(candidate) <= budget:
                low, best = mid, candidate
            else:
                high = mid
        if best:
            return lines[-low:], best, True

        last = lines[-1]
        low, high = 0, len(last.text) // 2
        while low + 1 < high:
            mid = (low + high) // 2
            excerpt = last.text[:mid] + "…[中间省略]…" + last.text[-mid:]
            candidate = render([replace(last, text=excerpt)])
            if token_counter._count_text(candidate) <= budget:
                low, best = mid, candidate
            else:
                high = mid
        return lines[-1:] if best else [], best, True

    @classmethod
    def background(
        cls,
        bot_id: str,
        group_id: str,
        exclude_id: str | None,
        size: int,
        *,
        anchor: int | None = None,
        since: float = 0,
    ) -> str | None:
        """生成最近群聊记录的背景提示（含 Bot 的发言），聊天内容按不可信内容包裹

        参数:
            bot_id: Bot id
            group_id: 群号
            exclude_id: 排除的消息id（当前消息）
            size: 条数

        返回:
            str | None: 背景提示
        """
        lines = [
            line
            for line in cls.recent(bot_id, group_id, cls.MAX_LINES, since=since)
            if (not exclude_id or line.message_id != exclude_id)
            and (anchor is None or line.sequence < anchor)
        ][-size:]
        if size <= 0 or not lines:
            return None
        return cls.fit_background(lines, "群里最近的聊天记录：\n")[1]

    @classmethod
    def anchor(
        cls,
        bot_id: str,
        group_id: str,
        message_id: str | None,
        fallback: int | None = None,
    ) -> int:
        """取得已接纳消息的稳定边界，失去消息时不读取后来的消息。"""
        if message_id is not None:
            for line in reversed(cls._lines.get((bot_id, group_id), ())):
                if line.message_id == message_id:
                    return line.sequence
        return fallback if fallback is not None else cls._sequence

    @classmethod
    def discard_input(cls, bot_id: str, group_id: str, message_id: str, anchor: int):
        """标记已取消的定向请求，保留群记录但不再放进之后的对话背景

        参数:
            bot_id: Bot id
            group_id: 群号
            message_id: 请求消息 id
            anchor: 请求消息的序号
        """
        for line in reversed(cls._lines.get((bot_id, group_id), ())):
            if line.sequence == anchor and line.message_id == message_id:
                line.cancelled_input = True
                break

    @classmethod
    def snapshot(
        cls,
        bot_id: str,
        group_id: str,
        anchor: int,
        size: int,
        run_id: str,
        revision: int,
        *,
        after: int = 0,
        exclude: int | None = None,
        recent_since: float | None = None,
        budget: int = BACKGROUND_TOKENS,
    ) -> BackgroundSnapshot:
        """读取锚点之前最近的未消费背景，插话额外限制时间窗口。"""
        key = (bot_id, group_id)
        since = max(after, cls._cursors.get(key, 0))
        buffered = list(cls._lines.get(key, ()))
        lines = [
            line
            for line in buffered
            if not line.is_ai
            and not line.cancelled_input
            and not line.withdrawn
            and since < line.sequence < anchor
            and line.sequence != exclude
            and (recent_since is None or line.at >= recent_since)
        ]
        selected, text, clipped = cls.fit_background(
            lines[-size:] if size > 0 else [],
            "你上次发言之后群里的新消息：\n",
            budget=budget,
        )
        return BackgroundSnapshot(
            uuid.uuid4().hex,
            key,
            run_id,
            revision,
            cls._epochs.get(key, 0),
            anchor,
            tuple(line.sequence for line in selected),
            text,
            clipped or len(selected) < len(lines) or cls._evicted.get(key, 0) > since,
        )

    @classmethod
    def confirm(cls, snapshot: BackgroundSnapshot, run_id: str, revision: int) -> bool:
        """有效结算后推进至触发点，被窗口淘汰的旧话题不再补入下一轮。"""
        key = snapshot.key
        if (
            snapshot.run_id != run_id
            or snapshot.revision != revision
            or snapshot.epoch != cls._epochs.get(key, 0)
        ):
            return False
        cls._cursors[key] = max(cls._cursors.get(key, 0), snapshot.anchor)
        return True


@dataclass
class _AtWait:
    future: asyncio.Future
    deadline: float
    """截止时间（事件循环时间）"""
    message_id: str | None
    """空 @ 的消息id"""
    claimed: bool = False
    """处理流程是否已开始等待"""


class AtWaiter:
    """只 @ 了 Bot 没说内容时，等该用户的下一条消息一起处理"""

    _futures: ClassVar[dict[tuple[str, str, str], _AtWait]] = {}
    WAIT_SECONDS = 15

    @classmethod
    def pending(cls, bot_id: str, group_id: str, user_id: str) -> bool:
        """判断当前用户是否有尚未收到补问内容的空 @。"""
        entry = cls._futures.get((bot_id, group_id, user_id))
        return entry is not None and not entry.future.done()

    @classmethod
    def expect(
        cls, bot_id: str, group_id: str, user_id: str, message_id: str | None
    ) -> None:
        """收到空 @ 时立即登记等待，处理开始前到达的补问也会被接收；
        到截止时间仍未开始处理时自动清除

        参数:
            bot_id: Bot id
            group_id: 群号
            user_id: 用户id
            message_id: 空 @ 的消息id
        """
        key = (bot_id, group_id, user_id)
        if key in cls._futures:
            return
        loop = asyncio.get_running_loop()
        entry = _AtWait(
            loop.create_future(), loop.time() + cls.WAIT_SECONDS, message_id
        )
        cls._futures[key] = entry
        loop.call_at(entry.deadline, cls._expire, key, entry)

    @classmethod
    def _expire(cls, key: tuple[str, str, str], entry: _AtWait) -> None:
        if not entry.claimed and cls._futures.get(key) is entry:
            cls._futures.pop(key, None)

    @classmethod
    def discard(
        cls, bot_id: str, group_id: str, user_id: str, message_id: str | None
    ) -> None:
        """处理结束时清除该空 @ 登记后未被取走的等待

        参数:
            bot_id: Bot id
            group_id: 群号
            user_id: 用户id
            message_id: 空 @ 的消息id
        """
        key = (bot_id, group_id, user_id)
        entry = cls._futures.get(key)
        if (
            entry is not None
            and not entry.claimed
            and message_id is not None
            and entry.message_id == message_id
        ):
            cls._futures.pop(key, None)

    @classmethod
    def feed(
        cls,
        bot_id: str,
        group_id: str,
        user_id: str,
        message: UniMessage,
        message_id: str | None,
    ) -> bool:
        """把消息交给正在等待该用户的空 @

        参数:
            bot_id: Bot id
            group_id: 群号
            user_id: 用户id
            message: 消息
            message_id: 消息id

        返回:
            bool: 是否被等待中的空 @ 接收
        """
        entry = cls._futures.get((bot_id, group_id, user_id))
        if entry is None or entry.future.done():
            return False
        entry.future.set_result((message, message_id))
        return True

    @classmethod
    async def wait(
        cls, bot_id: str, group_id: str, user_id: str, message_id: str | None = None
    ) -> tuple[UniMessage, str | None] | None:
        """取走该空 @ 已登记的补问，未登记时新登记；最多等到登记后 WAIT_SECONDS 秒

        参数:
            bot_id: Bot id
            group_id: 群号
            user_id: 用户id
            message_id: 空 @ 的消息id

        返回:
            tuple[UniMessage, str | None] | None: 消息与消息id，超时或已由其他
                空 @ 等待时为空
        """
        key = (bot_id, group_id, user_id)
        loop = asyncio.get_running_loop()
        entry = cls._futures.get(key)
        if entry is None:
            entry = _AtWait(
                loop.create_future(), loop.time() + cls.WAIT_SECONDS, message_id
            )
            cls._futures[key] = entry
        elif entry.claimed or message_id is None or entry.message_id != message_id:
            return None
        entry.claimed = True
        try:
            return await asyncio.wait_for(
                entry.future, max(0.0, entry.deadline - loop.time())
            )
        except asyncio.TimeoutError:
            return None
        finally:
            if cls._futures.get(key) is entry:
                cls._futures.pop(key, None)
