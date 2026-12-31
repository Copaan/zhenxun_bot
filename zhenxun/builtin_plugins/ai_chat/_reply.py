"""回复的发送：清理模型输出、Markdown 清理、语音、长回复转图或合并转发、分段发送"""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from difflib import SequenceMatcher
from functools import lru_cache
import random
import re
import time

from nonebot.adapters import Bot
from nonebot.matcher import current_bot, current_event
from nonebot_plugin_alconna import Image, Reference, Reply, Text, UniMessage, Voice

from zhenxun.configs.config import BotConfig, Config
from zhenxun.services.ai.core.exceptions import LLMException, RunInterrupted
from zhenxun.services.ai.core.options import TTSConfig
from zhenxun.services.ai.llm import create_speech, get_default_model
from zhenxun.services.log import logger
from zhenxun.utils.message import MessageUtils
from zhenxun.utils.platform import PlatformUtils

from ._buffer import AI_SEND, ChatBuffer, ChatLine
from ._data_source import MODULE
from ._safety import Safety

FORWARD_MAX_NODES = 20
VOICE_MAX_CHARS = 500
"""默认的语音回复字数上限"""
_URL_RE = re.compile(r"https?://\S+")
_SILENT = re.compile(r"[\[【]\s*silent\s*[\]】]", re.IGNORECASE)
_COLLECTION_ACK = re.compile(
    r"(?:好图[，,！! ]*|这张(?:图|表情包?)?[，, ]*)?我?"
    r"(?:已(?:经)?(?:收录|收藏|偷到|存下|保存|存好)|偷到|"
    r"(?:收录|收藏|偷|存下|保存|存)(?:好|成功|了|啦|咯|喽))"
    r"(?:[到进]表情库)?[了啦咯喽哟~～！!。]*"
)
_THINK = re.compile(r"<(think|thinking)>.*?</\1>\s*", re.S | re.I)
_OPEN_THINK = re.compile(r"<(?:think|thinking)>", re.I)
_CLOSE_THINK = re.compile(r"</(?:think|thinking)>", re.I)
_TOOL_MARKUP = re.compile(
    r"<tool_call>.*?(?:</tool_call>|$)"
    r"|<function_calls>.*?(?:</function_calls>|$)"
    r"|<\|tool_calls_section_begin\|>.*?(?:<\|tool_calls_section_end\|>|$)"
    r"|<｜tool▁calls▁begin｜>.*?(?:<｜tool▁calls▁end｜>|$)"
    r"|```tool_code\s.*?(?:```|$)",
    re.S,
)
"""模型以文本形式输出的工具调用（中转未解析时）"""
_LABEL_TIME = r"\[(?:\d{2}-\d{2} )?\d{1,2}:\d{2}\][ \t]*"
_LABEL_ID = r"\(\d+\)(?:[ \t]*#\S+)?"


@lru_cache(maxsize=4)
def _echo_label(nickname: str) -> re.Pattern[str]:
    """模型模仿群聊背景格式输出的发言人前缀：“[时间] 名字(id) #消息id:”、
    “[时间] 自己的昵称:”或“你(id):”

    参数:
        nickname: Bot 昵称

    返回:
        re.Pattern[str]: 正则
    """
    own = "|".join(re.escape(name) for name in ("你", nickname) if name)
    return re.compile(
        rf"^[ \t]*(?:{_LABEL_TIME}(?:[^\n:：]{{0,40}}?{_LABEL_ID}|(?:{own}))"
        rf"|你(?:（其他功能）)?{_LABEL_ID})[ \t]*[:：][ \t]*",
        re.M,
    )


_SENTENCE_END = re.compile(r"[。！？!?…~]")
_FENCE = re.compile(r"^\s*(```|~~~)")
_INLINE_CODE = re.compile(r"(`[^`\n]+`)")
_STICKER_QUERY_TAIL = re.compile(
    r"(?:^|\n)[ \t]*[\[【]表情[:：][ \t]*#[ \t]*(?:search|find_stickers)"
    r"(?=[ \t(])[^\n\]】]*[\]】][ \t]*\Z",
    re.IGNORECASE,
)
_DSML_TAG = re.compile(
    r"\\?<(?P<close>/?)\s*[｜|]{2}DSML[｜|]{2}\s*"
    r"(?P<name>tool_calls|calls|invoke|parameter)\b[^>]*(?:>|$)",
    re.I,
)
_LINE_RULES = [
    (re.compile(r"^\s{0,3}#{1,6}\s+"), ""),
    (re.compile(r"^\s{0,3}>\s?"), ""),
    (re.compile(r"^\s{0,3}([-*_])(\s*\1){2,}\s*$"), ""),
    (re.compile(r"^(\s*)[*+]\s+"), r"\1- "),
]
_SPAN_RULES = [
    (re.compile(r"\*\*(.+?)\*\*"), r"\1"),
    (
        re.compile(r"(?<![0-9A-Za-z*])\*(?!\s)([^*\n]+?)(?<!\s)\*(?![0-9A-Za-z*])"),
        r"\1",
    ),
    (re.compile(r"!?\[([^\]\n]*)\]\((\S+?)\)"), r"\1 \2"),
]


def _segments(text: str) -> list[tuple[bool, str]]:
    """按代码块切分文本

    参数:
        text: 文本

    返回:
        list[tuple[bool, str]]: (是否代码块, 内容) 列表
    """
    result: list[tuple[bool, list[str]]] = []
    fenced = False
    for line in text.splitlines():
        is_fence = bool(_FENCE.match(line))
        if is_fence and not fenced:
            result.append((True, [line]))
            fenced = True
            continue
        if fenced:
            result[-1][1].append(line)
            fenced = not is_fence
            continue
        if result and not result[-1][0]:
            result[-1][1].append(line)
        else:
            result.append((False, [line]))
    return [(code, "\n".join(lines)) for code, lines in result]


def clean_markdown(text: str) -> str:
    """去掉 QQ 不渲染的 Markdown 痕迹：标题、引用、分隔线、粗斜体、行内代码、
    链接写法、行尾空格与多余空行，代码块保持原样

    参数:
        text: 模型回复

    返回:
        str: 清理后的文本
    """
    out = []
    for code, body in _segments(text.strip()):
        if code:
            out.append(body)
            continue
        lines = []
        for line in body.splitlines():
            for pattern, repl in _LINE_RULES:
                line = pattern.sub(repl, line)
            pieces = _INLINE_CODE.split(line)
            for i in range(0, len(pieces), 2):
                for pattern, repl in _SPAN_RULES:
                    pieces[i] = pattern.sub(repl, pieces[i])
            for i in range(1, len(pieces), 2):
                pieces[i] = pieces[i][1:-1]
            lines.append("".join(pieces).rstrip())
        out.append(re.sub(r"\n{3,}", "\n\n", "\n".join(lines)))
    return "\n".join(out).strip()


@lru_cache(maxsize=16)
def _regex(key: str, pattern: str) -> re.Pattern[str] | None:
    """编译分段配置中的正则，无效时记录一次警告并忽略

    参数:
        key: 配置项名
        pattern: 正则表达式

    返回:
        re.Pattern[str] | None: 编译结果，为空或无效时为 None
    """
    if not pattern:
        return None
    try:
        return re.compile(pattern)
    except re.error as e:
        logger.warning(f"{key} 不是有效的正则表达式，已忽略: {e}", MODULE)
        return None


def _cut(line: str, pattern: re.Pattern[str]) -> list[str]:
    """在每个匹配之后切开一行，匹配内容保留在前一片段

    参数:
        line: 一行文本
        pattern: 切分正则

    返回:
        list[str]: 片段
    """
    pieces: list[str] = []
    start = 0
    for match in pattern.finditer(line):
        if match.end() > start:
            pieces.append(line[start : match.end()])
            start = match.end()
    pieces.append(line[start:])
    return pieces


def split_reply(
    text: str,
    max_parts: int = 5,
    pattern: re.Pattern[str] | None = None,
    cleanup: re.Pattern[str] | None = None,
) -> list[str]:
    """按行与句末标点（或自定义规则）切分回复，每行单独成段，行内过短的片段
    并入前一段，含代码块时不切分

    参数:
        text: 回复文本
        max_parts: 最多段数，超出部分按行合并为最后一段
        pattern: 行内切分正则，为空时按句末标点
        cleanup: 从每段中删除的内容

    返回:
        list[str]: 分段文本
    """
    text = text.strip()
    if "```" in text:
        return [text]
    parts: list[str] = []
    for line in text.splitlines():
        pieces: list[str] = []
        for piece in _cut(line, pattern or _SENTENCE_END):
            piece = piece.strip()
            if not piece:
                continue
            if pieces and len(piece) < 4:
                pieces[-1] += piece
            else:
                pieces.append(piece)
        parts.extend(pieces)
    if len(parts) > max_parts:
        parts = [*parts[: max_parts - 1], "\n".join(parts[max_parts - 1 :])]
    if cleanup:
        parts = [part for part in (cleanup.sub("", p).strip() for p in parts) if part]
    return parts or [text]


def is_long(text: str) -> bool:
    """判断回复是否按长回复发送：超过 LONG_REPLY_CHARS 字

    参数:
        text: 回复文本

    返回:
        bool: 是否为长回复
    """
    limit = int(Config.get_config(MODULE, "LONG_REPLY_CHARS", 1500) or 0)
    return bool(limit) and len(text) > limit


def quote_reply(group_id: str | None, context=None) -> bool:
    """定向群聊仅在当前答复段的首条消息引用触发消息

    参数:
        group_id: 群号，私聊为空
        context: 运行上下文，准入提示等单次回复可省略

    返回:
        bool: 是否引用
    """
    if not group_id or not Config.get_config(MODULE, "REPLY_QUOTE", False):
        return False
    if context is None:
        return True
    if context.run.source != "qq" or context.state.get("_interjection"):
        return False
    control = context.run.reply_control
    epoch = control.epoch if control else 0
    return not any(
        entry.get("reply_epoch", 0) == epoch
        for entry in delivery_record(context)["entries"]
    )


def split_delay() -> float:
    """分段发送时每段发送前等待的秒数：SPLIT_INTERVAL 为“最小,最大”时在区间内
    随机取值，为单个数字时固定等待；未开启分段回复时为 0

    返回:
        float: 等待秒数
    """
    if not Config.get_config(MODULE, "SPLIT_REPLY", False):
        return 0.0
    value = str(Config.get_config(MODULE, "SPLIT_INTERVAL", "1.5,3.5") or 0)
    try:
        bounds = [float(v) for v in value.split(",", 1)]
    except ValueError:
        return 0.0
    return max(random.uniform(min(bounds), max(bounds)), 0.0)


def note_forward(bot_id: str, group_id: str | None, text: str) -> None:
    """合并转发不经过发送回调的记录，把回复摘要记入群聊缓冲

    参数:
        bot_id: Bot id
        group_id: 群号，私聊为空时不记录
        text: 回复文本
    """
    if not group_id:
        return
    summary = clean_markdown(text).replace("\n", " ")
    if len(summary) > 200:
        summary = f"{summary[:200]}…"
    ChatBuffer.record(
        bot_id,
        group_id,
        ChatLine(
            None,
            bot_id,
            BotConfig.self_nickname or "Bot",
            f"[合并转发] {summary}",
            time.time(),
            is_bot=True,
            is_ai=True,
        ),
    )


def _paragraphs(text: str) -> list[str]:
    """按空行切分段落，代码块整体作为一段，最多 FORWARD_MAX_NODES 段

    参数:
        text: 文本

    返回:
        list[str]: 段落
    """
    paragraphs: list[str] = []
    for code, body in _segments(text.strip()):
        if code:
            paragraphs.append(body)
        else:
            paragraphs += [p.strip() for p in re.split(r"\n\s*\n", body) if p.strip()]
    if len(paragraphs) > FORWARD_MAX_NODES:
        tail = "\n\n".join(paragraphs[FORWARD_MAX_NODES - 1 :])
        paragraphs = [*paragraphs[: FORWARD_MAX_NODES - 1], tail]
    return paragraphs


async def long_message(bot: Bot | None, text: str) -> UniMessage | None:
    """按 LONG_REPLY 把长回复转为图片或合并转发；QQ 官方不支持合并转发时改为图片，
    转图失败或不是长回复时返回空，由调用方按文字发送

    参数:
        bot: Bot，为空时不使用合并转发
        text: 回复文本

    返回:
        UniMessage | None: 图片或合并转发消息
    """
    mode = str(Config.get_config(MODULE, "LONG_REPLY", "forward") or "forward")
    if mode not in ("forward", "image") or not is_long(text):
        return None
    if mode == "forward" and bot and PlatformUtils.get_platform_scope(bot) != "qq_api":
        nodes = [clean_markdown(p) for p in _paragraphs(text)]
        return MessageUtils.alc_forward_msg(
            [[Text(node)] for node in nodes if node],
            bot.self_id,
            BotConfig.self_nickname or "Bot",
        )
    from zhenxun.ui import markdown, render_pages

    try:
        pages = await render_pages(markdown(text))
        return UniMessage([Image(raw=page) for page in pages])
    except Exception as e:
        logger.warning(f"长回复转图失败，改为文字发送: {e}", MODULE)
        return None


def text_parts(text: str) -> list[str]:
    """清理 Markdown 后按 SPLIT_REPLY 切分文字回复，超过 SPLIT_MAX_CHARS 字时
    整条发送，按 SPLIT_PATTERN 切分并用 SPLIT_CLEANUP 清理每段

    参数:
        text: 回复文本

    返回:
        list[str]: 分段文本
    """
    text = clean_markdown(text)
    if not Config.get_config(MODULE, "SPLIT_REPLY", False):
        return [text]
    limit = int(Config.get_config(MODULE, "SPLIT_MAX_CHARS", 0) or 0)
    if limit and len(text) > limit:
        return [text]
    return split_reply(
        text,
        pattern=_regex(
            "SPLIT_PATTERN", str(Config.get_config(MODULE, "SPLIT_PATTERN", "") or "")
        ),
        cleanup=_regex(
            "SPLIT_CLEANUP", str(Config.get_config(MODULE, "SPLIT_CLEANUP", "") or "")
        ),
    )


@dataclass
class DeliveryResult:
    """平台确认的投递结果与已发送正文，不代表用户已经阅读。"""

    status: str = "pending"
    parts: list[str] = field(default_factory=list)
    error: str = ""
    uncertain: bool = False
    receipts: list[dict] = field(default_factory=list)
    attempted: int = 0
    reused: bool = False

    def __bool__(self) -> bool:
        return self.status == "sent"

    def failure_summary(self, total: int) -> str:
        """分段投递遇错即停，只有最后一次尝试可能失败或未确认。"""
        confirmed = len(self.parts)
        details = [f"共 {total} 条，已确认 {confirmed} 条"]
        if self.attempted > confirmed:
            state = "结果未确认" if self.uncertain else "发送失败"
            details.append(f"第 {self.attempted} 条{state}")
        if self.attempted < total:
            details.append(f"未尝试 {total - self.attempted} 条")
        return "，".join(details) + "。"

    def as_dict(self) -> dict:
        return {
            "status": self.status,
            "text": "\n".join(self.parts),
            "error": self.error,
            "uncertain": self.uncertain,
            "receipts": self.receipts,
        }


_delivery_queues: dict[tuple, tuple[asyncio.Lock, int]] = {}


def delivery_target(bot, group_id, user_id) -> tuple:
    """平台、机器人及实际收件会话组成的发送队列键。"""
    return (
        PlatformUtils.get_platform_scope(bot) if bot else "webui",
        str(getattr(bot, "self_id", "")),
        "group" if group_id else "user",
        str(group_id or user_id or ""),
    )


def delivery_record(context, target=None) -> dict:
    """取得根运行内某一目标的确认片段与未确认状态。"""
    target = target or delivery_target(
        context.get_bot(), context.get_group_id(), context.get_recipient_id()
    )
    return context.run.operations.setdefault("deliveries", {}).setdefault(
        target,
        {
            "entries": [],
            "uncertain": False,
            "failed": False,
            "deduplicated": 0,
            "requests": {},
        },
    )


def collection_reply(context, text: str) -> str:
    """只核对来图后的独立收藏确认短句，不改写问题、否定句或对图片的讨论。"""
    state = context.state
    if not (state.get("_has_chat_image") or "_sticker_collected" in state):
        return text
    epoch = context.run.reply_control.epoch if context.run.reply_control else 0
    if state.get("_sticker_collected") == epoch:
        return text
    if not _COLLECTION_ACK.fullmatch(clean_markdown(text)):
        return text
    return "" if context.run.source == "interject" else "还没确认收藏这张图。"


def _receipt_ids(receipt) -> list[str]:
    """提取适配器确认的消息标识，无法解析时保留空列表。"""
    values = (
        [receipt]
        if isinstance(receipt, dict)
        else getattr(receipt, "msg_ids", (getattr(receipt, "id", None),))
    )
    if not isinstance(values, list | tuple):
        return []
    ids = []
    for index, value in enumerate(values):
        if isinstance(value, dict):
            value = value.get("message_id", value.get("id"))
        else:
            value = getattr(value, "id", value)
        if not isinstance(value, str | int) and hasattr(receipt, "get_reply"):
            try:
                reply = receipt.get_reply(index)
                if reply is not None:
                    value = reply.id
            except Exception:
                pass
        if isinstance(value, str | int) and not isinstance(value, bool) and str(value):
            ids.append(str(value))
    return ids


def _line_key(line: str) -> str:
    """去掉格式、空白和标点后的行内容，用于比较是否同一句话"""
    return "".join(ch for ch in clean_markdown(line) if ch.isalnum()).lower()


def _said(key: str, sent: list[str]) -> bool:
    """判断一行是否已在发送过的内容里说过，允许少量改写"""
    if len(key) < 4:
        return False
    for item in sent:
        if key in item or (len(item) >= 8 and item in key):
            return True
        if SequenceMatcher(None, key, item).ratio() >= 0.8:
            return True
    return False


def deduplicate_reply(text: str, sent: list[str]) -> tuple[str, int]:
    """去掉最终正文中已由发送工具说过的行，代码块原样保留

    参数:
        text: 最终正文
        sent: 本轮已送达的文本

    返回:
        tuple[str, int]: 剩余正文，去掉的行数
    """
    keys = [
        key for part in sent for line in part.splitlines() if (key := _line_key(line))
    ]
    if not keys:
        return text.strip(), 0
    whole = _line_key(text)
    if whole in keys or (len(whole) >= 4 and whole in "".join(keys)):
        return "", 1
    kept, count, fenced = [], 0, False
    for line in text.strip().splitlines():
        if line.lstrip().startswith(("```", "~~~")):
            fenced = not fenced
        elif not fenced and _said(_line_key(line), keys):
            count += 1
            continue
        kept.append(line)
    return "\n".join(kept).strip(), count


async def _deliver(
    text,
    bot,
    send,
    voice_input=False,
    voice_mode=None,
    result=None,
    *,
    target=None,
    context=None,
    chunks=None,
    origin="final",
    request_key=None,
    voice_chunks=False,
):
    """同一投递目标的分段回复依次发送，等待结束后释放队列。"""
    key = target or (getattr(bot, "self_id", ""), "current")
    claim = context.state.get("_interjection") if context else None
    lock, users = _delivery_queues.get(key, (asyncio.Lock(), 0))
    _delivery_queues[key] = (lock, users + 1)
    try:
        async with lock:
            result = result if result is not None else DeliveryResult()
            record = delivery_record(context, key) if context else None
            control = context.run.reply_control if context else None
            epoch = control.epoch if control else 0
            if control and control.closed and control.target == key:
                result.status = "skipped"
                return result
            if context:
                from zhenxun.services.ai.utils.runtime import PermissionUtils

                PermissionUtils.ensure_current(context)
            if record is not None:
                if record["uncertain"]:
                    result.status = "unknown"
                    result.uncertain = True
                    result.error = "本轮该目标的投递结果未确认，不自动补发"
                    return result
                failure = record.get("tool_delivery_failure")
                if origin == "failure_notice":
                    # 只投递本体生成的数量摘要，不转发模型的补发内容。
                    if not failure or record.get("failure_notified"):
                        result.status = "skipped"
                        return result
                    record["failure_notified"] = True
                    text = f"消息未全部发出。最后一批{failure}"
                    chunks = [(UniMessage(Text(text)), text)]
                elif failure:
                    result.status = "skipped"
                    result.error = f"本次未发送。上一批：{failure}"
                    return result
                if request_key is not None and request_key in record["requests"]:
                    previous = record["requests"][request_key]
                    record["deduplicated"] += len(previous.parts)
                    return DeliveryResult(
                        status=previous.status,
                        parts=list(previous.parts),
                        receipts=list(previous.receipts),
                        reused=True,
                    )
                if origin == "final":
                    text, count = deduplicate_reply(
                        text,
                        [
                            entry["text"]
                            for entry in record["entries"]
                            if entry.get("reply_epoch", 0) == epoch
                        ],
                    )
                    record["deduplicated"] += count
            if origin == "notice":
                record = None
            start = len(result.parts)
            attempts = result.attempted
            try:
                return await _deliver_unlocked(
                    text,
                    bot,
                    send,
                    voice_input,
                    voice_mode,
                    result,
                    context=context,
                    chunks=chunks,
                    voice_chunks=voice_chunks,
                    claim=claim,
                    notice=origin == "notice",
                )
            except RunInterrupted as exc:
                if origin == "tool" and result.uncertain:
                    exc.tool_feedback = result.failure_summary(len(chunks))
                raise
            finally:
                if record is not None:
                    if result.attempted > attempts:
                        record["attempted"] = True
                    record["entries"].extend(
                        {
                            "text": part,
                            "origin": origin,
                            "reply_epoch": epoch,
                            "agent": context.run.agent_name,
                            "receipt": result.receipts[index]
                            if index < len(result.receipts)
                            else {},
                        }
                        for index, part in enumerate(result.parts[start:], start)
                    )
                    is_media_tool = (
                        origin == "tool"
                        and isinstance(request_key, tuple)
                        and len(request_key) >= 2
                        and request_key[1] == "media"
                    )
                    record["uncertain"] |= result.uncertain
                    if result.status == "partial" or (
                        result.status == "failed" and not is_media_tool
                    ):
                        record["failed"] = True
                    # 分多次发送时，前一次成功、这次被拒也属于部分送达。
                    partial = result.status == "partial" or (
                        result.status == "failed"
                        and result.attempted
                        and not is_media_tool
                        and any(
                            e["origin"] == "tool" and e.get("reply_epoch") == epoch
                            for e in record["entries"]
                        )
                    )
                    if origin == "tool" and (partial or result.uncertain):
                        record["tool_delivery_failure"] = result.failure_summary(
                            len(chunks)
                        )
                    if request_key is not None and result.status == "sent":
                        record["requests"][request_key] = result
    finally:
        remaining = _delivery_queues[key][1] - 1
        if remaining:
            _delivery_queues[key] = (lock, remaining)
        else:
            _delivery_queues.pop(key, None)


def _interjection_message(claim, message: UniMessage) -> UniMessage | None:
    """发送前核对工具引用；首段缺少引用时仅为已选定的较早发言补上引用。"""
    explicit = message[Reply, 0] if message.has(Reply) else None
    if explicit:
        target = claim.candidate(explicit.id)
    elif not claim.delivered and claim.earlier:
        target = claim.earlier
    else:
        return message
    ref = target and ChatBuffer.quote_ref(claim.bot, claim.group, target.message_id)
    if not ref or message.has(Reference):
        claim.give_way("quote_unavailable")
        return None
    claim.target = target
    if explicit:
        explicit.id = ref
        return message
    return UniMessage(Reply(ref)) + message


async def _deliver_unlocked(
    text: str,
    bot: Bot | None,
    send: Callable[[UniMessage, bool], Awaitable[bool]],
    voice_input: bool = False,
    voice_mode: str | None = None,
    result: DeliveryResult | None = None,
    *,
    context=None,
    chunks=None,
    voice_chunks=False,
    claim=None,
    notice=False,
) -> DeliveryResult:
    """按相同规则发送语音、长消息或文字，逐段保存平台确认结果。"""
    from ._proactive import Proactive

    result = result if result is not None else DeliveryResult()
    text, _ = Safety.filter_output(clean_output(text))
    if not text.strip():
        result.status = "skipped"
        return result
    sending = False
    try:
        voice = (
            None
            if chunks is not None
            else await voice_segment(
                clean_markdown(text), voice_input, voice_mode, bot, context=context
            )
        )
        long = None if voice or chunks is not None else await long_message(bot, text)
        chunks = (
            chunks
            if chunks is not None
            else (
                [(UniMessage(voice), _clean_for_speech(clean_markdown(text)))]
                if voice
                else (
                    [(long, text)]
                    if long is not None
                    else [
                        (UniMessage(Text(part)), part)
                        for part in text_parts(text)
                        if part
                    ]
                )
            )
        )
        for index, (message, visible) in enumerate(chunks):
            if index and (delay := split_delay()):
                await asyncio.sleep(delay)
            limit = voice_max_chars()
            if voice_chunks and (not limit or len(text) <= limit) and "```" not in text:
                segment = await voice_segment(
                    visible, voice_input, voice_mode, bot, context=context
                )
                if segment is not None:
                    message = UniMessage(segment)
                    visible = _clean_for_speech(visible)
            if context:
                from zhenxun.services.ai.utils.runtime import PermissionUtils

                PermissionUtils.ensure_current(context)
                if check := context.state.get("_chat_delivery_check"):
                    await check()
            if claim:
                if not await Proactive.sendable(claim):
                    result.status = "partial" if result.parts else "skipped"
                    result.error = "插话已让位，没有发出，不要补发。"
                    return result
                message = _interjection_message(claim, message)
                if message is None:
                    result.status = "partial" if result.parts else "skipped"
                    result.error = "无法准确引用所选发言，插话已让位，不要补发。"
                    return result
            sending = True
            result.attempted += 1
            send_token = AI_SEND.set(True)
            try:
                confirmed = await send(
                    message, index == 0 and not message.has(Reference)
                )
            finally:
                AI_SEND.reset(send_token)
            if not confirmed:
                result.status = "partial" if result.parts else "unknown"
                result.uncertain = True
                result.error = "平台未确认发送结果，不自动重发"
                from zhenxun.services.ai.run.context import interrupt_run

                if not notice:
                    interrupt_run("delivery_unknown")
                return result
            sending = False
            result.parts.append(visible)
            result.receipts.append(
                {
                    "accepted": True,
                    "message_ids": _receipt_ids(confirmed),
                    "kind": next(
                        (
                            s.type
                            for s in message
                            if isinstance(s, Voice | Image | Reference)
                        ),
                        "text",
                    ),
                }
            )
            if claim and not notice:
                if claim.target and message.has(Reply):
                    claim.quoted = claim.target.message_id
                Proactive.sent(claim, result.receipts[-1]["message_ids"])
        result.status = "sent" if result.parts else "skipped"
    except asyncio.CancelledError:
        result.status = (
            "partial" if result.parts else ("unknown" if sending else "failed")
        )
        result.uncertain = sending
        result.error = "投递已取消"
        raise
    except Exception as exc:
        from nonebot.exception import ActionFailed, ApiNotAvailable

        sending = sending and not isinstance(exc, ActionFailed | ApiNotAvailable)
        result.status = (
            "partial" if result.parts else ("unknown" if sending else "failed")
        )
        result.uncertain = sending
        result.error = f"投递未完成（{type(exc).__name__}）"
        logger.warning(result.error, MODULE)
        if result.uncertain and not notice:
            from zhenxun.services.ai.run.context import interrupt_run

            interrupt_run("delivery", exc)
    return result


async def reply_to_event(bot, event, message, *, quote=False, expected=None):
    """使用触发事件的回复能力，不把过期的官方回复转为主动消息。"""
    if PlatformUtils.get_platform_scope(bot) != "qq_api":
        return await message.send(reply_to=quote)
    from datetime import datetime, timezone

    from zhenxun.adapters.qq_official.context import (
        OfficialReplyUnavailable,
        event_official_context,
    )
    from zhenxun.services.ai.utils.runtime import ChatAddress

    address = ChatAddress.resolve(bot, event)
    bound = event_official_context(event)
    if (
        not address
        or not bound
        or (expected and expected != address)
        or datetime.now(timezone.utc) >= bound.reply_deadline
    ):
        raise OfficialReplyUnavailable("本轮回复地址或回复窗口已失效")
    if quote and address.group and not message.has(Reply):
        index = (
            ChatBuffer.message_index(event)
            if address.scene == "group"
            else address.message_id
        )
        if index:
            message = UniMessage(Reply(index)) + message
    options = {"exact_reference": True} if message.has(Reply) else {}
    receipt = await bot.send(
        event, await message.export(bot), passive_only=True, **options
    )
    return receipt if _receipt_ids(receipt) else None


async def send_to_turn(bot, user_id, group_id, message, context, *, quote=False):
    """QQ 聊天只消费本轮事件的被动回复资格；后台任务只使用显式目标。"""
    if PlatformUtils.get_platform_scope(bot) != "qq_api":
        if quote and context and not message.has(Reply):
            address = context.state.get("_chat_address")
            if address and address.group == group_id and address.message_id:
                message = UniMessage(Reply(address.message_id)) + message
        return await PlatformUtils.send_message(bot, user_id, group_id, message)
    from zhenxun.adapters.qq_official.bot import send_official_message
    from zhenxun.adapters.qq_official.context import OfficialReplyUnavailable

    caller = context.run.caller if context else None
    if caller and caller.source in {"qq", "interject"}:
        address = context.state.get("_chat_address")
        if (
            not address
            or address.user != caller.user_id
            or address.group != group_id
            or (not group_id and user_id != address.user)
        ):
            raise OfficialReplyUnavailable("本轮回复目标不匹配")
        return await reply_to_event(
            bot, context.get_event(), message, quote=quote, expected=address
        )
    return await send_official_message(
        bot, message, group_id, user_id=user_id, use_current=False
    )


async def deliver(
    bot: Bot,
    group_id: str | None,
    user_id: str | None,
    text: str,
    reply_to: str | None = None,
    voice_mode: str | None = None,
    result: DeliveryResult | None = None,
    *,
    context=None,
) -> DeliveryResult:
    """向指定会话发送回复并返回逐段投递结果。"""

    async def send(message: UniMessage, first: bool) -> bool:
        if first and reply_to and quote_reply(group_id):
            message = UniMessage(Reply(reply_to)) + message
        return await send_to_turn(bot, user_id, group_id, message, context)

    return await _deliver(
        text,
        bot,
        send,
        voice_mode=voice_mode,
        result=result,
        target=delivery_target(bot, group_id, user_id),
        context=context,
    )


def clean_output(text: str) -> str:
    """去掉模型回复中不该发出的内容：思考过程、文本形式的工具调用、
    模仿聊天记录格式的时间与发言人前缀

    参数:
        text: 模型回复

    返回:
        str: 清理后的文本
    """
    if "dsml" in text.lower():
        text = _strip_dsml(text)
    output: list[str] = []
    hidden = False
    segments = _segments(text)
    for position, (code, block) in enumerate(segments):
        if hidden:
            close = _CLOSE_THINK.search(block) if not code else None
            if close is None:
                continue
            block, hidden = block[close.end() :], False
        if code:
            output.append(block)
            continue
        if position == len(segments) - 1:
            block = _STICKER_QUERY_TAIL.sub("", block.rstrip())
        parts = _INLINE_CODE.split(block)
        cleaned = []
        for index, part in enumerate(parts):
            if hidden:
                close = _CLOSE_THINK.search(part) if not index % 2 else None
                if close is None:
                    continue
                part, hidden = part[close.end() :], False
            if index % 2:
                cleaned.append(part)
                continue
            part = _THINK.sub("", part)
            if match := _OPEN_THINK.search(part):
                part, hidden = part[: match.start()], True
            if close := _CLOSE_THINK.search(part):
                part = part[close.end() :]
            label = _echo_label(BotConfig.self_nickname or "真寻")
            cleaned.append(label.sub("", _TOOL_MARKUP.sub("", part)))
        if content := "".join(cleaned):
            output.append(content)
    return "\n".join(output).strip()


def empty_reply_reason(raw: str) -> str:
    """区分清理后的空回复是否仅含文本工具标记，不解释其参数。"""
    return "tool_markup_only" if _DSML_TAG.search(raw) else "empty_reply"


def _strip_dsml(text: str) -> str:
    """移除正文中的 DSML 调用及参数，不解析执行，保留独立代码示例。"""
    hidden = ""
    blocks = []
    for code, block in _segments(text):
        parts = []
        for index, part in enumerate([block] if code else _INLINE_CODE.split(block)):
            if code or index % 2:
                if not hidden:
                    parts.append(part)
                continue
            start = 0
            for match in _DSML_TAG.finditer(part):
                if not hidden:
                    parts.append(part[start : match.start()])
                name = match["name"].lower()
                if match["close"]:
                    if name == hidden:
                        hidden = ""
                elif not hidden:
                    hidden = name
                start = match.end()
            if not hidden:
                parts.append(part[start:])
        if parts:
            blocks.append("".join(parts))
    return "\n".join(blocks).strip()


def is_silent_marker(text: str) -> bool:
    """判断模型输出是否只有静默标记，不匹配正文或代码中的示例。"""
    text = text.strip()
    return text.upper() == "SILENT" or _SILENT.fullmatch(text) is not None


def filter_model_reply(context, raw: str) -> tuple[str, bool]:
    """在写入历史前清理模型输出，区分主动静默、异常格式和安全拦截。"""
    clean = clean_output(raw)
    text, blocked = Safety.filter_output(clean)
    if blocked or text != clean:
        context.state["_output_filtered"] = True
    if context.run.operations.get("silent_correction") and not blocked:
        from ._stickers import split_sticker

        text, _ = split_sticker(text)
    context.state.pop("_chat_reply_issue", None)
    if blocked:
        context.state["_chat_reply_issue"] = "output_blocked"
    elif raw and (
        not text
        or (
            context.run.source == "qq"
            and is_silent_marker(text)
            and not is_silent_marker(raw)
        )
    ):
        context.state["_chat_reply_issue"] = empty_reply_reason(raw)
    return text, blocked


def parse_silent(text: str) -> str | None:
    """解析正文中的沉默令牌，代码示例中的令牌保持原样。"""
    text = clean_output(text)
    if not text or text.upper() == "SILENT" or _SILENT.match(text):
        return None
    pieces = []
    for code, block in _segments(text):
        if code:
            pieces.append(block)
        else:
            pieces.append(
                "".join(
                    part if i % 2 else _SILENT.sub("", part)
                    for i, part in enumerate(_INLINE_CODE.split(block))
                )
            )
    return "\n".join(pieces).strip() or None


def voice_max_chars() -> int:
    """读取语音合成字数上限，0 表示不限制。"""
    raw = Config.get_config(MODULE, "VOICE_MAX_CHARS", VOICE_MAX_CHARS)
    return max(0, int(VOICE_MAX_CHARS if raw is None else raw))


def _clean_for_speech(text: str) -> str:
    """清理不适合口播的 Markdown 与网址链接。"""
    cleaned = clean_markdown(text)
    cleaned = _URL_RE.sub("", cleaned)
    return " ".join(cleaned.split()).strip()


def voice_route(context=None):
    """按场景与全局配置选择语音来源。"""
    from zhenxun.services.ai.config import get_llm_config

    model = (
        context.state.get("_scene_configuration", {}).get("effective", {}).get("tts")
        if context
        else None
    ) or get_default_model("tts")
    source = Config.get_config(MODULE, "VOICE_SOURCE") or "auto"
    deepseek_tts = source == "deepseek" or (
        source == "auto" and not model and get_llm_config().deepseek_tools.tts_enabled
    )
    return model, deepseek_tts


async def voice_segment(
    text: str,
    voice_input: bool,
    mode: str | None = None,
    bot: Bot | None = None,
    *,
    context=None,
    explicit: bool = False,
) -> Voice | None:
    """按语音回复方式和场景 TTS 选择合成回复，QQ 官方编码为 silk

    参数:
        text: 回复文本
        voice_input: 用户是否发送了语音
        mode: 语音回复方式（off、voice、always），为空使用全局配置
        bot: Bot，为空时取当前事件的 Bot

    返回:
        Voice | None: 语音，不需要或无法合成时为空
    """
    mode = mode or str(Config.get_config(MODULE, "VOICE_REPLY") or "off")
    if mode != "always" and not (mode == "voice" and voice_input):
        return None
    raw_text = text.strip()
    if not explicit and "```" in raw_text:
        return None
    spoken = _clean_for_speech(raw_text)
    limit = voice_max_chars()
    model, deepseek_tts = voice_route(context)
    if not spoken or (limit and len(spoken) > limit) or not (model or deepseek_tts):
        return None
    bot = bot or current_bot.get()
    qq_api = PlatformUtils.get_platform_scope(bot) == "qq_api"
    try:
        speech = await create_speech(
            spoken,
            model=None if deepseek_tts else model,
            source="deepseek" if deepseek_tts else "model",
            config=TTSConfig(
                response_format="wav" if qq_api or deepseek_tts else "mp3"
            ),
        )
    except LLMException as e:
        logger.warning(f"语音回复合成失败，改为文字回复: {e}", MODULE)
        return None
    if not qq_api:
        return speech.to_voice()
    from zhenxun.services.ai.utils.media import audio_to_silk

    silk = await audio_to_silk(speech.audio_bytes, speech.audio_format)
    if not silk:
        logger.warning("语音回复无法编码为 silk，改为文字回复", MODULE)
        return None
    return Voice(raw=silk, mimetype="audio/silk", name="speech.silk")


async def send_reply(
    text: str,
    group_id: str | None,
    voice_input: bool = False,
    voice_mode: str | None = None,
    result: DeliveryResult | None = None,
    *,
    context=None,
    failure_notice: bool = False,
) -> DeliveryResult:
    """向当前事件发送回复并返回逐段投递结果；插话不跟随定向回复的引用开关。"""

    async def send(message: UniMessage, first: bool) -> bool:
        quote = first and quote_reply(group_id, context)
        qq_api = bool(bot) and PlatformUtils.get_platform_scope(bot) == "qq_api"
        if context and qq_api:
            return await send_to_turn(
                bot,
                context.get_user_id(),
                group_id,
                message,
                context,
                quote=quote,
            )
        receipt = await message.send(reply_to=quote)
        if bot and message.has(Reference):
            note_forward(bot.self_id, group_id, text)
        return receipt

    bot = context.get_bot() if context else current_bot.get(None)
    event = context.get_event() if context else current_event.get(None)
    target = delivery_target(
        bot,
        group_id,
        context.get_user_id() if context else event.get_user_id() if event else "",
    )
    return await _deliver(
        text,
        bot,
        send,
        voice_input,
        voice_mode,
        result,
        target=target,
        context=context,
        origin="failure_notice" if failure_notice else "final",
    )
