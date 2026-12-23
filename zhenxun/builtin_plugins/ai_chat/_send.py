import asyncio
from collections import deque
from pathlib import Path
import time
from typing import Any, ClassVar, Literal

from nonebot.adapters import Bot
from nonebot.exception import ActionFailed, ApiNotAvailable
from nonebot_plugin_alconna import At, Reply, Segment, Text, UniMessage

from zhenxun.configs.config import BotConfig, Config
from zhenxun.services.ai.run.context import RunContext
from zhenxun.services.ai.tools.core.decorators import tool
from zhenxun.services.ai.tools.core.toolkit import BaseToolkit
from zhenxun.services.ai.tools.models import (
    ResolvedToolPayload,
    ToolOptions,
    ToolResult,
)
from zhenxun.services.log import logger
from zhenxun.utils.platform import PlatformUtils

from ._buffer import ChatBuffer, ChatLine
from ._data_source import MODULE
from ._reply import (
    DeliveryResult,
    clean_markdown,
    collection_reply,
    is_silent_marker,
    parse_silent,
    quote_reply,
)
from ._safety import Safety, prune
from ._tools import MEMBER_QUERY_FAILED, GroupHistory, _message_id

SEND_MAX_MESSAGES = 5
"""send_message 单次最多条数"""
SEND_MAX_CHARS = 500
"""send_message 每条最多字数"""
SEND_LIMIT_HINT = (
    "这次没有发出。本轮不要等待、重试或再调用发送类工具，把要说的内容直接写进"
    "最终答复（最终文字答复不受此限制）。没有送达的图片或语音不能声称已发送。"
)
"""发送类工具超限时给模型的处理提示"""
REPLY_CLOSED = "本轮答复已结束，没有发出，不要补发；表情或图片须在最终答复之前发送。"
"""答复结束后媒体工具被跳过时的说明"""
_POKE_METHODS = {
    "group": [
        ("group_poke", ("group_id", "user_id")),
        ("send_poke", ("group_id", "user_id")),
        ("send_group_msg", ("group_id", "message")),
    ],
    "private": [
        ("friend_poke", ("user_id",)),
        ("send_poke", ("user_id",)),
        ("send_private_msg", ("user_id", "message")),
    ],
}
"""各协议端戳一戳接口，依次尝试"""


class Scene:
    """发送类工具的当前会话：群聊或私聊"""

    def __init__(self, bot: Bot, group_id: str | None, user_id: str | None):
        self.bot = bot
        self.group_id = group_id
        self.user_id = user_id

    @property
    def key(self) -> tuple[str, str]:
        """限速与接口记忆使用的会话键"""
        return (
            self.bot.self_id,
            f"g{self.group_id}" if self.group_id else f"p{self.user_id}",
        )

    @classmethod
    def of(cls, context: RunContext) -> "Scene | None":
        """从运行上下文取当前会话，后台私聊仅使用已核验的目标

        参数:
            context: 运行上下文

        返回:
            Scene | None: 会话
        """
        bot, group_id = context.get_bot(), context.get_group_id()
        user_id = context.get_recipient_id()
        if bot is None or context.run.source == "webui" or not (group_id or user_id):
            return None
        return cls(bot, group_id, None if group_id else user_id)

    @property
    def numeric_qq(self) -> bool:
        """是否支持依赖数字 QQ 号的成员互动。"""
        return (
            PlatformUtils.get_platform_scope(self.bot) == "qq_client"
            and (self.group_id or self.user_id or "").isdigit()
        )

    def can_select_quote(self, context: RunContext) -> bool:
        """定向对话由投递端决定是否引用触发消息，工具不能另选目标。"""
        return bool(self.group_id) and context.run.source in {"interject", "task"}

    async def quote_id(
        self, value: str, context: RunContext | None = None
    ) -> str | ToolResult:
        """核对同群引用；插话保留原消息号，在投递锁内统一转换平台索引。"""
        if not value.strip():
            return ""
        message_id = _message_id(self.bot, value)
        if not self.group_id or not message_id:
            return ToolResult(output="只能引用当前群里的消息。").as_error()
        if context and not self.can_select_quote(context):
            return ""
        claim = context.state.get("_interjection") if context else None
        if claim:
            if not claim.candidate(message_id):
                if claim.yielded:
                    return ToolResult(output="插话已让位，不要补发。").as_error(False)
                return ToolResult(output="请只引用本轮可用的目标消息。").as_error()
            return message_id
        found = await GroupHistory.message(self.bot, self.group_id, message_id)
        if isinstance(found, ToolResult):
            return ToolResult(output=f"无法引用：{found.output}").as_error()
        index = ChatBuffer.quote_ref(self.bot.self_id, self.group_id, message_id)
        if not index:
            return ToolResult(output="无法确认该消息的引用索引，未发送。").as_error(
                False
            )
        return index

    async def member_error(self, user_id: str) -> str | None:
        """返回无法核验指定互动对象的原因，核验通过时为空。"""
        if not self.group_id or not user_id.isdigit() or not self.group_id.isdigit():
            return "请指定本群成员的 QQ 号。"
        if await GroupHistory.protocol_member(self.bot, self.group_id, user_id) is None:
            return MEMBER_QUERY_FAILED
        return None

    def note(self, text: str) -> None:
        """在群聊缓冲中记一条 Bot 的动作

        参数:
            text: 动作描述
        """
        if self.group_id:
            ChatBuffer.record(
                self.bot.self_id,
                self.group_id,
                ChatLine(
                    None,
                    self.bot.self_id,
                    BotConfig.self_nickname or "Bot",
                    text,
                    time.time(),
                    is_bot=True,
                ),
            )


class SendQuota:
    """发送类工具（发消息、戳一戳、表情）在同一会话内共用的次数限制，
    也用于收藏表情等其他按会话限速的操作"""

    _times: ClassVar[dict[tuple[str, str], deque[float]]] = {}
    _swept: ClassVar[float] = 0
    """上次清理过期会话的时间"""

    @classmethod
    def take(
        cls,
        key: tuple[str, str],
        count: int = 1,
        per_minute: int | None = None,
        per_hour: int | None = None,
        unit: str = "次",
        hint: str = SEND_LIMIT_HINT,
    ) -> str | None:
        """占用发送次数，超出每分钟或每小时上限时返回原因和给模型的处理提示；
        每小时最多清理一次超过一小时没有发送的会话

        参数:
            key: 会话键
            count: 次数
            per_minute: 每分钟上限，为空使用发送工具配置，0 为不限
            per_hour: 每小时上限，为空使用发送工具配置，0 为不限
            unit: 原因中的计数单位
            hint: 超限时附在原因后的处理提示

        返回:
            str | None: 超限原因，未超限为 None
        """
        if per_minute is None:
            per_minute = int(Config.get_config(MODULE, "SEND_PER_MINUTE") or 0)
        if per_hour is None:
            per_hour = int(Config.get_config(MODULE, "SEND_PER_HOUR") or 0)
        now = time.time()
        if now - cls._swept >= 3600:
            cls._swept = now
            prune(cls._times, now, 3600)
        times = cls._times.setdefault(key, deque())
        while times and now - times[0] >= 3600:
            times.popleft()
        if per_minute and sum(now - t < 60 for t in times) + count > per_minute:
            return f"已达到每分钟 {per_minute} {unit}的上限，{hint}"
        if per_hour and len(times) + count > per_hour:
            return f"已达到每小时 {per_hour} {unit}的上限，{hint}"
        times.extend([now] * count)
        return None

    @classmethod
    def refund(cls, key: tuple[str, str], count: int) -> None:
        """退还未实际发送的次数，退完后丢弃该会话的记录

        参数:
            key: 会话键
            count: 次数
        """
        times = cls._times.get(key)
        for _ in range(min(count, len(times or ()))):
            times.pop()  # type: ignore
        if times is not None and not times:
            del cls._times[key]


class ReplyCompletion:
    """按根运行、收件目标与输入段确认答复结束，不判断自然语言含义。"""

    def __init__(self, context: RunContext):
        from ._reply import delivery_target

        self.run_id = context.run.run_id
        self.target = delivery_target(
            context.get_bot(), context.get_group_id(), context.get_recipient_id()
        )
        self.epoch = 0
        self.closed = False
        self.poke_attempted = False

    def new_input(self) -> None:
        """已消费的新用户输入拥有独立的答复段。"""
        self.epoch += 1
        self.closed = False
        self.poke_attempted = False

    async def correction_prompt(self, context: RunContext, text: str) -> str | None:
        """仅为未执行工具、未尝试投递的定向根请求提供一次静默纠正。"""
        if not is_silent_marker(text):
            return None
        run = context.run
        ops = run.operations
        if (
            run.source != "qq"
            or not run.caller
            or run.caller.source != "qq"
            or not context.state.get("_chat_address")
            or context.state.get("_interjection")
            or self.closed
            or self.epoch
            or context.state.get("_chat_reply_issue")
            or context.state.get("_personal_scene")
            or context.state.get("_qq_attachment")
            or any(
                ops.get(key)
                for key in (
                    "silent_correction",
                    "interruption",
                    "deliveries",
                    "tool_calls",
                    "dsh_tools",
                    "uncertain_tools",
                    "children",
                    "attachment",
                )
            )
            or self.check(context)
        ):
            return None
        from zhenxun.services.ai.utils.runtime import PermissionUtils

        PermissionUtils.ensure_current(context)
        if check := context.state.get("_chat_delivery_check"):
            await check()
        PermissionUtils.ensure_current(context)
        ops["silent_correction"] = True
        return (
            "本轮是用户直接提问，不是旁听。请纠正刚才的静默判断，"
            "根据用户当前消息和引用资料直接给出文字答复。看不清或信息不足时简短追问。"
            "不要调用工具、发送表情或输出静默标记。"
        )

    @staticmethod
    def terminal(call) -> bool:
        """由可信工具元数据和已校验参数识别结束动作。"""
        action = (getattr(call.tool, "metadata", None) or {}).get("reply_action")
        return action == "finish" or (
            action == "send" and (call.validated_args or {}).get("purpose") == "final"
        )

    def check(self, context: RunContext) -> str | None:
        """核对目标、根归属、当前收据及在途子任务。"""
        from zhenxun.services.ai.run.session import session_manager

        from ._reply import delivery_target

        if context.run.run_id != self.run_id or context.run.parent_run_id:
            return "子代理只能提交中途内容，由父任务确认答复结束。"
        if self.target != delivery_target(
            context.get_bot(), context.get_group_id(), context.get_recipient_id()
        ):
            return "答复目标与当前运行不一致。"
        record = context.run.operations.get("deliveries", {}).get(self.target, {})
        if record.get("uncertain") or record.get("failed"):
            return "本轮有未完整确认的发送，不能声明答复已完成。"
        export_path = context.state.get("_attachment_export_path")
        try:
            target = Path(export_path) if export_path else None
            pending_export = bool(
                target
                and target.exists()
                and not target.is_symlink()
                and target.stat().st_size > 0
            )
        except OSError:
            pending_export = False
        if pending_export or context.state.get("_qq_attachment"):
            return "附件尚未交付，请在最终回复中提交附件声明，不要提前结束答复。"
        if any(
            child.run.parent_run_id == self.run_id
            for child, _ in session_manager.runs.values()
        ):
            return "子任务尚未结束，请等待结果后再结束答复。"
        return None

    def finish(self, context: RunContext, accepted: int = 0) -> ToolResult:
        """仅依据当前输入段的成功投递记录关闭自动转发。"""
        from ._reply import delivery_record

        if reason := self.check(context):
            return ToolResult(output=reason).as_error(False)
        record = delivery_record(context, self.target)
        entries = [
            entry
            for entry in record["entries"]
            if entry.get("reply_epoch", 0) == self.epoch
        ]
        if not entries or any(
            not e.get("receipt", {}).get("accepted") for e in entries
        ):
            return ToolResult(
                output="当前输入段没有完整确认的回复，不能结束。请先正常回答或发送最终答复。"
            ).as_error()
        reused = self.closed
        self.closed = True
        notes = [
            f"表情 #{sticker_id} 未发送：{reason}"
            for (epoch, sticker_id), reason in record.get("sticker_partial", {}).items()
            if epoch == self.epoch
        ]
        notes.extend(
            f"{label}未发送：{reason}"
            for (epoch, label), reason in record.get("media_issues", {}).items()
            if epoch == self.epoch
        )
        note = "；".join(notes)
        return ToolResult(
            output={
                "delivery_status": "partial" if note else "accepted",
                "reply_state": "closed",
                "accepted_count": accepted,
                "accepted_total": len(entries),
                **({"note": note} if note else {}),
            },
            outcome="partial" if note else None,
            reused=reused,
        )

    def progress(
        self,
        context: RunContext,
        accepted: int,
        *,
        media: str = "",
        note: str = "",
        partial: bool = False,
    ) -> ToolResult:
        """回报本次新增的确认数，不替模型决定媒体之后是否还有正文。"""
        available = context.state.get("_available_tool_names", ())
        disabled = context.state.get("_disabled_tools", ())
        if context.run.parent_run_id:
            next_step = "结果交给父任务，由父任务结束答复。"
        elif "finish_reply" in available and "finish_reply" not in disabled:
            next_step = (
                "只需媒体就调用 finish_reply，不加说明；还要回答则直接补充正文。"
                if media
                else "还有内容请继续，已答完就调用 finish_reply。"
            )
        else:
            next_step = "只补充尚未回答的内容。"
        return ToolResult(
            output={
                "delivery_status": "partial" if partial else "accepted",
                "reply_state": "open",
                "accepted_count": accepted,
                **({"media": media} if media else {}),
                "note": note + "已确认的内容不要重复发送。" + next_step,
            },
            outcome="partial" if partial else None,
            reused=not accepted and not partial,
        )

    async def search_hint(self, context: RunContext, hint: str) -> None:
        """本轮首次 API 搜索前发送配置的提示，单独记录，不能作为答复收据。"""
        from ._reply import delivery_record
        from ._stickers import split_sticker

        scene = Scene.of(context)
        if (
            self.closed
            or not scene
            or context.run.source != "qq"
            or context.run.parent_run_id
            or context.run.run_id != self.run_id
        ):
            return
        record = delivery_record(context)
        if "search_hint" in record:
            return
        text, _ = split_sticker(parse_silent(hint) or "")
        text, blocked = Safety.filter_output(text)
        if blocked or not text.strip() or len(text) > SEND_MAX_CHARS:
            record["search_hint"] = {"status": "skipped", "reason": "提示内容无效"}
            return
        if SendQuota.take(scene.key):
            record["search_hint"] = {"status": "skipped", "reason": "已达发送上限"}
            return
        result = DeliveryResult()
        record["search_hint"] = {"status": "pending"}
        try:
            result = await deliver_tool_message(
                context, UniMessage(Text(text)), text, result=result, notice=True
            )
        finally:
            if not result.attempted:
                SendQuota.refund(scene.key, 1)
            record["search_hint"] = result.as_dict()


def reply_completion(context: RunContext) -> ReplyCompletion:
    """取得当前根运行共享的答复结束控制。"""
    if context.run.reply_control is None:
        context.run.reply_control = ReplyCompletion(context)
    return context.run.reply_control


def media_issue(context: RunContext, label: str, reason: str | None) -> None:
    """按当前答复段登记未交付的媒体，确认送达后清除对应记录。"""
    from ._reply import delivery_record

    control = reply_completion(context)
    issues = delivery_record(context).setdefault("media_issues", {})
    if reason:
        issues[control.epoch, label] = reason
    else:
        issues.pop((control.epoch, label), None)


async def deliver_tool_message(
    context: RunContext,
    message: UniMessage,
    label: str,
    *,
    media_key=None,
    result: DeliveryResult | None = None,
    notice: bool = False,
) -> DeliveryResult:
    """媒体工具和配置的进度提示共用当前目标的投递队列。"""
    from ._reply import _deliver, delivery_target, send_to_turn

    control = reply_completion(context)
    scene = Scene.of(context)
    if scene is None:
        return DeliveryResult(status="failed", error="当前不在会话中。")
    target = delivery_target(scene.bot, scene.group_id, scene.user_id)
    if control.closed and control.target == target:
        return DeliveryResult(status="skipped", error=REPLY_CLOSED)

    async def send(payload, first):
        return await send_to_turn(
            scene.bot,
            scene.user_id,
            scene.group_id,
            payload,
            context,
            quote=first and not notice and quote_reply(scene.group_id, context),
        )

    return await _deliver(
        label,
        scene.bot,
        send,
        result=result,
        context=context,
        origin="notice" if notice else "tool",
        chunks=[(message, label)],
        target=target,
        request_key=None if notice else (control.epoch, "media", media_key or label),
    )


async def can_speak(context) -> bool:
    """判断当前 QQ 会话是否具备可用的语音合成能力。"""
    from zhenxun.services.ai.core.exceptions import ConfigurationException
    from zhenxun.services.ai.llm.deepseek_tools import api_key
    from zhenxun.services.ai.llm.manager import resolve_routes

    from ._reply import voice_route

    if not (
        context
        and context.run.source == "qq"
        and not context.run.parent_run_id
        and Config.get_config(MODULE, "SPEAK_ENABLED", True)
        and PlatformUtils.get_platform_scope(context.get_bot())
        in {"qq_api", "qq_client"}
    ):
        return False
    model, deepseek = voice_route(context)
    try:
        if not (api_key() if deepseek else model and resolve_routes(model, "tts")):
            return False
    except ConfigurationException:
        return False
    bot = context.get_bot()
    if PlatformUtils.get_platform_scope(bot) == "qq_client":
        if "_can_send_record" not in context.state:
            supported = True
            try:
                answer = await asyncio.wait_for(bot.call_api("can_send_record"), 1.5)
                if isinstance(answer, dict) and answer.get("yes") is False:
                    supported = False
            except Exception:
                supported = True
            context.state["_can_send_record"] = supported
        return context.state["_can_send_record"]
    return True


class QQSendToolkit(BaseToolkit):
    """AI 聊天的发送工具：运行中发言、戳一戳，只能发到当前会话"""

    _poke_methods: ClassVar[dict[tuple[str, str], str]] = {}

    async def resolve(self, context: RunContext | None = None) -> ResolvedToolPayload:
        from ._reply import voice_max_chars

        scene = Scene.of(context) if context else None
        if context and not scene:
            return ResolvedToolPayload()
        send_enabled = bool(Config.get_config(MODULE, "SEND_TOOLS", True))
        speak_enabled = await can_speak(context)
        if not send_enabled and not speak_enabled:
            return ResolvedToolPayload()
        payload = await super().resolve(context)
        if not send_enabled:
            payload.tools = [t for t in payload.tools if t.name == "speak"]
        elif not speak_enabled:
            payload.tools = [t for t in payload.tools if t.name != "speak"]
        child = bool(context and context.run.parent_run_id)
        if child:
            payload.tools = [t for t in payload.tools if t.name != "finish_reply"]
        if (
            not scene
            or not scene.numeric_qq
            or (context and context.run.source in {"task", "interject"})
        ):
            payload.tools = [t for t in payload.tools if t.name != "poke"]
        if send_enabled:
            group = bool(scene and scene.group_id)
            mention = bool(group and scene and scene.numeric_qq)
            select_quote = bool(scene and context and scene.can_select_quote(context))
            address = "第一条可用 reply_to 引用本群消息。" if select_quote else ""
            if group and context and context.run.source == "interject":
                address = (
                    "接最新一句通常不引用。跨消息或多话题时用 send_message 的 reply_to "
                    "填写本轮要接的消息编号，不是用户号；已指定目标时不要换人。"
                )
            if mention:
                address += "有文字时 at 可填本群成员 QQ 号。"
            purpose = (
                "子代理只能用 purpose=progress 提交中途内容，结果交给父任务。"
                if child
                else "后面还有图或补充内容用 purpose=progress；"
                "purpose=final 发完结束，不要补发或复述。"
            )
            for item in payload.tools:
                if item.name != "send_message":
                    continue
                definition = await item.get_definition(context)
                definition.description = (
                    f"向当前会话发送文字，每条最多 500 字。一次传 1 到 5 条，"
                    f"按数组顺序分别发送。{address}{purpose}"
                )
                props = dict(definition.parameters.get("properties", {}))
                if not mention:
                    props.pop("at", None)
                if not select_quote:
                    props.pop("reply_to", None)
                if child:
                    props["purpose"] = {"type": "string", "enum": ["progress"]}
                definition.parameters = {**definition.parameters, "properties": props}
            usage = "实际 @、分条或中途发言" if mention else "分条或中途发言"
            payload.instruction_builders.append(
                lambda names: [f"普通答复直接输出，{usage}用 send_message。"]
                if "send_message" in names
                else []
            )
            payload.instruction_builders.append(
                lambda names: [
                    "对方请你戳一下就调用 poke，默认戳说话人。玩笑时可偶尔回戳，"
                    "认真问答、转述或翻译不主动戳。戳后自然接话，不必播报动作。"
                ]
                if "poke" in names
                else []
            )
        if speak_enabled:
            limit = voice_max_chars()
            tip = f"单次最多 {limit} 字，超长请缩短或改为文字；" if limit else ""
            payload.instruction_builders.append(
                lambda names: [
                    "用户想听朗读或语音回复时调用 `speak(text)` 发送语音；"
                    f"{tip}只填朗读正文，语音发完后不必再用文字重复相同内容。"
                ]
                if "speak" in names
                else []
            )
        return payload

    @tool(
        name="speak",
        description="向当前会话发送一段语音消息（用于用户要求朗读或语音回复）。",
        rules=ToolOptions(metadata={"reply_action": "media"}),
    )
    async def speak(self, context: RunContext, text: str) -> ToolResult:
        from ._attachments import tool_attachment_error
        from ._reply import _clean_for_speech, voice_max_chars, voice_segment
        from ._stickers import split_sticker

        control = reply_completion(context)
        scene = Scene.of(context)
        if not scene or control.closed:
            return ToolResult(output="当前会话暂不支持发送语音。").as_error(False)
        if not await can_speak(context):
            media_issue(context, "语音", "当前会话不支持语音")
            return ToolResult(output="当前会话暂不支持发送语音。").as_error(False)
        text, marker = split_sticker(parse_silent(text) or "")
        if reason := tool_attachment_error(context, text):
            media_issue(context, "语音", "朗读内容包含附件指令或临时路径")
            return ToolResult(output=reason).as_error()
        text = collection_reply(context, text)
        if not text:
            media_issue(context, "语音", "缺少可朗读的正文")
            return ToolResult(output="没有可朗读的正文，未发送语音。").as_error()
        safe, blocked = Safety.filter_output(text)
        if blocked:
            media_issue(context, "语音", "朗读内容未通过安全检查")
            return ToolResult(output="这段内容不太适合转成语音发送。").as_error(False)
        spoken = _clean_for_speech(safe)
        limit = voice_max_chars()
        if not spoken:
            media_issue(context, "语音", "缺少可朗读的正文")
            return ToolResult(output="去掉链接和格式后没有可朗读的正文。").as_error()
        if limit and len(spoken) > limit:
            media_issue(context, "语音", "超过朗读上限")
            return ToolResult(
                output=f"单次朗读最多 {limit} 字，请缩短或改用文字回复。"
            ).as_error()
        if reason := SendQuota.take(scene.key):
            media_issue(context, "语音", "已达发送上限")
            return ToolResult(output=reason).as_error(False)
        result = DeliveryResult()
        try:
            if check := context.state.get("_chat_delivery_check"):
                await check()
            voice = await voice_segment(
                safe, False, "always", scene.bot, context=context, explicit=True
            )
            if voice is None:
                media_issue(context, "语音", "合成失败")
                return ToolResult(output="语音合成失败，请改用文字回复。").as_error(
                    False
                )
            result = await deliver_tool_message(
                context,
                UniMessage(voice),
                spoken,
                media_key=("voice", spoken),
                result=result,
            )
            if result.status != "sent":
                media_issue(context, "语音", result.error or "未确认送达")
                if result.uncertain:
                    return ToolResult(output="语音投递未确认。").as_error(
                        False, uncertain=True
                    )
                return ToolResult(output="语音发送未成功，请改用文字回复。").as_error(
                    False
                )
            media_issue(context, "语音", None)
            note = "表情标记不属于朗读正文，未发表情。" if marker is not None else ""
            return control.progress(
                context, int(not result.reused), media="语音", note=note
            )
        finally:
            if not result.attempted:
                SendQuota.refund(scene.key, 1)

    @tool(
        name="send_message",
        description=(
            "立刻向当前会话发送 1 到 5 条文字消息（每条最多 500 字），"
            "按长度间隔发送。reply_to：第一条引用的消息 id（仅群聊）；"
            "at：第一条 @ 的本群成员 QQ 号。"
            "purpose 必填：还要单独发图或继续说话用 progress；final 发完立即结束。"
        ),
        rules=ToolOptions(metadata={"reply_action": "send"}),
    )
    async def send_message(
        self,
        context: RunContext,
        messages: list[str],
        purpose: Literal["progress", "final"],
        reply_to: str = "",
        at: str = "",
    ) -> ToolResult:
        scene = Scene.of(context)
        if scene is None:
            return ToolResult(output="当前不在会话中。").as_error()
        if not Config.get_config(MODULE, "SEND_TOOLS", True):
            return ToolResult(output="发送工具已关闭。").as_error(False)
        control = reply_completion(context)
        if purpose not in {"progress", "final"}:
            return ToolResult(output="purpose 必须为 progress 或 final。").as_error()
        if control.closed:
            return ToolResult(output={"reply_state": "closed", "sent": False}).as_error(
                False
            )
        if context.state.get("_sticker_only"):
            return ToolResult(output="本轮只能回复一张表情或静默。").as_error(False)
        if context.run.parent_run_id and purpose != "progress":
            return ToolResult(
                output="子代理只能提交 progress，最终结果交给父任务。"
            ).as_error()
        if purpose == "final" and (reason := control.check(context)):
            return ToolResult(output=reason).as_error(False)
        from ._attachments import tool_attachment_error
        from ._stickers import send_marked, split_sticker, sticker_issue

        texts, sticker_id = [], None
        for m in messages:
            text, marked = split_sticker(parse_silent(m or "") or "")
            if reason := tool_attachment_error(context, text):
                return ToolResult(output=reason).as_error()
            text = collection_reply(context, clean_markdown(text).strip())
            if sticker_id is None:
                sticker_id = marked
            if text:
                texts.append(text)
        if not texts and sticker_id is None:
            hint = (
                "需要静默时直接输出 [SILENT]，不要调用发送工具。"
                if context.run.source in {"interject", "task"}
                else "请直接回答，不要发送空消息或静默标记。"
            )
            return ToolResult(output="没有可发送的正文，未发送。" + hint).as_error()
        if len(texts) > SEND_MAX_MESSAGES:
            return ToolResult(output="一次发送 1 到 5 条消息。").as_error()
        if any(len(m) > SEND_MAX_CHARS for m in texts):
            return ToolResult(output="每条消息最多 500 字。").as_error()
        checked = [Safety.filter_output(m) for m in texts]
        if any(blocked for _, blocked in checked):
            return ToolResult(
                output="消息包含安全词或疑似密钥，未发送，不要再尝试发送这些内容。"
            ).as_error(False)
        texts = [m for m, _ in checked]
        at = at.strip()
        if at:
            if not scene.group_id or not scene.numeric_qq:
                return ToolResult(output="当前会话不支持 @，请省略 at。").as_error()
            if not texts:
                return ToolResult(output="纯表情不能 @，请加文字或省略 at。").as_error()
            if reason := await scene.member_error(at):
                return ToolResult(output=reason + "消息未发送。").as_error()
        quote = await scene.quote_id(reply_to, context)
        if isinstance(quote, ToolResult):
            return quote
        reply_to = quote
        from ._reply import _deliver, delivery_record, delivery_target, send_to_turn

        target = delivery_target(scene.bot, scene.group_id, scene.user_id)
        record = delivery_record(context, target)
        before = len(record["entries"])
        request_key = (control.epoch, tuple(texts), reply_to, at)
        reserve = 0 if request_key in record["requests"] else len(texts)
        if reserve and (reason := SendQuota.take(scene.key, reserve)):
            if sticker_id is not None:
                sticker_issue(context, sticker_id, "正文已达发送上限，图文均未发送。")
            return ToolResult(output=reason).as_error(False)

        async def send(message, first):
            return await send_to_turn(
                scene.bot,
                scene.user_id,
                scene.group_id,
                message,
                context,
                quote=first and quote_reply(scene.group_id, context),
            )

        result = DeliveryResult()
        if texts:
            try:
                segments: list[Segment] = [Reply(reply_to)] if reply_to else []
                if at:
                    segments += [At("user", at), Text(" ")]
                chunks = [
                    (UniMessage([*(segments if i == 0 else []), Text(text)]), text)
                    for i, text in enumerate(texts)
                ]
                result = await _deliver(
                    "\n".join(texts),
                    scene.bot,
                    send,
                    voice_input=context.state.get("_voice_input", False),
                    voice_mode=context.state.get("_voice_reply_mode"),
                    voice_chunks=purpose == "final" and not (at or reply_to),
                    result=result,
                    context=context,
                    origin="tool",
                    chunks=chunks,
                    target=target,
                    request_key=request_key,
                )
            finally:
                SendQuota.refund(scene.key, max(0, reserve - result.attempted))
            if result.status != "sent":
                if not result.attempted and result.error:
                    return ToolResult(output=result.error).as_error(
                        False, uncertain=result.uncertain
                    )
                if sticker_id is not None:
                    sticker_issue(context, sticker_id, "正文投递未完成，不再补发表情。")
                notice = result.failure_summary(len(texts))
                return ToolResult(
                    output=notice, outcome="partial" if result.parts else None
                ).as_error(False, uncertain=result.uncertain)
        note = ""
        if sticker_id is not None:
            reason = await send_marked(
                context, sticker_id, reply_to="" if texts else reply_to
            )
            if reason:
                if record["uncertain"]:
                    prefix = "文字已确认，" if texts else ""
                    return ToolResult(output=f"{prefix}表情：{reason}").as_error(
                        False, uncertain=True
                    )
                note = f"标记的表情未发送：{reason}"
                if not texts:
                    return ToolResult(output=note).as_error("不在本轮" in reason)
        accepted = len(record["entries"]) - before
        if purpose == "final":
            return control.finish(context, accepted)
        return control.progress(context, accepted, note=note, partial=bool(note))

    @tool(
        name="finish_reply",
        description="按收据结束答复。只需图或语音时，发送成功后调用；检索或戳人不算答复。",
        rules=ToolOptions(metadata={"reply_action": "finish"}),
    )
    async def finish_reply(self, context: RunContext) -> ToolResult:
        """核对发送收据后结束当前输入段的答复。"""
        return reply_completion(context).finish(context)

    @tool(
        name="poke",
        rules=ToolOptions(metadata={"replay": "call"}),
        description="QQ 戳一戳。戳我、戳回来时省略 user_id；群聊可指定本群成员 QQ 号。",
    )
    async def poke(self, context: RunContext, user_id: str = "") -> ToolResult:
        from ._reply import delivery_record

        scene = Scene.of(context)
        if scene is None:
            return ToolResult(output="当前不在会话中。").as_error()
        if (
            not scene.numeric_qq
            or context.run.source in {"task", "interject"}
            or context.state.get("_sticker_only")
            or not Config.get_config(MODULE, "SEND_TOOLS", True)
        ):
            return ToolResult(output="当前会话不支持戳一戳。").as_error(False)
        target = user_id.strip() or context.get_user_id() or ""
        if not target.isdecimal() or str(int(target)) == scene.bot.self_id:
            return ToolResult(output="请指定对方的 QQ 号，不能戳自己。").as_error()
        if scene.group_id:
            event = context.get_event()
            speaker = (
                str(getattr(event, "group_id", "")) == scene.group_id
                and str(getattr(event, "user_id", "")) == target
            )
            if not speaker and (reason := await scene.member_error(target)):
                return ToolResult(
                    output=reason + "只能戳本群成员，本次未执行。"
                ).as_error()
        elif target != scene.user_id:
            return ToolResult(output="私聊中只能戳对方。").as_error()
        if check := context.state.get("_chat_delivery_check"):
            await check()
        control = reply_completion(context)
        if control.closed:
            return ToolResult(output=REPLY_CLOSED).as_error(False)
        if control.poke_attempted:
            return ToolResult(output="本轮已尝试戳一戳，不要重复。").as_error(False)
        if reason := SendQuota.take(scene.key):
            return ToolResult(output=reason).as_error(False)
        # 并发工具和子代理共用答复段，发出请求前占位，结果不明时也不重发。
        control.poke_attempted = True
        receipt = {
            "action": "poke",
            "input_segment": control.epoch,
            "status": "unknown",
        }
        delivery_record(context).setdefault("interactions", []).append(receipt)
        kind = "group" if scene.group_id else "private"
        values: dict[str, Any] = {
            "group_id": int(scene.group_id or 0),
            "user_id": int(target),
            "message": [{"type": "poke", "data": {"qq": target}}],
        }
        methods = _POKE_METHODS[kind]
        known = self._poke_methods.get((scene.bot.self_id, kind))
        methods = sorted(methods, key=lambda m: m[0] != known)
        for api, keys in methods:
            try:
                response = await scene.bot.call_api(api, **{k: values[k] for k in keys})
            except (ApiNotAvailable, NotImplementedError) as exc:
                logger.debug(f"戳一戳接口 {api} 不可用: {type(exc).__name__}", MODULE)
                continue
            except ActionFailed as exc:
                # OneBot 的 1404 表示接口不存在；业务拒绝不能换接口重复执行。
                if str(getattr(exc, "info", {}).get("retcode")) == "1404":
                    continue
                response = False
            except Exception as exc:
                logger.debug(f"戳一戳结果未知: {type(exc).__name__}", MODULE)
                return ToolResult(output="戳一戳未收到确认，是否发出未知。").as_error(
                    False, uncertain=True
                )
            if response is False:
                receipt["status"] = "failed"
                return ToolResult(output="协议端拒绝了戳一戳。").as_error(False)
            receipt["status"] = "accepted"
            self._poke_methods[(scene.bot.self_id, kind)] = api
            scene.note(f"[戳了戳 {target}]")
            return ToolResult(
                output={
                    "interaction": "poke",
                    "status": "accepted",
                    "reply_state": "open",
                }
            )
        receipt["status"] = "failed"
        SendQuota.refund(scene.key, 1)
        return ToolResult(output="协议端不支持戳一戳。").as_error(False)
