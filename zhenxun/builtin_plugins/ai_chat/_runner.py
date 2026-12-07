import asyncio
import hashlib
import json
import time

"""第三方执行器：选用非 local 执行器时由它代替本地 Agent 完成一轮对话，
唤醒、限流、安全过滤、额度与发送仍由 ai_chat 处理"""

from typing import Any

from zhenxun.configs.config import Config
from zhenxun.models.ai_persona import AIPersona
from zhenxun.services.ai.core.exceptions import (
    LLMException,
    RunInterrupted,
    ToolFatalError,
)
from zhenxun.services.ai.core.messages import TextPart, UsageInfo
from zhenxun.services.ai.core.models import CancellationToken
from zhenxun.services.ai.run.context import (
    RunContext,
    as_timeout,
    pause_deadline,
    run_outcome,
    run_until_deadline,
    set_run_context,
)
from zhenxun.services.ai.run.dsh import (
    DshRuntime,
    DshSessions,
    DshSettings,
    content_blocks,
)
from zhenxun.services.ai.run.models import AgentRunResult
from zhenxun.services.ai.run.session import session_manager
from zhenxun.services.ai.utils.runtime import PermissionUtils
from zhenxun.services.log import logger

from ._agent import turn_timeout
from ._buffer import history_text, media_summary
from ._data_source import MODULE, AIChatManager, _time_prompt

RUNNERS = {"local": "本地 Agent", "dsh": "DeepSeek Harness"}
"""可选的执行器"""
APPROVE_ONCE = {"允许", "批准", "allow", "yes"}
"""批准本次 DSH 请求的回复"""
APPROVE_ALL = {"全部允许", "一键允许", "allow all"}
"""批准本轮后续全部 DSH 请求的回复"""
APPROVE_HINT = "允许：仅本次；全部允许：本轮；停止：结束本轮。其他回复拒绝本次。"
"""聊天中批准请求的回复说明"""


class DshFallbackRequired(Exception):
    """普通聊天在提交前遇到 DSH 不可用，通知上层降级到本地内置模型。"""

    def __init__(self, cause: BaseException):
        super().__init__(str(cause))
        self.cause = cause


def should_fallback_to_local(
    settings: DshSettings,
    mode: str,
    context: RunContext,
    error: BaseException,
) -> bool:
    """判断本次 DSH 失败是否允许在普通聊天模式下安全降级到本地内置模型

    参数:
        settings: 当前 DSH 设置
        mode: 本轮 DSH 模式
        context: 运行上下文
        error: 捕获到的异常

    返回:
        bool: 是否允许降级
    """
    from zhenxun.services.ai.run.dsh_desktop import DshUnavailable

    if not settings.fallback_to_local or mode != "chat":
        return False
    if not isinstance(
        error, DshUnavailable | RunInterrupted | OSError | asyncio.TimeoutError
    ):
        return False
    token = context.run.cancellation_token
    if token and token.is_cancelled():
        return False
    info = context.run.operations.get("dsh") or {}
    if info.get("submission", "not_submitted") != "not_submitted":
        return False
    return not (
        context.run.operations.get("deliveries")
        or context.run.operations.get("dsh_tools")
    )


def agent_runner() -> str:
    """读取所有入口共用的执行器。"""
    runner = Config.get_config(MODULE, "AGENT_RUNNER", "local")
    if runner not in RUNNERS:
        raise LLMException("全局执行器设置无效，请在 WebUI 中重新选择。")
    return runner


def dsh_reusable(
    outcome: str,
    delivery: dict,
    text: str,
    raw: str,
    suppressed: bool,
    *,
    blocked: bool = False,
) -> bool:
    """判断本轮 DSH 会话是否可安全沿用

    参数:
        outcome: 本轮执行结果
        delivery: 投递结果
        text: 过滤后的最终文本
        raw: 执行端返回的原始文本
        suppressed: 答复已由工具发出，收尾文本未转发
        blocked: 安全过滤是否拦截或改写了敏感内容

    返回:
        bool: 是否沿用原会话
    """
    from ._reply import parse_silent

    del text
    status, attachment = delivery.get("status"), delivery.get("attachment")
    if suppressed or (status == "skipped" and not attachment):
        if delivery.get("uncertain") or delivery.get("operation_uncertain"):
            return False
        if suppressed:
            return status == "sent"
        return outcome == "completed" and not blocked and parse_silent(raw) is None
    return (
        status == "sent"
        and outcome == "completed"
        and not blocked
        and not delivery.get("uncertain")
        and (attachment.get("status") == "sent" if attachment else True)
    )


def dsh_settings() -> DshSettings:
    """读取聊天设置中的 DSH

    返回:
        DshSettings: dsh 执行器设置
    """
    return DshSettings(**(Config.get_config(MODULE, "DSH") or {}))


async def _sandbox_hint() -> str:
    """SDK 沙箱不可用时给批准请求附上的原因与安装方法

    返回:
        str: 提示文字，沙箱可用或未使用 SDK 时为空
    """
    from zhenxun.services.ai.run.dsh_sdk import SANDBOX_HINT, SdkClient

    if dsh_settings().transport != "sdk":
        return ""
    state = await SdkClient.sandbox()
    if state["available"]:
        return ""
    return (
        f"本机沙箱不可用（{state['detail']}），命令只能逐条申请越权执行。"
        f"{SANDBOX_HINT}。"
    )


async def recovery_history(backend, session_id, binding, new, current_id):
    """只为新建的托管远端补入最近可见对话，丢弃旧背景和重复用户输入。"""
    if not (new and backend and binding.get("origin") == "managed") or binding.get(
        "inherited"
    ):
        return []
    history = []
    seen = {tuple(current_id)} if current_id else set()
    for msg in reversed(await backend.get_messages(session_id, limit=40)):
        if msg.role not in {"user", "assistant"}:
            continue
        meta = msg.metadata or {}
        key = meta.get("dsh_input_id")
        if (
            msg.role == "user"
            and isinstance(key, list)
            and len(key) in (3, 5)
            and all(isinstance(v, str) or v is None for v in key)
        ):
            if tuple(key) in seen:
                continue
            seen.add(tuple(key))
        clean = (
            history_text
            if msg.role == "user" and meta.get("background_claim")
            else media_summary
        )
        text = "".join(
            clean(p.text) if isinstance(p, TextPart) else "[附件]"
            for p in msg.content
            if isinstance(p, TextPart)
            or getattr(p, "type", "") in {"image", "audio", "video", "file"}
        )
        if text and len(text) <= 8192:
            history.append({"type": "text", "text": f"此前对话：{msg.role}: {text}"})
    return history[::-1]


def fit_input(blocks, optional, definitions, binding):
    """限制本轮新增输入，保留当前问题与附件；不估作远端历史的精确大小。"""
    limits = binding.get("context_limits") or {}
    if limits.get("model") != binding.get("model"):
        limits = {}
    window = limits.get("window") or 131072
    output = limits.get("output") or window // 4
    available = min(131072, window - output)
    available -= min(2048, available // 8)
    size = len(json.dumps(definitions, ensure_ascii=False).encode())

    def cost(block):
        if block.get("type") == "text":
            return len(block["text"].encode())
        return 8192

    size += sum(cost(block) for block in blocks)
    for candidate in optional:
        if size <= available - 256:
            break
        for index, block in enumerate(blocks):
            if block is candidate:
                size -= cost(block)
                blocks.pop(index)
                break
    if size > available:
        raise LLMException("本轮必要输入超过 DSH 输入预算，未提交。")
    return min(8192, available - size)


async def dsh_mode(context: RunContext, persona: AIPersona | None) -> str:
    """从当前来源、超管授权、Agent 开关和人设确定桌面权限上限。"""
    from ._agent import AgentCapability

    if not context.state.get("_personal_scene"):
        return "chat"
    enabled = persona is None or persona.tools is None or "agent" in persona.tools
    if enabled and await AgentCapability().active(context):
        return "agent"
    raise LLMException(
        "本入口仍为共享 Agent；当前身份或人设不允许运行 Agent，"
        "可发送 /agent off 恢复普通聊天。"
    )


async def select_dsh_session(context: RunContext, persona: AIPersona | None) -> dict:
    """在排队前绑定所有者与模式，回复位置仍由本轮上下文持有。"""
    mode = await dsh_mode(context, persona)
    key = f"{persona.id}:{persona.updated_at.isoformat()}" if persona else ""
    settings = dsh_settings()
    if mode == "agent":
        from zhenxun.services.ai.run.dsh_control import DshControl

        from ._sessions import Conversations

        async def authorize():
            caller = context.run.caller
            entry = context.state["_entry_scene"]
            allowed = (
                await Conversations.owner_entry(None, entry)
                if caller.source == "webui"
                else await Conversations.personal(context, entry)
            )
            if (
                not allowed
                or agent_runner() != "dsh"
                or dsh_settings() != settings
                or (await dsh_mode(context, persona) != "agent")
            ):
                raise LLMException("共享入口、执行器或权限已变化，未接管。")

        return await DshControl.route_agent(context, settings, key, authorize)
    return DshSessions.for_settings(settings).route(context, mode, key)


def admission_issue(error: BaseException) -> str:
    """生成仅供管理端查看的会话准入原因，不包含请求正文或协议载荷。"""
    from ._safety import Safety
    from ._sessions import ConversationConflict

    if isinstance(error, LLMException):
        reason = error.message
    elif isinstance(error, RunInterrupted):
        reason = error.stage
    elif isinstance(error, ConversationConflict | ValueError):
        reason = str(error)
    else:
        return "会话或权限已变化，请刷新后重试。"
    return Safety.filter_output(f"会话准入失败：{reason}"[:500])[0]


def scene_binding(context: RunContext, settings: DshSettings) -> dict | None:
    """只读当前入口对应的 DSH 映射，不接管候选或启动宿主。"""
    records = DshSessions.for_settings(settings)
    mode = "agent" if context.state.get("_personal_scene") else "chat"
    return records._read()["owners"].get(records.owner(context, mode))


async def _run_dsh(
    context: RunContext,
    parts: list[Any],
    persona: AIPersona | None,
    *,
    finalize=None,
    before_run=None,
    prepare_run=None,
    allow_fallback: bool = False,
) -> AgentRunResult:
    """在会话执行锁内调用桌面，等待投递和历史结算后释放归属。

    参数:
        context: 运行上下文
        parts: 本轮输入
        persona: 人设

    返回:
        AgentRunResult: 运行结果
    """
    from zhenxun.services.ai.context.memory.engine import chat_backend
    from zhenxun.services.ai.core.messages import LLMMessage
    from zhenxun.services.ai.run.hitl import HITLController

    from ._attachments import collect_export, export_instruction, export_slot
    from ._reply import clean_output, empty_reply_reason
    from ._safety import Safety

    session_id = context.session_id or ""
    timeout = float(context.run.timeout or turn_timeout())
    approval_lock = asyncio.Lock()
    remote = None

    async def approve(tool: str, reason: str) -> bool:
        try:
            PermissionUtils.ensure_current(context)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            return False
        allowed = await PermissionUtils.check_superuser(context)
        how = ""
        if allowed:
            async with approval_lock:
                token.raise_if_cancelled()
                if dsh_settings().permission == "full":
                    how = "（完全权限）"
                elif context.state.get("_dsh_approve_all"):
                    how = "（本轮全部允许）"
                else:
                    question = f"DSH 请求批准：{tool}\n{reason or '未提供说明'}"
                    if hint := await _sandbox_hint():
                        question += f"\n\n{hint}"
                    try:
                        reply = await ask(question, approval=True)
                    except (ToolFatalError, asyncio.TimeoutError):
                        reply = ""
                    reply = reply.strip().lower()
                    if reply in {"停止", "stop"}:
                        token.cancel("cancelled")
                        raise asyncio.CancelledError
                    if reply in APPROVE_ALL:
                        context.state["_dsh_approve_all"] = True
                    allowed = reply in APPROVE_ONCE | APPROVE_ALL
                    if allowed:
                        PermissionUtils.ensure_current(context)
                        allowed = await PermissionUtils.check_superuser(context)
        decision = (f"自动允许{how}" if how else "允许") if allowed else "拒绝"
        logger.info(
            f"dsh 请求使用 {tool}: {decision}",
            MODULE,
            session=context.get_user_id(),
        )
        return allowed

    def resume(paused: float) -> None:
        if remote:
            DshRuntime.extend(remote, paused)

    async def ask(question: str, approval: bool = False) -> str:
        with pause_deadline(context, resume):
            if callback := context.state.get("_dsh_ask"):
                return await callback(question, approval)
            if approval:
                question += f"\n{APPROVE_HINT}"
            return await HITLController(context).ask_text(question, timeout=300)

    token = context.run.cancellation_token or CancellationToken()
    context.run.cancellation_token = token
    revision = session_manager.revision(session_id)
    async with session_manager.run_scope(
        session_id,
        token,
        exclusive=True,
        revision=revision,
        owner_scope=context.state.get("_personal_scene"),
    ):
        await session_manager.phase(context, "running")
        context.run.budget.setdefault("deadline", time.monotonic() + timeout)

        async def turn():
            nonlocal remote
            binding = context.state.get("_dsh_binding")
            if binding is None:
                raise LLMException("DSH 会话没有在准入时绑定。")
            try:
                DshSessions.for_binding(binding).refresh(
                    binding, input_id=context.state.get("_dsh_input_id")
                )
                prepared, selected = parts, persona
                if prepare_run:
                    prepared, selected = await prepare_run()
                if before_run:
                    await before_run()
                settings = dsh_settings()
                if settings.transport != binding.get("transport", "desktop"):
                    raise LLMException("排队期间 DSH 后端已切换，请重新发送。")
                search_allowed = (
                    not selected
                    or selected.tools is None
                    or "web_search" in selected.tools
                )
                from zhenxun.services.ai.tools.providers.builtin.web import (
                    dsh_search_source,
                )

                source = dsh_search_source(search_allowed, binding["mode"])
                context.state["_dsh_search_source"] = source
                persona_key = (
                    f"{selected.id}:{selected.updated_at.isoformat()}"
                    if selected
                    else ""
                )
                if (
                    persona_key != context.state.get("_dsh_persona_at_admission")
                    or await dsh_mode(context, selected) != binding["mode"]
                ):
                    raise LLMException("排队期间人设或 Agent 权限已变化，请重新提问。")

                async def authorization_check():
                    PermissionUtils.ensure_current(context)
                    current = (
                        await AIPersona.get_or_none(id=selected.id)
                        if selected
                        else None
                    )
                    if selected and (
                        current is None
                        or not current.enabled
                        or current.updated_at != selected.updated_at
                    ):
                        return "denied"
                    snapshot = context.state.get("_conversation")
                    if snapshot:
                        from ._sessions import Conversations

                        await Conversations.check(snapshot)
                    return await dsh_mode(context, current)

                context.state["_dsh_authorization_check"] = authorization_check
                from zhenxun.services.ai.run.dsh_tools import ChatToolBridge

                bridge = ChatToolBridge(AIChatManager.get_agent(selected), context)
                context.state["_dsh_chat_tools"] = bridge
                await bridge.prepare()
                if source == "api" and "web_search" not in bridge.identities:
                    source = context.state["_dsh_search_source"] = "off"
                context.run.operations.setdefault("dsh", {})["search_requested"] = (
                    source
                )
                context.run.operations["dsh"]["bridge_offered"] = sorted(
                    bridge.identities
                )
                media_usage = UsageInfo()

                def record_media_usage(usage):
                    nonlocal media_usage
                    media_usage += usage
                    context.run.budget["tokens"] = media_usage.total_tokens

                input_blocks = await content_blocks(
                    prepared,
                    transport=settings.transport,
                    token=token,
                    record_usage=record_media_usage,
                    check_input=Safety.check_input,
                )
                token.raise_if_cancelled()
                if any(not isinstance(p, TextPart) for p in prepared) and (
                    await authorization_check() != binding["mode"]
                    or dsh_settings() != settings
                ):
                    raise LLMException("处理附件期间会话或权限已变化，请重新提问。")
                backend = chat_backend(AIChatManager.get_agent(selected).memory_config)
                remote_id = binding["remote_id"]
                new = not binding["created"]
                remote = await DshRuntime.start(
                    context, binding, settings, approve, ask
                )
                diagnostics = context.run.operations.setdefault("dsh", {})
                diagnostics["session_id"] = binding["remote_id"]
                diagnostics.setdefault("mode", binding["mode"])
                remote.usage += media_usage
                new = new or remote_id != binding["remote_id"]
                blocks = []
                if receipt := binding.get("delivery_note"):
                    blocks.append(
                        {
                            "type": "text",
                            "text": "<投递记录>上一轮最终答复已由工具发送，"
                            "随后生成的收尾文本没有转发给 QQ 用户，"
                            "不要当成已经对用户说过的话。已确认发送内容：\n"
                            + receipt
                            + "\n</投递记录>",
                        }
                    )
                persona_text = AIChatManager.build_instruction(selected)
                stamp = hashlib.sha256(
                    "\0".join((binding["remote_id"], persona_text)).encode()
                ).hexdigest()
                refresh = new or binding.get("applied_persona") != stamp
                if refresh and not (binding.get("native") and binding.get("inherited")):
                    blocks.append(
                        {
                            "type": "text",
                            "text": f"<本轮人设>\n{persona_text}\n</本轮人设>",
                        }
                    )
                history_blocks = await recovery_history(
                    backend,
                    session_id,
                    binding,
                    new,
                    context.state.get("_dsh_input_id"),
                )
                blocks.extend(history_blocks)
                if not binding.get("native"):
                    blocks.append({"type": "text", "text": _time_prompt(context)})
                    if hint := context.run.dynamic_prompts.get("proactive"):
                        blocks.append({"type": "text", "text": hint})
                blocks += input_blocks
                reminders = [
                    {"type": "text", "text": text} for text in bridge.reminders
                ]
                blocks.extend(reminders)
                metadata = context.state.get("_dsh_input_metadata") or {}
                has_background = bool(
                    (
                        snapshot := context.state.get("_background_snapshots", {}).get(
                            metadata.get("background_claim")
                        )
                    )
                    and snapshot.text
                    and prepared
                    and isinstance(prepared[0], TextPart)
                    and prepared[0].text == snapshot.text + "\n\n"
                )
                with export_slot(context, binding) as slot:
                    if slot:
                        blocks.append(
                            {"type": "text", "text": export_instruction(slot[1])}
                        )
                    for block in blocks:
                        if block.get("type") == "text":
                            block["text"] = media_summary(block["text"])
                    optional = [
                        *history_blocks,
                        input_blocks[0] if has_background and input_blocks else None,
                    ]
                    optional.extend(reminders)
                    bridge.hint_budget = fit_input(
                        blocks, optional, bridge.definitions, binding
                    )
                    if has_background and not any(b is input_blocks[0] for b in blocks):
                        metadata = {
                            k: v for k, v in metadata.items() if k != "background_claim"
                        }
                    token.raise_if_cancelled()
                    if (
                        agent_runner() != "dsh"
                        or dsh_settings() != settings
                        or await authorization_check() != binding["mode"]
                    ):
                        raise LLMException(
                            "等待执行器期间路由或授权发生变化，本轮未提交。"
                        )
                    if backend:
                        stored = [
                            TextPart(text=media_summary(p.text))
                            if isinstance(p, TextPart)
                            else p
                            for p in prepared[int(has_background) :]
                        ]
                        user_message = LLMMessage.user(stored)
                        user_message.metadata = {
                            **context.run.history_metadata,
                            **metadata,
                            "dsh_input_id": context.state.get("_dsh_input_id"),
                        }
                        await backend.add_messages(session_id, [user_message])
                    raw, usage, reason = await DshRuntime.prompt(remote, blocks)
                    remote.revoked = True
                    await DshRuntime.save_calls(remote)
                    await session_manager.phase(context, "delivering")
                    diagnostics = context.run.operations.setdefault("dsh", {})
                    diagnostics["bridge_calls"] = len(bridge.receipts)
                    diagnostics["end_reason"] = reason
                    text, blocked = Safety.filter_output(clean_output(raw))
                    diagnostics["raw_chars"] = len(raw)
                    diagnostics["filtered_chars"] = len(text)
                    if slot and not blocked:
                        text = collect_export(context, slot, text)
                if backend:
                    assistant = LLMMessage.assistant_text_response(text)
                    assistant.metadata = {
                        **context.run.history_metadata,
                        "chat_final": True,
                    }
                    await backend.add_messages(session_id, [assistant])
                if blocked:
                    context.state["_chat_reply_issue"] = "output_blocked"
                elif not text and raw:
                    context.state["_chat_reply_issue"] = empty_reply_reason(raw)
                result = AgentRunResult(output=text, usage=usage)
            except BaseException as error:
                from zhenxun.services.ai.run.dsh_desktop import DshUnavailable

                error = as_timeout(context, error)
                if (
                    isinstance(error, DshUnavailable)
                    and (error.details or {}).get("category")
                    == "desktop_reload_required"
                ):
                    from zhenxun.services.ai.run.dsh_connection import DshConnection

                    DshConnection.repair()
                if allow_fallback and should_fallback_to_local(
                    dsh_settings(), binding["mode"], context, error
                ):
                    if remote:
                        try:
                            flight = binding.get("inflight") or {}
                            if flight.get("run_id") == context.run.run_id:
                                DshSessions.for_binding(binding).update(
                                    binding, inflight=None
                                )
                        except Exception:
                            pass
                        await DshRuntime.release(remote)
                    context.run.user_notice = None
                    context.run.outcome = None
                    raise DshFallbackRequired(error) from error
                if isinstance(error, DshUnavailable):
                    context.run.user_notice = str(error)
                    if error.details:
                        context.run.operations.setdefault("dsh", {})["failure"] = {
                            key: error.details[key]
                            for key in ("stage", "method", "category")
                            if key in error.details
                        }
                context.run.outcome = run_outcome(context.run, None, error)
                if remote:
                    cleanup = asyncio.create_task(DshRuntime.interrupt(remote))
                    try:
                        await asyncio.shield(cleanup)
                    except asyncio.CancelledError:
                        await asyncio.shield(cleanup)
                    context.run.operations["external_stop_guarantee"] = (
                        remote.stop_confirmation
                    )
                    await DshRuntime.save_calls(remote)
                if isinstance(error, asyncio.TimeoutError):
                    context.run.user_notice = (
                        f"DSH 本轮执行超过 {int(timeout)} 秒，已结束本地等待。"
                        "等待确认的时间不计入，可在 AI 聊天设置中调整整轮时限。"
                    )
                    if remote and remote.stop_confirmation in {
                        "desktop_continues",
                        "unknown",
                    }:
                        context.run.user_notice += (
                            "DSH 可能仍在后台执行，结束前新消息会被拒绝；"
                            "可稍后再问，或在 WebUI 的 DSH 会话中停止。"
                        )
                await session_manager.phase(context, "settling")
                try:
                    if finalize:
                        await finalize(None, error)
                finally:
                    if remote:
                        await DshRuntime.release(remote)
                raise
            try:
                context.run.outcome = run_outcome(context.run, result, None)
                if finalize:
                    await finalize(result, None)
                delivery = context.state.get("_delivery", {})
                from ._reply import parse_silent

                suppressed = bool(
                    context.run.reply_control
                    and context.run.reply_control.closed
                    and parse_silent(text)
                )
                context.run.operations["dsh"]["final_text_suppressed"] = suppressed
                DshSessions.for_binding(binding).update(
                    binding,
                    inflight=None,
                    quarantined=None
                    if dsh_reusable(
                        result.outcome,
                        delivery,
                        text,
                        raw,
                        suppressed,
                        blocked=blocked,
                    )
                    else "delivery_or_filter_changed",
                    delivery_uncertain=bool(delivery.get("uncertain"))
                    or delivery.get("status") != "sent",
                    delivery_note=(delivery.get("text") or "")[:8000]
                    if suppressed
                    else None,
                    applied_persona=stamp,
                    persona=persona_key,
                )
                return result
            except BaseException:
                DshSessions.for_binding(binding).update(
                    binding, inflight=None, quarantined="settlement_unconfirmed"
                )
                raise
            finally:
                await DshRuntime.release(remote)

        return await run_until_deadline(context, turn())


async def run_dsh(
    context: RunContext,
    parts: list[Any],
    persona: AIPersona | None,
    *,
    finalize=None,
    before_run=None,
    prepare_run=None,
    allow_fallback: bool = False,
) -> AgentRunResult:
    """登记 DSH 本地等待范围；取消不等于已确认远端执行停止。"""
    session_manager.register(context)
    with set_run_context(context):
        try:
            await session_manager.accept(context)
            return await _run_dsh(
                context,
                parts,
                persona,
                finalize=finalize,
                before_run=before_run,
                prepare_run=prepare_run,
                allow_fallback=allow_fallback,
            )
        finally:
            await session_manager.finish(context)


def _dsh_model_label(model: Any) -> str:
    """将 DSH 模型选择格式化为简短易读文本。"""
    if isinstance(model, dict):
        name = model.get("model")
        effort = model.get("reasoningEffort")
        if name:
            return f"{name}（{effort}）" if effort else str(name)
    elif isinstance(model, str) and model:
        return model
    return "默认"


async def dsh_command(context, argument: str, *, current_mode: bool = False) -> str:
    """执行 DSH 原生会话控制命令

    参数:
        context: 运行上下文
        argument: 子命令与参数
        current_mode: 普通会话命令允许管理本群，专属命令只在私聊管理会话

    返回:
        str: 执行结果
    """
    from zhenxun.services.ai.run.dsh_control import DshControl
    from zhenxun.services.ai.run.dsh_desktop import DshUnavailable

    from ._commands import AGENT_PRIVATE, require_admin, select_number

    action, _, value = argument.strip().partition(" ")
    value = value.strip()
    settings = dsh_settings()
    records = DshSessions.for_settings(settings)
    group = context.get_group_id()
    if group and not current_mode and action not in {"", "status"}:
        if action in {"model", "thinking", "mode"} and value:
            raise ValueError(
                "群聊不能修改 DSH 原生参数；不带参数可查询，或使用 /sid 查看当前模型。"
            )
        if action not in {"model", "thinking", "mode"}:
            raise ValueError(AGENT_PRIVATE)
    mode = "agent" if not group and context.state.get("_personal_scene") else "chat"
    if mode == "agent":
        await require_admin(context)
    owner = records.owner(context, mode)
    current = records._read()["owners"].get(owner)
    if action in {"", "status"}:
        state = await DshRuntime.status(settings)
        backend = "DSH 独立 SDK" if state.get("transport") == "sdk" else "DSH 桌面端"
        lines = [
            f"后端：{backend}",
            f"连接：{'已连接' if state.get('connected') else '未连接'}",
            f"版本：{state.get('version') or '未知'}",
            f"原生 Agent：{'已就绪' if state.get('native_ready') else '未就绪'}",
        ]
        if state.get("reason"):
            lines.append(f"说明：{state['reason']}")
        return "\n".join(lines)
    if action in {"new", "reset", "archive"} and value:
        raise ValueError(f"/{action} 在 DSH 模式下不需要额外参数。")
    list_key = (
        "dsh",
        getattr(settings, "transport", ""),
        mode,
        owner,
        context.get_user_id(),
    )

    def _pairs(rows: list[dict]) -> list[tuple[str, str]]:
        return [
            (
                r["remote_id"],
                f"{r.get('title') or r['remote_id']}"
                f" · {_dsh_model_label(r.get('model'))}"
                + (
                    "（当前）"
                    if current and r["remote_id"] == current["remote_id"]
                    else ""
                ),
            )
            for r in rows[:30]
        ]

    if action == "ls":
        page = value or "1"
        if not page.isdigit() or not 1 <= int(page) <= 100:
            raise ValueError("页码须为正整数，用法：/ls [页码]")
        try:
            rows = await DshControl.list(
                settings,
                owner,
                mode=mode,
                prepare=mode == "agent",
            )
        except DshUnavailable:
            return "暂无法读取 DSH 会话列表，请检查宿主连接。"
        if not rows:
            return "暂无可切换的 DSH 会话，可使用 /new 新建。"
        listing = select_number(list_key, _pairs(rows), None).splitlines()
        start = (int(page) - 1) * 10
        page_lines = listing[start : start + 10]
        if not page_lines:
            return "本页没有会话。"
        return "\n".join(page_lines) + "\n用法：/switch <编号或完整ID> 切换会话"
    if action in {"new", "switch"}:
        target_id = None
        if action == "switch":
            if not value:
                raise ValueError("请指定要切换的编号或会话 ID，先发 /ls 查看列表。")
            if value.isdigit():
                try:
                    rows = await DshControl.list(
                        settings,
                        owner,
                        mode=mode,
                        prepare=mode == "agent",
                    )
                except DshUnavailable as exc:
                    raise ValueError(
                        "暂无法读取 DSH 会话列表，请检查宿主连接。"
                    ) from exc
                target_id = select_number(list_key, _pairs(rows), value)
            else:
                target_id = value

        async def authorize_choice():
            from ._sessions import Conversations

            if agent_runner() != "dsh" or dsh_settings() != settings:
                raise ValueError("执行器已变化，未切换会话。")
            if not group and bool(
                await Conversations.personal(context, context.state["_entry_scene"])
            ) != (mode == "agent"):
                raise ValueError("本人入口或超管资格已变化，未切换会话。")

        selected = await DshControl.choose(
            records.mapping_caller(context, mode),
            settings,
            target_id if action == "switch" else None,
            current["revision"] if current else 0,
            mode=mode,
            authorize=authorize_choice,
        )
        if action == "new":
            return f"已新建会话 {selected['remote_id']}（旧对话和长期记忆保留）。"
        return f"已切换到会话 {selected['remote_id']}（原历史与模型设置保留）。"
    if not current:
        raise ValueError("当前没有关联的 DSH 会话，请先新建（/new）或查看列表（/ls）。")
    if action in {"reset", "archive"}:
        await DshControl.release(
            settings,
            current,
            archive=action == "archive",
            clear_history=action == "reset",
            caller=records.mapping_caller(context, mode),
        )
        if action == "archive" and settings.transport == "desktop":
            return "已归档并解除关联（桌面原历史保留）。"
        return "已解除当前 DSH 会话关联（远端历史保留）。"
    if action in {"model", "thinking", "mode"}:
        return await DshControl.parameter(settings, current, action, value)
    raise ValueError("不支持的 DSH 子命令。可用：status / model / thinking / mode")
