import asyncio
from dataclasses import replace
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
    DshSettings,
    content_blocks,
)
from zhenxun.services.ai.run.dsh_session import (
    BindingConflict,
    DshBindings,
    unsent_interjection,
    view,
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
    has_tools: bool = False,
) -> bool:
    """判断本轮 DSH 会话是否可安全沿用

    参数:
        outcome: 本轮执行结果
        delivery: 投递结果
        text: 过滤后的最终文本
        raw: 执行端返回的原始文本
        suppressed: 答复已由工具发出，收尾文本未转发
        blocked: 安全过滤是否拦截或改写了敏感内容
        has_tools: 本轮是否涉及工具操作

    返回:
        bool: 是否沿用原会话
    """
    from ._reply import parse_silent

    status, attachment = delivery.get("status"), delivery.get("attachment")
    if blocked or delivery.get("operation_uncertain") or delivery.get("tool_uncertain"):
        return False
    if delivery.get("uncertain"):
        # 仅普通正文缺少平台回执时可明确告知未知；工具或附件不能据此放行。
        return (
            outcome == "completed"
            and status in {"unknown", "partial"}
            and delivery.get("reply_kind") == "answer"
            and not (attachment or suppressed or delivery.get("tool_delivery_failure"))
        )
    if outcome != "completed":
        if outcome == "failed" and delivery.get("reply_kind") == "failure":
            return not attachment and status == "failed" and parse_silent(raw) is None
        return False
    # 已明确失败的投递不改变远端历史，下一轮按实际收据提示，不重发。
    if attachment and attachment.get("status") not in {
        "sent",
        "failed",
        "invalid",
        "unsupported",
    }:
        return False
    if suppressed:
        return status in {"sent", "partial"}
    if status == "skipped" and not attachment:
        return parse_silent(raw) is None or (
            not has_tools and bool(text) and unsent_interjection(delivery)
        )
    return status in {"sent", "failed", "partial"}


def delivery_receipt(delivery, tools, suppressed=False, *, interrupted=False):
    """仅用平台收据描述上一轮，绝不回注模型未投递的草稿。"""
    if not interrupted and not tools and unsent_interjection(delivery):
        return "上轮主动插话已让位，草稿未发送，不要引用或补发。"
    status = delivery.get("status")
    attachment = (delivery.get("attachment") or {}).get("status")
    if not (
        suppressed
        or interrupted
        or delivery.get("tool_delivery_failure")
        or status in {"failed", "partial", "unknown"}
        or attachment in {"failed", "invalid", "unsupported"}
    ):
        return None
    notes = []
    if interrupted:
        notes.append("上一轮生成中断。")
    if tools:
        completed = sum(row.get("status") == "completed" for row in tools.values())
        notes.append(f"工具共调用 {len(tools)} 次，确认成功 {completed} 次。")
    if delivery.get("text") and delivery.get("effective_reply"):
        text = delivery["text"]
        notes.append(
            "已确认发送：" + text
            if len(text) <= 512
            else "已确认发送正文（节选）：" + text[:512]
        )
    if delivery.get("uncertain"):
        notes.append("最后一次正文送达状态未知。")
    elif not delivery.get("effective_reply"):
        notes.append("未确认有答复送达。" if interrupted else "答复正文未送达。")
    if suppressed:
        notes.append("工具答复后的收尾文本未转发。")
    if attachment:
        notes.append("附件已送达。" if attachment == "sent" else "附件未送达。")
    if not delivery.get("uncertain") and (
        status == "partial" or delivery.get("tool_delivery_failure")
    ):
        notes.append(
            "仅部分内容送达。" if delivery.get("effective_reply") else "发送未完成。"
        )
    return "\n".join([*notes, "不要自动补发或重复执行操作。"])


def previous_delivery(binding):
    """读取一次性收据，兼容尚未消费的旧版记录。"""
    if binding.get("sdk_isolated") and not binding.get("created"):
        return None
    if receipt := binding.get("delivery_receipt"):
        return receipt
    if binding.get("delivery_issue"):
        return "上一轮回复或附件未完整送达，不要自动重做操作。"
    if text := binding.get("delivery_note"):
        return "工具已发送以下答复，收尾文本未转发：\n" + text
    return None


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
    """为新托管远端按轮分组回填，保证裁剪、去重时不会只留下孤立答复。"""
    if (
        not (new and backend and binding.get("origin") == "managed")
        or binding.get("inherited")
        or binding.get("sdk_isolated")
    ):
        return []
    scope = binding.get("sdk_scope")
    history = []
    seen = {tuple(current_id)} if current_id else set()
    answers = {}
    for msg in reversed(await backend.get_messages(session_id, limit=40)):
        if msg.role not in {"user", "assistant"}:
            continue
        meta = msg.metadata or {}
        run = meta.get("chat_run")
        if (
            meta.get("is_summary")
            or meta.get("dsh_recoverable") is False
            or (scope and (not run or meta.get("dsh_scope") != scope))
            or (run and not (meta.get("chat_settled") and meta.get("chat_visible")))
            or (run and msg.role == "assistant" and not meta.get("chat_final"))
        ):
            continue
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
        clean = history_text if msg.role == "user" else media_summary
        parts = msg.content
        if meta.get("tool_delivery_failure") and meta.get("chat_final"):
            # visible_messages 追加的只读状态不是用户收到的正文。
            parts = parts[:-1]
        text = "".join(
            clean(p.text) if isinstance(p, TextPart) else "[附件]"
            for p in parts
            if isinstance(p, TextPart)
            or getattr(p, "type", "") in {"image", "audio", "video", "file"}
        )
        if text and len(text) <= 8192:
            block = {"type": "text", "text": f"此前对话：{msg.role}: {text}"}
            if run and msg.role == "assistant":
                answers[run] = block
                continue
            history.append((block, answers.pop(run)) if run in answers else (block,))
    return history[::-1]


def fit_input(blocks, optional, definitions, binding, *, instruction_bytes=0):
    """限制本轮新增输入，保留当前问题与附件；不估作远端历史的精确大小。"""
    from zhenxun.services.ai.run.dsh_tools import HINT_LIMIT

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

    costs = {}
    for block in blocks:
        costs[id(block)] = costs.get(id(block), 0) + cost(block)
    size += sum(costs.values())
    # 可选历史不应挤掉静态工具说明；必要输入始终优先。
    reserve = min(HINT_LIMIT, max(256, instruction_bytes))
    for group in optional:
        if size <= available - reserve:
            break
        for candidate in group if isinstance(group, tuple) else (group,):
            size -= costs.pop(id(candidate), 0)
    blocks[:] = [block for block in blocks if id(block) in costs]
    if size > available:
        from zhenxun.services.ai.run.dsh_desktop import DshUnavailable

        raise DshUnavailable(
            "本轮必要输入超过 DSH 输入预算，未提交。请缩短输入或换用更大窗口的模型。"
        )
    return min(HINT_LIMIT, available - size)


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


async def dsh_entry_status(context, persona, *, hint: bool) -> str:
    """按实际入口授权说明工具范围，不把宿主就绪等同于授予权限。"""
    try:
        mode = await dsh_mode(context, persona)
    except LLMException as error:
        return f"当前入口：共享 Agent（受限） · {error}"
    if mode == "agent":
        return (
            "当前入口：DSH（agent）共享 Agent · 可请求文件和终端工具，"
            "实际执行受权限和环境限制。"
        )
    text = "当前入口：DSH（chat）普通聊天 · 不提供原生文件和终端工具。"
    if hint:
        text += "发送 /ai agent on 可接入实例共享对话。"
    return text


async def select_dsh_session(context: RunContext, persona: AIPersona | None) -> dict:
    """在排队前取得当前对话的 DSH 绑定，没有时预留新的远端会话

    参数:
        context: 运行上下文
        persona: 人设

    返回:
        dict: 绑定视图
    """
    mode = await dsh_mode(context, persona)
    key = f"{persona.id}:{persona.updated_at.isoformat()}" if persona else ""
    if not context.session_id:
        raise LLMException("没有当前对话，请先选择已有对话或新建。")
    caller = context.run.caller
    identity = {
        "source": caller.source,
        "platform": caller.platform,
        "bot_id": caller.bot_id,
        "user_id": caller.user_id if mode == "agent" or not caller.group_id else None,
        "group_id": caller.group_id if mode == "chat" else None,
    }
    try:
        item = await DshBindings.admit(
            context.session_id,
            dsh_settings().transport,
            mode,
            input_id=context.state.get("_dsh_input_id"),
            extra={"identity": identity, "persona": key},
        )
    except BindingConflict as exc:
        raise LLMException(str(exc)) from exc
    context.state["_dsh_binding"] = item
    context.state["_dsh_persona_at_admission"] = key
    return item


async def adopt_dsh_session(
    settings: DshSettings,
    remote_id: str,
    *,
    expected_revision: int | None = None,
    expected_remote_revision: str | None = None,
    authorize=None,
) -> dict:
    """把已有原生 Agent 会话接入共享 Agent：新建本地对话并在同一事务内绑定该会话，
    绑定失败时不新建对话、不切换当前对话

    参数:
        settings: DSH 设置
        remote_id: 远端会话id
        expected_remote_revision: 预览时的远端修订
        authorize: 切换前的授权复核

    返回:
        dict: 绑定视图
    """
    from zhenxun.services.ai.run import shared_agent
    from zhenxun.services.ai.run.dsh_control import DshControl
    from zhenxun.services.ai.run.dsh_desktop import DshUnavailable
    from zhenxun.services.ai.run.dsh_session import workspace_key

    from ._sessions import Conversations

    async with shared_agent.mapping_lock(settings.transport):
        selected = await DshControl.target(
            settings, remote_id, expected_remote_revision=expected_remote_revision
        )
        title = "".join(c for c in str(selected.get("title") or "") if ord(c) >= 32)
        adopted: dict = {}

        async def bind(session_id: str, db) -> None:
            permissions = selected.get("permissions")
            remote_permission = selected.get("permission") or (
                permissions.get("currentValue")
                if isinstance(permissions, dict)
                else None
            )
            adopted.update(
                await DshBindings.adopt(
                    session_id,
                    settings.transport,
                    remote_id,
                    {
                        "workspace": workspace_key(session_id),
                        "home": selected["home"],
                        "home_identity": selected["home_identity"],
                        "sdk_route": selected.get("sdk_route"),
                        "cwd": selected.get("cwd"),
                        "title": selected.get("title"),
                        "model": selected.get("model"),
                        "plan": selected.get("plan"),
                        "preset": selected.get("preset"),
                        "remote_permission": remote_permission,
                    },
                    using_db=db,
                )
            )

        try:
            await Conversations.change(
                shared_agent.SCENE,
                "new",
                name=title.strip()[:80] or "DSH 会话",
                expected_revision=expected_revision,
                authorize=authorize,
                created=bind,
            )
        except BindingConflict as exc:
            raise DshUnavailable(str(exc)) from exc
        return adopted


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
    return Safety.filter_output(f"无法开始对话：{reason}"[:500])[0]


async def scene_binding(context: RunContext, settings: DshSettings) -> dict | None:
    """只读当前对话的 DSH 绑定，不新建绑定或启动宿主。"""
    if not context.session_id:
        return None
    binding = await DshBindings.current(context.session_id, settings.transport)
    return view(binding) if binding else None


async def _run_dsh(
    context: RunContext,
    parts: list[Any],
    persona: AIPersona | None,
    *,
    finalize=None,
    before_run=None,
    prepare_run=None,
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
    from ._reply import filter_model_reply, is_silent_marker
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
        if remote and remote.text_only:
            raise LLMException("纯文字续答不接受额外交互。")
        context.run.operations.setdefault("dsh", {})["asked"] = True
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
                raise LLMException("当前对话尚未完成 DSH 绑定，请重新发送。")
            try:
                try:
                    try:
                        await DshBindings.refresh(binding)
                    except BindingConflict:
                        from zhenxun.models.ai_dsh_binding import AIDshBinding
                        from zhenxun.services.ai.run.dsh_session import view

                        closed = await AIDshBinding.get_or_none(id=binding["id"])
                        current = await DshBindings.current(
                            binding["local_id"], binding["transport"]
                        )
                        if (
                            closed is not None
                            and closed.closed_reason not in {"reset", "delete"}
                            and current is not None
                            and current.mode == binding["mode"]
                        ):
                            binding.clear()
                            binding.update(view(current))
                        else:
                            raise
                    if await DshBindings.seen(
                        binding["local_id"], context.state.get("_dsh_input_id")
                    ):
                        raise BindingConflict(
                            "这条消息已处理或正在处理中，未重复提交。"
                        )
                except BindingConflict as exc:
                    raise LLMException(str(exc)) from exc
                prepared, selected = parts, persona
                if prepare_run:
                    prepared, selected = await prepare_run()
                if before_run:
                    await before_run()
                settings = dsh_settings()
                diagnostics = context.run.operations.setdefault("dsh", {})
                diagnostics["transport"] = settings.transport
                if settings.transport == "sdk":
                    diagnostics["configured_provider"] = settings.sdk_provider
                    diagnostics["configured_model"] = settings.sdk_model
                if settings.transport != binding.get("transport", "desktop"):
                    raise LLMException("排队期间 DSH 连接方式已切换，请重新发送。")
                search_allowed = not context.state.get("_sticker_only") and (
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
                    mode = await dsh_mode(context, current)
                    if agent_runner() != "dsh" or dsh_settings() != settings:
                        return "denied"
                    if remote and settings.transport == "sdk":
                        remote.client.check_target(settings, binding)
                    return mode

                context.state["_dsh_authorization_check"] = authorization_check
                from zhenxun.services.ai.run.dsh_tools import ChatToolBridge

                bridge = ChatToolBridge(AIChatManager.get_agent(selected), context)
                context.state["_dsh_chat_tools"] = bridge
                await bridge.prepare()
                if source == "api" and not bridge.identities.keys() & {
                    "web_search",
                    "web_fetch",
                }:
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
                ):
                    raise LLMException("处理附件期间会话或权限已变化，请重新提问。")
                backend = chat_backend(AIChatManager.get_agent(selected).memory_config)
                remote_id = binding["remote_id"]
                new = not binding["created"]
                remote = await DshRuntime.start(
                    context, binding, settings, approve, ask
                )
                new = new or remote_id != binding["remote_id"]
                diagnostics["session_action"] = "new" if new else "resume"
                diagnostics["session_id"] = binding["remote_id"]
                diagnostics.setdefault("mode", binding["mode"])
                if recovery := binding.get("pending_recovery"):
                    diagnostics.update(
                        recovered=recovery, recovery_submission="not_submitted"
                    )
                remote.usage += media_usage
                new = new or bool(recovery)
                blocks = []
                if receipt := previous_delivery(binding):
                    blocks.append(
                        {
                            "type": "text",
                            "text": f"<投递记录>{receipt}</投递记录>",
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
                history_turns = await recovery_history(
                    backend,
                    session_id,
                    binding,
                    new,
                    context.state.get("_dsh_input_id"),
                )
                if new and binding.get("sdk_isolated") and not recovery and backend:
                    if await backend.get_messages(session_id, limit=1):
                        diagnostics["route_change"] = "source_unknown"
                if recovery:
                    recovery_note = {
                        "type": "text",
                        "text": "本轮已恢复 DSH 会话，仅补入下方可见对话。"
                        "原生待办和工具状态未迁移，不能据此判断待办为空。",
                    }
                    blocks.append(recovery_note)
                history_blocks = [block for pair in history_turns for block in pair]
                blocks.extend(history_blocks)
                if not binding.get("native"):
                    blocks.append({"type": "text", "text": _time_prompt(context)})
                    if hint := context.run.dynamic_prompts.get("chat_mode"):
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
                        *history_turns,
                        input_blocks[0] if has_background and input_blocks else None,
                    ]
                    optional.extend(reminders)
                    bridge.hint_budget = fit_input(
                        blocks,
                        optional,
                        bridge.definitions,
                        binding,
                        instruction_bytes=bridge.instruction_bytes,
                    )
                    if recovery:
                        kept = {id(block) for block in blocks}
                        diagnostics["recovery_messages"] = sum(
                            id(block) in kept for block in history_blocks
                        )
                        if not diagnostics["recovery_messages"]:
                            recovery_note["text"] = (
                                "本轮已更换 DSH 会话，未补入旧对话。"
                                "原生待办和工具状态不可用，不代表待办为空。"
                            )
                    bridge.reminders = [
                        b["text"]
                        for b in reminders
                        if any(b is item for item in blocks)
                    ]
                    if has_background and not any(b is input_blocks[0] for b in blocks):
                        metadata = {
                            k: v for k, v in metadata.items() if k != "background_claim"
                        }
                        if claim := context.state.get("_interjection"):
                            claim.watch()
                            context.state["_background_snapshots"][snapshot.claim] = (
                                replace(
                                    snapshot, sequences=(), text=None, truncated=True
                                )
                            )
                    token.raise_if_cancelled()
                    if await authorization_check() != binding["mode"]:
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
                    text, blocked = filter_model_reply(context, raw)
                    control = context.run.reply_control
                    if (
                        control
                        and not context.state.get("_output_filtered")
                        and reason == "completed"
                        and is_silent_marker(raw)
                        and remote.can_continue()
                        and (hint := await control.correction_prompt(context, text))
                    ):
                        if await authorization_check() != binding["mode"]:
                            raise LLMException("执行器配置已变化，未提交续答。")
                        correction = [{"type": "text", "text": hint}]
                        fit_input(correction, [], [], binding)
                        remote = await DshRuntime.text_follow_up(remote)
                        PermissionUtils.ensure_current(context)
                        raw, usage, reason = await DshRuntime.prompt(remote, correction)
                        remote.revoked = True
                        text, blocked = filter_model_reply(context, raw)
                    await DshRuntime.save_calls(remote)
                    await session_manager.phase(context, "delivering")
                    diagnostics = context.run.operations.setdefault("dsh", {})
                    diagnostics["bridge_calls"] = len(bridge.receipts)
                    diagnostics["end_reason"] = reason
                    diagnostics["raw_chars"] = len(raw)
                    diagnostics["filtered_chars"] = len(text)
                    if slot and not blocked:
                        text = collect_export(context, slot, text)
                context.state["_dsh_history_scope"] = binding.get("sdk_scope")
                if backend:
                    assistant = LLMMessage.assistant_text_response(text)
                    assistant.metadata = {
                        **context.run.history_metadata,
                        "chat_final": True,
                    }
                    await backend.add_messages(session_id, [assistant])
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
                if isinstance(error, DshUnavailable):
                    context.run.user_notice = str(error)
                    if remote is None:
                        context.run.operations.setdefault("dsh", {})[
                            "session_action"
                        ] = "paused"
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
                            "可稍后再问，或在 WebUI 的「DSH 设置 → 会话绑定」中停止。"
                        )
                await session_manager.phase(context, "settling")
                try:
                    if finalize:
                        await finalize(None, error)
                    if (
                        remote
                        and context.run.operations.get("dsh_tools")
                        and not binding.get("inflight")
                        and binding.get("quarantined")
                        in {"interrupted", "context_overflow"}
                    ):
                        await remote.update_binding(
                            delivery_receipt=delivery_receipt(
                                context.state.get("_delivery", {}),
                                context.run.operations["dsh_tools"],
                                interrupted=True,
                            )
                        )
                finally:
                    if remote:
                        await DshRuntime.release(remote)
                raise
            delivery_error = None
            try:
                context.run.outcome = run_outcome(context.run, result, None)
                if finalize:
                    try:
                        await finalize(result, None)
                    except RunInterrupted as exc:
                        # QQ 发送未确认会中断本轮，但已结算的投递收据仍可安全保存。
                        if exc.stage not in {"delivery", "delivery_unknown"} or not (
                            context.state.get("_delivery") or {}
                        ).get("uncertain"):
                            raise
                        delivery_error = exc
                delivery = context.state.get("_delivery", {})
                from ._reply import parse_silent

                suppressed = bool(
                    context.run.reply_control
                    and context.run.reply_control.closed
                    and parse_silent(text)
                )
                context.run.operations["dsh"]["final_text_suppressed"] = suppressed
                tools = context.run.operations.get("dsh_tools")
                reusable = dsh_reusable(
                    result.outcome,
                    delivery,
                    text,
                    raw,
                    suppressed,
                    blocked=blocked or bool(context.state.get("_output_filtered")),
                    has_tools=bool(tools),
                )
                # 原生历史未经本体打码；只允许显式从可见历史恢复，不能直接续接。
                quarantine = None if reusable else "delivery_or_filter_changed"
                if context.state.get("_output_filtered") and not (
                    delivery.get("operation_uncertain")
                    or delivery.get("tool_uncertain")
                    or delivery.get("uncertain")
                    or context.run.operations.get("uncertain_tools")
                ):
                    quarantine = "output_filtered"
                await remote.update_binding(
                    inflight=None,
                    quarantined=quarantine,
                    delivery_uncertain=bool(delivery.get("uncertain"))
                    or (
                        delivery.get("status") != "sent"
                        and not unsent_interjection(delivery)
                    ),
                    delivery_receipt=delivery_receipt(delivery, tools, suppressed)
                    if reusable
                    else None,
                    applied_persona=stamp,
                    persona=persona_key,
                )
            except BaseException:
                try:
                    await remote.update_binding(
                        inflight=None, quarantined="settlement_unconfirmed"
                    )
                except BindingConflict:
                    logger.warning("DSH 会话已变化，本轮结算状态未保存。", MODULE)
                raise
            finally:
                await DshRuntime.release(remote)
            if delivery_error:
                raise delivery_error
            return result

        return await run_until_deadline(context, turn())


async def run_dsh(
    context: RunContext,
    parts: list[Any],
    persona: AIPersona | None,
    *,
    finalize=None,
    before_run=None,
    prepare_run=None,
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
    return "模型未读取"


async def dsh_command(context, argument: str) -> str:
    """执行 DSH 原生会话控制命令，对话的新建、切换与重置走普通会话命令

    参数:
        context: 运行上下文
        argument: 子命令与参数

    返回:
        str: 执行结果
    """
    from zhenxun.services.ai.run.dsh_control import DshControl
    from zhenxun.services.ai.run.dsh_desktop import DshUnavailable

    from ._commands import require_admin, select_number

    action, _, value = argument.strip().partition(" ")
    value = value.strip()
    settings = dsh_settings()
    mode = "agent" if context.state.get("_personal_scene") else "chat"
    if mode == "chat" and action in {"ls", "switch"}:
        raise ValueError("普通聊天的 DSH 会话随本地对话，请使用 /ls 与 /switch。")
    if context.get_group_id() and mode == "chat" and value:
        raise ValueError(
            "群聊不能修改 DSH 原生参数；不带参数可查询，或使用 /sid 查看当前模型。"
        )
    if mode == "agent":
        await require_admin(context)
    if action in {"", "status"}:
        from zhenxun.services.ai.run.reply_status import inspect_reply

        persona = None
        if mode == "agent":
            from ._sessions import Conversations

            persona = await Conversations.persona(
                context.state["_conversation"],
                context.get_group_id(),
                context.get_user_id(),
            )
        state = await DshRuntime.status(settings)
        reply = inspect_reply(settings, state)
        backend = "DSH 独立 SDK" if reply.transport == "sdk" else "DSH 桌面端"
        labels = {
            "ready": "已就绪",
            "pending": "待生效",
            "on_demand": "按需启动",
            "blocked": "未就绪",
            "configured": "已配置",
            "unknown": "待确认",
        }
        connection = {True: "已连接", False: "未连接", None: "待确认"}
        lines = [
            f"后端：{backend}",
            await dsh_entry_status(context, persona, hint=not context.get_group_id()),
            f"连接：{connection[reply.connected]}",
            f"版本：{state.get('version') or '未知'}",
            f"普通聊天：{labels[reply.chat]} · 共享 Agent 宿主：{labels[reply.agent]}",
        ]
        reason = reply.reason
        if reply.reason_code in {"handoff", "restart"}:
            if state.get("handoff_phase") != "waiting":
                reason = state.get("restart_reason") or reason
        elif reply.reason_code == "disconnected" or not reason:
            reason = state.get("reason") or reason
        if reason:
            lines.append(f"说明：{reason}")
        return "\n".join(lines)
    current = await scene_binding(context, settings)
    if action in {"ls", "switch"}:
        list_key = ("dsh", settings.transport, context.get_user_id())

        async def pairs() -> list[tuple[str, str]]:
            try:
                rows = await DshControl.list(
                    settings, session_id=context.session_id, prepare=True
                )
            except DshUnavailable as exc:
                raise ValueError("暂无法读取 DSH 会话列表，请检查宿主连接。") from exc
            return [
                (
                    r["remote_id"],
                    f"{r.get('title') or r['remote_id']}"
                    f" · {_dsh_model_label(r.get('model'))}"
                    + ("（当前）" if r["current"] else ""),
                )
                for r in rows[:30]
            ]

        if action == "ls":
            page = value or "1"
            if not page.isdigit() or not 1 <= int(page) <= 100:
                raise ValueError("页码须为正整数，用法：/ai dsh ls [页码]")
            rows = await pairs()
            if not rows:
                return "暂无可接入的远端 Agent 会话。"
            listing = select_number(list_key, rows, None).splitlines()
            start = (int(page) - 1) * 10
            page_lines = listing[start : start + 10]
            if not page_lines:
                return "本页没有会话。"
            return (
                "\n".join(page_lines)
                + "\n用法：/ai dsh switch <编号或完整ID> 接入为新的共享 Agent 对话"
            )
        if not value:
            raise ValueError(
                "请指定要接入的编号或会话 ID，请先发送 /ai dsh ls 查看列表。"
            )
        target_id = (
            select_number(list_key, await pairs(), value) if value.isdigit() else value
        )
        if current and target_id == current["remote_id"]:
            return "这已是当前对话的远端会话，无需接入。"

        async def authorize():
            from ._sessions import Conversations

            if agent_runner() != "dsh" or dsh_settings() != settings:
                raise ValueError("执行器已变化，未接入会话。")
            if not await Conversations.personal(context, context.state["_entry_scene"]):
                raise ValueError("本人入口或超管资格已变化，未接入会话。")

        try:
            selected = await adopt_dsh_session(settings, target_id, authorize=authorize)
        except DshUnavailable as exc:
            raise ValueError(str(exc)) from exc
        return (
            f"已接入远端会话 {selected['remote_id']}，并新建为当前共享 Agent 对话"
            "（保留原历史、模型、思考等级、工作目录与权限）。"
        )
    if not current:
        raise ValueError("当前对话还没有 DSH 远端会话，发送消息后会自动建立。")
    if action in {"model", "thinking", "mode"}:
        try:
            return await DshControl.parameter(settings, current, action, value)
        except DshUnavailable as exc:
            raise ValueError(str(exc)) from exc
    available = (
        "status / ls / switch / model / thinking / mode"
        if mode == "agent"
        else "status / model / thinking / mode"
    )
    raise ValueError(f"不支持的 DSH 子命令。可用：{available}")
