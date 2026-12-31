"""AI 控制台：超级用户在 WebUI 与 AI 聊天或 Agent 对话，流式输出、停止与内联审批"""

import asyncio
from collections.abc import AsyncIterator
import hashlib
import json
import time
from typing import Any, Literal
import uuid

import anyio
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from zhenxun.services.ai.core.exceptions import error_summary
from zhenxun.services.log import logger

from ....base_model import Result
from ....utils import authentication

router = APIRouter()

CONSOLE_PREFIX = "webui_console:"
"""控制台会话id前缀，后接人设id（默认人设为 default）"""
_tasks: dict[str, asyncio.Task] = {}


class ConsoleEntry(BaseModel):
    model_config = ConfigDict(extra="forbid")
    agent: bool = False


class ConsoleRequest(ConsoleEntry):
    message: str = Field(min_length=1, max_length=8000)
    persona_id: int | None = None
    session_id: str | None = Field(default=None, max_length=255)
    executor: str | None = Field(default=None, max_length=16)
    transport: Literal["desktop", "sdk"] | None = None
    revision: int | None = Field(default=None, ge=0)


class ConsoleStopRequest(BaseModel):
    persona_id: int | None = None
    run_id: str | None = Field(default=None, max_length=32)


class ConsoleAnswerRequest(BaseModel):
    run_id: str = Field(min_length=32, max_length=32)
    question_id: str = Field(min_length=32, max_length=32)
    answer: str = Field(min_length=1, max_length=4000)


@router.post("/console/answer", dependencies=[authentication()], response_model=Result)
async def console_answer(payload: ConsoleAnswerRequest, request: Request) -> Result:
    from zhenxun.services.ai.run.session import session_manager
    from zhenxun.services.ai.utils.runtime import PermissionUtils

    subject = management_subject(request)
    entry = session_manager.runs.get(payload.run_id)
    context = entry[0] if entry else None
    if (
        not context
        or not context.run.caller
        or context.run.caller.source != "webui"
        or context.run.caller.user_id != f"webui:{subject}"
    ):
        raise HTTPException(
            409,
            detail={
                "code": "question_not_current",
                "message": "该确认请求已失效或本轮已结束。",
            },
        )
    try:
        PermissionUtils.ensure_current(context)
    except (asyncio.CancelledError, asyncio.TimeoutError) as exc:
        raise HTTPException(
            409,
            detail={
                "code": "question_not_current",
                "message": "该确认请求已失效或本轮已结束。",
            },
        ) from exc
    pending = context.state.get("_dsh_question")
    if not pending or pending[0] != payload.question_id or pending[1].done():
        raise HTTPException(
            409,
            detail={
                "code": "question_not_current",
                "message": "该确认请求已失效或本轮已结束。",
            },
        )
    pending[1].set_result(payload.answer)
    return Result.ok(info="已提交本轮回答。")


def management_subject(request: Request) -> str:
    """读取已经验证的管理账号主体，不转换为 QQ 身份。"""
    from ....security import decode_access_token_status

    principal, status = decode_access_token_status(
        request.headers.get("Authorization", "")
    )
    if status != "valid" or not principal:
        raise HTTPException(401, detail={"code": "invalid_auth"})
    return str(principal["sub"])


def console_entry(subject):
    return "webui_entry:" + hashlib.sha256(subject.encode()).hexdigest()


@router.put("/console/entry", dependencies=[authentication()], response_model=Result)
async def set_console_entry(payload: ConsoleEntry, request: Request) -> Result:
    from zhenxun.builtin_plugins.ai_chat._sessions import Conversations

    await Conversations.owner_entry(
        None, console_entry(management_subject(request)), payload.agent
    )
    return Result.ok(info="已保存本人控制台入口。")


@router.get("/console/session", dependencies=[authentication()], response_model=Result)
async def resolve_console_session(
    request: Request, persona_id: int | None = None, owner: str | None = None
) -> Result:
    """只读当前控制台对话；共享 Agent 没有当前对话时为空，首次发送时新建。"""
    from zhenxun.builtin_plugins.ai_chat._runner import agent_runner, dsh_settings
    from zhenxun.builtin_plugins.ai_chat._sessions import Conversations

    subject = management_subject(request)
    if owner is not None:
        raise HTTPException(422, detail={"message": "控制台不能指定其他使用者。"})
    personal = await Conversations.owner_entry(None, console_entry(subject))
    snapshot = await Conversations.inspect(personal) if personal else None
    executor = agent_runner()
    return Result.ok(
        {
            "agent": bool(personal),
            "executor": executor,
            "transport": dsh_settings().transport if executor == "dsh" else None,
            "mode": "agent" if personal else "chat",
            "session_id": snapshot["session_id"]
            if snapshot
            else console_session(persona_id),
            "revision": snapshot["revision"] if snapshot else None,
            "scene_id": snapshot["scene_id"] if snapshot else None,
        }
    )


def console_session(persona_id: int | None) -> str:
    """控制台会话id

    参数:
        persona_id: 人设id，为空时为默认人设

    返回:
        str: 会话id
    """
    return f"{CONSOLE_PREFIX}{persona_id if persona_id is not None else 'default'}"


def _event_item(event: Any) -> dict[str, Any] | None:
    """把 Agent 工具事件转为推送给前端的数据，回复正文只随结束事件推送

    参数:
        event: Agent 流事件

    返回:
        dict[str, Any] | None: 推送数据，不需要推送的事件为空
    """
    from zhenxun.builtin_plugins.ai_chat._agent import _shorten
    from zhenxun.services.ai.core.stream_events import (
        ToolCallEndEvent,
        ToolCallStartEvent,
    )

    if isinstance(event, ToolCallStartEvent):
        return {
            "type": "tool_start",
            "name": event.tool_name,
            "run_id": event.run_id,
            "parent_run_id": event.parent_run_id,
            "tool_call_id": event.tool_call_id,
            "attempt_id": event.attempt_id,
            "arguments": _shorten(event.arguments),
        }
    if isinstance(event, ToolCallEndEvent):
        result = getattr(event.result, "output", event.result)
        return {
            "type": "tool_end",
            "name": event.tool_name,
            "run_id": event.run_id,
            "parent_run_id": event.parent_run_id,
            "tool_call_id": event.tool_call_id,
            "attempt_id": event.attempt_id,
            "result": _shorten(result),
            "is_error": event.is_error,
            "status": getattr(event.result, "status", None)
            or ("failed" if event.is_error else "completed"),
            "uncertain": bool(getattr(event.result, "uncertain", False)),
            "reused": bool(getattr(event.result, "reused", False)),
        }
    return None


async def _run(
    payload: ConsoleRequest,
    persona: Any,
    queue: asyncio.Queue[dict | None],
    receipt: dict | None = None,
    management_check=None,
    subject: str = "",
) -> None:
    """确保控制台生产者在初始化失败或退出时结束事件流。"""
    if receipt is None:
        receipt = {"event": asyncio.Event()}
    try:
        await _run_console(payload, persona, queue, receipt, management_check, subject)
    except Exception as error:
        logger.warning(error_summary(error, "控制台运行"), "WebUi")
        if not receipt.get("done_emitted"):
            queue.put_nowait(
                {
                    "type": "done",
                    "outcome": "failed",
                    "error": "控制台未能完成本轮，请检查执行器配置和运行记录。",
                }
            )
    finally:
        queue.put_nowait(None)


async def _run_console(payload, persona, queue, receipt, management_check, subject):
    """在会话锁内运行一次控制台对话：工具事件实时推送，回复正文随结束事件推送，
    等待前端收到结束事件后按实际送达的内容结算历史与运行记录

    参数:
        payload: 请求
        persona: 人设
        queue: 推送队列
        receipt: 推送确认，accepted 为前端已收到结束事件
    """
    from zhenxun.builtin_plugins.ai_chat._agent import (
        AGENT_ACTIVE_KEY,
        USER_KEY,
        bind_source,
    )
    from zhenxun.builtin_plugins.ai_chat._data_source import AIChatManager
    from zhenxun.builtin_plugins.ai_chat._runner import (
        admission_issue,
        agent_runner,
        dsh_settings,
        run_dsh,
        select_dsh_session,
    )
    from zhenxun.builtin_plugins.ai_chat._safety import Safety, SessionLimit
    from zhenxun.builtin_plugins.ai_chat._turn import FAILED_NOTICE, ChatTurn
    from zhenxun.services.ai.core.exceptions import ControlFlowExit, RunInterrupted
    from zhenxun.services.ai.run.context import RunContext, ScheduledDeps
    from zhenxun.services.ai.run.session import session_manager

    context = RunContext(
        session_id=console_session(payload.persona_id),
        deps=ScheduledDeps(user_id=f"webui:{subject}", platform="webui"),
    )
    if receipt and receipt.get("run_id"):
        context.run.run_id = receipt["run_id"]
    bind_source(context, "webui", management_check=management_check)
    context.state[AGENT_ACTIVE_KEY] = payload.agent
    from zhenxun.builtin_plugins.ai_chat._sessions import Conversations

    async def verify_entry():
        personal = await Conversations.owner_entry(None, console_entry(subject))
        if (
            not management_check
            or not management_check()
            or bool(personal) != payload.agent
        ):
            raise ValueError("管理登录或控制台入口已变化，请刷新后重新发送。")
        return personal

    context.state[USER_KEY] = f"webui:{subject}"
    context.state["_dsh_event"] = queue.put_nowait

    async def ask_dsh(question, approval=False):
        question_id = uuid.uuid4().hex
        future = asyncio.get_running_loop().create_future()
        context.state["_dsh_question"] = (question_id, future)
        try:
            await queue.put(
                {
                    "type": "question",
                    "run_id": context.run.run_id,
                    "question_id": question_id,
                    "question": question,
                    "kind": "approval" if approval else "text",
                }
            )
            return await asyncio.wait_for(future, 300)
        finally:
            if context.state.get("_dsh_question", (None,))[0] == question_id:
                context.state.pop("_dsh_question", None)
            if not future.done():
                future.cancel()

    context.state["_dsh_ask"] = ask_dsh
    runner = agent_runner()
    snapshot = None
    try:
        if (payload.executor and payload.executor != runner) or (
            payload.transport
            and (runner != "dsh" or payload.transport != dsh_settings().transport)
        ):
            raise ValueError("执行器已变化")
        personal = await verify_entry()
        context.state["_personal_scene"] = personal
        if personal:
            context.run.follow_up = False
            seen = await Conversations.inspect(personal)
            if payload.revision not in (None, seen["revision"]):
                raise ValueError("共享对话已变化")
            snapshot = await Conversations.snapshot(personal)
            context.state["_conversation"] = snapshot
            context.state["_entry_scene"] = console_entry(subject)
            context.state["_scene_configuration"] = await Conversations.resolve(
                personal, snapshot
            )
            if context.state["_scene_configuration"]["effective"]["disabled"]:
                raise ValueError("共享会话已停用")
            persona = await Conversations.persona(snapshot, None, None)
            context.session_id = context.session.session_id = snapshot["session_id"]
        if runner == "dsh":
            binding = await select_dsh_session(context, persona)
            if payload.transport and binding["transport"] != payload.transport:
                raise ValueError("执行器已变化")
        if payload.session_id and payload.session_id != context.session_id:
            raise ValueError("会话已变化")
    except (Exception, RunInterrupted) as exc:
        stale = isinstance(exc, ValueError) and str(exc) in {
            "执行器已变化",
            "共享对话已变化",
            "会话已变化",
            "管理登录或控制台入口已变化，请刷新后重新发送。",
        }
        await queue.put(
            {
                "type": "done",
                "error": admission_issue(exc),
                "stale_session": stale,
                "outcome": "interrupted"
                if isinstance(exc, RunInterrupted)
                else "failed",
            }
        )
        return
    AIChatManager.prepare_input(context, payload.message)
    agent = AIChatManager.get_agent(persona)
    if SessionLimit.personal_full(personal):
        queue.put_nowait(
            {
                "type": "done",
                "outcome": "skipped",
                "error": "共享 Agent 队列已满，请稍后再试。",
            }
        )
        return
    turn = ChatTurn(
        context,
        agent,
        "webui",
        persona,
        payload.message,
        "WebUI",
        usage_id=f"webui:{subject}" if runner == "dsh" else None,
    )
    AIChatManager.configuration(context, None, persona, runner)

    def current_revision() -> int | None:
        return snapshot.get("revision") if snapshot else None

    await queue.put(
        {
            "type": "accepted",
            "run_id": turn.run_id,
            "session_id": context.session_id,
            "revision": current_revision(),
            "executor": runner,
            "transport": context.state.get("_dsh_binding", {}).get("transport"),
            "phase": "queued",
        }
    )
    finalized = False

    async def prepare_run():
        nonlocal persona, agent
        from zhenxun.models.ai_persona import AIPersona
        from zhenxun.services.ai.core.exceptions import LLMException

        await verify_entry()
        if snapshot is not None:
            await Conversations.check(snapshot)
        if agent_runner() != runner:
            raise LLMException("排队期间执行器已切换，请重新发送。")

        if snapshot is not None:
            persona = await Conversations.persona(snapshot, None, None)
        elif payload.persona_id is not None:
            persona = await AIPersona.get_or_none(id=payload.persona_id)
            if persona is None or not persona.enabled:
                context.run.user_notice = "所选人设已删除或停用，请重新选择。"
                raise LLMException(context.run.user_notice)
        agent = AIChatManager.get_agent(persona)
        turn.select_agent(agent, persona)
        AIChatManager.configuration(context, None, persona, runner)
        context.run.current_model = context.state["_configuration"]["model"]
        return agent, payload.message

    async def before_run():
        if not await AIChatManager.is_globally_enabled():
            raise ValueError("内置 AI 已全局关闭，请先开启全局开关后再试聊。")
        if Safety.check_input(payload.message):
            raise ValueError("输入未通过安全检查")

    async def finalize(result, error=None):
        nonlocal finalized
        if finalized:
            return
        finalized = True
        output = turn.resolve_reply(result, error)
        if output:
            from zhenxun.builtin_plugins.ai_chat._stickers import split_sticker

            output, marker = split_sticker(output)
            if marker is not None and not output:
                output = "当前控制台不发送 QQ 表情。"
        report = turn.report(error)
        if (
            turn.reply_kind == "failure"
            and not turn.tool_texts
            and not report["uncertain"]
        ):
            output = (
                context.run.user_notice
                or (persona and persona.error_message)
                or FAILED_NOTICE
            )
        output = Safety.filter_output(output or "")[0]
        from zhenxun.builtin_plugins.ai_chat._agent import (
            AGENT_TOOLS_KEY,
        )
        from zhenxun.services.ai.utils.runtime import PermissionUtils

        allowed = payload.agent and await PermissionUtils.check_superuser(context)
        actual = context.state.get("_available_tool_names", set()) & context.state.get(
            AGENT_TOOLS_KEY, set()
        )
        available = bool(allowed and actual)
        if runner == "dsh":
            available = bool(
                allowed
                and context.run.operations.get("dsh", {}).get("mode")
                in {"agent", "native"}
            )
        reason = ""
        if payload.agent and not available:
            default_reason = (
                "当前人设或授权不允许使用 DSH 原生 Agent"
                if runner == "dsh"
                else "当前人设没有可用的敏感工具"
            )
            reason = context.state.get("_permission_reason", default_reason)
        done = {
            "type": "done",
            "run_id": turn.run_id,
            "outcome": context.run.outcome,
            "reply_kind": turn.reply_kind,
            "phase": context.run.phase,
            "duration": int((time.monotonic() - turn.started) * 1000),
            "output": output,
            "tokens": turn.tokens,
            "agent_requested": payload.agent,
            "agent_available": available,
            "agent_unavailable_reason": reason,
            "diagnostics": {
                "dsh": context.run.operations.get("dsh"),
                "configured_model": context.run.current_model,
                "actual_model": context.run.actual_model,
                "model_request": context.run.model_request,
                "tool_conflicts": context.state.get("_tool_conflicts", []),
                "operation_uncertain": report["operation_uncertain"],
                "tool_uncertain": report["tool_uncertain"],
                "stop_reason": context.run.cancellation_token.reason
                if context.run.cancellation_token
                else None,
            },
        }
        if error is not None:
            done[
                "stopped"
                if isinstance(error, asyncio.CancelledError | ControlFlowExit)
                else "error"
            ] = (
                "已停止"
                if isinstance(error, asyncio.CancelledError | ControlFlowExit)
                else "本轮未完成，请查看运行记录或稍后重试。"
            )
        try:
            await queue.put(done)
            receipt["done_emitted"] = True
            if not isinstance(error, asyncio.CancelledError):
                await asyncio.wait_for(receipt["event"].wait(), 5)
        except asyncio.TimeoutError:
            pass
        except asyncio.CancelledError as exc:
            error = exc
            raise
        finally:
            if not output:
                turn.delivery.status = "skipped"
            elif receipt.get("accepted"):
                turn.delivery.status, turn.delivery.parts = "sent", [output]
            else:
                turn.delivery.status, turn.delivery.uncertain = "unknown", True
            await turn.settle(error)

    try:
        if runner == "dsh":
            from zhenxun.services.ai.core.messages import TextPart

            async def prepare_dsh():
                await prepare_run()
                return [TextPart(text=payload.message)], persona

            await run_dsh(
                context,
                [TextPart(text=payload.message)],
                persona,
                finalize=finalize,
                before_run=before_run,
                prepare_run=prepare_dsh,
            )
            return
        async with agent.run_stream(
            payload.message,
            context=context,
            finalize=finalize,
            before_run=before_run,
            prepare_run=prepare_run,
        ) as stream:
            async for event in stream.stream_events():
                if item := _event_item(event):
                    await queue.put(item)
            await stream.get_run_result()
    except asyncio.CancelledError as error:
        if not finalized:
            await finalize(None, error)
        raise
    except (ControlFlowExit, Exception) as error:
        if not finalized:
            await finalize(None, error)
        logger.warning(error_summary(error, "控制台对话"), "WebUi")
    finally:
        delivery = context.state.get("_delivery", {})
        fields = (
            "status",
            "attempted",
            "uncertain",
            "operation_uncertain",
            "tool_uncertain",
        )
        await queue.put(
            {
                "type": "settled",
                "run_id": turn.run_id,
                "session_id": context.session_id,
                "revision": current_revision(),
                "outcome": context.run.outcome,
                "phase": "finished",
                "details": {
                    **session_manager.details(context),
                    "delivery": {k: delivery[k] for k in fields if k in delivery},
                },
            }
        )


@router.post("/console/run", dependencies=[authentication()])
async def console_run(payload: ConsoleRequest, request: Request) -> StreamingResponse:
    from zhenxun.builtin_plugins.ai_chat._data_source import AIChatManager
    from zhenxun.models.ai_persona import AIPersona

    if not await AIChatManager.is_globally_enabled():
        raise HTTPException(
            409,
            detail={
                "code": "ai_disabled",
                "message": "内置 AI 已全局关闭，请先开启全局开关后再试聊。",
            },
        )
    if payload.agent and payload.persona_id is not None:
        raise HTTPException(422, detail={"message": "共享 Agent 使用共享场景的人设。"})
    persona = None
    if payload.persona_id is not None:
        persona = await AIPersona.get_or_none(id=payload.persona_id)
        if persona is None:
            raise HTTPException(404, detail={"code": "persona_not_found"})
        if not persona.enabled:
            raise HTTPException(409, detail={"code": "persona_disabled"})
    subject = management_subject(request)
    session = (
        console_session(payload.persona_id)
        + ":"
        + hashlib.sha256(subject.encode()).hexdigest()
    )
    if (task := _tasks.get(session)) and not task.done():
        raise HTTPException(409, detail={"code": "console_busy"})
    queue: asyncio.Queue[dict | None] = asyncio.Queue()
    receipt: dict[str, Any] = {"event": asyncio.Event(), "run_id": uuid.uuid4().hex}
    from ....security import decode_access_token_status, validate_access_token

    credential = request.headers.get("Authorization", "")
    principal, status = decode_access_token_status(credential)
    if status != "valid" or not principal:
        raise HTTPException(401, detail={"code": "invalid_auth"})
    expires_at = float(principal.get("exp", time.time()))
    task = asyncio.create_task(
        _run(
            payload,
            persona,
            queue,
            receipt,
            lambda: validate_access_token(credential),
            str(principal["sub"]),
        )
    )
    _tasks[session] = task

    async def events() -> AsyncIterator[str]:
        try:
            while validate_access_token(credential):
                remaining = expires_at - time.time()
                if remaining <= 0:
                    break
                try:
                    item = await asyncio.wait_for(queue.get(), min(remaining, 5))
                except asyncio.TimeoutError:
                    continue
                if item is None or not validate_access_token(credential):
                    break
                yield f"data: {json.dumps(item, ensure_ascii=False)}\n\n"
                if item.get("type") == "done":
                    receipt["accepted"] = True
                    receipt["event"].set()
        finally:
            with anyio.CancelScope(shield=True):
                if not task.done():
                    task.cancel()
                await asyncio.wait({task}, timeout=10)
            if _tasks.get(session) is task:
                _tasks.pop(session, None)

    return StreamingResponse(
        events(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.post("/console/stop", dependencies=[authentication()], response_model=Result)
async def console_stop(payload: ConsoleStopRequest, request: Request) -> Result:
    from zhenxun.builtin_plugins.ai_chat._commands import stop_message, stop_runs

    subject = management_subject(request)
    session = console_session(payload.persona_id)
    user = f"webui:{subject}"

    def owns(context) -> bool:
        caller = context.run.caller
        return bool(
            caller is not None
            and caller.source == "webui"
            and caller.user_id == user
            and (
                payload.run_id
                or context.session_id == session
                or context.state.get("_dsh_binding")
            )
        )

    def receipt(item, row) -> bool:
        return (
            bool(payload.run_id)
            and row is not None
            and row.session_id == item["local_id"]
            and row.source == "webui"
            and row.user_id == user
        )

    try:
        completed, results = await stop_runs(owns, receipt, payload.run_id or "")
    except PermissionError as error:
        raise HTTPException(409, detail={"message": "运行不属于当前账号"}) from error
    if not payload.run_id:
        task = _tasks.get(session + ":" + hashlib.sha256(subject.encode()).hexdigest())
        if task and not task.done():
            task.cancel()
            _, pending = await asyncio.wait({task}, timeout=10)
            completed.append(not pending)
    states = [r["state"] for r in results]
    local_done = all(completed)
    info = (
        stop_message(states, local_done)
        if completed or states
        else "当前账号没有进行中的控制台对话；其他外部任务未受影响。"
    )
    return Result.ok({"local_done": local_done, "remote_states": states}, info=info)
