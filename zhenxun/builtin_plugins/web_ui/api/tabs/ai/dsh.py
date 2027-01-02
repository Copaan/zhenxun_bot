"""桌面能力查询及只接受当前运行凭据的执行授权。"""

import asyncio
import shutil
import time
from typing import Literal

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from zhenxun.services.ai.run.dsh import DshRuntime, DshSettings
from zhenxun.services.ai.run.dsh_connection import DshConnection
from zhenxun.services.ai.run.dsh_install import SdkInstallError, sdk_installer
from zhenxun.services.ai.run.reply_status import connection_revision, inspect_reply
from zhenxun.services.log import logger

from ....base_model import Result
from ....utils import authentication

router = APIRouter()


class DshInstallAction(BaseModel):
    model_config = {"extra": "forbid"}
    operation_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    expected_operation: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")
    target_version: str | None = Field(default=None, max_length=40)
    rollback: bool = False


@router.get("/dsh/sdk", dependencies=[authentication()], response_model=Result)
async def sdk_install_status(check_update: bool = False) -> Result:
    """读取安装状态和可选模型；仅显式检查更新时查询 PyPI。"""
    from zhenxun.builtin_plugins.ai_chat._runner import dsh_settings
    from zhenxun.services.ai.run.dsh_sdk import eligible_providers

    try:
        status = (
            await sdk_installer.check_update()
            if check_update
            else sdk_installer.status()
        )
    except SdkInstallError as error:
        raise HTTPException(502, detail={"message": str(error)}) from error
    configured = dsh_settings().sdk_bin
    status["path_available"] = shutil.which("dsh") is not None
    if sdk_installer.managed(configured):
        status["managed_reference"] = configured
    providers = [
        {"name": item.name, "models": [m.name for m in item.models if m.enabled]}
        for item in eligible_providers()
    ]
    return Result.ok({**status, "providers": providers})


@router.post("/dsh/sdk/install", dependencies=[authentication()], response_model=Result)
async def install_sdk(payload: DshInstallAction) -> Result:
    """安装、修复或重新校验并切回保留的上一版。"""
    try:
        result = sdk_installer.start(
            payload.operation_id,
            payload.expected_operation,
            target_version=payload.target_version,
            rollback=payload.rollback,
        )
    except (SdkInstallError, OSError, RuntimeError, TimeoutError) as error:
        raise HTTPException(
            409,
            detail={
                "message": str(error)
                if isinstance(error, SdkInstallError)
                else "安装状态无法确认，请刷新后检查。"
            },
        ) from error
    return Result.ok(result)


@router.post("/dsh/sdk/cancel", dependencies=[authentication()], response_model=Result)
async def cancel_sdk_install(payload: DshInstallAction) -> Result:
    """停止本次安装并等待清理，不停止正常 SDK 或桌面会话。"""
    try:
        result = await sdk_installer.cancel(payload.operation_id)
    except SdkInstallError as error:
        raise HTTPException(409, detail={"message": str(error)}) from error
    return Result.ok(result)


class DshSessionChoice(BaseModel):
    remote_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,128}$")
    expected_revision: int = Field(ge=0)
    expected_remote_revision: str | None = Field(default=None, max_length=256)
    connection_revision: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


class DshBindingRequest(BaseModel):
    remote_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,128}$")
    expected_revision: int = Field(ge=0)


class DshStopRequest(DshBindingRequest):
    run_id: str = Field(min_length=1, max_length=64)


@router.post(
    "/dsh/session/recover", dependencies=[authentication()], response_model=Result
)
async def recover_dsh_session(payload: DshBindingRequest) -> Result:
    """管理员显式恢复已核实的普通聊天，仅更换远端，不重放原请求。"""
    from zhenxun.builtin_plugins.ai_chat._runner import dsh_settings
    from zhenxun.services.ai.run.dsh_control import DshControl
    from zhenxun.services.ai.run.dsh_session import BindingConflict, DshBindings, view

    settings = dsh_settings()
    binding = await DshBindings.of_remote(settings.transport, payload.remote_id)
    if (
        binding
        and binding.state != "closed"
        and binding.revision == payload.expected_revision
    ):
        item = view(binding)
        reason, _, actions = await DshControl.inspect(settings, item, item["mode"])
        if "recover" in actions and settings == dsh_settings():
            try:
                await DshBindings.replace(
                    item,
                    "interjection_yielded"
                    if reason == "yielded"
                    else "output_filtered",
                )
            except BindingConflict:
                pass
            else:
                return Result.ok(info="已保留本地对话，下次提问将从可见历史恢复。")
    raise HTTPException(
        409, detail={"message": "会话状态已变化或仍有任务，请刷新后再试。"}
    )


@router.post(
    "/dsh/session/stop", dependencies=[authentication()], response_model=Result
)
async def stop_dsh_session(payload: DshStopRequest) -> Result:
    """按绑定和运行收据停止指定前台请求，不关闭共享宿主。"""
    from zhenxun.builtin_plugins.ai_chat._commands import stop_message, stop_runs
    from zhenxun.builtin_plugins.ai_chat._runner import dsh_settings
    from zhenxun.services.ai.run.dsh_session import DshBindings, view

    binding = await DshBindings.of_remote(dsh_settings().transport, payload.remote_id)
    item = view(binding) if binding and binding.state != "closed" else None
    if (
        not item
        or item["revision"] != payload.expected_revision
        or (item.get("inflight") or {}).get("run_id") != payload.run_id
    ):
        raise HTTPException(
            409,
            detail={
                "code": "dsh_run_changed",
                "message": "该运行已结束或状态已变化，请刷新后再试。",
            },
        )

    def owns(context) -> bool:
        return context.state.get("_dsh_binding", {}).get("local_id") == item["local_id"]

    def receipt(other, row) -> bool:
        return other["remote_id"] == item["remote_id"]

    try:
        completed, results = await stop_runs(owns, receipt, payload.run_id)
    except PermissionError as error:
        raise HTTPException(
            409,
            detail={
                "code": "dsh_run_changed",
                "message": "该运行已结束或状态已变化，请刷新后再试。",
            },
        ) from error
    result = results[0] if results else {"state": "unknown"}
    local_done = all(completed)
    return Result.ok(
        {**result, "local_done": local_done},
        info=stop_message([result["state"]], local_done),
    )


async def _shared_binding(settings) -> tuple[dict, dict | None]:
    """读取共享 Agent 当前对话及其绑定，不新建对话或绑定

    返回:
        tuple[dict, dict | None]: 场景快照、当前对话的绑定视图
    """
    from zhenxun.builtin_plugins.ai_chat._sessions import Conversations
    from zhenxun.services.ai.run import shared_agent
    from zhenxun.services.ai.run.dsh_session import DshBindings, view

    snapshot = await Conversations.inspect(shared_agent.SCENE)
    if not snapshot["session_id"]:
        return snapshot, None
    binding = await DshBindings.current(snapshot["session_id"], settings.transport)
    return snapshot, view(binding) if binding else None


def _selection_conflict(settings: DshSettings, revision: str | None = None) -> str:
    """读取和提交共享 Agent 会话时使用同一执行器与连接配置。"""
    from zhenxun.builtin_plugins.ai_chat._runner import agent_runner, dsh_settings

    if agent_runner() != "dsh":
        return "当前使用内置回复，切换到 DSH 后可接入会话。"
    if settings.migration_required:
        return "请重新保存 DSH 连接配置。"
    if dsh_settings() != settings or (
        revision is not None and revision != connection_revision(settings)
    ):
        return "连接配置已变化，请刷新。"
    return ""


@router.get("/dsh/sessions", dependencies=[authentication()], response_model=Result)
async def desktop_sessions(detail_id: str | None = None) -> Result:
    """列出可接入共享 Agent 的原生会话及当前对话的绑定，不启动 SDK 宿主"""
    from zhenxun.builtin_plugins.ai_chat._runner import dsh_settings
    from zhenxun.services.ai.core.exceptions import RunInterrupted
    from zhenxun.services.ai.run.dsh_control import DshControl
    from zhenxun.services.ai.run.dsh_desktop import DshUnavailable

    settings = dsh_settings()
    snapshot, current = await _shared_binding(settings)
    session_id = snapshot["session_id"]
    list_error = None
    try:
        items = await DshControl.list(settings, session_id=session_id)
    except (DshUnavailable, RunInterrupted):
        items = []
        list_error = (
            "SDK 宿主未启动，启动宿主后可读取已有会话。"
            if settings.transport == "sdk"
            else "桌面端暂不可达，已有会话列表暂不可读。"
        )
    if detail_id is not None:
        selected = next((row for row in items if row["remote_id"] == detail_id), None)
        if not selected:
            raise HTTPException(404, detail={"message": "未找到可查看的会话。"})
        if settings.transport == "sdk":
            client = None
            try:
                client = await DshControl.client(settings)
                selected = await DshControl.sdk_detail(client, selected)
            except (DshUnavailable, RunInterrupted) as exc:
                raise HTTPException(
                    409, detail={"message": "该会话详情不可读或已变化。"}
                ) from exc
            finally:
                if client is not None:
                    await client.close()
        return Result.ok(
            {**selected, "connection_revision": connection_revision(settings)}
        )
    reason, label, actions = await DshControl.inspect(settings, current, "agent")
    if conflict := _selection_conflict(settings):
        reason = "executor_changed"
        label = conflict
        actions = [action for action in actions if action != "select"]
    return Result.ok(
        {
            "session_id": session_id,
            "connection_revision": connection_revision(settings),
            "items": items,
            "list_error": list_error,
            "reason_code": reason,
            "reason": label,
            "allowed_actions": [a for a in actions if a != "select" or not list_error],
            "current_id": current["remote_id"] if current else None,
            "revision": snapshot["revision"],
        }
    )


@router.post("/dsh/session", dependencies=[authentication()], response_model=Result)
async def choose_desktop_session(payload: DshSessionChoice) -> Result:
    """接入已有远端会话为共享 Agent 新的当前对话"""
    from zhenxun.builtin_plugins.ai_chat._runner import (
        adopt_dsh_session,
        dsh_settings,
    )
    from zhenxun.builtin_plugins.ai_chat._sessions import ConversationConflict
    from zhenxun.services.ai.core.exceptions import RunInterrupted
    from zhenxun.services.ai.run.dsh_desktop import DshUnavailable

    settings = dsh_settings()
    if conflict := _selection_conflict(settings, payload.connection_revision):
        raise HTTPException(
            409,
            detail={
                "code": "dsh_selection_conflict",
                "message": conflict,
            },
        )

    async def authorize():
        if conflict := _selection_conflict(settings):
            raise DshUnavailable(conflict)

    try:
        selected = await adopt_dsh_session(
            settings,
            payload.remote_id,
            expected_revision=payload.expected_revision,
            expected_remote_revision=payload.expected_remote_revision,
            authorize=authorize,
        )
    except (DshUnavailable, RunInterrupted, ConversationConflict, ValueError) as exc:
        raise HTTPException(
            409,
            detail={
                "code": "dsh_selection_conflict",
                "message": str(exc)
                if isinstance(exc, DshUnavailable | ConversationConflict | ValueError)
                else "无法确认 DSH 会话状态，请刷新后再选择。",
            },
        ) from exc
    return Result.ok(
        selected,
        info=(
            "已接入远端会话为新的共享 Agent 对话，"
            "保留原历史、模型、思考等级、工作目录与权限。"
        ),
    )


class DshProbeRequest(BaseModel):
    model_config = {"extra": "forbid"}
    mode: Literal["chat", "agent"]
    revision: str = Field(pattern=r"^[0-9a-f]{64}$")
    confirmed_paid_request: bool = Field(default=False, strict=True)


@router.post("/dsh/sdk/probe", dependencies=[authentication()], response_model=Result)
async def probe_sdk_model(payload: DshProbeRequest) -> Result:
    """显式确认后用现有执行端检查模型流式调用及合成工具回传。"""
    from zhenxun.builtin_plugins.ai_chat._runner import dsh_settings
    from zhenxun.services.ai.core.exceptions import RunInterrupted
    from zhenxun.services.ai.run.dsh_desktop import DshUnavailable
    from zhenxun.services.ai.run.dsh_sdk import SdkClient

    if not payload.confirmed_paid_request:
        raise HTTPException(409, detail={"message": "请确认模型测试可能产生费用。"})
    settings = dsh_settings()
    if settings.transport != "sdk" or settings.migration_required:
        raise HTTPException(409, detail={"message": "请先保存并连接独立 SDK。"})
    try:
        result = await SdkClient.probe_model(settings, payload.mode, payload.revision)
    except (DshUnavailable, RunInterrupted) as exc:
        raise HTTPException(
            409,
            detail={
                "message": "未确认探测结果，执行端可能正忙或已变化。"
                "请刷新后核对，未自动重试。"
            },
        ) from exc
    return Result.ok(result)


@router.get("/dsh/status", dependencies=[authentication()], response_model=Result)
async def desktop_status(summary: bool = False) -> Result:
    """快速开始仅读取执行能力；管理页另查磁盘配置和会话绑定。"""
    from zhenxun.builtin_plugins.ai_chat._runner import dsh_settings

    settings = dsh_settings()
    started = time.time()
    status = await DshRuntime.status(settings, inspect_profile=not summary)
    if not summary:
        await _with_sessions(settings, status)
    return _status_result(settings, status, started)


def _status_result(settings: DshSettings, status: dict, started: float) -> Result:
    from zhenxun.builtin_plugins.ai_chat._runner import agent_runner

    reply = inspect_reply(settings, status, started)
    status["connection_revision"] = connection_revision(settings)
    status["reply"] = reply.model_dump()
    status["executor"] = agent_runner()
    reason = _selection_conflict(settings)
    if not reason:
        if reply.connected is not True or status.get("mapping_trusted") is False:
            reason = reply.reason or "请先检查连接。"
        elif settings.transport == "sdk":
            if reply.agent == "on_demand":
                reason = "请先在宿主操作中启动共享 Agent。"
            elif reply.agent != "ready":
                reason = reply.reason or "共享 Agent 状态待确认。"
        elif (
            reply.reason_code == "desktop_reload"
            or status.get("login_state") != "credential-stored"
            or status.get("logged_in") is False
            or status.get("native_ready") is not True
        ):
            # standard 预设仅用于新建，接入现有会话沿用它的原生预设。
            reason = reply.reason or "请先检查桌面登录和转发组件。"
    if not reason:
        for row in status.get("sessions", []):
            if (
                row["shared"]
                and row["current"]
                and "select" not in row["allowed_actions"]
            ):
                reason = row["stop_state_label"]
                break
    status["selection_reason"] = reason
    status["can_select"] = not reason
    if reason:
        for row in status.get("sessions", []):
            row["allowed_actions"] = [
                a for a in row["allowed_actions"] if a != "select"
            ]
    return Result.ok(status)


async def _with_sessions(settings: DshSettings, status: dict) -> None:
    from zhenxun.services.ai.run.dsh_control import DshControl
    from zhenxun.services.ai.run.dsh_session import DshBindings

    from .sessions import binding_continuity

    clients = {}
    status["last_check"] = DshConnection.last_check(settings)
    try:
        from zhenxun.models.ai_chat_conversation import AIChatConversation
        from zhenxun.models.ai_chat_scene import AIChatScene
        from zhenxun.models.ai_persona import AIPersona
        from zhenxun.services.ai.run.session import session_manager

        status["sessions"] = await DshBindings.active(settings.transport)
        conversations = {
            session_id: (name, archived, scene_id)
            for session_id, name, archived, scene_id in await AIChatConversation.filter(
                session_id__in=[item["local_id"] for item in status["sessions"]]
            ).values_list("session_id", "name", "archived", "scene_id")
        }
        currents = dict(
            await AIChatScene.filter(
                scene_id__in={scene for _, _, scene in conversations.values()}
            ).values_list("scene_id", "current_id")
        )
        persona_ids = {
            int(tail)
            for item in status["sessions"]
            if item["local_id"].startswith("webui_console:")
            and (tail := item["local_id"].split(":", 1)[1]).isdigit()
        }
        persona_names = (
            dict(await AIPersona.filter(id__in=persona_ids).values_list("id", "name"))
            if persona_ids
            else {}
        )
        order: dict[str, int] = {}
        for item in status["sessions"]:
            local_id = item["local_id"]
            name, archived, scene = conversations.get(local_id, (None, False, None))
            if name is None and local_id.startswith("webui_console:"):
                tail = local_id.split(":", 1)[1]
                name = (
                    "默认人设"
                    if tail == "default"
                    else persona_names.get(int(tail), f"人设 #{tail}")
                    if tail.isdigit()
                    else tail
                )
            item["name"], item["archived"] = name, archived
            item["current"] = (
                currents.get(scene) == local_id
                if scene
                else local_id.startswith("webui_console:")
            )
            item["_order"] = order.setdefault(scene or local_id, len(order))
            reason, label, actions = (
                await DshControl.inspect(settings, item, item["mode"], clients=clients)
                if status.get("connected")
                else ("offline", "宿主不可达，请先连接", [])
            )
            item.update(
                continuity=binding_continuity(item),
                reason_code=reason,
                allowed_actions=actions,
                recovery_revision=item["_cas"] if "recover" in actions else None,
                shared=item["mode"] == "agent",
            )
            run_id = (item.get("inflight") or {}).get("run_id")
            active = session_manager.runs.get(run_id) if run_id else None
            item["local_running"] = bool(active and active[1] and not active[1].done())
            item["stop_state_label"] = label
        status["sessions"].sort(
            key=lambda item: (item.pop("_order"), not item["current"])
        )
        status["mapping_trusted"] = True
    except Exception as e:
        logger.error("读取 DSH 会话绑定失败", "DSH", e=e)
        status["sessions"] = []
        status["mapping_trusted"] = False
        status["reason"] = "会话绑定读取失败，请检查数据库连接。"
    finally:
        for client in clients.values():
            if client:
                await client.close()


class DshHostAction(BaseModel):
    mode: Literal["chat", "agent"] = "chat"
    expected_boot: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")
    expected_settings: DshSettings | None = None


@router.post(
    "/dsh/host/{action}", dependencies=[authentication()], response_model=Result
)
async def sdk_host_action(
    action: Literal["start", "stop", "stop-legacy"], payload: DshHostAction
) -> Result:
    """显式管理独立 SDK 宿主；不影响桌面进程或其他 DSH home。"""
    from zhenxun.builtin_plugins.ai_chat._runner import dsh_settings
    from zhenxun.services.ai.core.exceptions import RunInterrupted
    from zhenxun.services.ai.run.dsh_desktop import DshUnavailable
    from zhenxun.services.ai.run.dsh_sdk import SdkClient

    settings = dsh_settings()
    if payload.expected_settings is not None and payload.expected_settings != settings:
        raise HTTPException(409, detail={"message": "连接配置已变化，请刷新后再连接。"})
    if settings.transport != "sdk":
        raise HTTPException(
            409, detail={"message": "当前未选择 DSH 独立 SDK 连接方式。"}
        )
    try:
        if action == "stop-legacy":
            await SdkClient.stop_legacy(settings, payload.expected_boot)
            return Result.ok(
                {"stopped": True},
                info="旧宿主已停止，下次使用 SDK 时自动启动；不会重放旧任务。",
            )
        client = (
            await SdkClient.ensure(settings, payload.mode)
            if action == "start"
            else await SdkClient.open(settings)
        )
        if action == "stop":
            if not getattr(client, "project_owned", False):
                raise DshUnavailable("此宿主未登记为本项目所有，请在所属实例停止。")
            if payload.expected_boot != client.endpoint["boot"]:
                raise HTTPException(
                    409, detail={"message": "SDK 宿主已重启或变更，请刷新后确认。"}
                )
            if not SdkClient.supports_drain(await client.call("status")):
                raise DshUnavailable(
                    "旧宿主不支持安全停止；请确认后台任务结束后手动退出。"
                )
            import psutil

            try:
                process = psutil.Process(client.endpoint["pid"])
            except psutil.NoSuchProcess as exc:
                raise DshUnavailable("原宿主已退出，请刷新状态。") from exc
            result = await client.call(
                "drain", {"expected_boot": payload.expected_boot}
            )
            if result.get("stopping") is not True:
                raise DshUnavailable("SDK 仍有活动或结果待核验，未关闭。")
            try:
                await asyncio.to_thread(process.wait, timeout=10)
            except psutil.TimeoutExpired:
                pass
            else:
                result = {"stopped": True}
        else:
            result = {"started": True, "mode": payload.mode}
    except (DshUnavailable, RunInterrupted) as error:
        raise HTTPException(409, detail={"message": str(error)}) from error
    info = (
        "宿主已启动；不会重放原用户输入。"
        if action == "start"
        else "SDK 宿主已退出。"
        if result.get("stopped")
        else "已请求停止，宿主退出结果待核验，请刷新状态。"
    )
    return Result.ok(result, info=info)
