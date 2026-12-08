"""桌面能力查询及只接受当前运行凭据的执行授权。"""

import asyncio
from typing import Literal

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from zhenxun.services.ai.run.dsh import DshRuntime, DshSettings
from zhenxun.services.ai.run.dsh_connection import DshConnection
from zhenxun.services.ai.run.dsh_install import SdkInstallError, sdk_installer
from zhenxun.services.log import logger

from ....base_model import Result
from ....utils import authentication

router = APIRouter()


class DshInstallAction(BaseModel):
    model_config = {"extra": "forbid"}
    operation_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    expected_operation: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")


@router.get("/dsh/sdk", dependencies=[authentication()], response_model=Result)
async def sdk_install_status() -> Result:
    """读取独立安装状态及可选模型，不返回凭据或启动宿主。"""
    from zhenxun.services.ai.run.dsh_sdk import eligible_providers

    providers = [
        {"name": item.name, "models": [m.name for m in item.models if m.enabled]}
        for item in eligible_providers()
    ]
    return Result.ok({**sdk_installer.status(), "providers": providers})


@router.post("/dsh/sdk/install", dependencies=[authentication()], response_model=Result)
async def install_sdk(payload: DshInstallAction) -> Result:
    """启动或查询同一次后台 SDK 安装，固定包名、版本和目标目录。"""
    try:
        result = sdk_installer.start(payload.operation_id, payload.expected_operation)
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


class DshStopRequest(BaseModel):
    remote_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,128}$")
    expected_revision: int = Field(ge=0)
    run_id: str = Field(min_length=1, max_length=64)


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
        return Result.ok(selected)
    reason, _, actions = await DshControl.inspect(settings, current, "agent")
    return Result.ok(
        {
            "session_id": session_id,
            "items": items,
            "list_error": list_error,
            "reason_code": reason,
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
        agent_runner,
        dsh_settings,
    )
    from zhenxun.builtin_plugins.ai_chat._sessions import ConversationConflict
    from zhenxun.services.ai.core.exceptions import RunInterrupted
    from zhenxun.services.ai.run.dsh_desktop import DshUnavailable

    settings = dsh_settings()
    if agent_runner() != "dsh":
        raise HTTPException(
            409,
            detail={
                "code": "dsh_selection_conflict",
                "message": "当前执行器不是 DSH，未接入会话。",
            },
        )

    async def authorize():
        if agent_runner() != "dsh" or dsh_settings() != settings:
            raise DshUnavailable("执行器或 DSH 连接已变化，未接入。")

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


@router.get("/dsh/status", dependencies=[authentication()], response_model=Result)
async def desktop_status() -> Result:
    from zhenxun.builtin_plugins.ai_chat._runner import dsh_settings

    settings = dsh_settings()
    return await _with_sessions(
        settings, await DshRuntime.status(settings, inspect_profile=True)
    )


async def _with_sessions(settings: DshSettings, status: dict) -> Result:
    from zhenxun.services.ai.run.dsh_control import DshControl
    from zhenxun.services.ai.run.dsh_session import DshBindings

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
                reason_code=reason,
                allowed_actions=actions,
                shared=item["mode"] == "agent",
            )
            run_id = (item.get("inflight") or {}).get("run_id")
            active = session_manager.runs.get(run_id)
            item["local_running"] = bool(active and not active[1].done())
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
    return Result.ok(status)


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
            if not client.project_owned:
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
            result = await client.call("status")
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
