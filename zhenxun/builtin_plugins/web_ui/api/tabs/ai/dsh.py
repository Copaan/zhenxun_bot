"""桌面能力查询及只接受当前运行凭据的执行授权。"""

import asyncio
import ipaddress
from typing import Literal

from fastapi import APIRouter, HTTPException, Request
from nonebot import get_driver
from pydantic import BaseModel, Field

from zhenxun.services.ai.run.dsh import DshRuntime, DshSessions, DshSettings
from zhenxun.services.ai.run.dsh_install import SdkInstallError, sdk_installer
from zhenxun.services.log import logger

from ....base_model import Result
from ....utils import authentication

router = APIRouter()
sdk_installer.bind_lifecycle(get_driver())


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
    owner: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    remote_id: str | None = Field(default=None, pattern=r"^[a-zA-Z0-9_-]{1,128}$")
    expected_revision: int = Field(ge=0)
    expected_remote_revision: str | None = Field(default=None, max_length=256)


class DshStopRequest(DshSessionChoice):
    run_id: str = Field(min_length=1, max_length=64)


@router.post(
    "/dsh/session/stop", dependencies=[authentication()], response_model=Result
)
async def stop_dsh_session(payload: DshStopRequest) -> Result:
    """按持久映射和运行收据停止指定前台请求，不关闭共享宿主。"""
    from zhenxun.builtin_plugins.ai_chat._commands import stop_message
    from zhenxun.builtin_plugins.ai_chat._runner import dsh_settings
    from zhenxun.services.ai.run.dsh_control import DshControl
    from zhenxun.services.ai.run.session import session_manager

    settings = dsh_settings()
    records = DshSessions.for_settings(settings)
    item = records._read()["owners"].get(payload.owner)
    if (
        not item
        or item["revision"] != payload.expected_revision
        or item["remote_id"] != payload.remote_id
        or (item.get("inflight") or {}).get("run_id") != payload.run_id
    ):
        raise HTTPException(409, detail={"code": "dsh_run_changed"})
    entry = session_manager.runs.get(payload.run_id)
    if entry:
        if entry[0].state.get("_dsh_binding", {}).get("local_id") != item["local_id"]:
            raise HTTPException(409, detail={"code": "dsh_run_changed"})
        done = await session_manager.stop(payload.run_id)
        state = entry[0].run.operations.get("dsh", {}).get("stop", "unknown")
        return Result.ok(
            {"state": state, "local_done": done}, info=stop_message([state], done)
        )
    result = await DshControl.stop_owned(settings, dict(item), payload.run_id)
    return Result.ok(result, info=stop_message([result["state"]], True))


def _management_context(request):
    from zhenxun.builtin_plugins.ai_chat._agent import bind_source
    from zhenxun.services.ai.run.context import RunContext, ScheduledDeps

    from ....security import validate_access_token
    from .console import management_subject

    subject = management_subject(request)
    context = RunContext(
        deps=ScheduledDeps(user_id=f"webui:{subject}", platform="webui")
    )
    token = request.headers.get("Authorization", "")
    bind_source(context, "webui", management_check=lambda: validate_access_token(token))
    return context


def _shared_caller(request, owner):
    """会话管理只选择本实例的 Agent，不代替其他账号发起请求。"""
    from zhenxun.services.ai.run import shared_agent

    if owner not in (None, shared_agent.OWNER):
        raise HTTPException(
            409, detail={"message": "不能为指定超管选择会话，请刷新页面。"}
        )
    return _management_context(request).run.caller


@router.get("/dsh/sessions", dependencies=[authentication()], response_model=Result)
async def desktop_sessions(
    request: Request, owner: str | None = None, detail_id: str | None = None
) -> Result:
    """列出可选归属，以及指定归属可接入的桌面会话"""
    from zhenxun.builtin_plugins.ai_chat._runner import dsh_settings
    from zhenxun.services.ai.core.exceptions import RunInterrupted
    from zhenxun.services.ai.run.dsh_control import DshControl
    from zhenxun.services.ai.run.dsh_desktop import DshUnavailable

    caller = _shared_caller(request, owner)
    owner = DshSessions.owner_key(caller, "agent")
    settings = dsh_settings()
    list_error = None
    try:
        items = await DshControl.list(settings, owner)
    except (DshUnavailable, RunInterrupted):
        items = []
        list_error = "已有会话列表暂不可读；新建会话将单独核验。"
    if detail_id is not None:
        selected = next((row for row in items if row["remote_id"] == detail_id), None)
        if not selected:
            raise HTTPException(404, detail={"message": "未找到可查看的会话。"})
        if settings.transport == "sdk":
            client = await DshControl.client(settings)
            try:
                selected = await DshControl.sdk_detail(client, selected)
            except (DshUnavailable, RunInterrupted) as exc:
                raise HTTPException(
                    409, detail={"message": "该会话详情不可读或已变化。"}
                ) from exc
            finally:
                await client.close()
        return Result.ok(selected)
    current = DshSessions.for_settings(settings)._read()["owners"].get(owner)
    reason, _, actions = await DshControl.inspect(settings, current, "agent")
    return Result.ok(
        {
            "owner": owner,
            "items": items,
            "list_error": list_error,
            "reason_code": reason,
            "allowed_actions": [a for a in actions if a != "select" or not list_error],
            "current_id": current["remote_id"] if current else None,
            "revision": current["revision"] if current else 0,
        }
    )


@router.post("/dsh/session", dependencies=[authentication()], response_model=Result)
async def choose_desktop_session(payload: DshSessionChoice, request: Request) -> Result:
    """为指定归属显式选择原会话或准备新会话，后续发送仍按发起人身份准入。"""
    from zhenxun.builtin_plugins.ai_chat._runner import dsh_settings
    from zhenxun.services.ai.core.exceptions import RunInterrupted
    from zhenxun.services.ai.run.dsh_control import DshControl
    from zhenxun.services.ai.run.dsh_desktop import DshUnavailable

    caller = _shared_caller(request, payload.owner)
    settings = dsh_settings()

    async def authorize():
        if (
            _shared_caller(request, payload.owner) != caller
            or dsh_settings() != settings
        ):
            raise DshUnavailable("管理登录或 DSH 连接已变化，未切换。")

    try:
        selected = await DshControl.choose(
            caller,
            settings,
            payload.remote_id,
            payload.expected_revision,
            expected_remote_revision=payload.expected_remote_revision,
            authorize=authorize,
        )
    except (DshUnavailable, RunInterrupted) as exc:
        raise HTTPException(
            409,
            detail={
                "code": "dsh_selection_conflict",
                "message": str(exc)
                if isinstance(exc, DshUnavailable)
                else "无法确认 DSH 会话状态，请刷新后再选择。",
            },
        ) from exc
    return Result.ok(
        selected,
        info="已选择原会话，保留桌面模型、思考等级和模式。"
        if payload.remote_id
        else "已选择新会话；旧历史保留，旧任务不会重跑。",
    )


class DshAuthorization(BaseModel):
    sessionId: str = Field(max_length=128)
    runId: str = Field(max_length=64)
    revision: str = Field(min_length=64, max_length=64)
    mode: str = Field(max_length=8)
    tools: list[str] = Field(max_length=8)
    tool: str | None = Field(default=None, max_length=80)
    model: dict | None = None
    scope: str | None = Field(default=None, max_length=16)
    requestId: str | None = Field(default=None, max_length=128)
    retry: int | None = Field(default=None, ge=1, le=4)


@router.get("/dsh/status", dependencies=[authentication()], response_model=Result)
async def desktop_status() -> Result:
    from zhenxun.builtin_plugins.ai_chat._runner import dsh_settings

    settings = dsh_settings()
    return await _with_sessions(
        settings, await DshRuntime.status(settings, inspect_profile=True)
    )


class DesktopConfigure(BaseModel):
    model_config = {"extra": "forbid"}
    expected_settings: DshSettings


@router.post(
    "/dsh/desktop/configure", dependencies=[authentication()], response_model=Result
)
async def configure_desktop(payload: DesktopConfigure) -> Result:
    """为所选桌面配置当前真寻接入项，并读取真实加载状态，不启动或重启桌面。"""
    from zhenxun.builtin_plugins.ai_chat._runner import dsh_settings

    settings = dsh_settings()
    if settings.transport != "desktop" or payload.expected_settings != settings:
        raise HTTPException(
            409, detail={"message": "桌面连接配置已变化，请刷新后重试。"}
        )
    status = await DshRuntime.desktop_connection(settings, "configure")
    profile = status.get("desktop_profile") or {}
    if profile.get("state") != "current":
        raise HTTPException(
            409, detail={"message": profile.get("reason") or status["reason"]}
        )
    return await _with_sessions(settings, status)


async def _with_sessions(settings: DshSettings, status: dict) -> Result:
    from zhenxun.services.ai.run import shared_agent
    from zhenxun.services.ai.run.dsh_control import DshControl

    clients = {}
    try:
        status["sessions"] = list(
            DshSessions.for_settings(settings)._read()["owners"].values()
        )
        from zhenxun.services.ai.run.session import session_manager

        for item in status["sessions"]:
            reason, label, actions = (
                await DshControl.inspect(settings, item, item["mode"], clients=clients)
                if status.get("connected")
                else ("offline", "宿主不可达，请先连接", [])
            )
            item.update(
                reason_code=reason,
                allowed_actions=actions,
                shared=item["owner"] == shared_agent.OWNER,
            )
            run_id = (item.get("inflight") or {}).get("run_id")
            active = session_manager.runs.get(run_id)
            item["local_running"] = bool(active and not active[1].done())
            item["stop_state_label"] = label
        status["mapping_trusted"] = True
    except Exception:
        status["sessions"] = []
        status["mapping_trusted"] = False
        status["reason"] = "会话映射损坏或不可读取，已阻止新运行。"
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
        raise HTTPException(409, detail={"message": "当前未选择 SDK 模式。"})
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
                    409, detail={"message": "宿主代际已变化，请刷新后确认。"}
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


@router.post("/dsh/authorize")
async def authorize_desktop(payload: DshAuthorization, request: Request) -> dict:
    """桌面工具使用单轮短期凭据；不接受前端 JWT 代替执行归属。"""
    try:
        if (
            request.client is None
            or not ipaddress.ip_address(request.client.host).is_loopback
        ):
            raise ValueError
        header = request.headers.get("Authorization", "")
        if not header.startswith("Bearer ") or len(header) > 100:
            raise ValueError
        return await DshRuntime.authorize(header[7:], payload.model_dump())
    except (Exception, asyncio.CancelledError) as exc:
        raise HTTPException(403, detail={"code": "dsh_execution_denied"}) from exc


def local_dsh_token(request: Request) -> str:
    """读取本机守卫请求的运行凭据。"""
    header = request.headers.get("Authorization", "")
    if (
        not request.client
        or request.client.host not in {"127.0.0.1", "::1"}
        or not header.startswith("Bearer ")
        or not header.isascii()
        or len(header) > 100
    ):
        raise HTTPException(403, detail="dsh_tool_denied")
    return header[7:]


class DshManifest(BaseModel):
    sessionId: str = Field(min_length=1, max_length=128)
    runId: str = Field(min_length=1, max_length=64)
    requestId: str = Field(min_length=1, max_length=64)
    definitions: dict[str, dict]
    nativeSearch: bool = Field(strict=True)


@router.post("/dsh/manifest")
async def dsh_manifest(payload: DshManifest, request: Request) -> dict:
    """只接受本机守卫对本轮工具注册结果的确认。"""
    from zhenxun.services.ai.run.dsh_tools import owned_bridge

    token = local_dsh_token(request)
    try:
        _, bridge = owned_bridge(token, payload)
        instructions = bridge.confirm(payload.definitions, payload.nativeSearch)
        return {
            "instructions": instructions,
            "userData": bridge.confirmed_data(instructions),
        }
    except PermissionError as exc:
        raise HTTPException(403, detail="dsh_manifest_denied") from exc


class DshToolCall(BaseModel):
    sessionId: str = Field(min_length=1, max_length=128)
    runId: str = Field(min_length=1, max_length=64)
    requestId: str = Field(min_length=1, max_length=64)
    callId: str = Field(min_length=1, max_length=180)
    name: str = Field(min_length=1, max_length=128)
    arguments: dict
    replyProtocol: int = Field(default=0, ge=0, le=1)


@router.post("/dsh/tool")
async def dsh_tool(payload: DshToolCall, request: Request) -> dict:
    """仅接受本机执行器持本轮凭据发起的工具调用。"""
    from zhenxun.services.ai.run.dsh_tools import invoke_bridge

    token = local_dsh_token(request)
    try:
        return await invoke_bridge(token, payload)
    except asyncio.CancelledError as exc:
        raise HTTPException(409, detail="dsh_tool_cancelled") from exc
    except PermissionError as exc:
        raise HTTPException(403, detail="dsh_tool_denied") from exc
    except Exception as exc:
        logger.warning(f"DSH 工具调用未完成: {type(exc).__name__}", "WebUi")
        raise HTTPException(409, detail="dsh_tool_failed") from exc
