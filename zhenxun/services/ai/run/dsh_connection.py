"""DSH 的本机回调与双向预检，不创建用户会话。"""

import asyncio
from contextlib import ExitStack
import hashlib
import json
import os
import secrets
import socket
import time
from typing import ClassVar

from fastapi import APIRouter, FastAPI, HTTPException, Request
from pydantic import BaseModel, Field
import uvicorn

from zhenxun.services.ai.core.exceptions import RunInterrupted
from zhenxun.services.log import logger

from .dsh import DshRuntime, DshUnavailable

callback_router = APIRouter()

# WHATWG Fetch 的禁用端口中可能落入系统非特权动态范围的部分。
_FETCH_BLOCKED_PORTS = {
    1719,
    1720,
    1723,
    2049,
    3659,
    4045,
    4190,
    5060,
    5061,
    6000,
    6566,
    *range(6665, 6670),
    6679,
    6697,
    10080,
}


def _bind_callback_socket() -> socket.socket:
    """为 SDK 和桌面守卫分配 Fetch 可访问的本机回调端口。"""
    with ExitStack() as rejected:
        for _ in range(8):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                sock.bind(("127.0.0.1", 0))
                port = sock.getsockname()[1]
            except BaseException:
                sock.close()
                raise
            if port >= 1024 and port not in _FETCH_BLOCKED_PORTS:
                return sock
            # 重选期间保留已拒绝的端口，避免系统立即再次分配同一端口。
            rejected.callback(sock.close)
    raise DshUnavailable("未能分配 Fetch 可用的本机回调端口，请检查系统动态端口范围。")


class DshAuthorization(BaseModel):
    sessionId: str = Field(max_length=128)
    runId: str = Field(max_length=64)
    revision: str = Field(min_length=1, max_length=128)
    mode: str = Field(max_length=32)
    tools: list[str] = Field(default_factory=list, max_length=64)
    tool: str | None = Field(default=None, max_length=128)
    model: dict | None = None
    scope: str | None = Field(default=None, max_length=32)
    requestId: str | None = Field(default=None, max_length=128)
    retry: int | None = Field(default=None, ge=1, le=16)
    authRetry: bool = False


@callback_router.post("/dsh/authorize")
async def authorize_desktop(payload: DshAuthorization, request: Request) -> dict:
    """桌面工具使用单轮短期凭据；不接受前端 JWT 代替执行归属。"""
    try:
        return await DshRuntime.authorize(
            local_dsh_token(request), payload.model_dump()
        )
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
    requestId: str = Field(min_length=1, max_length=128)
    definitions: dict[str, dict]
    nativeSearch: bool = False


@callback_router.post("/dsh/manifest")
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
    requestId: str = Field(min_length=1, max_length=128)
    callId: str = Field(min_length=1, max_length=180)
    name: str = Field(min_length=1, max_length=128)
    arguments: dict
    replyProtocol: int = Field(default=0, ge=0, le=10)


@callback_router.post("/dsh/tool")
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


class DshConnection:
    """两种宿主共用的回环入口和候选配置预检。"""

    _lock = asyncio.Lock()
    _checking = asyncio.Lock()
    _serving: asyncio.Task | None = None
    _startup: asyncio.Task | None = None
    _repair: asyncio.Task | None = None
    _repaired_at = float("-inf")
    REPAIR_COOLDOWN = 600
    """两次后台修复桌面接入的最短间隔（秒）"""
    RECHECK_DELAY = 2
    """自动重启后等待桌面加载接入组件的复查间隔（秒）"""
    _server = None
    _port = 0
    _closing = False
    _challenges: ClassVar[dict[str, dict]] = {}
    _last: ClassVar[dict] = {}

    @classmethod
    def port(cls) -> int:
        if not cls._port or not cls._serving or cls._serving.done():
            raise DshUnavailable("本机 DSH 回调未就绪。")
        return cls._port

    @classmethod
    async def listen(cls):
        """建立独立于管理端 TLS 和监听端口的私有回调，不接受代理头。"""
        from zhenxun.services.webui_http import _CompatServer

        async with cls._lock:
            if cls._closing:
                raise DshUnavailable("Bot 正在关闭，未建立连接。")
            if cls._serving and not cls._serving.done():
                return cls.port()
            app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
            app.include_router(callback_router, prefix="/zhenxun/api/ai")

            @app.post("/zhenxun/api/ai/dsh/check")
            async def confirm(request: Request):
                proof = cls._challenges.pop(local_dsh_token(request), None)
                if not proof:
                    raise HTTPException(403)
                return proof

            server = _CompatServer(
                uvicorn.Config(
                    app,
                    lifespan="off",
                    log_config=None,
                    access_log=False,
                    proxy_headers=False,
                    ws="none",
                    timeout_graceful_shutdown=2,
                )
            )
            sock = _bind_callback_socket()
            try:
                port = sock.getsockname()[1]
                task = asyncio.create_task(server.serve(sockets=[sock]))
                try:
                    while not server.started:
                        if task.done():
                            await task
                            raise DshUnavailable("本机回调未能启动。")
                        await asyncio.sleep(0.01)
                except BaseException:
                    server.should_exit = True
                    await asyncio.gather(task, return_exceptions=True)
                    raise
            except BaseException:
                sock.close()
                raise
            cls._server, cls._serving, cls._port = server, task, port
            return port

    @classmethod
    async def _challenge(cls, client, mode, transport):
        from .dsh import DSH_PATH, INTEGRATION

        token = secrets.token_urlsafe(32)
        args = {"port": cls.port(), "token": token, "mode": mode}
        proof = {"mode": mode, "proof": secrets.token_hex(24)}
        cls._challenges[token] = proof
        try:
            if transport == "sdk":
                result = await client.call(
                    "control", {"method": "checkConnection", "args": args}
                )
            else:
                challenge = secrets.token_hex(16)
                path = DSH_PATH / "checks" / (challenge + ".json")
                path.parent.mkdir(parents=True, exist_ok=True)
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                try:
                    with os.fdopen(fd, "w", encoding="utf8") as stream:
                        json.dump(
                            {
                                **args,
                                "pid": client.identity[0],
                                "expires": time.time() + 10,
                            },
                            stream,
                        )
                    await client.verify_process()
                    response = await client.http.post(
                        "/api/zhenxun/check", json={"challenge": challenge}, timeout=8
                    )
                    if response.status_code != 200:
                        if response.status_code == 404:
                            raise DshUnavailable(
                                "桌面握手接口未找到（HTTP 404），"
                                "请重启 DSH 桌面后重新点击配置并连接。",
                                {"category": "desktop_check_not_found"},
                            )
                        code = None
                        try:
                            code = (response.json() or {}).get("code")
                        except (ValueError, AttributeError):
                            pass
                        reasons = {
                            "unsupported_chat_model": (
                                "桌面当前默认模型不是官方 DeepSeek，"
                                "请在 DSH 桌面切换默认模型后重试。"
                            ),
                            "callback_unavailable": (
                                "桌面守卫无法连回真寻本机回调端口，"
                                "请检查本机回环网络。"
                            ),
                            "lease_expired": (
                                "桌面握手凭据已过期或归属进程已变化，请重试。"
                            ),
                        }
                        raise DshUnavailable(
                            reasons.get(
                                code,
                                "桌面守卫未完成本机回调，请检查已加载的接入配置。",
                            ),
                            {"category": code or "callback_rejected"},
                        )
                    result = response.json()
                finally:
                    path.unlink(missing_ok=True)
            revision = hashlib.sha256(INTEGRATION.read_bytes()).hexdigest()
            if result != {**proof, "revision": revision} or token in cls._challenges:
                raise DshUnavailable("DSH 守卫的双向回执与当前接入不符。")
        finally:
            cls._challenges.pop(token, None)

    @classmethod
    def last_check(cls, settings):
        """读取该配置最近一次主动核验，不代表宿主当前仍在线。"""
        row = cls._last.get(settings.model_dump_json())
        return dict(row) if row else None

    @classmethod
    async def verify(
        cls,
        settings,
        *,
        track_current=False,
        configure_desktop=True,
        allow_pending_reload=False,
    ):
        """核验候选传输、普通预设与已开启入口的 Agent，不请求模型。"""
        from zhenxun.builtin_plugins.ai_chat._sessions import Conversations

        from .dsh_control import DshControl
        from .dsh_sdk import SdkClient

        async with cls._checking:
            stage, method = "entry", "entries"
            receipt: dict = {"chat": False, "agent": None, "verified": False}
            record_result = False

            def current():
                if cls._closing:
                    raise DshUnavailable("Bot 正在关闭，未建立连接。")
                if track_current:
                    from zhenxun.builtin_plugins.ai_chat._runner import (
                        agent_runner,
                        dsh_settings,
                    )

                    if agent_runner() != "dsh" or settings != dsh_settings():
                        raise asyncio.CancelledError

            modes: tuple[str, ...] = ("chat",)
            rechecks = 0

            async def challenge(client, mode):
                nonlocal stage, method
                current()
                stage, method = mode, "checkConnection"
                await cls._challenge(client, mode, settings.transport)
                receipt[mode] = True

            def agent_failed(message: str) -> None:
                """共享 Agent 未通过核验时只记警告，不阻断普通聊天"""
                receipt["agent"] = False
                warning = f"共享 Agent 未通过核验：{message}"
                warnings = receipt.setdefault("warnings", [])
                if warning not in warnings:
                    warnings.append(warning)
                    logger.warning(warning, "dsh")

            async def reload(client, restarted: bool) -> str | None:
                """允许时重启桌面以加载新组件

                参数:
                    client: 桌面连接
                    restarted: 本次核验是否已重启过

                返回:
                    str | None: 已重启或需等待重启后的桌面加载组件时为 None，
                        否则为未重启的原因（未开启时为空）
                """
                nonlocal stage, method, rechecks
                if not settings.auto_restart:
                    return ""
                if restarted:
                    if rechecks >= 5:
                        return "重启后仍未加载最新组件"
                    rechecks += 1
                    await asyncio.sleep(cls.RECHECK_DELAY)
                    return None
                current()
                stage, method = "desktop", "restart"
                try:
                    await DshRuntime.restart_desktop(client, settings)
                except DshUnavailable as exc:
                    return exc.message
                return None

            async def desktop(restarted: bool) -> bool | None:
                """核验桌面一次

                参数:
                    restarted: 本次核验是否已重启过桌面

                返回:
                    bool | None: 通过为 True；已重启需重新核验为 False；
                        配置已写入、按调用方要求等待重启为 None
                """
                nonlocal stage, method
                stage, method = "desktop", "settings/describe"
                client = await DshControl.client(settings)
                try:
                    stage, method = "preset", "agentPresets/read"
                    status = await DshRuntime.desktop_connection(
                        settings,
                        "configure" if configure_desktop else "check",
                        client=client,
                    )
                    profile = status.get("desktop_profile") or {}
                    if not status.get("logged_in"):
                        raise DshUnavailable(status.get("reason") or "请先登录桌面。")
                    if not (
                        status.get("presets", {}).get("chat")
                        and profile.get("state") == "current"
                        and status.get("native_ready")
                    ):
                        if profile.get("state") != "current":
                            raise DshUnavailable(
                                profile.get("reason")
                                or status.get("chat_preset_issue")
                                or "桌面尚未加载当前转发组件，请检查配置后重试。"
                            )
                        if (issue := await reload(client, restarted)) is None:
                            return False
                        pending_msg = (
                            "桌面接入配置已写入磁盘，"
                            "但当前运行中的 DSH 桌面端尚未加载最新组件。"
                            "请重启 DSH 桌面端后再点击「配置并连接」或切换执行器。"
                            + (f"（未自动重启：{issue}）" if issue else "")
                        )
                        if allow_pending_reload:
                            receipt.update(
                                pending_desktop_reload=True,
                                stage="desktop",
                                method="reload",
                                reason=pending_msg,
                            )
                            return None
                        raise DshUnavailable(
                            pending_msg,
                            {
                                "stage": "desktop",
                                "method": "reload",
                                "category": "desktop_reload_required",
                            },
                        )
                    checked = modes
                    if "agent" in modes and not status.get("standard_ready"):
                        agent_failed("桌面未提供共享 Agent 所需的 standard 预设。")
                        checked = ("chat",)
                    for mode in checked:
                        try:
                            await challenge(client, mode)
                        except DshUnavailable as exc:
                            if exc.details.get("category") != "desktop_check_not_found":
                                if mode == "agent":
                                    agent_failed(exc.message)
                                    continue
                                raise
                            if (issue := await reload(client, restarted)) is None:
                                return False
                            pending_msg = (
                                f"{exc.message}（未自动重启：{issue}）"
                                if issue
                                else exc.message
                            )
                            if allow_pending_reload:
                                receipt.update(
                                    pending_desktop_reload=True,
                                    stage="desktop",
                                    method="reload",
                                    reason=pending_msg,
                                )
                                return None
                            if not issue:
                                raise
                            raise DshUnavailable(pending_msg, exc.details) from exc
                    return True
                finally:
                    await client.close()

            async def check():
                nonlocal stage, method, modes
                current()
                if await Conversations.agent_entries():
                    modes = ("chat", "agent")
                stage, method = "callback", "listen"
                await cls.listen()
                if settings.transport == "desktop":
                    restarted = False
                    while (result := await desktop(restarted)) is False:
                        restarted = True
                        receipt["desktop_restarted"] = True
                    if result is None:
                        return
                else:
                    for mode in modes:
                        current()
                        stage, method = mode, "initialize"
                        try:
                            client = await SdkClient.ensure(settings, mode)
                            try:
                                await challenge(client, mode)
                            finally:
                                await client.close()
                        except DshUnavailable as exc:
                            if mode != "agent":
                                raise
                            agent_failed(exc.message)
                current()
                receipt["verified"] = True

            try:
                await asyncio.wait_for(check(), 240 if settings.auto_restart else 100)
                record_result = True
            except (Exception, RunInterrupted) as exc:
                details = getattr(exc, "details", {})
                reason = (
                    exc.message
                    if isinstance(exc, DshUnavailable)
                    else "未收到有效回执，请检查宿主连接。"
                )
                receipt.update(
                    stage=details.get("stage", stage),
                    method=details.get("method", method),
                    category=details.get("category", type(exc).__name__),
                    reason=reason,
                )
                record_result = True
                raise DshUnavailable(reason, receipt.copy()) from exc
            finally:
                if record_result:
                    receipt["checked_at"] = int(time.time())
                    cls._last.pop(key := settings.model_dump_json(), None)
                    cls._last[key] = receipt
                    while len(cls._last) > 4:
                        cls._last.pop(next(iter(cls._last)))
            return receipt.copy()

    @classmethod
    def start(cls, *, context=None):
        """等待 Bot 启动完毕后，仅预检选中的 DSH，不阻塞其他插件。"""
        from zhenxun.builtin_plugins.ai_chat._runner import agent_runner, dsh_settings
        from zhenxun.services.plugin_policy import plugin_policy_service
        from zhenxun.services.startup import startup_coordinator

        async def warmup():
            try:
                if (
                    await startup_coordinator.wait_final_available()
                    and agent_runner() == "dsh"
                    and (await plugin_policy_service.global_state())["switches"].get(
                        "ai_chat"
                    )
                ):
                    settings = dsh_settings()
                    await cls.verify(
                        settings,
                        track_current=True,
                        configure_desktop=settings.transport == "desktop"
                        and settings.auto_restart,
                    )
            except (Exception, RunInterrupted) as exc:
                details = getattr(exc, "details", {})
                logger.warning(
                    f"DSH 启动预检未完成：{details.get('stage', 'startup')}/"
                    f"{details.get('method', '-')}："
                    f"{getattr(exc, 'message', type(exc).__name__)}",
                    "dsh",
                )

        cls._closing = False
        if not cls._startup or cls._startup.done():
            if context is not None and hasattr(context, "spawn_task"):
                cls._startup = context.spawn_task(
                    warmup(), name="dsh-startup-verify", degrade_on_error=False
                )
            else:
                cls._startup = asyncio.create_task(warmup())

    @classmethod
    def repair(cls) -> None:
        """运行中发现桌面未加载当前接入组件时，在后台重新写入配置并按需重启桌面"""
        from zhenxun.builtin_plugins.ai_chat._runner import agent_runner, dsh_settings

        settings = dsh_settings()
        if (
            cls._closing
            or not settings.auto_restart
            or settings.transport != "desktop"
            or agent_runner() != "dsh"
            or (cls._repair and not cls._repair.done())
            or time.monotonic() - cls._repaired_at < cls.REPAIR_COOLDOWN
        ):
            return
        cls._repaired_at = time.monotonic()

        async def run():
            try:
                receipt = await cls.verify(
                    settings, track_current=True, configure_desktop=True
                )
                if receipt.get("desktop_restarted"):
                    logger.info("DSH 桌面已自动重新加载接入组件", "dsh")
            except (Exception, RunInterrupted) as exc:
                logger.warning(
                    f"DSH 桌面接入自动修复未完成："
                    f"{getattr(exc, 'message', type(exc).__name__)}",
                    "dsh",
                )

        cls._repair = asyncio.create_task(run())

    @classmethod
    async def close(cls):
        """撤销启动预检并释放本轮生命周期的回调入口。"""
        cls._closing = True
        for task in (cls._startup, cls._repair):
            if task:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        cls._startup = cls._repair = None
        async with cls._lock:
            if cls._server and cls._serving:
                cls._server.should_exit = True
                await asyncio.gather(cls._serving, return_exceptions=True)
            cls._server = cls._serving = None
            cls._port = 0
            cls._challenges.clear()
            cls._last.clear()
