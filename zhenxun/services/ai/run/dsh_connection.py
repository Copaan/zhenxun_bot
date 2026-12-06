"""DSH 的本机回调与双向预检，不创建用户会话。"""

import asyncio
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
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                sock.bind(("127.0.0.1", 0))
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
        row = cls._last.get(settings.transport)
        return dict(row[1]) if row and row[0] == settings else None

    @classmethod
    async def verify(
        cls,
        settings,
        *,
        startup=False,
        configure_desktop=True,
        enforce_entries=True,
        allow_pending_reload=False,
    ):
        """核验候选传输、普通预设与已启用的 Agent，不请求模型。"""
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
                if startup:
                    from zhenxun.builtin_plugins.ai_chat._runner import (
                        agent_runner,
                        dsh_settings,
                    )

                    if agent_runner() != "dsh" or settings != dsh_settings():
                        raise asyncio.CancelledError

            async def entries():
                if not enforce_entries or settings.allow_tools:
                    return
                active = await Conversations.agent_entries()
                if active:
                    console_count = sum(
                        1 for s in active if s.startswith("webui_entry:")
                    )
                    qq_count = len(active) - console_count
                    parts = []
                    if console_count:
                        parts.append(f"{console_count} 个控制台入口")
                    if qq_count:
                        parts.append(f"{qq_count} 个聊天入口")
                    summary = "、".join(parts)
                    warning = (
                        f"已有共享 Agent 入口（{summary}），但未开启"
                        "「允许共享 Agent 使用 DSH 原生工具」，普通聊天仍可正常连接。"
                    )
                    warnings = receipt.setdefault("warnings", [])
                    if warning not in warnings:
                        warnings.append(warning)
                        logger.warning(warning, "dsh")

            modes = ("chat", "agent") if settings.allow_tools else ("chat",)

            async def challenge(client, mode):
                nonlocal stage, method
                current()
                stage, method = mode, "checkConnection"
                await cls._challenge(client, mode, settings.transport)
                receipt[mode] = True

            async def check():
                nonlocal stage, method
                current()
                await entries()
                stage, method = "callback", "listen"
                await cls.listen()
                if settings.transport == "desktop":
                    stage, method = "desktop", "settings/describe"
                    client = await DshControl.client(settings)
                    try:
                        stage, method = "preset", "agentPresets/read"
                        action = (
                            "configure"
                            if (configure_desktop and not startup)
                            else "check"
                        )
                        status = await DshRuntime.desktop_connection(
                            settings, action, client=client
                        )
                        profile = status.get("desktop_profile") or {}
                        if not status.get("logged_in"):
                            raise DshUnavailable(
                                status.get("reason") or "请先登录桌面。"
                            )
                        if not (
                            status.get("presets", {}).get("chat")
                            and profile.get("state") == "current"
                            and status.get("native_ready")
                        ):
                            if profile.get("state") == "current":
                                pending_msg = (
                                    "桌面接入配置已写入磁盘，"
                                    "但当前运行中的 DSH 桌面尚未加载最新组件。"
                                    "请重启 DSH 桌面后再点击连接或切换执行器。"
                                )
                                if allow_pending_reload:
                                    receipt.update(
                                        pending_desktop_reload=True,
                                        stage="desktop",
                                        method="reload",
                                        reason=pending_msg,
                                    )
                                    return
                                raise DshUnavailable(
                                    pending_msg,
                                    {
                                        "stage": "desktop",
                                        "method": "reload",
                                        "category": "desktop_reload_required",
                                    },
                                )
                            raise DshUnavailable(
                                profile.get("reason")
                                or status.get("chat_preset_issue")
                                or "桌面尚未加载当前转发组件，请检查配置后重试。"
                            )
                        if settings.allow_tools and not status.get("standard_ready"):
                            raise DshUnavailable(
                                "桌面未提供共享 Agent 所需的 standard 预设。"
                            )
                        for mode in modes:
                            await challenge(client, mode)
                    finally:
                        await client.close()
                else:
                    for mode in modes:
                        current()
                        stage, method = mode, "initialize"
                        client = await SdkClient.ensure(settings, mode)
                        try:
                            await challenge(client, mode)
                        finally:
                            await client.close()
                stage, method = "entry", "entries"
                await entries()
                current()
                receipt["verified"] = True

            try:
                await asyncio.wait_for(check(), 100)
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
                    cls._last[settings.transport] = settings, receipt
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
                    await cls.verify(
                        dsh_settings(), startup=True, configure_desktop=False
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
    async def close(cls):
        """撤销启动预检并释放本轮生命周期的回调入口。"""
        cls._closing = True
        if cls._startup:
            cls._startup.cancel()
            await asyncio.gather(cls._startup, return_exceptions=True)
            cls._startup = None
        async with cls._lock:
            if cls._server and cls._serving:
                cls._server.should_exit = True
                await asyncio.gather(cls._serving, return_exceptions=True)
            cls._server = cls._serving = None
            cls._port = 0
            cls._challenges.clear()
            cls._last.clear()
