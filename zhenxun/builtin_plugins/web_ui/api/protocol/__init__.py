import asyncio

from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse
import nonebot
from nonebot.adapters import Bot

from zhenxun.adapters.qq_official.config import QQOfficialConfig
from zhenxun.adapters.qq_official.diagnostics import (
    connection_diagnostic,
    public_identity,
    safe_avatar_url,
    update_public_identity,
)
from zhenxun.configs.config import BotConfig
from zhenxun.services.log import logger

from ...base_model import Result
from ...config import AVA_URL
from ...utils import authentication, webui_platform
from .configuration import router as configuration_router
from .model import (
    ProtocolConnection,
    ProtocolQQBotStatus,
    ProtocolQQError,
    ProtocolStatus,
)
from .presentation import drain_presentation_tasks
from .presentation import router as presentation_router
from .presentation_editor import router as presentation_editor_router
from .qq_registration import router as qq_registration_router
from .qq_superuser import router as qq_superuser_router

router = APIRouter(prefix="/protocol")
router.include_router(configuration_router)
router.include_router(qq_registration_router)
router.include_router(qq_superuser_router)
router.include_router(presentation_router)
router.include_router(presentation_editor_router)
nonebot.get_driver().on_shutdown(drain_presentation_tasks)


def _self_info(bot: Bot | None):
    """读取适配器已就绪的登录资料。"""
    try:
        return getattr(bot, "self_info", None)
    except Exception:
        return None


def _connection(bot: Bot) -> ProtocolConnection:
    """读取当前连接的公开资料，不请求平台。"""
    platform = webui_platform(bot)
    runtime_id = str(bot.self_id)
    info = _self_info(bot)
    nickname = getattr(info, "username", None)
    avatar = safe_avatar_url(getattr(info, "avatar", None))
    if platform == "onebot_v11":
        avatar = AVA_URL.format(runtime_id)
    elif platform == "qq_official" and (cached := public_identity(runtime_id)):
        bot_id = getattr(info, "id", None)
        if not bot_id or not cached.bot_id or cached.bot_id == str(bot_id):
            nickname = cached.username or nickname
            avatar = cached.avatar_url or avatar
    return ProtocolConnection(
        self_id=runtime_id,
        adapter=str(bot.adapter.get_name()),
        platform=platform,
        nickname=str(nickname) if nickname else None,
        avatar_url=avatar,
    )


async def read_connection(bot: Bot, *, refresh_qq: bool = False) -> ProtocolConnection:
    """刷新账号展示资料，不拉取群友列表或修改协议登录身份。"""
    record = _connection(bot)
    try:
        if record.platform == "onebot_v11":
            login = await asyncio.wait_for(bot.get_login_info(), timeout=2)
            if (
                isinstance(login, dict)
                and str(login.get("user_id", bot.self_id)) == record.self_id
            ):
                name = login.get("nickname")
                if isinstance(name, str) and name.strip():
                    record.nickname = name.strip()
        elif record.platform == "qq_official" and refresh_qq:
            info = await asyncio.wait_for(bot.me(), timeout=2)
            if (
                nonebot.get_bots().get(record.self_id) is bot
                and info.id
                and str(info.id) == str(getattr(_self_info(bot), "id", ""))
                and info.username
            ):
                identity = update_public_identity(
                    record.self_id,
                    bot_id=info.id,
                    username=info.username,
                    avatar_url=info.avatar,
                )
                record.nickname = identity.username or record.nickname
                record.avatar_url = identity.avatar_url or record.avatar_url
    except Exception as error:
        logger.debug(f"账号公开资料刷新失败: {type(error).__name__}", "WebUi")
    return record


def build_protocol_status() -> ProtocolStatus:
    bots = nonebot.get_bots()
    connections = [_connection(bot) for bot in bots.values()]
    connections.sort(key=lambda item: (item.platform, item.self_id))
    qq_connections = {
        item.self_id: item for item in connections if item.platform == "qq_official"
    }
    qq_config = nonebot.get_plugin_config(QQOfficialConfig)
    platforms = {item.platform for item in connections}
    qq_bots: list[ProtocolQQBotStatus] = []
    if BotConfig.qq_adapter_load:
        for configured_bot in qq_config.qq_bots:
            app_id = str(configured_bot.id)
            account = qq_connections.get(app_id)
            self_info = _self_info(bots.get(app_id)) if account else None
            diagnostic = connection_diagnostic(app_id)
            cached_identity = public_identity(app_id)
            connected = account is not None
            error = (
                ProtocolQQError(**diagnostic.error.to_dict())
                if diagnostic and diagnostic.error
                else None
            )
            qq_bots.append(
                ProtocolQQBotStatus(
                    app_id=app_id,
                    bot_id=(
                        str(getattr(self_info, "id", "") or "")
                        or (cached_identity.bot_id if cached_identity else None)
                    ),
                    username=account.nickname
                    if account
                    else getattr(cached_identity, "username", None),
                    avatar_url=account.avatar_url
                    if account
                    else getattr(cached_identity, "avatar_url", None),
                    mode=("websocket" if configured_bot.use_websocket else "webhook"),
                    state=(
                        "connected"
                        if connected
                        else diagnostic.state
                        if diagnostic
                        else "connecting"
                    ),
                    connected=connected,
                    updated_at=diagnostic.updated_at if diagnostic else None,
                    error=error,
                )
            )
    return ProtocolStatus(
        onebot_v11_connected="onebot_v11" in platforms,
        qq_official_enabled=BotConfig.qq_adapter_load,
        qq_official_connected="qq_official" in platforms,
        telegram_enabled=BotConfig.telegram_adapter_load,
        telegram_connected=any(item.adapter == "Telegram" for item in connections),
        qq_webhook_mode=qq_config.qq_webhook_mode,
        qq_webhook_callback_url=(
            f"{qq_config.qq_webhook_public_base_url.rstrip('/')}/qq/webhook"
            if qq_config.qq_webhook_public_base_url
            else None
        ),
        connections=connections,
        qq_bots=qq_bots,
    )


@router.get(
    "/status",
    dependencies=[authentication()],
    response_model=Result[ProtocolStatus],
    response_class=JSONResponse,
    description="获取协议端连接状态",
)
async def _(request: Request, response: Response) -> Result[ProtocolStatus]:
    from zhenxun.services.onebot_endpoint import current_reverse_ws_diagnostic

    response.headers["Cache-Control"] = "no-store"
    status = build_protocol_status()
    status.onebot_endpoint = current_reverse_ws_diagnostic(request.url.hostname or "")
    from zhenxun.services.qq_ingress_state import read_ingress_state

    status.qq_webhook_ingress = (
        read_ingress_state()
        if status.qq_webhook_mode == "builtin_https" and status.qq_official_enabled
        else {"state": "unknown" if status.qq_official_enabled else "disabled"}
    )
    return Result.ok(status)
