from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
import contextlib
from datetime import datetime
from pathlib import Path
import time
import traceback
from typing import Any, Literal

import nonebot
from tortoise import Tortoise

from zhenxun.builtin_plugins.web_ui.api.configure.setup_access import setup_access
from zhenxun.builtin_plugins.web_ui.api.protocol import (
    build_protocol_status,
    read_connection,
)
from zhenxun.builtin_plugins.web_ui.security import authenticated_websocket_count
from zhenxun.configs.config import BotConfig
from zhenxun.services.cache import cache_config
from zhenxun.services.cache.config import CacheMode, normalize_cache_mode
from zhenxun.services.cache.runtime_cache import health_snapshot
from zhenxun.services.lifecycle import lifecycle_kernel
from zhenxun.services.log import logger
from zhenxun.services.message_load import is_db_unhealthy
from zhenxun.utils.time_utils import TimeUtils

from ..main.data_source import bot_live
from ..reply_status import cached_switch, current_reply
from .model import (
    RuntimeBotStatus,
    RuntimeGettingStarted,
    RuntimeIssue,
    RuntimeOverview,
    RuntimeProcessStatus,
    RuntimeProtocolStatus,
    RuntimeServiceStatus,
    RuntimeWebSocketStatus,
)

_PROBE_TTL_SECONDS = 30.0
_PROBE_TIMEOUT_SECONDS = 2.0
_STARTED_AT = time.monotonic()
_probe_results: tuple[RuntimeServiceStatus, RuntimeServiceStatus] | None = None
_probe_updated_at = 0.0
_probe_task: asyncio.Task[tuple[RuntimeServiceStatus, RuntimeServiceStatus]] | None = (
    None
)
_probe_lock = asyncio.Lock()

_probe_generation = 0
_probe_signature = None
_redis_client: Any = None
_probe_failures: dict[str, tuple[str, float, int]] = {}
_probes_stopped = False


def _cache_signature():
    return (
        cache_config.cache_mode,
        cache_config.redis_host,
        cache_config.redis_port,
        cache_config.redis_password,
    )


async def invalidate_probes(*, stopping: bool = False) -> None:
    """Release the WebUI-owned probe and invalidate results from the old config."""
    global _probe_generation, _probe_task, _probe_results, _redis_client
    global _probes_stopped, _probe_signature
    if stopping:
        _probes_stopped = True
    _probe_generation += 1
    task, _probe_task = _probe_task, None
    client, _redis_client = _redis_client, None
    _probe_results = None
    _probe_signature = _cache_signature()
    if task is not None and not task.done():
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    if client is not None:
        await asyncio.wait_for(client.aclose(), _PROBE_TIMEOUT_SECONDS)


def start_probes() -> None:
    """Allow probes for the active WebUI lifecycle."""
    global _probes_stopped
    _probes_stopped = False


def _record_probe(label: str, error: Exception | None) -> None:
    now = time.monotonic()
    previous = _probe_failures.get(label)
    if error is None:
        if previous:
            logger.info(f"WebUI {label}连接检查已恢复", "WebUi")
            _probe_failures.pop(label, None)
        return
    kind = type(error).__name__
    if previous is None or previous[0] != kind:
        from zhenxun.services.startup import _sanitize_diagnostic_text

        message = str(error)
        if cache_config.redis_password:
            message = message.replace(cache_config.redis_password, "[redacted]")
        message = _sanitize_diagnostic_text(message)
        frames = "\n".join(
            f"  {frame.filename}:{frame.lineno} in {frame.name}"
            for frame in traceback.extract_tb(error.__traceback__)
        )
        logger.warning(
            f"WebUI runtime {label} probe failed ({kind}): {message}\n{frames}",
            "WebUi",
        )
        _probe_failures[label] = (kind, now, 1)
    elif now - previous[1] >= 300:
        logger.warning(
            f"WebUI {label}连接检查仍失败 ({kind})，累计 {previous[2] + 1} 次", "WebUi"
        )
        _probe_failures[label] = (kind, now, 0)
    else:
        _probe_failures[label] = (kind, previous[1], previous[2] + 1)


def _version() -> str:
    path = Path("__version__")
    with contextlib.suppress(OSError):
        value = path.read_text(encoding="utf-8").strip()
        return value.replace("__version__:", "").strip() or "unknown"
    return "unknown"


async def _timed_probe(
    probe: Callable[[], Awaitable[bool | None]],
    *,
    label: str,
    ready_code: str,
    error_code: str,
    mode: str | None = None,
) -> RuntimeServiceStatus:
    started_at = time.perf_counter()
    try:
        if await asyncio.wait_for(probe(), timeout=_PROBE_TIMEOUT_SECONDS) is False:
            raise ConnectionError(f"{label}连接检查未通过")
    except Exception as error:
        _record_probe(label, error)
        return RuntimeServiceStatus(
            status="critical" if label == "数据库" else "warning",
            code=error_code,
            label=label,
            detail=f"{label}连接检查失败。",
            latency_ms=round((time.perf_counter() - started_at) * 1000),
            mode=mode,
        )
    _record_probe(label, None)
    return RuntimeServiceStatus(
        status="ok",
        code=ready_code,
        label=label,
        detail=f"{label}连接正常。",
        latency_ms=round((time.perf_counter() - started_at) * 1000),
        mode=mode,
    )


async def _probe_database() -> RuntimeServiceStatus:
    from zhenxun.services.db_context import database_ready

    if not database_ready():
        return RuntimeServiceStatus(
            status="warning",
            code="database_not_ready",
            label="数据库",
            detail="业务数据库尚未初始化，暂不探测连接。",
        )

    async def select_one() -> None:
        connection = Tortoise.get_connection("default")
        await connection.execute_query("SELECT 1")

    result = await _timed_probe(
        select_one,
        label="数据库",
        ready_code="database_ready",
        error_code="database_unavailable",
    )
    if is_db_unhealthy() and result.status == "ok":
        return RuntimeServiceStatus(
            status="warning",
            code="database_recovering",
            label="数据库",
            detail="数据库已响应，运行时仍处于恢复观察期。",
            latency_ms=result.latency_ms,
        )
    return result


def _runtime_cache_has_errors() -> bool:
    return any(item.get("last_error") for item in health_snapshot().values())


async def _probe_cache() -> RuntimeServiceStatus:
    global _redis_client
    try:
        mode = normalize_cache_mode(cache_config.cache_mode)
    except ValueError:
        return RuntimeServiceStatus(
            status="warning",
            code="cache_mode_invalid",
            label="缓存",
            detail="缓存模式无效，请检查 CACHE_MODE。",
        )
    if mode != CacheMode.REDIS:
        _record_probe("缓存", None)
    if mode == CacheMode.NONE:
        return RuntimeServiceStatus(
            status="ok",
            code="cache_disabled",
            label="缓存",
            detail="缓存模式为 NONE，运行时直接读取数据库。",
            mode=mode,
        )
    if mode == CacheMode.MEMORY:
        has_errors = _runtime_cache_has_errors()
        return RuntimeServiceStatus(
            status="warning" if has_errors else "ok",
            code="cache_runtime_error" if has_errors else "cache_memory_ready",
            label="缓存",
            detail=(
                "部分运行时缓存最近刷新失败。" if has_errors else "内存缓存运行正常。"
            ),
            mode=mode,
        )
    if not cache_config.redis_host:
        return RuntimeServiceStatus(
            status="warning",
            code="redis_host_missing",
            label="缓存",
            detail="Redis模式已启用，但未配置连接地址。",
            mode=mode,
        )

    if _redis_client is None:
        from redis.asyncio import Redis
        from redis.asyncio.retry import Retry
        from redis.backoff import NoBackoff

        _redis_client = Redis(
            host=cache_config.redis_host,
            port=cache_config.redis_port or 6379,
            password=cache_config.redis_password or None,
            decode_responses=True,
            socket_connect_timeout=_PROBE_TIMEOUT_SECONDS,
            socket_timeout=_PROBE_TIMEOUT_SECONDS,
            retry=Retry(NoBackoff(), 0),
            max_connections=1,
        )
    return await _timed_probe(
        _redis_client.ping,
        label="缓存",
        ready_code="redis_ready",
        error_code="redis_unavailable",
        mode=mode,
    )


async def _run_probes() -> tuple[RuntimeServiceStatus, RuntimeServiceStatus]:
    async def safe_probe(
        probe: Callable[[], Awaitable[RuntimeServiceStatus]],
        *,
        label: str,
        code: str,
        status: Literal["warning", "critical"],
    ) -> RuntimeServiceStatus:
        try:
            return await probe()
        except Exception as error:
            _record_probe(label, error)
            return RuntimeServiceStatus(
                status=status,
                code=code,
                label=label,
                detail=f"{label}状态暂时无法检查。",
            )

    database, cache = await asyncio.gather(
        safe_probe(
            _probe_database,
            label="数据库",
            code="database_probe_failed",
            status="critical",
        ),
        safe_probe(
            _probe_cache,
            label="缓存",
            code="cache_probe_failed",
            status="warning",
        ),
    )
    return database, cache


async def _get_probes(
    force: bool,
) -> tuple[RuntimeServiceStatus, RuntimeServiceStatus]:
    global _probe_results, _probe_task, _probe_updated_at, _probe_signature
    while True:
        async with _probe_lock:
            if _probes_stopped:
                raise asyncio.CancelledError
            signature = _cache_signature()
            if signature != _probe_signature:
                await invalidate_probes()
                _probe_signature = signature
            if (
                not force
                and _probe_results is not None
                and time.monotonic() - _probe_updated_at < _PROBE_TTL_SECONDS
            ):
                return _probe_results
            generation = _probe_generation
            if _probe_task is None:
                _probe_task = lifecycle_kernel.spawn_task(
                    "management:webui", _run_probes(), name="webui-dashboard-probe"
                )
            task = _probe_task
        try:
            results = await asyncio.shield(task)
        except asyncio.CancelledError:
            if (
                generation != _probe_generation
                and not _probes_stopped
                and not getattr(asyncio.current_task(), "cancelling", lambda: 0)()
            ):
                continue
            raise
        async with _probe_lock:
            if generation != _probe_generation or signature != _cache_signature():
                continue
            if _probe_task is task:
                _probe_results = results
                _probe_updated_at = time.monotonic()
                _probe_task = None
            return results


def _issue(
    code: str,
    severity: Literal["warning", "critical"],
    title: str,
    detail: str,
    action_label: str,
    action_route: str,
) -> RuntimeIssue:
    return RuntimeIssue(
        code=code,
        severity=severity,
        title=title,
        detail=detail,
        action_label=action_label,
        action_route=action_route,
    )


async def build_runtime_overview(force: bool = False) -> RuntimeOverview:
    database, cache = await _get_probes(force)
    from dotenv import dotenv_values

    from zhenxun.configs.environment import environment_file
    from zhenxun.services.runtime_config import runtime_environment_manager

    configured = next(
        (
            value
            for key, value in dotenv_values(environment_file()).items()
            if key.upper() == "CACHE_MODE"
        ),
        None,
    )
    try:
        configured = normalize_cache_mode(configured)
    except ValueError:
        configured = "INVALID"
    cache.configured_mode = configured
    cache.actual_mode = cache.mode
    cache.checked_at = datetime.fromtimestamp(
        time.time() - max(0, time.monotonic() - _probe_updated_at)
    ).isoformat()
    external = any(
        key.upper() == "CACHE_MODE"
        for key in runtime_environment_manager.external_values
    )
    cache.application_status = (
        "invalid"
        if configured == "INVALID"
        else "externally_overridden"
        if external and configured != cache.mode
        else "restart_pending"
        if "CACHE_MODE" in runtime_environment_manager.pending_keys
        else "applied"
        if configured == cache.mode
        else "unconfirmed"
    )
    driver_config = nonebot.get_driver().config
    protocol_error = False
    profiles = {}
    if force:
        try:
            connected = list(nonebot.get_bots().values())
            refreshed = await asyncio.gather(
                *(read_connection(bot, refresh_qq=True) for bot in connected),
                return_exceptions=True,
            )
            # 读取期间重连的账号不沿用上一条连接的回执。
            current = nonebot.get_bots()
            profiles = {
                (row.platform, row.self_id): row
                for bot, row in zip(connected, refreshed)
                if not isinstance(row, BaseException)
                and current.get(row.self_id) is bot
            }
        except Exception as error:
            logger.debug(f"账号资料暂不可用: {type(error).__name__}", "WebUi")
    try:
        protocol = build_protocol_status()
    except Exception as error:
        logger.warning("WebUI runtime protocol status probe failed", "WebUi", e=error)
        protocol_error = True
        protocol = None
    bots = []
    for item in protocol.connections if protocol else []:
        profile = profiles.get((item.platform, item.self_id), item)
        bots.append(
            RuntimeBotStatus(
                self_id=item.self_id,
                platform=item.platform,
                adapter=item.adapter,
                nickname=profile.nickname,
                ava_url=profile.avatar_url,
                connect_seconds=max(
                    0, int(time.time() - (bot_live.get(item.self_id) or time.time()))
                ),
            )
        )
    issues: list[RuntimeIssue] = []
    if database.status != "ok":
        issues.append(
            _issue(
                database.code,
                database.status,
                "数据库需要检查",
                database.detail,
                "查看数据与缓存",
                "/database",
            )
        )
    if cache.status != "ok":
        issues.append(
            _issue(
                cache.code,
                "warning",
                "缓存状态异常",
                cache.detail,
                "查看数据与缓存",
                "/database",
            )
        )
    if protocol_error:
        issues.append(
            _issue(
                "protocol_status_unavailable",
                "warning",
                "协议状态暂时不可用",
                "运行中心无法读取协议连接状态。",
                "重新检查",
                "/dashboard",
            )
        )
    elif not bots:
        issues.append(
            _issue(
                "protocol_not_connected",
                "warning",
                "尚无协议端连接",
                "真寻已启动，但当前没有机器人连接。",
                "配置协议端",
                "/protocol",
            )
        )
    elif (
        protocol and protocol.qq_official_enabled and not protocol.qq_official_connected
    ):
        issues.append(
            _issue(
                "qq_official_disconnected",
                "warning",
                "QQ官方机器人未连接",
                "QQ官方适配已启用，但当前未建立连接。",
                "查看协议状态",
                "/protocol",
            )
        )
    restart_pending = setup_access.state() == "restart_pending"
    if restart_pending:
        issues.append(
            _issue(
                "restart_pending",
                "warning",
                "配置等待重启",
                "已保存的运行配置需要重启后生效。",
                "查看系统状态",
                "/system",
            )
        )
    overall_status = "ok"
    if any(item.severity == "critical" for item in issues):
        overall_status = "critical"
    elif issues:
        overall_status = "warning"
    return RuntimeOverview(
        generated_at=TimeUtils.now(),
        overall_status=overall_status,
        process=RuntimeProcessStatus(
            version=_version(),
            uptime_seconds=max(0, int(time.monotonic() - _STARTED_AT)),
            restart_pending=restart_pending,
            listen_host=str(driver_config.host),
            listen_port=int(driver_config.port),
            log_level=str(driver_config.log_level),
        ),
        database=database,
        cache=cache,
        websocket=RuntimeWebSocketStatus(
            status="ok",
            active_connections=authenticated_websocket_count(),
            connection_limit=33,
        ),
        protocols=RuntimeProtocolStatus(
            available=not protocol_error,
            onebot_v11_connected=bool(protocol and protocol.onebot_v11_connected),
            qq_official_enabled=bool(protocol and protocol.qq_official_enabled),
            qq_official_connected=bool(protocol and protocol.qq_official_connected),
            qq_webhook_mode=(protocol.qq_webhook_mode if protocol else "external"),
            connection_count=len(protocol.connections) if protocol else 0,
        ),
        bots=bots,
        issues=issues,
        getting_started=_getting_started(driver_config),
    )


def _getting_started(driver_config) -> RuntimeGettingStarted:
    """仪表盘快速开始清单的完成情况

    参数:
        driver_config: NoneBot 驱动配置

    返回:
        RuntimeGettingStarted: 完成情况
    """
    enabled = cached_switch()
    reply = current_reply()
    superusers = bool(getattr(driver_config, "superusers", None)) or any(
        BotConfig.platform_superusers.values()
    )
    return RuntimeGettingStarted(
        ai_ready=enabled is True and reply.chat in ("configured", "ready"),
        ai_enabled=enabled,
        reply=reply,
        superusers=superusers,
        self_nickname=BotConfig.self_nickname,
    )


async def reset_probe_cache_for_tests() -> None:
    global _probe_signature, _probe_updated_at
    async with _probe_lock:
        await invalidate_probes(stopping=True)
        _probe_signature = None
        _probe_updated_at = 0.0
        _probe_failures.clear()
        start_probes()


__all__ = ["build_runtime_overview", "reset_probe_cache_for_tests"]
