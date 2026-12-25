"""WebUI 回复执行器状态。只读配置和最近的核验结果，不启动宿主或请求模型。"""

from __future__ import annotations

import hashlib
import time
from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel

if TYPE_CHECKING:
    from zhenxun.services.ai.run.dsh import DshSettings

Capability = Literal[
    "configured", "ready", "on_demand", "blocked", "pending", "unknown"
]


class ReplyStatus(BaseModel):
    executor: Literal["local", "dsh", "unknown"]
    transport: Literal["desktop", "sdk"] | None = None
    chat: Capability = "unknown"
    agent: Capability = "unknown"
    connected: bool | None = None
    source: Literal["configuration", "verification", "inspection"] = "configuration"
    checked_at: float | None = None
    reason_code: str = ""
    reason: str = ""
    provider_count: int | None = None
    default_chat: str | None = None


# 只保留一次只读检查的能力摘要，不缓存会话、目录、账号或操作授权。
_last_inspection: tuple[str, ReplyStatus] | None = None
_FRESH_SECONDS = 300


def connection_revision(settings: DshSettings) -> str:
    """标识同一份运行配置和迁移状态，不在摘要中保存目录或地址。"""
    identity = f"{settings.migration_required}:{settings.model_dump_json()}"
    return hashlib.sha256(identity.encode()).hexdigest()


def cached_switch() -> bool | None:
    """读取与聊天准入相同的全局开关，缓存不可用时不发起数据库查询。"""
    from zhenxun.services.cache.runtime_cache import PluginInfoMemoryCache
    from zhenxun.services.db_context.write import (
        CachePublicationError,
        CacheUnavailable,
    )

    try:
        row = PluginInfoMemoryCache.peek_by_module("ai_chat")
    except (CachePublicationError, CacheUnavailable):
        return None
    if row is None:
        return None
    block = getattr(row.block_type, "value", row.block_type)
    return bool(row.status or block in {"GROUP", "PRIVATE"})


def _capability(value: object) -> Capability:
    return "ready" if value is True else "blocked" if value is False else "unknown"


def _inspect(settings: DshSettings, data: dict, started: float) -> ReplyStatus:
    state = ReplyStatus(
        executor="dsh",
        transport=settings.transport,
        source="inspection",
        checked_at=started,
    )
    connected = data.get("connected")
    state.connected = connected if isinstance(connected, bool) else None
    sdk = settings.transport == "sdk"
    if settings.migration_required:
        state.reason_code, state.reason = "migration", "请重新保存 DSH 连接配置"
    elif data.get("mapping_trusted") is False:
        state.reason_code, state.reason = "mapping", "会话绑定读取失败"
    elif state.connected is not True:
        state.reason_code = "disconnected" if connected is False else "unverified"
        state.reason = "宿主连接待确认" if sdk else "桌面连接待确认"
        if not sdk and connected is False:
            state.chat = state.agent = "blocked"
        return state
    elif sdk and data.get("handoff_phase") in ("automatic", "waiting"):
        state.reason_code = "handoff"
        state.reason = (
            "等待任务收尾"
            if data["handoff_phase"] == "waiting"
            else "下次运行自动更新宿主"
        )
        state.chat = state.agent = "pending"
        if data["handoff_phase"] == "automatic" and (
            pending := data.get("worker_pending")
        ):
            if "chat" not in pending:
                state.chat = (
                    "ready" if data.get("presets", {}).get("chat") else "on_demand"
                )
            if "agent" not in pending and not data.get("permission_pending"):
                state.agent = "ready" if data.get("native_ready") else "on_demand"
        return state
    elif data.get("restart_required") is True or (
        sdk and data.get("handoff_phase") == "manual"
    ):
        state.reason_code, state.reason = "restart", "请先重启旧宿主"
    elif sdk and data.get("handoff_phase") != "ready":
        state.reason_code, state.reason = "unverified", "宿主状态待确认"
        return state
    elif not sdk and (
        data.get("login_state") == "signed-out" or data.get("logged_in") is False
    ):
        state.reason_code, state.reason = "signed_out", "请先登录 DSH 桌面"
    elif not sdk and data.get("login_state") != "credential-stored":
        state.reason_code, state.reason = "login_unknown", "桌面登录状态待确认"
        return state
    else:
        presets = data.get("presets")
        if isinstance(presets, dict):
            state.chat = _capability(presets.get("chat"))
        state.agent = _capability(data.get("native_ready"))
        if sdk:
            if state.chat == "blocked":
                state.chat = "on_demand"
            if data.get("permission_pending") is True:
                state.agent = "pending"
            elif state.agent == "blocked":
                state.agent = "on_demand"
        elif state.agent == "ready":
            state.agent = _capability(data.get("standard_ready"))
        if state.chat == "blocked":
            state.reason_code, state.reason = "chat_preset", "普通聊天预设未就绪"
        elif state.chat == "unknown":
            state.reason_code, state.reason = "unverified", "聊天状态待确认"
        elif not sdk and data.get("native_ready") is True and state.agent == "blocked":
            state.reason_code, state.reason = "standard", "缺少新建 Agent 的标准预设"
        elif state.agent == "blocked":
            state.reason_code, state.reason = (
                "agent_preset",
                "Agent 预设或转发组件未就绪",
            )
        return state
    state.chat = state.agent = "blocked"
    return state


def _with_verification(state: ReplyStatus, check: dict | None) -> ReplyStatus:
    """只读探测不能证明守卫已完成回调，也不覆盖近期双向检查失败。"""
    if not check or time.time() - check["checked_at"] > _FRESH_SECONDS:
        return state
    if (
        state.transport == "desktop"
        and check.get("pending_desktop_reload") is True
        and (state.source == "verification" or state.chat == "ready")
    ):
        return state.model_copy(
            update={
                "chat": "pending",
                "agent": "pending",
                "reason_code": "desktop_reload",
                "reason": "请在桌面加载接入配置后重新验证连接",
            }
        )
    if check.get("verified") is not True and state.chat in ("ready", "on_demand"):
        return state.model_copy(
            update={
                "chat": "unknown",
                "agent": "unknown",
                "reason_code": "check_failed",
                "reason": "上次双向检查未通过，请重新连接",
            }
        )
    if check.get("agent") is False and state.agent == "ready":
        return state.model_copy(
            update={
                "agent": "unknown",
                "reason_code": state.reason_code or "agent_check_failed",
                "reason": state.reason or "共享 Agent 的双向检查未通过",
            }
        )
    return state


def inspect_reply(settings: DshSettings, data: dict, started: float) -> ReplyStatus:
    """转换只读宿主状态；较晚返回的旧请求不覆盖较新检查。"""
    from zhenxun.services.ai.run.dsh_connection import DshConnection

    global _last_inspection
    state = _inspect(settings, data, started)
    if not _last_inspection or started >= (_last_inspection[1].checked_at or 0):
        _last_inspection = connection_revision(settings), state
    return _with_verification(state, DshConnection.last_check(settings))


def _recent_dsh(settings: DshSettings) -> ReplyStatus:
    from zhenxun.services.ai.run.dsh_connection import DshConnection

    state = ReplyStatus(executor="dsh", transport=settings.transport)
    if settings.migration_required:
        return _inspect(settings, {}, time.time())
    if _last_inspection and _last_inspection[0] == connection_revision(settings):
        state = _last_inspection[1].model_copy()
    check = DshConnection.last_check(settings)
    if check and check["checked_at"] >= (state.checked_at or 0):
        state = ReplyStatus(
            executor="dsh",
            transport=settings.transport,
            source="verification",
            checked_at=check["checked_at"],
        )
        if check.get("verified") is True:
            state.chat = _capability(check.get("chat"))
            state.agent = _capability(check.get("agent"))
            if state.agent == "blocked":
                state.reason_code = "agent_check_failed"
                state.reason = "共享 Agent 的双向检查未通过"
        else:
            state.reason_code = "check_failed"
            state.reason = "上次双向检查未通过，请重新连接"
    if not state.checked_at:
        state.reason_code, state.reason = "unverified", "尚未检查连接"
    elif time.time() - state.checked_at > _FRESH_SECONDS:
        state.connected = None
        state.chat = state.agent = "unknown"
        state.reason_code, state.reason = "stale", "上次检查已过期"
    return _with_verification(state, check)


def current_reply(*, include_models: bool = False) -> ReplyStatus:
    """读取当前执行器的配置或近期摘要，不把模型配置当作实际调用成功。"""
    from zhenxun.configs.config import Config

    runner = Config.get_config("ai_chat", "AGENT_RUNNER", "local")
    if runner == "dsh":
        from zhenxun.services.ai.run.dsh import DshSettings

        try:
            return _recent_dsh(
                DshSettings(**(Config.get_config("ai_chat", "DSH") or {}))
            )
        except (TypeError, ValueError):
            return ReplyStatus(
                executor="dsh", reason_code="invalid", reason="请检查 DSH 配置"
            )
    if runner != "local":
        return ReplyStatus(
            executor="unknown", reason_code="invalid", reason="请检查回复执行器"
        )
    from zhenxun.services.ai.config import get_llm_config
    from zhenxun.services.ai.llm.manager import resolve_routes

    state = ReplyStatus(executor="local")
    try:
        config = get_llm_config()
        chat = config.default_models.chat
        if include_models:
            state.provider_count = sum(bool(p.api_keys) for p in config.providers)
            state.default_chat = chat
        if chat and resolve_routes(chat, "chat"):
            state.chat = state.agent = "configured"
        else:
            state.chat = "blocked"
            state.reason_code, state.reason = "model", "请配置默认对话模型"
    except Exception:
        state.reason_code, state.reason = "invalid", "请检查对话模型配置"
    return state
