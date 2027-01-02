"""WebUI 回复执行器状态。只读配置和最近的核验结果，不启动宿主或请求模型。"""

from zhenxun.services.ai.run.reply_status import ReplyStatus, recent_dsh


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


def current_reply(*, include_models: bool = False) -> ReplyStatus:
    """读取当前执行器的配置或近期摘要，不把模型配置当作实际调用成功。"""
    from zhenxun.configs.config import Config

    runner = Config.get_config("ai_chat", "AGENT_RUNNER", "local")
    if runner == "dsh":
        from zhenxun.services.ai.run.dsh import DshSettings

        try:
            return recent_dsh(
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
