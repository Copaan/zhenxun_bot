"""实例 Agent 的稳定归属，以及接管会话前的本地运行证据。"""

import asyncio
import hashlib
import weakref

SCENE = "ai_chat:instance:personal:shared"
OWNER = hashlib.sha256(SCENE.encode()).hexdigest()
_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()


def mapping_lock(transport: str):
    """串行处理同一原生执行端的共享映射和清理。"""
    return _locks.setdefault(transport, asyncio.Lock())


async def last_activity(session_id: str) -> float:
    """读取最近一次确认可见的助手消息时间，不把重命名、失败或新建算作对话。"""
    from zhenxun.models.ai_chat_message import AIChatMessage

    rows = AIChatMessage.filter(
        session_id=session_id, role="assistant", is_summary=False
    )
    before = None
    latest = 0.0
    while True:
        batch = (
            await (rows.filter(id__lt=before) if before is not None else rows)
            .order_by("-id")
            .limit(64)
            .values("id", "metadata", "created_at")
        )
        for row in batch:
            meta = row["metadata"] or {}
            if meta.get("chat_settled") and meta.get("chat_visible"):
                latest = row["created_at"].timestamp()
                break
        if latest or len(batch) < 64:
            break
        before = batch[-1]["id"]
    from zhenxun.models.ai_agent_run import AIAgentRun

    runs = AIAgentRun.filter(
        session_id=session_id,
        source__in=["qq", "webui"],
        status__in=["ok", "partial"],
    )
    if latest:
        from datetime import datetime, timezone

        runs = runs.filter(created_at__gt=datetime.fromtimestamp(latest, timezone.utc))
    async for row in runs.only("details", "created_at").order_by("-created_at"):
        if (row.details or {}).get("delivery", {}).get("status") in {"sent", "partial"}:
            return row.created_at.timestamp()
    return latest


def check_live(*ids: str, shared: bool = True, context=None) -> None:
    """核验本地排队、执行和投递，不取消另一入口的请求。"""
    from .session import session_manager

    for active, task in session_manager.runs.values():
        if (
            active is not context
            and task
            and not task.done()
            and (
                active.session_id in ids
                or (shared and active.state.get("_personal_scene") == SCENE)
            )
        ):
            raise ValueError("共享 Agent 仍有运行或排队输入，请等待本轮结束。")


async def check_receipts(*ids: str, context=None, protect_history=False) -> None:
    """接续只核验在途运行；破坏性管理操作另外保护未决的历史结果。"""
    from zhenxun.models.ai_agent_run import AIAgentRun

    if not any(ids):
        return
    rows = AIAgentRun.filter(session_id__in={value for value in ids if value})
    if context is not None:
        rows = rows.exclude(run_id=context.run.run_id)
    if await rows.filter(
        status__in=[
            "queued",
            "running",
            "delivering",
            "settling",
            "stopping",
        ]
    ).exists():
        raise ValueError("共享 Agent 有排队、执行或投递中的运行，请稍后再试。")
    if protect_history and (
        await rows.filter(status="unknown").exists()
        or any(
            (details or {}).get("external_result") == "unknown"
            for details in await rows.filter(status="interrupted").values_list(
                "details", flat=True
            )
        )
    ):
        raise ValueError("会话还有未核验的运行收据，未切换或重放。")
