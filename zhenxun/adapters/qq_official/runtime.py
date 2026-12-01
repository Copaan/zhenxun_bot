from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any

from zhenxun.utils.manager.priority_manager import PriorityLifecycle

from .cache import clear_qq_official_caches
from .models import QQWebhookReceipt

RECEIPT_CLEANUP_INTERVAL = 60 * 60
RECEIPT_CLEANUP_BATCH = 1000

_cleanup_task: asyncio.Task[None] | None = None
_adapters: set[Any] = set()
_database_ready = False
_connection_lock: asyncio.Lock | None = None
_connection_task: asyncio.Task | None = None
_admission_tasks: dict[int, asyncio.Task[None]] = {}
_generation: object | None = None
_context = None
_connecting: set[Any] = set()
_cleanup_lock = asyncio.Lock()
_stopping: tuple[object, asyncio.Task] | None = None


def database_ready() -> bool:
    return _database_ready


def register_adapter_runtime(adapter: object) -> None:
    _adapters.add(adapter)


def unregister_adapter_runtime(adapter: object) -> None:
    _adapters.discard(adapter)
    _connecting.discard(adapter)


async def connect_prepared_adapter(adapter: object) -> None:
    """接入适配器中已准备好的 Bot，运行时未就绪时在后台等待就绪后再接入

    参数:
        adapter: QQ 官方适配器
    """
    global _connection_lock, _connection_task
    from zhenxun.services.startup import startup_coordinator

    generation = _generation
    if not _database_ready:
        return
    admitted = await startup_coordinator.wait_bot_admission(0)
    if not _database_ready or generation is not _generation or adapter not in _adapters:
        return
    if not admitted:
        _wait_admission(adapter)
        return
    if _connection_lock is None:
        _connection_lock = asyncio.Lock()
    async with _connection_lock:
        if (
            not _database_ready
            or generation is not _generation
            or adapter not in _adapters
        ):
            return
        connect = getattr(adapter, "connect_prepared_bots", None)
        if callable(connect):
            _connecting.add(adapter)
            task = (
                _context.spawn_task(
                    connect(), name="qq-official-connect", degrade_on_error=False
                )
                if _context is not None
                else asyncio.create_task(connect())
            )
            _connection_task = task
            try:
                await task
            finally:
                if _connection_task is task:
                    _connection_task = None


def _wait_admission(adapter: object) -> None:
    """后台等待运行时就绪后接入适配器的 Bot，同一适配器只保留一个等待任务

    参数:
        adapter: QQ 官方适配器
    """
    from zhenxun.services.startup import startup_coordinator

    key = id(adapter)
    task = _admission_tasks.get(key)
    if task is not None and not task.done():
        return

    generation = _generation

    async def wait() -> None:
        await startup_coordinator.wait_bot_admission(None)
        if generation is _generation and _database_ready:
            await connect_prepared_adapter(adapter)

    spawn = _context.spawn_task if _context is not None else asyncio.create_task
    task = spawn(wait(), name="qq-official-admission")
    _admission_tasks[key] = task
    task.add_done_callback(
        lambda done: _admission_tasks.pop(key, None)
        if _admission_tasks.get(key) is done
        else None
    )


async def cleanup_expired_receipts() -> int:
    rows = (
        await QQWebhookReceipt.filter(expires_at__lte=datetime.now(timezone.utc))
        .limit(RECEIPT_CLEANUP_BATCH)
        .values_list("id", flat=True)
    )
    if not rows:
        return 0
    return await QQWebhookReceipt.filter(id__in=rows).delete()


async def _drain_expired_receipts() -> None:
    deleted = await cleanup_expired_receipts()
    while deleted >= RECEIPT_CLEANUP_BATCH:
        deleted = await cleanup_expired_receipts()


async def _cleanup_loop() -> None:
    while True:
        await asyncio.sleep(RECEIPT_CLEANUP_INTERVAL)
        await _drain_expired_receipts()


@PriorityLifecycle.on_startup(
    priority=2,
    component_id="runtime:qq_official",
    depends_on=("management:database",),
    pass_context=True,
    # 单个平台适配器出问题不应让整个 runtime 阶段失败、把 worker 打回
    # management/setup_only（那会连带关掉其它平台的入口）。降级即可，
    # 原因会记进 degraded_reasons 供 WebUI 展示。
    failure_policy="degrade",
)
async def start_qq_official_runtime(context=None) -> None:
    global _cleanup_task, _database_ready, _generation, _context, _stopping
    if _stopping and not _stopping[1].done():
        await asyncio.shield(_stopping[1])
    async with _cleanup_lock:
        if _generation is not None:
            raise RuntimeError("QQ 官方运行时已启动")
        generation = object()
        if context is not None:
            context.add_finalizer(_stop_generation, generation)
        _generation, _context, _database_ready = generation, context, False
        _stopping = None
    try:
        await _drain_expired_receipts()
        if _generation is not generation or _stopping is not None:
            return
        _database_ready = True
        for adapter in tuple(_adapters):
            if generation is not _generation:
                break
            await connect_prepared_adapter(adapter)
        if _generation is generation:
            spawn = context.spawn_task if context is not None else asyncio.create_task
            _cleanup_task = spawn(_cleanup_loop(), name="qq-official-receipt-cleanup")
    except BaseException:
        await _stop_generation(generation)
        raise


@PriorityLifecycle.on_shutdown(priority=40, component_id="runtime:qq_official")
async def stop_qq_official_runtime() -> None:
    await _stop_generation(_generation or (_stopping and _stopping[0]))


async def _stop_generation(generation) -> None:
    """撤销本代准入并清理其任务与分发器，保留适配器注册。"""
    global _database_ready, _stopping
    if _stopping and _stopping[0] is generation:
        await asyncio.shield(_stopping[1])
    elif generation is not None and _generation is generation:
        _database_ready = False
        _stopping = generation, asyncio.create_task(_cleanup_generation(generation))
        await asyncio.shield(_stopping[1])


async def _cleanup_generation(generation) -> None:
    global _cleanup_task, _connection_lock, _database_ready, _generation, _context
    async with _cleanup_lock:
        if generation is None or generation is not _generation:
            return
        _database_ready = False
        _generation = _context = None
        waiting = list(_admission_tasks.values())
        _admission_tasks.clear()
        if _connection_task is not None:
            waiting.append(_connection_task)
        if _cleanup_task is not None:
            waiting.append(_cleanup_task)
            _cleanup_task = None
        for task in waiting:
            task.cancel()
        await asyncio.gather(*waiting, return_exceptions=True)
        async with _connection_lock or asyncio.Lock():
            results = await asyncio.gather(
                *(a._dispatcher.stop() for a in _connecting), return_exceptions=True
            )
            _connecting.clear()
        _connection_lock = None
        await clear_qq_official_caches()
        for result in results:
            if isinstance(result, BaseException):
                raise result


__all__ = [
    "cleanup_expired_receipts",
    "connect_prepared_adapter",
    "database_ready",
    "register_adapter_runtime",
    "start_qq_official_runtime",
    "stop_qq_official_runtime",
    "unregister_adapter_runtime",
]
