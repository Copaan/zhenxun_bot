from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from dataclasses import dataclass, field
import time
from typing import Any

from zhenxun.services.db_context.utils import DbTiming
from zhenxun.services.lifecycle.deadline import (
    WORKER_SHUTDOWN_SECONDS,
    remaining_timeout,
    shutdown_budget,
)
from zhenxun.services.log import logger
from zhenxun.services.message_load import (
    should_pause_db_tasks,
    signal_db_unhealthy,
    signal_sqlite_damage,
)
from zhenxun.utils.manager.priority_manager import PriorityLifecycle

LOG_COMMAND = "LowPriorityWriter"

WriteBatch = Callable[[list[Any], str], Awaitable[None]]

_POLL_INTERVAL_SECONDS = 1.0
_DB_UNHEALTHY_SECONDS = 30.0


@dataclass(slots=True)
class LowPriorityWriterConfig:
    name: str
    write_batch: WriteBatch
    batch_size: int = 500
    trigger_size: int = 500
    max_retain: int = 10_000
    flush_interval_seconds: float = 60.0
    max_items_per_cycle: int = 1_000
    backoff_base_seconds: float = 30.0
    backoff_max_seconds: float = 600.0
    log_command: str = LOG_COMMAND


@dataclass(slots=True)
class _WriterState:
    config: LowPriorityWriterConfig
    buffer: deque[Any] = field(default_factory=deque)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    dropped: int = 0
    uncertain: int = 0
    last_drop_log_at: float = 0.0
    last_flush_at: float = field(default_factory=time.monotonic)
    failures: int = 0
    backoff_until: float = 0.0


_WRITERS: dict[str, _WriterState] = {}
_WORKER_TASK: asyncio.Task[None] | None = None
_WAKE_EVENT: asyncio.Event | None = None
_FLUSH_LOCK = asyncio.Lock()
_STOPPING = False
_LIFECYCLE_ACTIVE = False
_LIFECYCLE_CONTEXT: Any | None = None
_BATCH_TIMING: ContextVar[DbTiming | None] = ContextVar("batch_timing", default=None)


def batch_timing() -> DbTiming:
    """让单事务写入回调与当前刷盘批次共享结算结果，独立调用时使用本地计时。"""
    timing = _BATCH_TIMING.get() or DbTiming()
    timing.outcome = "not_started"
    return timing


def _wake() -> None:
    if _WAKE_EVENT is not None:
        _WAKE_EVENT.set()


def _ensure_worker() -> None:
    global _WAKE_EVENT, _WORKER_TASK
    if not _LIFECYCLE_ACTIVE or _STOPPING:
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    if _WAKE_EVENT is None:
        _WAKE_EVENT = asyncio.Event()
    if _WORKER_TASK is not None and not _WORKER_TASK.done():
        return
    _WORKER_TASK = (
        _LIFECYCLE_CONTEXT.spawn_task(_worker_loop(), name="low-priority-writer")
        if _LIFECYCLE_CONTEXT is not None
        else loop.create_task(_worker_loop(), name="low-priority-writer")
    )


def register_low_priority_writer(config: LowPriorityWriterConfig) -> None:
    """Register or update an append-only low-priority DB writer."""
    if config.batch_size <= 0:
        raise ValueError("batch_size must be positive")
    if config.trigger_size <= 0:
        raise ValueError("trigger_size must be positive")
    if config.max_retain <= 0:
        raise ValueError("max_retain must be positive")
    state = _WRITERS.get(config.name)
    if state is None:
        _WRITERS[config.name] = _WriterState(config=config)
    else:
        state.config = config
    _ensure_worker()


async def append_low_priority_record(name: str, record: Any) -> bool:
    """Append a record without doing DB work in the caller's hot path."""
    state = _WRITERS.get(name)
    if state is None:
        raise KeyError(f"low priority writer not registered: {name}")
    _ensure_worker()
    should_wake = False
    async with state.lock:
        if len(state.buffer) >= state.config.max_retain:
            state.buffer.popleft()
            state.dropped += 1
            _log_drop_if_needed(state)
        state.buffer.append(record)
        should_wake = (
            len(state.buffer) == 1 or len(state.buffer) >= state.config.trigger_size
        )
    if should_wake:
        _wake()
    return True


def _log_drop_if_needed(state: _WriterState) -> None:
    now = time.monotonic()
    if now - state.last_drop_log_at < 10.0:
        return
    state.last_drop_log_at = now
    logger.warning(
        f"{state.config.name} low priority buffer full, "
        f"dropped={state.dropped}, backlog={len(state.buffer)}",
        state.config.log_command,
    )


async def flush_low_priority_writer(
    name: str,
    reason: str,
    *,
    force: bool = False,
) -> int:
    state = _WRITERS.get(name)
    if state is None:
        return 0
    async with _FLUSH_LOCK:
        if _STOPPING:
            # 空闲回收等单队列请求不得越过停机轮转和剩余预算。
            return 0
        return await _flush_state(state, reason, force=force)


async def flush_all_low_priority_writers(
    reason: str,
    *,
    force: bool = False,
) -> int:
    total = 0
    draining = force and _STOPPING
    deadline = time.monotonic() + remaining_timeout(WORKER_SHUTDOWN_SECONDS)
    failed: set[str] = set()
    if draining and _FLUSH_LOCK.locked():
        await asyncio.wait_for(
            _FLUSH_LOCK.acquire(), max(0, deadline - time.monotonic())
        )
    else:
        await _FLUSH_LOCK.acquire()
    try:
        while True:
            before = total
            for name, state in list(_WRITERS.items()):
                if name in failed or not state.buffer:
                    continue
                if draining and (
                    time.monotonic() >= deadline
                    or not remaining_timeout(WORKER_SHUTDOWN_SECONDS)
                ):
                    return total
                total += await _flush_state(state, reason, force=force)
                if state.failures:
                    failed.add(name)
            # 后面的队列刷盘时，前面的队列可能又收到记录。失败批次不循环重试。
            if (
                not draining
                or total == before
                or not any(
                    state.buffer and name not in failed
                    for name, state in _WRITERS.items()
                )
            ):
                break
            await asyncio.sleep(0)
    finally:
        _FLUSH_LOCK.release()
    return total


def _next_wait() -> float | None:
    """距离下一次需要写入的秒数

    返回:
        float | None: 等待秒数，没有待写入数据时为 None
    """
    if should_pause_db_tasks():
        return _POLL_INTERVAL_SECONDS
    due = []
    for state in _WRITERS.values():
        if not state.buffer:
            continue
        if len(state.buffer) >= state.config.trigger_size:
            due.append(state.backoff_until)
        else:
            due.append(
                max(
                    state.backoff_until,
                    state.last_flush_at + state.config.flush_interval_seconds,
                )
            )
    if not due:
        return None
    return max(0.0, min(due) - time.monotonic())


async def _worker_loop() -> None:
    while not _STOPPING:
        event = _WAKE_EVENT
        timeout = _next_wait()
        if event is None:
            await asyncio.sleep(_POLL_INTERVAL_SECONDS if timeout is None else timeout)
        else:
            try:
                await asyncio.wait_for(event.wait(), timeout=timeout)
            except asyncio.TimeoutError:
                pass
            event.clear()
        if should_pause_db_tasks():
            continue
        async with _FLUSH_LOCK:
            for state in list(_WRITERS.values()):
                if _STOPPING:
                    return
                if _state_due_for_flush(state):
                    await _flush_state(state, "低优先队列")


def _state_due_for_flush(state: _WriterState) -> bool:
    if not state.buffer:
        return False
    now = time.monotonic()
    if now < state.backoff_until:
        return False
    return (
        len(state.buffer) >= state.config.trigger_size
        or now - state.last_flush_at >= state.config.flush_interval_seconds
    )


async def _flush_state(
    state: _WriterState,
    reason: str,
    *,
    force: bool = False,
) -> int:
    if not force:
        if should_pause_db_tasks():
            return 0
        if time.monotonic() < state.backoff_until:
            return 0
    written = 0
    batches = 0
    started = time.perf_counter()
    max_items = state.config.max_items_per_cycle if not force else float("inf")
    while written < max_items and (force or not _STOPPING):
        batch = await _take_batch(state)
        if not batch:
            break
        if not await _write_batch(state, batch, reason):
            break
        written += len(batch)
        batches += 1
        state.failures = 0
        state.backoff_until = 0.0
        state.last_flush_at = time.monotonic()
        # 每批结算完交还给外层轮转，并在下一批前重新判断关机预算。
        if _STOPPING:
            break
    if written:
        logger.debug(
            f"{reason}写入 {state.config.name} {written} 条, "
            f"batches={batches} backlog={len(state.buffer)} "
            f"elapsed={time.perf_counter() - started:.3f}s",
            state.config.log_command,
        )
    return written


async def _take_batch(state: _WriterState) -> list[Any]:
    batch: list[Any] = []
    async with state.lock:
        while state.buffer and len(batch) < state.config.batch_size:
            batch.append(state.buffer.popleft())
    return batch


async def _restore_batch(state: _WriterState, batch: list[Any]) -> None:
    if not batch:
        return
    async with state.lock:
        retain_count = max(state.config.max_retain - len(state.buffer), 0)
        restore_items = batch[-retain_count:] if retain_count else []
        for record in reversed(restore_items):
            state.buffer.appendleft(record)
        dropped = len(batch) - len(restore_items)
        if dropped:
            state.dropped += dropped
            _log_drop_if_needed(state)


async def _write_batch(state: _WriterState, batch: list[Any], reason: str) -> bool:
    """执行并结算单个批次，返回是否已确认写入。"""
    started = time.perf_counter()
    timing = DbTiming()
    token = _BATCH_TIMING.set(timing)
    try:
        await state.config.write_batch(batch, reason)
    except (Exception, asyncio.CancelledError) as exc:
        if timing.outcome != "committed":
            await _mark_failure(state, reason, exc, batch, started, timing)
            return False
        logger.warning(
            f"{reason}写入 {state.config.name} 已提交，后续处理异常 "
            f"batch={len(batch)} error={type(exc).__name__}",
            state.config.log_command,
        )
        if isinstance(exc, asyncio.CancelledError):
            raise
    finally:
        _BATCH_TIMING.reset(token)
    return True


async def _mark_failure(
    state: _WriterState,
    reason: str,
    exc: Exception | asyncio.CancelledError,
    batch: list[Any],
    started: float,
    timing: DbTiming,
) -> None:
    """仅恢复确定未写入的批次；无事务观测的回调保留原超时和取消语义。"""
    batch_size = len(batch)
    uncertain = timing.outcome == "unknown" or (
        timing.outcome is None
        and isinstance(
            exc, TimeoutError | asyncio.TimeoutError | asyncio.CancelledError
        )
    )
    if uncertain:
        state.dropped += batch_size
        state.uncertain += batch_size
    else:
        await _restore_batch(state, batch)
    if isinstance(exc, asyncio.CancelledError):
        outcome = "提交结果未知，不自动重放" if uncertain else "未提交，已回队"
        logger.warning(
            f"{reason}写入 {state.config.name} 被取消，{outcome} "
            f"batch={batch_size} backlog={len(state.buffer)} "
            f"elapsed={time.perf_counter() - started:.3f}s",
            state.config.log_command,
        )
        raise exc
    state.failures += 1
    backoff = min(
        state.config.backoff_base_seconds * (2 ** (state.failures - 1)),
        state.config.backoff_max_seconds,
    )
    state.backoff_until = time.monotonic() + backoff
    if not signal_sqlite_damage(exc):
        signal_db_unhealthy(
            _DB_UNHEALTHY_SECONDS, reason=f"{state.config.name}:{reason}"
        )
    outcome = "失败"
    if uncertain:
        outcome = f"提交结果未知，不自动重放 dropped_uncertain={batch_size}"
    logger.warning(
        f"{reason}写入 {state.config.name} {outcome} error={type(exc).__name__} "
        f"transaction={timing.outcome or 'untracked'} "
        f"batch={batch_size} backlog={len(state.buffer)} failures={state.failures} "
        f"backoff={backoff:.0f}s elapsed={time.perf_counter() - started:.3f}s",
        state.config.log_command,
    )


def low_priority_writer_backlog() -> dict[str, int]:
    return {name: len(state.buffer) for name, state in _WRITERS.items()}


async def stop_low_priority_writer() -> int:
    global _STOPPING, _WORKER_TASK
    _STOPPING = True
    with shutdown_budget(WORKER_SHUTDOWN_SECONDS):
        task = _WORKER_TASK
        if task is not None:
            # 只唤醒空闲 worker；在途提交由原任务收尾，等待也计入刷盘预算。
            _wake()
            _, pending = await asyncio.wait(
                {task}, timeout=remaining_timeout(WORKER_SHUTDOWN_SECONDS)
            )
            if pending:
                raise asyncio.TimeoutError("低优先写入仍在结算")
            await asyncio.gather(task, return_exceptions=True)
            _WORKER_TASK = None
        return await flush_all_low_priority_writers("关闭", force=True)


@PriorityLifecycle.on_startup(
    priority=3,
    component_id="runtime:low_priority_writer",
    depends_on=("management:database",),
    pass_context=True,
)
async def _start_low_priority_writer(context) -> None:
    global _LIFECYCLE_ACTIVE, _LIFECYCLE_CONTEXT, _STOPPING
    _STOPPING = False
    _LIFECYCLE_ACTIVE = True
    _LIFECYCLE_CONTEXT = context
    _ensure_worker()


@PriorityLifecycle.on_shutdown(priority=95, component_id="runtime:low_priority_writer")
async def _stop_low_priority_writer() -> None:
    global _LIFECYCLE_ACTIVE, _LIFECYCLE_CONTEXT
    _LIFECYCLE_ACTIVE = False
    try:
        await stop_low_priority_writer()
    finally:
        _LIFECYCLE_CONTEXT = None
        if remaining := sum(low_priority_writer_backlog().values()):
            logger.warning(f"关闭时仍有 {remaining} 条低优先记录未写入", LOG_COMMAND)
        for name, state in _WRITERS.items():
            if state.uncertain:
                logger.warning(
                    f"{name} 累计 {state.uncertain} 条记录提交结果未知，未自动重放",
                    LOG_COMMAND,
                )
