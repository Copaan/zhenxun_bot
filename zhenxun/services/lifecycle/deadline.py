from __future__ import annotations

import asyncio
from collections.abc import Callable
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
import time

IDLE_LIMITS = (60, 180, 300)
SUPERVISOR_GRACE = 10
WORKER_SHUTDOWN_SECONDS = 13.0
FINAL_SNAPSHOT_SECONDS = 600.0


def worker_shutdown_seconds() -> float:
    """worker 关闭预算，待生成迁移最终快照时追加快照时间

    返回:
        float: 关闭预算秒数
    """
    from zhenxun.services.migration.restore import snapshot_pending

    return WORKER_SHUTDOWN_SECONDS + (
        FINAL_SNAPSHOT_SECONDS if snapshot_pending() else 0.0
    )


@dataclass
class ShutdownBudget:
    deadline: float
    parent: ShutdownBudget | None = None
    renewable: bool = False

    @classmethod
    def start(cls, seconds: float) -> ShutdownBudget:
        return cls(time.monotonic() + max(0.0, seconds))

    def remaining(self, maximum: float | None = None) -> float:
        remaining = max(0.0, self.deadline - time.monotonic())
        if self.parent is not None:
            remaining = min(remaining, self.parent.remaining())
        return remaining if maximum is None else min(remaining, max(0.0, maximum))

    def renew_until(self, deadline: float) -> None:
        """只向可续的父级传递，显式更短预算始终生效。"""
        if self.renewable:
            self.deadline = max(self.deadline, deadline)
            if self.parent:
                self.parent.renew_until(deadline)

    def finish_snapshot(self, grace: float) -> None:
        """移交完成即收回快照专用时间，不让其他组件继承。"""
        if self.renewable:
            self.deadline = time.monotonic() + grace
            if self.parent:
                self.parent.finish_snapshot(grace)

    def hard_limit(self) -> float | None:
        if not self.renewable:
            return self.remaining()
        return self.parent.hard_limit() if self.parent else None

    def tighten(self, parent: ShutdownBudget) -> None:
        self.deadline = min(self.deadline, parent.deadline)


current_budget: ContextVar[ShutdownBudget | None] = ContextVar(
    "lifecycle_shutdown_budget", default=None
)


@contextmanager
def shutdown_budget(seconds: float, *, renewable: bool = False):
    parent = current_budget.get()
    budget = ShutdownBudget.start(seconds)
    budget.parent = parent
    budget.renewable = renewable
    token = current_budget.set(budget)
    try:
        yield budget
    finally:
        current_budget.reset(token)


def remaining_timeout(maximum: float) -> float:
    budget = current_budget.get()
    return maximum if budget is None else budget.remaining(maximum)


@dataclass
class ProgressWindow:
    """只接受同一执行内按阶段、工作项和完成量递增的进度。"""

    identity: tuple[str, str]
    position: tuple[int, int, int] = (-1, -1, -1)
    changed: float = field(default_factory=lambda: time.monotonic())
    level: int = 0

    def advance(
        self, identity: tuple[str, str], position: tuple[int, int, int]
    ) -> bool:
        if identity != self.identity or min(position) < 0 or position <= self.position:
            return False
        self.position = position
        self.changed = time.monotonic()
        self.level = 0
        return True

    @property
    def idle(self) -> float:
        return max(0.0, time.monotonic() - self.changed)

    def notice(self, thresholds=IDLE_LIMITS) -> int:
        """每个停滞等级只通知一次；由调用方决定是否可以停止。"""
        level = sum(self.idle >= value for value in thresholds)
        if level <= self.level:
            return 0
        self.level = level
        return level


async def wait_for_artifacts(
    tasks, timeout: float | None, measure: Callable[[], int] | None = None
) -> None:
    """按本次产物的高水位等待；进程及管道仍由调用方按原顺序回收。"""
    window = ProgressWindow(("artifact", "local"))
    pending = set(tasks)
    while pending:
        delay = timeout
        if measure and timeout is not None:
            delay = min(1.0, timeout / 4, max(0.0, timeout - window.idle))
        done, pending = await asyncio.wait(
            pending, timeout=delay, return_when=asyncio.FIRST_EXCEPTION
        )
        for task in done:
            task.result()
        if not pending or timeout is None:
            return
        if measure:
            count = measure()
            if count > 0:
                window.advance(window.identity, (0, 0, count))
        if not measure or window.idle >= timeout:
            raise asyncio.TimeoutError


@dataclass
class _HookClock:
    deadline: float
    paused: bool = False
    changed: asyncio.Event = field(default_factory=asyncio.Event)


_hook: ContextVar[_HookClock | None] = ContextVar("lifecycle_hook", default=None)


@contextmanager
def supervised_work(*, snapshot=False):
    """长任务自行监管期间暂停本钩子，显式截止时间仍然有效。"""
    clock = _hook.get()
    if clock is None or clock.paused:
        yield
        return
    started = time.monotonic()
    clock.paused = True
    try:
        yield
    finally:
        elapsed = time.monotonic() - started
        clock.deadline += elapsed
        budget = current_budget.get()
        if snapshot and budget:
            budget.finish_snapshot(WORKER_SHUTDOWN_SECONDS)
        else:
            while budget is not None and budget.renewable:
                budget.deadline += elapsed
                budget = budget.parent
        clock.paused = False
        clock.changed.set()


class HookTimeout(asyncio.TimeoutError):
    """区分钩子超时与业务内部主动报告的超时。"""


async def wait_hook(awaitable, timeout: float | None, *, stopping: bool = False):
    """只给钩子计一次时；迁移阶段结束时重新计算剩余预算。"""
    if timeout is None:
        return await awaitable
    clock = _HookClock(time.monotonic() + timeout)
    token = _hook.set(clock)
    try:
        task = asyncio.ensure_future(awaitable)
    finally:
        _hook.reset(token)
    wake = None
    try:
        while not task.done():
            budget = current_budget.get()
            if clock.paused:
                delay = budget.hard_limit() if budget else None
                clock.changed.clear()
                wake = asyncio.create_task(clock.changed.wait())
            else:
                delay = remaining_timeout(clock.deadline - time.monotonic())
            if delay is not None and delay <= 0:
                task.cancel()
                if not stopping or clock.paused:
                    await asyncio.gather(task, return_exceptions=True)
                else:
                    task.add_done_callback(lambda t: t.cancelled() or t.exception())
                raise HookTimeout
            await asyncio.wait(
                {task, wake} if wake else {task},
                timeout=delay,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if wake:
                wake.cancel()
                wake = None
        return task.result()
    except asyncio.CancelledError:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        raise
    finally:
        if wake:
            wake.cancel()
