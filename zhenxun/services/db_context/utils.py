import asyncio
import contextlib
from contextvars import ContextVar
from dataclasses import dataclass
import inspect
import time
from typing import Any, Literal

from tortoise.exceptions import OperationalError, TransactionManagementError

from zhenxun.services.log import logger
from zhenxun.services.message_load import (
    is_db_unhealthy,
    signal_db_recovered,
    signal_db_unhealthy,
    signal_sqlite_damage,
)
from zhenxun.services.sqlite_health import is_locked

from .config import (
    DB_TIMEOUT_SECONDS,
    LOG_COMMAND,
    SLOW_QUERY_THRESHOLD,
)

Dialect = Literal["sqlite", "postgres", "mysql", "unknown"]

_DB_DEADLINE: ContextVar[tuple[object, float] | None] = ContextVar(
    "db_deadline", default=None
)
_DB_UNHEALTHY_TIMEOUT_SECONDS = 30.0
_SQLITE_STALL_TIMEOUT_SECONDS = 60.0
_DB_RECOVERY_STREAK = 0
_DB_RECOVERY_STREAK_REQUIRED = 3


@dataclass(slots=True)
class DbTiming:
    """按需记录一个事务的耗时；进入含 BEGIN，退出含提交或回滚及释放。"""

    enter: float | None = None
    lock_wait: float | None = None
    body: float | None = None
    query: float | None = None
    finish: float | None = None
    outcome: Literal["not_started", "rolled_back", "unknown", "committed"] | None = None

    @contextlib.asynccontextmanager
    async def transaction(self, context):
        """只在获取事务时关联 SQLite 已有的锁观测点。"""
        # Windows 旧版 Python 的 monotonic 分辨率可达 15.6 ms，短阶段另用高精度计时。
        start = time.perf_counter()
        token = entering_transaction.set(self)
        self.outcome = "not_started"
        body_error = None
        try:
            async with context as connection:
                entered = time.perf_counter()
                self.enter = entered - start
                entering_transaction.reset(token)
                self.outcome = "unknown"
                try:
                    yield connection
                except BaseException as exc:
                    body_error = exc
                    raise
                finally:
                    self.body = time.perf_counter() - entered
            self.outcome = "committed"
        except BaseException as exc:
            # 原异常穿过正常回滚才可重试；提交、回滚或释放自身失败均不重放。
            if exc is body_error and not isinstance(exc, TransactionManagementError):
                self.outcome = "rolled_back"
            raise
        finally:
            if self.enter is None:
                entering_transaction.reset(token)
                self.enter = time.perf_counter() - start
            elif self.body is not None:
                self.finish = time.perf_counter() - start - self.enter - self.body

    def details(self) -> str:
        """只输出有实际观测边界的阶段，锁等待和查询分别是进入和事务体的子项。"""
        return "".join(
            f" {name}_ms={duration * 1000:.2f}"
            for name, duration in (
                ("txn_enter", self.enter),
                ("connection_lock_wait", self.lock_wait),
                ("txn_body", self.body),
                ("driver_call", self.query),
                ("txn_exit", self.finish),
            )
            if duration is not None
        )


entering_transaction: ContextVar[DbTiming | None] = ContextVar(
    "entering_transaction", default=None
)


def db_dialect(connection: Any = None) -> Dialect:
    """获取数据库方言

    参数:
        connection: 数据库连接，为空时使用默认连接

    返回:
        Dialect: 数据库方言
    """
    with contextlib.suppress(Exception):
        if connection is None:
            from tortoise import Tortoise

            connection = Tortoise.get_connection("default")
        capabilities = getattr(connection, "capabilities", None)
        raw = str(getattr(capabilities, "dialect", "") or "").lower()
        for dialect in ("sqlite", "postgres", "mysql"):
            if raw.startswith(dialect):
                return dialect
    return "unknown"


def is_mysql_deadlock(parent, exc: OperationalError) -> bool:
    """只识别独立 MySQL 连接上由驱动上报的死锁。"""
    if db_dialect(parent) != "mysql":
        return False

    from tortoise.backends.mysql.client import MySQLClient, errors

    # TransactionWrapper 也继承 MySQLClient，未知包装器同样不自动重试。
    driver_error = exc.args[0] if exc.args else None
    return (
        type(parent) is MySQLClient
        and isinstance(driver_error, errors.OperationalError)
        and driver_error.args[:1] == (1213,)
    )


def _note_db_success(elapsed: float, timeout: float) -> None:
    """降级窗口内累计快速成功，够数就提前解除。

    只认明显快于超时阈值的操作，避免"勉强没超时"被当成恢复；一旦再次
    signal_db_unhealthy，streak 随之清零。
    """
    global _DB_RECOVERY_STREAK
    if not is_db_unhealthy():
        _DB_RECOVERY_STREAK = 0
        return
    if timeout <= 0 or elapsed > timeout / 4:
        return
    _DB_RECOVERY_STREAK += 1
    if _DB_RECOVERY_STREAK < _DB_RECOVERY_STREAK_REQUIRED:
        return
    _DB_RECOVERY_STREAK = 0
    if signal_db_recovered("db operation streak recovered"):
        logger.info("数据库连续操作成功，提前解除降级窗口", LOG_COMMAND)


def _signal_unhealthy(duration: float, reason: str, source: str | None) -> None:
    global _DB_RECOVERY_STREAK
    if source != "runtime_cache":
        _DB_RECOVERY_STREAK = 0
        signal_db_unhealthy(duration, reason=reason)


async def with_db_timeout(
    coro,
    timeout: float = DB_TIMEOUT_SECONDS,
    operation: str | None = None,
    source: str | None = None,
    *,
    timing: DbTiming | None = None,
):
    """带超时控制的数据库操作"""
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()
    start_time = loop.time()
    inherited = _DB_DEADLINE.get()
    deadline = start_time + max(0.0, timeout)
    owns_deadline = True
    if inherited and inherited[0] is task:
        owns_deadline = deadline < inherited[1]
        deadline = min(deadline, inherited[1])
    token = _DB_DEADLINE.set((task, deadline))
    expired = False

    def expire():
        nonlocal expired
        expired = True
        task.cancel()

    cancellation_count = task.cancelling() if hasattr(task, "cancelling") else 0
    timer = loop.call_at(deadline, expire) if owns_deadline else None
    try:
        try:
            if start_time >= deadline:
                raise asyncio.TimeoutError
            result = await coro
        except asyncio.CancelledError:
            if not expired or (
                hasattr(task, "cancelling")
                and task.cancelling() > cancellation_count + 1
            ):
                raise
            raise asyncio.TimeoutError from None
        elapsed = loop.time() - start_time
        if elapsed > SLOW_QUERY_THRESHOLD and operation:
            logger.warning(
                f"数据库操作耗时过高: {operation} 来源 {source} "
                f"dialect={db_dialect()} elapsed={elapsed:.3f}s"
                f"{timing.details() if timing else ''}",
                LOG_COMMAND,
            )
        _note_db_success(elapsed, timeout)
        return result
    except asyncio.TimeoutError:
        reason = f"{operation or 'database_operation'} from {source or '-'}"
        dialect = db_dialect()
        duration = (
            _SQLITE_STALL_TIMEOUT_SECONDS
            if dialect == "sqlite"
            else _DB_UNHEALTHY_TIMEOUT_SECONDS
        )
        _signal_unhealthy(duration, reason, source)
        logger.error(
            f"数据库操作超时: {operation or '-'} 来源: {source or '-'} "
            f"dialect={dialect} elapsed={loop.time() - start_time:.3f}s "
            f"budget={deadline - start_time:.3f}s"
            f"{timing.details() if timing else ''}",
            LOG_COMMAND,
        )
        raise
    except Exception as exc:
        if (
            db_dialect() == "sqlite"
            and not signal_sqlite_damage(exc)
            and is_locked(exc)
        ):
            _signal_unhealthy(
                _SQLITE_STALL_TIMEOUT_SECONDS,
                f"{operation or 'database_operation'} sqlite_lock",
                source,
            )
            logger.warning(
                "SQLite 数据库锁等待失败，已暂停低优先级数据库任务 "
                f"elapsed={loop.time() - start_time:.3f}s error={type(exc).__name__}"
                f"{timing.details() if timing else ''}",
                LOG_COMMAND,
            )
        raise
    finally:
        if timer is not None:
            timer.cancel()
        if expired and hasattr(task, "uncancel"):
            task.uncancel()
        _DB_DEADLINE.reset(token)
        if inspect.iscoroutine(coro):
            coro.close()
