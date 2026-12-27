from __future__ import annotations

import hashlib
import os
from pathlib import Path
import time

_DB_UNHEALTHY_UNTIL = 0.0
_DB_UNHEALTHY_REASON = ""
_SQLITE_DAMAGE: object | None = None
_SQLITE_MARKER: Path | None = None
_LAST_ACTIVITY = time.monotonic()


def mark_activity() -> None:
    """Record lightweight runtime activity for idle-only maintenance jobs."""
    global _LAST_ACTIVITY
    _LAST_ACTIVITY = time.monotonic()


def idle_seconds() -> float:
    return max(0.0, time.monotonic() - _LAST_ACTIVITY)


def signal_db_unhealthy(duration: float = 30.0, reason: str = "") -> None:
    """Mark database-dependent low-priority tasks as unsafe to run briefly."""
    global _DB_UNHEALTHY_REASON, _DB_UNHEALTHY_UNTIL
    if duration <= 0:
        return
    now = time.monotonic()
    until = now + duration
    if until > _DB_UNHEALTHY_UNTIL:
        _DB_UNHEALTHY_UNTIL = until
        _DB_UNHEALTHY_REASON = str(reason or "")[:200]


def signal_db_recovered(reason: str = "") -> bool:
    """在确认数据库恢复后提前结束降级窗口。

    窗口本身是阻尼设计，所以调用方必须先自己确认"连续成功"，这里只负责清除。
    没有这个入口时，窗口是纯时间驱动的：数据库一秒后就恢复了，权限判定仍要
    fail-open 满 30 秒。
    """
    global _DB_UNHEALTHY_REASON, _DB_UNHEALTHY_UNTIL
    if time.monotonic() >= _DB_UNHEALTHY_UNTIL:
        return False
    _DB_UNHEALTHY_UNTIL = 0.0
    _DB_UNHEALTHY_REASON = ""
    del reason
    return True


def is_db_unhealthy() -> bool:
    return time.monotonic() < _DB_UNHEALTHY_UNTIL


def db_unhealthy_reason() -> str:
    if not is_db_unhealthy():
        return ""
    return _DB_UNHEALTHY_REASON


def bind_sqlite_health(filename: str | None) -> None:
    """连接主库时恢复该文件的待复检标记，内存库及其他方言不落盘。"""
    global _SQLITE_DAMAGE, _SQLITE_MARKER
    _SQLITE_DAMAGE = _SQLITE_MARKER = None
    if not filename or filename == ":memory:":
        return
    identity = os.path.normcase(str(Path(filename).resolve()))
    key = hashlib.sha256(os.fsencode(identity)).hexdigest()
    _SQLITE_MARKER = Path("data/runtime/instance") / f"sqlite-{key}.pending"
    try:
        _SQLITE_MARKER.stat()
    except FileNotFoundError:
        return
    except OSError as exc:
        from zhenxun.services.log import logger

        logger.error("无法读取 SQLite 待复检标记，暂缓维护", "DbContext", e=exc)
    _SQLITE_DAMAGE = object()


def sqlite_damage() -> object | None:
    """损坏只暂停维护，不能触发权限降级，也不能由普通查询成功解除。"""
    return _SQLITE_DAMAGE


def signal_sqlite_damage(error: BaseException) -> bool:
    """记录当前库损坏，每次发现新错误都使在途检查结果失效。"""
    from zhenxun.services.sqlite_health import is_corruption

    global _SQLITE_DAMAGE
    if not is_corruption(error):
        return False
    if _SQLITE_DAMAGE is None:
        from zhenxun.services.log import logger

        logger.error("SQLite 疑似损坏，已暂停自动维护，请检查数据库完整性", "DbContext")
        if _SQLITE_MARKER is not None:
            try:
                _SQLITE_MARKER.parent.mkdir(parents=True, exist_ok=True)
                _SQLITE_MARKER.touch()
            except OSError as exc:
                logger.error(
                    "待复检标记保存失败，重启前请检查 SQLite", "DbContext", e=exc
                )
    _SQLITE_DAMAGE = object()
    return True


def confirm_sqlite_integrity(previous: object | None) -> bool:
    """只解除完整检查开始前已有的损坏告警。"""
    global _SQLITE_DAMAGE
    if _SQLITE_DAMAGE is not previous:
        return False
    if previous is not None and _SQLITE_MARKER is not None:
        _SQLITE_MARKER.unlink(missing_ok=True)
    _SQLITE_DAMAGE = None
    return True


def should_pause_db_tasks(*, maintenance: bool = False) -> bool:
    return is_db_unhealthy() or (maintenance and _SQLITE_DAMAGE is not None)
