"""SQLite 运行库风险提示、损坏识别及离线副本与只读连接校验。"""

from contextlib import closing
from pathlib import Path
import sqlite3


class SQLiteCorruptionError(sqlite3.DatabaseError):
    """SQLite 完整性检查返回了错误记录。"""


def is_corruption(error: BaseException | None) -> bool:
    """识别 SQLite 主错误码、扩展错误码和旧 Python 驱动的文本错误。"""
    seen = set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        if isinstance(error, SQLiteCorruptionError):
            return True
        if isinstance(error, sqlite3.DatabaseError):
            code = getattr(error, "sqlite_errorcode", None)
            if isinstance(code, int) and code & 0xFF in {11, 26}:  # CORRUPT / NOTADB
                return True
            if any(
                text in str(error).casefold()
                for text in (
                    "database disk image is malformed",
                    "file is not a database",
                )
            ):
                return True
        error = error.__cause__ or error.__context__
    return False


def is_locked(error: BaseException) -> bool:
    """兼容 SQLite 驱动和 ORM 返回的忙或锁等待错误。"""
    message = str(error).casefold()
    return any(
        text in message
        for text in (
            "database is locked",
            "database is busy",
            "database table is locked",
            "database table is busy",
        )
    )


def wal_version_risk(version: tuple[int, ...]) -> bool:
    """按 SQLite 官方 WAL-reset 修复版本及两个回移分支提示风险。"""
    return (
        (3, 7, 0) <= version < (3, 51, 3)
        and not (3, 44, 6) <= version < (3, 45, 0)
        and not (3, 50, 7) <= version < (3, 51, 0)
    )


def verify_integrity(connection: sqlite3.Connection) -> None:
    """要求完整性检查明确通过；不把可能含数据的诊断原文返回给客户端。"""
    row = connection.execute("PRAGMA integrity_check(1)").fetchone()
    if not row or row[0] != "ok":
        raise SQLiteCorruptionError("SQLite 完整性检查未通过")


def check_file(path: Path) -> None:
    """用独立只读连接检查当前文件，保留 SQLite 对 WAL 的正常读取。"""
    if not path.stat().st_size:
        raise ValueError("SQLite 文件为空，无法确认运行库完整性")
    with closing(
        sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=3)
    ) as db:
        verify_integrity(db)
