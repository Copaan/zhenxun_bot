"""恢复任务的持久化归属、版本比较与工作目录"""

from __future__ import annotations

from contextlib import ExitStack, contextmanager
from copy import deepcopy
from datetime import datetime, timezone
import errno
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any

import psutil

from zhenxun.services import runtime_mutation as mutation
from zhenxun.utils.atomic_json import (
    AtomicJsonRecordError,
    read_json_locked,
    write_json_locked,
)

from .paths import io_path

ROOT = mutation.INSTANCE_ROOT / "data/runtime/restore"
REQUEST = ROOT / "request.json"
TERMINAL = frozenset({"done", "done_partial", "rolled_back", "failed", "canceled"})


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def task_path(operation_id: str) -> Path:
    """返回已验证标识对应的隔离任务目录"""
    if not re.fullmatch(r"[a-zA-Z0-9_-]{16,80}", operation_id):
        raise RuntimeError("migration_operation_id_required")
    return ROOT / "tasks" / operation_id


def load(operation_id: str | None = None) -> dict | None:
    path = task_path(operation_id) / "request.json" if operation_id else REQUEST
    value = read_json_locked(path, None, strict=True)
    owner = mutation.mutation_owner() if not operation_id else None
    if (
        owner
        and owner.get("kind") == "restore"
        and (not value or value.get("operation_id") != owner["operation_id"])
    ):
        value = read_json_locked(
            task_path(owner["operation_id"]) / "request.json", None, strict=True
        )
        if value is None:
            raise AtomicJsonRecordError("migration_owner_record_missing")
    if value is None:
        if owner and owner.get("kind") == "restore":
            value = read_json_locked(
                task_path(owner["operation_id"]) / "request.json", None, strict=True
            )
            if value is None:
                raise AtomicJsonRecordError("migration_owner_record_missing")
        else:
            return None
    if not isinstance(value, dict) or not value.get("state"):
        raise AtomicJsonRecordError("migration_record_invalid")
    if value.get("record_version") == 2:
        task_path(str(value.get("operation_id") or ""))
        if not isinstance(value.get("revision"), int):
            raise AtomicJsonRecordError("migration_revision_invalid")
        if not operation_id:
            canonical = read_json_locked(
                task_path(value["operation_id"]) / "request.json", None, strict=True
            )
            if (
                not isinstance(canonical, dict)
                or canonical.get("operation_id") != value["operation_id"]
            ):
                raise AtomicJsonRecordError("migration_task_record_missing")
            if canonical.get("revision", 0) < value["revision"]:
                raise AtomicJsonRecordError("migration_task_record_inconsistent")
            value = canonical
    return value


def _check_changes() -> None:
    from zhenxun.services.nonebot_store import storage
    from zhenxun.services.plugin_store import plugin_store_transaction as source
    from zhenxun.services.update.update_service import pending_job

    active_dep = storage.active_transaction()
    if active_dep and active_dep.get("state") in {
        "pending_restart",
        "building",
        "applying",
        "verification_pending",
    }:
        raise RuntimeError("dependency_transaction_pending")
    current = source.pending_transaction()
    if current and current.get("state") in {
        "pending_restart",
        "applying",
        "verification_pending",
    }:
        raise RuntimeError("source_transaction_pending")
    if pending_job():
        raise RuntimeError("update_transaction_pending")
    sync = read_json_locked(storage.DEPENDENCY_SYNC_STATUS_FILE, {}, strict=True)
    if not isinstance(sync, dict):
        raise AtomicJsonRecordError("dependency_sync_record_invalid")
    if sync.get("status") in {"pending", "running"}:
        raise RuntimeError("dependency_sync_verification_pending")
    from zhenxun.utils import restart_state

    restart = read_json_locked(restart_state._RESTART_STATE_FILE, {}, strict=True)
    if not isinstance(restart, dict):
        raise AtomicJsonRecordError("restart_record_invalid")
    if restart.get(restart_state._LAUNCHER_ACTION_KEY):
        raise RuntimeError("launcher_action_pending")


def reserve(operation_id: str, inputs: dict, values: dict) -> tuple[dict, bool]:
    """在耗时准备前占位，同一输入复用原任务且不覆盖未完成事务"""
    directory = task_path(operation_id)
    binding = sha256(
        json.dumps(inputs, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    with mutation.mutation_guard(operation_id) as owner:
        current = load()
        historical = (
            current
            if current and current.get("operation_id") == operation_id
            else load(operation_id)
        )
        if historical:
            if historical.get("input_digest") != binding:
                raise RuntimeError("migration_operation_input_changed")
            return historical, True
        if current and current.get("state") not in TERMINAL:
            raise RuntimeError("migration_operation_in_progress")
        if (
            values.get("supplement")
            and (current or {}).get("operation_id") != values["supplement"]["parent"]
        ):
            raise RuntimeError("恢复记录已更新，请刷新后重新选择")
        if owner:
            raise AtomicJsonRecordError("migration_owner_unsettled")
        if mutation.runtime_mutation_coordinator.status():
            raise RuntimeError("runtime_mutation_in_progress")
        from zhenxun.services.nonebot_store import storage
        from zhenxun.services.plugin_store import plugin_store_transaction as source

        with ExitStack() as locks:
            locks.enter_context(storage.transaction_lock(timeout=0))
            locks.enter_context(source._locked_transaction(timeout=0))
            _check_changes()
        directory.mkdir(parents=True, exist_ok=True)
        launcher_pid = int(os.environ.get("ZHENXUN_LAUNCHER_PID") or os.getpid())
        executor = {
            "pid": launcher_pid,
            "created_at": psutil.Process(launcher_pid).create_time(),
            "lease_id": os.environ.get("ZHENXUN_INSTANCE_LEASE_ID"),
        }
        started = now()
        record = {
            **deepcopy(values),
            "record_version": 2,
            "operation_id": operation_id,
            "input_digest": binding,
            "revision": 1,
            "state": "preparing",
            "executor": executor,
            "created_at": started,
            "stage_started_at": started,
            "updated_at": started,
        }
        write_json_locked(
            mutation.OWNER_FILE,
            {
                "operation_id": operation_id,
                "executor": executor,
                "kind": "restore",
            },
        )
        write_json_locked(directory / "request.json", record)
        write_json_locked(REQUEST, record)
        return record, False


def save(record: dict, **changes: Any) -> dict:
    """比较任务修订后保存，旧执行者和迟到写入不得覆盖当前记录"""
    identity = str(record.get("operation_id") or "")
    with mutation.mutation_guard(identity):
        current = load()
        if (
            not current
            or current.get("operation_id") != identity
            or current.get("revision") != record.get("revision")
        ):
            raise RuntimeError("migration_record_changed")
        updated = {
            **current,
            **changes,
            "updated_at": now(),
            "revision": current["revision"] + 1,
        }
        if current["state"] != updated["state"] or (
            (current.get("preparation") or {}).get("phase")
            != (updated.get("preparation") or {}).get("phase")
        ):
            updated["stage_started_at"] = updated["updated_at"]
        if current["state"] == "recovery_required":
            # 历史记录没有进入维护模式的时间，接管前先保存旧时间戳。
            updated["recovery_since"] = current.get("recovery_since") or current.get(
                "updated_at"
            )
        elif updated["state"] == "recovery_required":
            updated["recovery_since"] = updated["updated_at"]
        write_json_locked(task_path(identity) / "request.json", updated)
        write_json_locked(REQUEST, updated)
        record.clear()
        record.update(updated)
        return record


@contextmanager
def owned(record: dict):
    """核对迁移归属，允许已交出实例锁的旧启动器等待新进程退出。"""
    identity = str(record.get("operation_id") or "")
    if record.get("record_version") != 2:
        raise RuntimeError("migration_legacy_task_requires_review")
    executor = record.get("executor") or {}
    lease = os.environ.get("ZHENXUN_INSTANCE_LEASE_ID")
    if executor.get("lease_id") != lease:
        try:
            process = psutil.Process(int(executor["pid"]))
            alive = process.create_time() == executor.get("created_at")
        except psutil.NoSuchProcess:
            alive = False
        except (psutil.Error, KeyError, TypeError, ValueError) as error:
            raise RuntimeError("migration_executor_unconfirmed") from error
        if not lease:
            raise RuntimeError("migration_launcher_identity_required")
        launcher_pid = int(os.environ.get("ZHENXUN_LAUNCHER_PID") or os.getpid())
        from zhenxun.services.launcher.lease import require_locked, validate_delegation

        if alive:
            # Windows 重启时父进程仍在等待；POSIX exec 后 PID 不变。
            launcher = psutil.Process(launcher_pid)
            if not executor.get("lease_id") or (
                process != launcher and process not in launcher.parents()
            ):
                raise RuntimeError("migration_executor_still_active")
        if launcher_pid != os.getpid():
            validate_delegation(mutation.INSTANCE_ROOT, launcher_pid, lease)
        else:
            owner = read_json_locked(
                mutation.INSTANCE_ROOT / "data/runtime/instance/owner.json",
                None,
                strict=True,
            )
            if (
                not owner
                or owner.get("identity") != lease
                or owner.get("pid") != launcher_pid
                or owner.get("role") != "launcher"
                or owner.get("created_at") != psutil.Process().create_time()
            ):
                raise RuntimeError("migration_launcher_identity_required")
            require_locked(mutation.INSTANCE_ROOT)
        executor = {
            "pid": launcher_pid,
            "created_at": psutil.Process(launcher_pid).create_time(),
            "lease_id": lease,
        }
        save(record, executor=executor)
        with mutation.mutation_guard(identity):
            write_json_locked(
                mutation.OWNER_FILE,
                {
                    "operation_id": identity,
                    "executor": executor,
                    "kind": "restore",
                },
            )
    with mutation.mutation_scope(identity):
        with mutation.mutation_guard(identity):
            pass
        yield


def finish(record: dict, **changes: Any) -> dict:
    """终态落盘后释放归属，清理故障不覆盖业务结果"""
    save(record, **changes)
    if record["state"] not in TERMINAL:
        raise RuntimeError("migration_not_terminal")
    mutation.release_mutation(record["operation_id"])
    return record


def save_terminal(record: dict, **changes: Any) -> dict:
    """只补写已结束任务的结算字段，不覆盖当前或其他任务"""
    with mutation.mutation_guard():
        current = load(record["operation_id"])
        if not current or current.get("revision") != record.get("revision"):
            raise RuntimeError("migration_record_changed")
        if current.get("state") not in TERMINAL:
            raise RuntimeError("migration_not_terminal")
        updated = {
            **current,
            **changes,
            "revision": current["revision"] + 1,
            "updated_at": now(),
        }
        write_json_locked(task_path(record["operation_id"]) / "request.json", updated)
        index = read_json_locked(REQUEST, None, strict=True)
        if index and index.get("operation_id") == record["operation_id"]:
            write_json_locked(REQUEST, updated)
        record.clear()
        record.update(updated)
    return record


def publish_progress(record: dict, progress: dict) -> None:
    """单独保存进度，不替换业务代码正在构建的嵌套收据。"""
    saved = save(dict(record), progress={**progress, "advanced_at": now()})
    for key in ("revision", "updated_at", "progress"):
        record[key] = saved[key]


def progress_writer(record: dict, stage: str):
    """按时间节流存储当前处理项，避免每个文件或数据行都重写任务记录。"""
    from time import monotonic

    last = None

    def update(item: str, index: int, total: int | None = None):
        nonlocal last
        now = monotonic()
        if last is not None and now - last < 0.75:
            return
        progress = {"stage": stage, "item": item, "index": index, "total": total}
        current = record.get("progress") or {}
        if all(current.get(k) == v for k, v in progress.items()):
            return
        last = now
        publish_progress(record, progress)

    return update


def cancellation_requested(record: dict) -> bool:
    value = read_json_locked(
        task_path(record["operation_id"]) / "cancel.json", None, strict=True
    )
    if value is None:
        return False
    if (
        not isinstance(value, dict)
        or value.get("operation_id") != record["operation_id"]
    ):
        raise AtomicJsonRecordError("migration_cancel_record_invalid")
    return True


def request_cancellation(operation_id: str) -> None:
    """登记显式取消请求，执行者只在完整阶段结束后处理"""
    with mutation.mutation_guard(operation_id):
        record = load(operation_id)
        if not record:
            raise RuntimeError("migration_operation_not_found")
        if record["state"] in TERMINAL:
            return
        if record["state"] == "recovery_required":
            raise RuntimeError("迁移回滚尚未完成，请先在备份与迁移中核验")
        if record.get("commit_decision"):
            raise RuntimeError("migration_commit_already_decided")
        from .progress import public_status

        if not public_status(record)["can_cancel"]:
            raise RuntimeError("当前阶段不可中止，请刷新查看最新进度")
        write_json_locked(
            task_path(operation_id) / "cancel.json",
            {
                "operation_id": operation_id,
                "revision": record["revision"],
                "requested_at": now(),
            },
        )


STARTUP_CONFIGS = frozenset({"data/config.yaml", "data/configs/plugins2config.yaml"})


def write_startup_configuration(path: Path, content: str) -> bool:
    """处理迁移中的自动保存。返回 True 时调用方不得再直接写入。"""
    root = mutation.INSTANCE_ROOT
    path = path.resolve()
    if path not in {root / name for name in STARTUP_CONFIGS}:
        return False
    record = load()
    if not record or record["state"] in TERMINAL or record["state"] == "preparing":
        return False
    # 回滚、停机交接和管理模式只用内存配置，不能在日志之外补写默认值。
    if record["state"] not in {"importing", "verifying"} or record.get(
        "commit_decision"
    ):
        return True
    with owned(record), mutation.mutation_guard(record["operation_id"]):
        current = load()
        if (
            not current
            or current["revision"] != record["revision"]
            or current.get("commit_decision")
        ):
            raise RuntimeError("migration_record_changed")
        startup_id = os.environ.get("ZHENXUN_WORKER_STARTUP_ID")
        if not startup_id or startup_id != current.get("expected_worker_startup_id"):
            raise RuntimeError("migration_worker_identity_changed")
        directory = task_path(record["operation_id"]) / "rollback"
        files = Files(root, directory)
        with tempfile.TemporaryDirectory(prefix="config-", dir=directory) as staging:
            source = Path(staging) / "config.yaml"
            source.write_bytes(content.encode("utf-8"))
            files.write(path.relative_to(root).as_posix(), source)
    return True


class Files:
    """按任务记录文件覆盖证据，只有目标仍属于本事务时才允许回退"""

    def __init__(self, root: Path, directory: Path):
        self.root = io_path(root.resolve())
        self.directory = io_path(directory)
        self.record = directory / "files.json"

    def target(self, relative: str) -> Path:
        if ".." in Path(relative).parts or Path(relative).anchor:
            raise RuntimeError("migration_file_outside_instance")
        path = (self.root / relative).resolve()
        if not path.is_relative_to(self.root) or path == self.root:
            raise RuntimeError("migration_file_outside_instance")
        return path

    @staticmethod
    def digest(path: Path) -> str | None:
        try:
            with path.open("rb") as stream:
                from .progress import report

                digest = sha256()
                while chunk := stream.read(1024 * 1024):
                    digest.update(chunk)
                    report("文件摘要", path.name, stream.tell(), "bytes")
                return digest.hexdigest()
        except FileNotFoundError:
            return None

    def initialize(self) -> None:
        if not self.record.exists():
            write_json_locked(self.record, {"version": 2, "files": {}})

    def write(self, relative: str, source: Path, *, create_only: bool = False) -> None:
        target = self.target(relative)
        record = read_json_locked(self.record, None, strict=True)
        if not isinstance(record, dict) or record.get("version") != 2:
            raise AtomicJsonRecordError("migration_file_journal_missing")
        entry = record["files"].get(relative)
        before = self.digest(target)
        if create_only and before is not None:
            raise RuntimeError("补充恢复目标已存在：" + relative)
        if entry and before != entry["after"]:
            raise RuntimeError("migration_file_target_changed:" + relative)
        if not entry:
            entry = {"before": before, "after": before}
            if before is not None:
                backup = self.directory / "files" / relative
                backup.parent.mkdir(parents=True, exist_ok=True)
                from .progress import copy_file

                copy_file(target, backup)
                if self.digest(backup) != before or self.digest(target) != before:
                    raise RuntimeError("migration_file_target_changed:" + relative)
        entry["planned"] = self.digest(source)
        record["files"][relative] = entry
        missing = []
        parent = target.parent
        while parent != self.root and not parent.exists():
            missing.append(parent)
            parent = parent.parent
        try:
            for parent in reversed(missing):
                try:
                    parent.mkdir()
                except FileExistsError:
                    continue
                record.setdefault("created_dirs", []).append(
                    parent.relative_to(self.root).as_posix()
                )
        finally:
            write_json_locked(self.record, record)
        self._replace(source, target, before, create_only=create_only)
        entry["after"] = entry.pop("planned")
        write_json_locked(self.record, record)

    def _replace(
        self,
        source: Path | None,
        target: Path,
        expected: str | None,
        *,
        create_only: bool = False,
    ) -> None:
        if self.digest(target) != expected:
            raise RuntimeError("migration_file_target_changed:" + target.name)
        if source is None:
            target.unlink(missing_ok=True)
            return
        fd, temporary = tempfile.mkstemp(prefix=".zx-restore-", dir=target.parent)
        try:
            with os.fdopen(fd, "wb") as output, source.open("rb") as input_file:
                from .progress import copy_stream

                copy_stream(input_file, output, target.name)
                output.flush()
                os.fsync(output.fileno())
            if self.digest(target) != expected:
                raise RuntimeError("migration_file_target_changed:" + target.name)
            if create_only:
                # 不替换复核与落盘之间由其他进程新建的目标。
                if os.name == "nt":
                    os.rename(temporary, target)
                else:
                    os.link(temporary, target)
            else:
                os.replace(temporary, target)
        finally:
            Path(temporary).unlink(missing_ok=True)

    def changed(self) -> bool:
        """按持久化写入记录核对目标文件是否仍与原始内容一致。"""
        record = read_json_locked(self.record, None, strict=True)
        if (
            not isinstance(record, dict)
            or record.get("version") != 2
            or not isinstance(record.get("files"), dict)
        ):
            raise AtomicJsonRecordError("migration_file_journal_invalid")
        return bool(record.get("created_dirs")) or any(
            self.digest(self.target(relative)) != entry["before"]
            for relative, entry in record["files"].items()
        )

    def review_rollback(self) -> tuple[dict, dict[str, str | None]]:
        """复核原文件备份，返回写入日志与已发生外部变更的文件摘要。"""
        record = read_json_locked(self.record, None, strict=True)
        if not isinstance(record, dict) or record.get("version") != 2:
            raise AtomicJsonRecordError("migration_file_journal_missing")
        entries = record.get("files")
        if not isinstance(entries, dict):
            raise AtomicJsonRecordError("migration_file_journal_invalid")
        conflicts = {}
        for relative, entry in entries.items():
            current = self.digest(self.target(relative))
            if current not in {
                entry["before"],
                entry["after"],
                entry.get("planned", entry["after"]),
            }:
                conflicts[relative] = current
            if entry["before"] is not None:
                backup = self.directory / "files" / relative
                if self.digest(backup) != entry["before"]:
                    raise RuntimeError(
                        "migration_file_rollback_backup_changed:" + relative
                    )
        return record, conflicts

    def rollback(self, *, archived: dict[str, str] | None = None) -> None:
        record, conflicts = self.review_rollback()
        for relative, digest in conflicts.items():
            if not digest or (archived or {}).get(relative) != digest:
                raise RuntimeError("migration_file_rollback_target_changed:" + relative)
        for relative, entry in reversed(list(record["files"].items())):
            target = self.target(relative)
            current = self.digest(target)
            if current == entry["before"]:
                continue
            if current not in {
                entry["after"],
                entry.get("planned", entry["after"]),
                conflicts.get(relative, entry["after"]),
            }:
                raise RuntimeError("migration_file_rollback_target_changed:" + relative)
            backup = (
                self.directory / "files" / relative
                if entry["before"] is not None
                else None
            )
            self._replace(backup, target, current)
        # 仅逆序撤销本次创建的空目录，不递归删除后来放入的用户文件。
        for relative in reversed(record.get("created_dirs", [])):
            directory = self.target(relative)
            if directory != self.root / relative:
                continue
            try:
                directory.rmdir()
            except FileNotFoundError:
                pass
            except OSError as error:
                if error.errno not in {errno.ENOTEMPTY, errno.EEXIST}:
                    raise
        record.pop("created_dirs", None)
        record["rollback_confirmed"] = True
        write_json_locked(self.record, record)


def sqlite_fingerprints(connection, *, include_legacy: bool = True) -> tuple[str, str]:
    """仅在 sqlite_sequence 的格式分歧处复制哈希状态，兼容两种历史摘要。"""
    from .progress import begin_scan, report

    begin_scan()
    current = sha256()
    previous = None
    for index, statement in enumerate(connection.iterdump(), 1):
        if index % 1000 == 0:
            report("快照指纹", "SQLite", index, "statements", safe=True)
        line = (statement + "\n").encode()
        if statement == 'DELETE FROM "sqlite_sequence";':
            if include_legacy and previous is None:
                previous = current.copy()
        else:
            current.update(line)
        if previous is not None:
            previous.update(line)
    digest = current.hexdigest()
    return digest, previous.hexdigest() if previous is not None else digest


def sqlite_fingerprint(connection, *, legacy: bool = False) -> str:
    current, previous = sqlite_fingerprints(connection, include_legacy=legacy)
    return previous if legacy else current


def restore_sqlite(
    snapshot: dict,
    expected: str,
    *,
    backup_root: Path | None = None,
    check_only: bool = False,
) -> str:
    """在同一写事务内复核并恢复父任务快照，拒绝未知外部写入"""
    from contextlib import closing
    import sqlite3

    path = Path(snapshot["file"]).resolve()
    backup = Path(snapshot["backup"]).resolve()
    if (
        not backup.is_relative_to((backup_root or ROOT).resolve())
        or not backup.is_file()
    ):
        raise RuntimeError("migration_sqlite_snapshot_missing")
    database = path.as_uri() + "?mode=ro" if check_only else path
    with (
        closing(sqlite3.connect(backup.as_uri() + "?mode=ro", uri=True)) as source,
        ExitStack() as stack,
    ):
        # 校验和流式回放共享同一只读快照，不将整库 SQL 常驻内存。
        source.execute("BEGIN")
        saved = sqlite_fingerprints(source)
        if snapshot["fingerprint"] not in saved:
            raise RuntimeError("migration_sqlite_snapshot_changed")
        restored_fingerprint = saved[0]
        target = stack.enter_context(
            closing(
                sqlite3.connect(
                    database, uri=check_only, timeout=3, isolation_level=None
                )
            )
        )
        original = target.execute("PRAGMA foreign_keys").fetchone()[0]
        target.execute("PRAGMA foreign_keys=OFF")
        target.execute("BEGIN" if check_only else "BEGIN IMMEDIATE")
        try:
            actual = sqlite_fingerprints(target)
            if actual[0] == restored_fingerprint:
                target.commit()
                return restored_fingerprint
            if expected not in actual:
                raise RuntimeError("migration_sqlite_rollback_target_changed")
            objects = target.execute(
                "SELECT type,name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
                " AND type IN ('table','view','trigger') ORDER BY type DESC,name"
            ).fetchall()
            if any(
                "CREATE VIRTUAL TABLE" in (sql or "").upper() for _, _, sql in objects
            ):
                raise RuntimeError("migration_sqlite_virtual_rollback_requires_review")
            if check_only:
                return restored_fingerprint
            for kind, name, _ in objects:
                quoted = '"' + name.replace('"', '""') + '"'
                target.execute(f"DROP {kind.upper()} IF EXISTS {quoted}")
            from .progress import report

            for index, statement in enumerate(source.iterdump()):
                if index % 1000 == 0:
                    report("回滚数据库", "SQLite", index, "statements")
                if statement not in {"BEGIN TRANSACTION;", "COMMIT;"}:
                    target.execute(statement)
            if sqlite_fingerprint(target) != restored_fingerprint:
                raise RuntimeError("migration_sqlite_rollback_verification_failed")
            target.commit()
            return restored_fingerprint
        except BaseException:
            target.rollback()
            raise
        finally:
            target.execute(f"PRAGMA foreign_keys={original}")


def reconcile_terminal() -> None:
    """终态已落盘但归属尚未释放时补齐任务索引并释放占位"""
    owner = mutation.mutation_owner()
    if not owner or owner.get("kind") != "restore":
        return
    record = load()
    if (
        not record
        or record.get("record_version") != 2
        or record.get("operation_id") != owner.get("operation_id")
        or record.get("state") not in TERMINAL
    ):
        return
    with mutation.mutation_guard(record["operation_id"]):
        write_json_locked(task_path(record["operation_id"]) / "request.json", record)
        mutation.release_mutation(record["operation_id"])
