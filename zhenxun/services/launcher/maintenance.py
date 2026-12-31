"""launcher 在 worker 启动前串行执行的维护子进程（事务应用、更新、依赖同步）"""

import asyncio
from contextlib import contextmanager
from functools import partial
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from typing import Any
import uuid

from zhenxun.services.lifecycle.deadline import ProgressWindow
from zhenxun.utils.atomic_json import (
    AtomicJsonLockTimeout,
    mutate_json_locked,
    read_json_locked,
    write_json_locked,
)

from .supervisor import launcher_log, launcher_supervisor

_PREPARE_TIMEOUTS = {
    "nonebot-apply": 1200,
    "source-apply": 300,
    "nonebot-resync": 300,
    "verify-dependencies": 300,
    "plugin-requirements": 1200,
}


class MaintenanceTimeout(TimeoutError):
    code = "dependency_maintenance_timeout"


def report_install_progress(count: int) -> None:
    """在本轮维护回执内发布已安装包数，重试同一批不累计。"""
    if os.getenv("ZHENXUN_MAINTENANCE_GUARDED") != "1":
        return
    path = Path(os.environ["ZHENXUN_MAINTENANCE_RESULT_PATH"])
    startup_id = os.environ["ZHENXUN_MAINTENANCE_STARTUP_ID"]

    def advance(record):
        if (
            record.get("startup_id") != startup_id
            or record.get("phase") != "preparing"
            or record.get("installed", 0) >= count
        ):
            return False
        record["installed"] = count
        return True

    try:
        mutate_json_locked(path, {}, advance, timeout=0.2, strict=True, write_if=bool)
    except AtomicJsonLockTimeout:
        # 仅跳过本次采样，进入提交前仍须成功取得回执锁。
        return


def _observe_install(window: ProgressWindow, record: dict) -> bool:
    count = record.get("installed")
    if record.get("phase") != "preparing" or not isinstance(count, int) or count <= 0:
        return False
    return window.advance(("install", record.get("startup_id")), (0, 0, count))


def _claim_preparation(
    path: Path, startup_id: str, decision: str, window: ProgressWindow | None = None
) -> bool:
    """维护进程提交与 launcher 超时中止互斥，复用本轮维护回执。"""

    def claim(record: dict) -> bool:
        if record.get("startup_id") != startup_id or record.get("phase") != "preparing":
            return False
        if window and _observe_install(window, record):
            return False
        record["phase"] = decision
        return True

    return mutate_json_locked(path, {}, claim, strict=True, write_if=bool)


def protect_maintenance_commit() -> None:
    """进入迁移或正式切换前，确认本轮尚未被 launcher 中止。"""
    if os.getenv("ZHENXUN_MAINTENANCE_GUARDED") != "1":
        return
    path = Path(os.environ["ZHENXUN_MAINTENANCE_RESULT_PATH"])
    startup_id = os.environ["ZHENXUN_MAINTENANCE_STARTUP_ID"]
    if not _claim_preparation(path, startup_id, "committing"):
        raise MaintenanceTimeout(MaintenanceTimeout.code)


@contextmanager
def maintenance_stage(label: str):
    """记录维护阶段耗时，不输出安装命令、参数或用户配置。"""
    started = time.monotonic()
    launcher_log(f"{label}：开始")
    try:
        yield
    finally:
        outcome = "异常" if sys.exc_info()[0] else "结束"
        launcher_log(f"{label}：{outcome}，耗时 {time.monotonic() - started:.1f} 秒")


def execute(action: str) -> None:
    from .lease import validate_delegation

    if os.getenv("ZHENXUN_MAINTENANCE_CHILD") != "1":
        raise RuntimeError("maintenance_requires_launcher")
    launcher = os.environ.get("ZHENXUN_LAUNCHER_PID", "")
    identity = os.environ.get("ZHENXUN_INSTANCE_LEASE_ID")
    if not launcher.isdecimal() or not identity:
        raise RuntimeError("maintenance_requires_launcher_identity")
    validate_delegation(Path.cwd(), int(launcher), identity)

    interruption_requested = False

    def interrupted(_signum, _frame):
        nonlocal interruption_requested
        if interruption_requested:
            return
        interruption_requested = True
        raise KeyboardInterrupt

    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), interrupted)
    result: dict[str, Any] = {
        "startup_id": os.environ["ZHENXUN_MAINTENANCE_STARTUP_ID"]
    }
    from contextlib import nullcontext

    from zhenxun.services.migration import state as restore_tasks

    owner = restore_tasks.load()
    scope = (
        restore_tasks.owned(owner)
        if owner
        and owner.get("state")
        in {
            "pending",
            "snapshot_ready",
            "importing",
            "failed_import",
            "committing",
            "rollback_target",
        }
        and action in {"nonebot-apply", "restore-apply"}
        else nullcontext()
    )
    try:
        with scope:
            _execute_action(action, result)
        result["completed"] = True
    except BaseException as error:
        code = getattr(error, "code", type(error).__name__)
        if action == "sync-core" and str(error).startswith("dependency_"):
            code = str(error).split(":", 1)[0]
        result["error_code"] = code
        result["details"] = getattr(error, "details", None)
        raise
    finally:
        write_json_locked(Path(os.environ["ZHENXUN_MAINTENANCE_RESULT_PATH"]), result)


def _execute_action(action: str, result: dict) -> None:
    if action == "nonebot-apply":
        from zhenxun.services.nonebot_store.runtime import apply_pending_transaction

        result["value"] = apply_pending_transaction()
    elif action == "nonebot-resync":
        from zhenxun.services.nonebot_store.runtime import stage_environment_resync

        result["value"] = stage_environment_resync()
    elif action == "source-apply":
        from zhenxun.services.plugin_store.plugin_store_transaction import (
            apply_pending_transaction,
        )

        result["value"] = apply_pending_transaction()
    elif action == "update-apply":
        from zhenxun.services.update.update_service import apply_pending_update

        result["value"] = apply_pending_update(Path.cwd())
    elif action == "sync-core":
        from zhenxun.services.update.update_service import _sync_dependencies

        _sync_dependencies()
        result["value"] = True
    elif action == "plugin-requirements":
        from zhenxun.services.nonebot_store.manual import stage_requirement_files

        paths = json.loads(os.environ.get("ZHENXUN_MAINTENANCE_PATHS", "[]"))
        result["value"] = stage_requirement_files([Path(path) for path in paths])
    elif action == "restore-apply":
        from zhenxun.services.migration.restore import apply_pending

        result["value"] = apply_pending()
    elif action == "verify-dependencies":
        from zhenxun.services.nonebot_store.environment import (
            verify_effective_environment,
        )

        verify_effective_environment()
        result["value"] = True
    else:
        raise ValueError("maintenance_action_invalid")


async def run(action: str, paths: list[str] | None = None) -> bool:
    if launcher_supervisor.shutdown_deadline is not None:
        raise asyncio.CancelledError("maintenance_startup_interrupted")
    startup_id = uuid.uuid4().hex
    started = time.monotonic()
    next_notice = started + 30
    label = {"nonebot-apply": "应用插件依赖", "source-apply": "部署插件源码"}.get(
        action
    )
    if label:
        launcher_log(f"{label}：启动维护进程")
    path = Path("data/runtime/launcher-maintenance-result-v1.json").resolve()
    watch = None
    if action == "restore-apply":
        from zhenxun.services.migration import state

        from .supervisor import MigrationWatch

        if record := state.load():
            watch = MigrationWatch(record, startup_id, ("maintenance",))
    timeout = _PREPARE_TIMEOUTS.get(action)
    window = ProgressWindow(("install", startup_id))
    next_sample = started + 2
    if timeout:
        write_json_locked(path, {"startup_id": startup_id, "phase": "preparing"})
    process = await launcher_supervisor.start_process(
        "maintenance",
        partial(
            subprocess.Popen,
            [sys.executable, "-m", "zhenxun.cli", "run-maintenance", action],
            env={
                **os.environ,
                "ZHENXUN_MAINTENANCE_CHILD": "1",
                "ZHENXUN_MAINTENANCE_GUARDED": "1" if timeout else "0",
                "ZHENXUN_LAUNCHER_PID": str(os.getpid()),
                "ZHENXUN_MAINTENANCE_STARTUP_ID": startup_id,
                "ZHENXUN_MAINTENANCE_RESULT_PATH": str(path),
                "ZHENXUN_MAINTENANCE_PATHS": json.dumps(paths or []),
            },
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0,
        ),
        startup_id=startup_id,
    )
    try:
        while process.poll() is None:
            if launcher_supervisor.shutdown_deadline is not None:
                raise asyncio.CancelledError("maintenance_interrupted")
            now = time.monotonic()
            if timeout and now >= next_sample:
                try:
                    _observe_install(window, read_json_locked(path, {}, strict=True))
                except (OSError, RuntimeError, ValueError):
                    pass
                next_sample = now + 2
            if timeout and window.idle >= timeout:
                try:
                    abort = _claim_preparation(path, startup_id, "timed_out", window)
                    if not abort and window.idle < timeout:
                        continue
                except (OSError, RuntimeError, ValueError):
                    abort = False
                if abort:
                    launcher_log(
                        f"{label or action}：准备 {timeout} 秒无进展，停止维护进程"
                    )
                    raise MaintenanceTimeout(MaintenanceTimeout.code)
                launcher_log(
                    f"{label or action}：已超时，无法确认可安全中止，等待事务收尾"
                )
                timeout = None
            if now >= next_notice and watch:
                watch.observe(watch.read())
                next_notice = now + 1
            elif now >= next_notice:
                launcher_log(
                    f"{label or action}：等待维护进程，已耗时 {now - started:.0f} 秒"
                )
                next_notice = now + 30
            await asyncio.sleep(0.1)
        result = read_json_locked(path, {})
        if (
            process.returncode != 0
            or result.get("startup_id") != startup_id
            or not result.get("completed")
        ):
            if (
                action in {"verify-dependencies", "sync-core", "plugin-requirements"}
                and result.get("startup_id") == startup_id
            ):
                from zhenxun.services.nonebot_store.dependencies import (
                    DependencyAnalysisError,
                )

                raise DependencyAnalysisError(
                    result.get("error_code", "dependency_verification_failed"),
                    details=result.get("details"),
                )
            raise RuntimeError("maintenance_failed")
        if label:
            outcome = "已应用，等待启动验证" if result.get("value") else "未应用"
            launcher_log(
                f"{label}：{outcome}，耗时 {time.monotonic() - started:.1f} 秒"
            )
        return bool(result.get("value"))
    finally:
        await launcher_supervisor.stop_process(process, allow_force=True)


async def sync_dependencies(paths: list[str]) -> None:
    """按变更文件同步核心依赖或插件依赖，结果写入依赖同步状态

    核心依赖同步后依赖层随之重新同步；依赖层需要重建时，由重建后的启动验证
    代替依赖检查。

    参数:
        paths: 发生变化的依赖文件
    """
    from zhenxun.services.nonebot_store.environment import SOURCE_PLUGIN_ROOT
    from zhenxun.services.nonebot_store.storage import (
        dependency_sync_status,
        save_dependency_sync_status,
    )
    from zhenxun.services.plugin_declarations import DECLARATION_FILES

    context = {
        key: value
        for key, value in dependency_sync_status().items()
        if key not in {"code", "details"}
    }
    save_dependency_sync_status({**context, "status": "running", "paths": paths})
    try:
        resynced = False
        if any(path in {"pyproject.toml", "uv.lock"} for path in paths):
            await run("sync-core")
            resynced = await run("nonebot-resync")
        requirement_paths = [
            path
            for path in paths
            if Path(path).name in DECLARATION_FILES
            and Path(path).parent.parent == SOURCE_PLUGIN_ROOT
        ]
        if requirement_paths:
            await run("plugin-requirements", requirement_paths)
        if not resynced:
            await run("verify-dependencies")
    except Exception as error:
        launcher_log(
            "dependency sync failed; restarting worker with the "
            f"current environment ({type(error).__name__})"
        )
        save_dependency_sync_status(
            {
                **context,
                "status": "failed",
                "code": getattr(error, "code", "dependency_sync_failed"),
                "details": getattr(error, "details", None),
                "paths": paths,
            }
        )
    else:
        save_dependency_sync_status({**context, "status": "succeeded", "paths": paths})
