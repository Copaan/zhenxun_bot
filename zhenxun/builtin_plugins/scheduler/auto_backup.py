import asyncio
from collections import Counter
from hashlib import sha256
import os
from pathlib import Path, PureWindowsPath
import shutil
import stat
import threading
import uuid

from nonebot_plugin_apscheduler import scheduler

from zhenxun.configs.config import Config
from zhenxun.services.log import logger

Config.add_plugin_config(
    "_backup",
    "BACKUP_FLAG",
    True,
    help="是否开启文件备份",
    default_value=True,
    type=bool,
    ui={
        "label": "启用自动备份",
        "section": "基本设置",
        "component": "switch",
        "order": 10,
    },
)

Config.add_plugin_config(
    "_backup",
    "BACKUP_DIR_OR_FILE",
    ["data"],
    help="备份的文件夹或文件",
    default_value=[],
    type=list[str],
    ui={
        "label": "备份目录或文件",
        "section": "基本设置",
        "component": "tags",
        "order": 20,
        "visible_when": {"path": "BACKUP_FLAG", "operator": "eq", "value": True},
    },
)


_BACKUP_LOCK = asyncio.Lock()


def _is_link(path: Path) -> bool:
    """判断单个路径是否为符号链接或 Windows 重解析点。"""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    return bool(
        stat.S_ISLNK(info.st_mode)
        or getattr(info, "st_file_attributes", 0)
        & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 1024)
    )


def _check_links(path: Path, *, stop_at: Path | None = None) -> None:
    """拒绝路径及已有父目录中的符号链接和重解析点。"""
    current = path
    while True:
        if stop_at is not None and current == stop_at:
            break
        if _is_link(current):
            raise ValueError(f"backup_link_not_allowed:{current}")
        parent = current.parent
        if parent == current:
            break
        current = parent


def _excluded_runtime_dirs(root: Path) -> tuple[Path, ...]:
    """返回可重建或仅含运行期锁/租约文件的子目录，备份时自动跳过。"""
    resolved = root.resolve()
    return (
        resolved / "data" / "ai" / "dsh" / "sdk-install",
        resolved / "data" / "runtime" / "instance",
        resolved / "data" / "runtime" / "nonebot-site-packages",
    )


def _backup_paths(value: str, root: Path) -> tuple[Path, Path]:
    """将内部与外部来源映射到备份根内的独立目标。"""
    raw = str(value).strip()
    windows = PureWindowsPath(raw)
    path = Path(raw)
    if (
        not raw
        or ".." in path.parts
        or ".." in windows.parts
        or (windows.drive and not windows.root)
        or (windows.root and not windows.drive and os.name == "nt")
        or (os.name == "nt" and any(":" in part for part in windows.parts[1:]))
    ):
        raise ValueError("backup_path_invalid")
    root_resolved = root.resolve()
    source = path if path.is_absolute() else root / path
    if not path.is_absolute() or source.is_relative_to(root):
        source_stop: Path | None = root
    elif source.is_relative_to(root_resolved):
        source_stop = root_resolved
    else:
        source_stop = None
    _check_links(source, stop_at=source_stop)
    source = source.resolve()
    backup = root / "backup"
    _check_links(backup, stop_at=root)
    if (
        source == root_resolved
        or source == backup.resolve()
        or source.is_relative_to(backup.resolve())
    ):
        raise ValueError("backup_source_overlap")
    if backup.resolve().is_relative_to(source):
        raise ValueError("backup_source_overlap")
    if source.is_relative_to(root_resolved):
        relative = source.relative_to(root_resolved)
        if relative.parts[0] == "_external":
            raise ValueError("backup_reserved_target")
        target = backup / relative
    else:
        digest = sha256(os.path.normcase(str(source)).encode("utf-8")).hexdigest()
        if not source.name:
            raise ValueError("backup_source_overlap")
        target = backup / "_external" / digest / source.name
    _check_links(target, stop_at=root)
    if target == backup or not target.resolve().is_relative_to(backup.resolve()):
        raise ValueError("backup_target_escape")
    if (
        target == source
        or target.is_relative_to(source)
        or source.is_relative_to(target)
    ):
        raise ValueError("backup_source_overlap")
    return source, target


def _stop_requested(stop: threading.Event) -> None:
    if stop.is_set():
        raise InterruptedError("backup_stopped")


def _copy_backup(
    source: Path,
    target: Path,
    stop: threading.Event,
    *,
    excluded: tuple[Path, ...] = (),
    skipped_links: list[str] | None = None,
    source_stop: Path | None = None,
    target_stop: Path | None = None,
) -> None:
    """逐文件分块复制，跳过目录内符号链接与可重建运行时目录并响应停止信号。"""
    _stop_requested(stop)
    _check_links(source, stop_at=source_stop)
    _check_links(target, stop_at=target_stop)
    info = source.lstat()
    if stat.S_ISDIR(info.st_mode):
        target.mkdir()
        with os.scandir(source) as entries:
            for entry in entries:
                child = Path(entry.path)
                if any(child == skip for skip in excluded):
                    continue
                try:
                    child_info = child.lstat()
                except FileNotFoundError:
                    continue
                if _is_link(child) or not (
                    stat.S_ISDIR(child_info.st_mode) or stat.S_ISREG(child_info.st_mode)
                ):
                    if skipped_links is not None:
                        skipped_links.append(str(child))
                    continue
                if stat.S_ISREG(child_info.st_mode) and entry.name.endswith(".lock"):
                    continue
                _copy_backup(
                    child,
                    target / entry.name,
                    stop,
                    excluded=excluded,
                    skipped_links=skipped_links,
                    source_stop=source,
                    target_stop=target,
                )
        shutil.copystat(source, target, follow_symlinks=False)
    elif stat.S_ISREG(info.st_mode):
        descriptor = os.open(
            source,
            os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0),
        )
        with os.fdopen(descriptor, "rb") as input_file:
            opened = os.fstat(input_file.fileno())
            if (opened.st_dev, opened.st_ino) != (info.st_dev, info.st_ino):
                raise ValueError("backup_source_changed")
            with target.open("xb") as output:
                while True:
                    _stop_requested(stop)
                    chunk = input_file.read(1024 * 1024)
                    if not chunk:
                        break
                    output.write(chunk)
                output.flush()
                os.fsync(output.fileno())
        shutil.copystat(source, target, follow_symlinks=False)
    else:
        raise ValueError("backup_special_file_not_allowed")


def _remove_backup(path: Path, *, stop_at: Path | None = None) -> None:
    _check_links(path, stop_at=stop_at)
    if path.is_dir():
        shutil.rmtree(path)
    else:
        path.unlink(missing_ok=True)


def _backup_one(
    source: Path, target: Path, stop: threading.Event, *, root: Path | None = None
) -> str:
    """先复制候选，再发布；旧目录保留至发布完成后清理。"""
    base_root = root or Path.cwd()
    root_resolved = base_root.resolve()
    source_stop = root_resolved if source.is_relative_to(root_resolved) else None
    target_stop = base_root if target.is_relative_to(base_root) else root_resolved
    _check_links(source, stop_at=source_stop)
    _check_links(target, stop_at=target_stop)
    target.parent.mkdir(parents=True, exist_ok=True)
    stage = target.with_name(f".{target.name}.zx-stage-{uuid.uuid4().hex}")
    old = target.with_name(f".{target.name}.zx-old")
    _check_links(old, stop_at=target_stop)
    if old.exists():
        if not target.exists():
            os.replace(old, target)
        else:
            try:
                _remove_backup(old, stop_at=target_stop)
            except (OSError, ValueError):
                return "cleanup_retry_pending"
    skipped_links: list[str] = []
    try:
        _copy_backup(
            source,
            stage,
            stop,
            excluded=_excluded_runtime_dirs(base_root),
            skipped_links=skipped_links,
            source_stop=source_stop,
            target_stop=target_stop,
        )
        if skipped_links:
            preview = ", ".join(skipped_links[:5])
            suffix = f" 等 {len(skipped_links)} 项" if len(skipped_links) > 5 else ""
            logger.info(
                f"自动备份已跳过符号链接或特殊文件: {preview}{suffix}",
                "自动备份",
            )
        _stop_requested(stop)
        _check_links(source, stop_at=source_stop)
        _check_links(target, stop_at=target_stop)
        if target.exists():
            os.replace(target, old)
        try:
            os.replace(stage, target)
        except BaseException:
            if old.exists() and not target.exists():
                os.replace(old, target)
            raise
        try:
            if old.exists():
                _remove_backup(old, stop_at=target_stop)
        except (OSError, ValueError):
            return "cleanup_pending"
        return "completed"
    finally:
        if stage.exists():
            try:
                _remove_backup(stage, stop_at=target_stop)
            except (OSError, ValueError):
                logger.warning("备份候选清理待重试", "自动备份")


def _run_backup(values: list[str], root: Path, stop: threading.Event) -> dict:
    """顺序执行各来源并汇总成功、跳过、失败和清理状态。"""
    counts: Counter = Counter()
    selected: list[tuple[Path, Path]] = []
    for value in values:
        try:
            source, target = _backup_paths(value, root)
            if not source.exists():
                counts["missing"] += 1
                continue
            selected.append((source, target))
        except (OSError, ValueError) as error:
            counts["invalid"] += 1
            reason = (
                str(error) if isinstance(error, ValueError) else type(error).__name__
            )
            logger.warning(f"备份来源拒绝处理 | reason={reason}", "自动备份")
    selected.sort(key=lambda item: len(item[0].parts))
    accepted: list[Path] = []
    for source, target in selected:
        if stop.is_set():
            counts["stopped"] += 1
            continue
        if any(
            source == previous or source.is_relative_to(previous)
            for previous in accepted
        ):
            counts["duplicate"] += 1
            continue
        accepted.append(source)
        try:
            counts[_backup_one(source, target, stop, root=root)] += 1
        except InterruptedError:
            counts["stopped"] += 1
        except Exception as error:
            counts["failed"] += 1
            logger.error(
                f"备份项目失败，保留可恢复的旧备份 | source={source}",
                "自动备份",
                e=error,
            )
    return dict(counts)


@scheduler.scheduled_job("cron", hour=3, minute=25, max_instances=1, coalesce=True)
async def _():
    from zhenxun.services.scheduler.lifecycle import core_task_run

    async with core_task_run("auto_backup") as run:
        if not Config.get_config("_backup", "BACKUP_FLAG"):
            run.update(status="skipped", reason="config_disabled")
            return
        values = list(Config.get_config("_backup", "BACKUP_DIR_OR_FILE") or [])
        stop = threading.Event()
        async with _BACKUP_LOCK:
            worker = asyncio.create_task(
                asyncio.to_thread(_run_backup, values, Path.cwd().resolve(), stop)
            )
            try:
                result = await asyncio.shield(worker)
            except asyncio.CancelledError:
                stop.set()
                while not worker.done():
                    try:
                        await asyncio.shield(worker)
                    except asyncio.CancelledError:
                        continue
                if not worker.cancelled():
                    worker.result()
                raise
        run.update(
            processed=result.get("completed", 0) + result.get("cleanup_pending", 0),
            errors=sum(
                result.get(key, 0) for key in ("invalid", "failed", "recovery_required")
            ),
            skipped=sum(
                result.get(key, 0)
                for key in ("missing", "duplicate", "stopped", "cleanup_retry_pending")
            ),
            cleanup_pending=result.get("cleanup_pending", 0)
            + result.get("cleanup_retry_pending", 0),
            counts=result,
        )
        if not values:
            run.update(status="skipped", reason="no_sources")
        elif not run["processed"] and not run["errors"]:
            run.update(
                status="skipped",
                reason="cleanup_pending"
                if run["cleanup_pending"]
                else "sources_unavailable",
            )
        elif run["cleanup_pending"]:
            run["reason"] = "cleanup_pending"
