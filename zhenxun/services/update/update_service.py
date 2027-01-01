from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import contextmanager, nullcontext, suppress
from datetime import datetime, timezone
import hashlib
from html.parser import HTMLParser
import json
import logging
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import time
from typing import Any, Literal
from uuid import uuid4
import zipfile

import httpx
from packaging.version import Version

from zhenxun.configs.repo_config import (
    GITHUB_REPOS,
    aliyun_mirrored,
    git_worktree_environment,
    github_url,
    safe_directory_args,
    version_numbers,
)
from zhenxun.services.lifecycle import lifecycle_kernel
from zhenxun.services.network_proxy import ManagedAsyncClient
from zhenxun.services.resource_install import (
    RESOURCE_UPDATE_DISABLED,
    RESOURCE_UPDATE_LOCK,
    ResourceInstallError,
    ResourceTransaction,
    extract_resources_zip,
    prepare_resource_overlay,
    resource_updates_disabled,
    resources_ready,
    validate_resources,
)
from zhenxun.services.runtime_mutation import (
    RuntimeMutationBusyError,
    mutation_guard_lock,
    mutation_owner,
    runtime_mutation_coordinator,
)
from zhenxun.services.startup import startup_coordinator
from zhenxun.utils.atomic_json import (
    AtomicJsonLockTimeout,
    mutate_json_locked,
    read_json_locked,
    write_json_locked,
)

logger = logging.getLogger(__name__)

UpdateComponent = Literal["bot", "resource", "webui"]
UpdateChannel = Literal["main", "release"]
UpdateMethod = Literal["download", "git"]
UpdateSource = Literal["github", "aliyun"]

_ROOT = Path.cwd()
_UPDATE_ROOT = _ROOT / "data" / "update"
_STAGING_ROOT = _UPDATE_ROOT / "staging"
_BACKUP_ROOT = _UPDATE_ROOT / "backups"
_JOBS_ROOT = _UPDATE_ROOT / "jobs"
_PENDING_FILE = _UPDATE_ROOT / "pending.json"
_APPLIED_FILE = _UPDATE_ROOT / "applied.json"
_STATUS_CACHE_SECONDS = 300
_WEBUI_API_VERSION = 1
_RESOURCE_LEGACY_VERSION = Version("1.1.1")
_RESOURCE_RETRY_SECONDS = 600
_RESOURCE_RESTORE_WAIT_SECONDS = 15
_RESOURCE_TRANSIENT_BLOCKS = {
    "migration_operation_in_progress",
    "runtime_mutation_in_progress",
}
_QUICK_RETRY_SECONDS = 180
_QUICK_FAILURE_SECONDS = 30
_RESOURCE_STARTUP_TASK: asyncio.Task[None] | None = None
_RESOURCE_ACTIVE_TASK: asyncio.Task[None] | None = None
_WEBUI_RETRY_SECONDS = 600
_WEBUI_DOWNLOAD_SECONDS = 180
_RESOURCE_DOWNLOAD_SECONDS = 1800
_WEBUI_STARTUP_TASK: asyncio.Task[None] | None = None
_WEBUI_REFRESH: Callable[[], Awaitable[Any]] | None = None
_WEBUI_READY_MANIFEST: dict[str, Any] | None = None
_WEBUI_STARTUP_STATUS: dict[str, Any] = {}
webui_publication_lock = asyncio.Lock()
_HTTP_TIMEOUT = httpx.Timeout(15.0, connect=8.0)
_STATUS_LOCK = asyncio.Lock()
_JOB_LOCK = asyncio.Lock()
_STATUS_CACHE: tuple[float, dict[str, Any]] | None = None
_ACTIVE_TASK: asyncio.Task[None] | None = None
_ACTIVE_JOB_ID: str | None = None
_PREPARING_JOB_STATES = {"queued", "preparing", "staged"}
_RESOURCE_ENTRIES = (
    "font",
    "image",
    "record",
    "text",
    "themes",
    "__version__",
    "README.md",
)
_RESOURCE_REQUIRED_DIRS = ("font", "image", "record", "text", "themes")

_BOT_DEPENDENCY_FILES = ("pyproject.toml", "uv.lock", "requirements.txt")
_BOT_ROOT_FILES = (
    *_BOT_DEPENDENCY_FILES,
    "__version__",
    "resources.spec",
)

_ARCHIVE_FORMAT = "https://github.com/{repo}/archive/refs/{kind}/{ref}.zip"


class UpdateServiceError(RuntimeError):
    pass


class _BotUpdateRolledBack(UpdateServiceError):
    """本体更新失败，代码和依赖已恢复。"""


class ResourceHotSwapUnavailable(UpdateServiceError):
    pass


class _ResourcePaused(UpdateServiceError):
    """尚未进入资源文件事务，因维护或迁移让出调度。"""


def _blocked_version_reason(
    component: UpdateComponent,
    channel: UpdateChannel,
    value: object,
    current: object,
) -> str | None:
    """禁止安装低于本地的本体代码，正式版还须比当前版本新

    参数:
        component: 更新组件
        channel: 更新通道
        value: 正式版版本号
        current: 当前版本号

    返回:
        str | None: 禁止更新的原因，允许时为 None
    """
    if component != "bot":
        return None
    latest = version_numbers(value)
    installed = version_numbers(current)
    if channel == "main":
        if latest and installed and latest < installed:
            return "所选更新源的本体版本低于本地，已禁止降级。请换源或等待镜像同步。"
        return None
    if latest is None or installed is None:
        return "无法比较当前版本与正式版的版本号，已禁止更新到正式版。"
    if latest <= installed:
        return "该正式版不比当前版本新，更新会退回旧代码，已禁止。"
    return None


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _read_version_file(path: Path) -> str:
    if not path.is_file():
        return "unknown"
    value = path.read_text(encoding="utf-8").strip()
    return value.split(":", 1)[-1].strip() or "unknown"


def _read_webui_version() -> tuple[str, str | None]:
    manifest = _ROOT / "data" / "web_ui" / "public" / "version.json"
    if manifest.is_file():
        try:
            data = json.loads(manifest.read_text(encoding="utf-8"))
            version = str(data.get("version") or "unknown")
            commit = str(data.get("commit") or "").strip() or None
            return version, commit
        except (OSError, ValueError, TypeError, AttributeError):
            pass
    return "unknown", None


async def _get_json(url: str) -> Any:
    async with ManagedAsyncClient(
        timeout=_HTTP_TIMEOUT, follow_redirects=True
    ) as client:
        response = await client.get(
            url,
            headers={"Accept": "application/vnd.github+json"},
        )
        response.raise_for_status()
        return response.json()


async def _get_text(url: str) -> str:
    async with ManagedAsyncClient(
        timeout=_HTTP_TIMEOUT, follow_redirects=True
    ) as client:
        response = await client.get(url)
        response.raise_for_status()
        return response.text


async def _from_sources(
    component: UpdateComponent,
    aliyun: Callable[[str], Awaitable[Any]],
    github: Callable[[], Awaitable[Any]],
    source: UpdateSource = "aliyun",
) -> Any:
    """优先从云效镜像查询，云效不可用或未镜像时使用 GitHub

    参数:
        component: 更新组件
        aliyun: 以云效仓库名查询的函数
        github: GitHub 查询函数
        source: 更新源，github 时只查询 GitHub

    返回:
        Any: 查询结果
    """
    if source == "aliyun" and aliyun_mirrored(component):
        try:
            return await aliyun(GITHUB_REPOS[component].split("/", 1)[1])
        except Exception as exc:
            logger.warning(
                "WebUIUpdate: 云效查询失败，改用 GitHub（%s）", exc.__class__.__name__
            )
    return await github()


async def _branch_commit(
    component: UpdateComponent, branch: str, source: UpdateSource = "aliyun"
) -> str:
    """查询分支最新提交

    参数:
        component: 更新组件
        branch: 分支名称
        source: 更新源

    返回:
        str: 提交 SHA
    """
    from zhenxun.utils.github_utils.models import AliyunFileInfo

    async def github() -> str:
        result = await _get_json(
            f"https://api.github.com/repos/{GITHUB_REPOS[component]}/commits/{branch}"
        )
        return str(result.get("sha") or "").strip()

    return await _from_sources(
        component,
        lambda repo: AliyunFileInfo.get_newest_commit(repo, branch),
        github,
        source,
    )


async def _repo_text(
    component: UpdateComponent, ref: str, path: str, source: UpdateSource = "aliyun"
) -> str:
    """读取仓库指定引用下的文本文件

    参数:
        component: 更新组件
        ref: 分支、标签或提交
        path: 文件路径
        source: 更新源

    返回:
        str: 文件内容
    """
    from zhenxun.utils.github_utils.models import AliyunFileInfo

    if source == "aliyun" and aliyun_mirrored(component):
        try:
            return await AliyunFileInfo.get_file_content(
                path, GITHUB_REPOS[component].split("/", 1)[1], ref
            )
        except Exception:
            # 文件接口不可用时，不能拿 GitHub 分支的新版冒充镜像当前版本。
            if not re.fullmatch(r"[0-9a-f]{40}", ref):
                ref = await _branch_commit(component, ref, source)
    return await _get_text(
        f"https://raw.githubusercontent.com/{GITHUB_REPOS[component]}/{ref}/{path}"
    )


def _newest_tag(tags: list[str]) -> str:
    """按版本号选出最新标签，-fixN 视为修订版，无法解析的标签不参与比较

    参数:
        tags: 标签名

    返回:
        str: 最新标签
    """
    versions = []
    for tag in tags:
        value = re.sub(r"-fix(\d+)$", r".post\1", tag.removeprefix("v"))
        try:
            versions.append((Version(value), tag))
        except ValueError:
            continue
    if not versions:
        raise UpdateServiceError("release_not_found")
    return max(versions)[1]


async def _latest_release(source: UpdateSource = "aliyun") -> str:
    """查询本体最新正式版标签，云效按标签中的最高版本号判断

    参数:
        source: 更新源

    返回:
        str: 正式版标签
    """
    from zhenxun.utils.github_utils.models import AliyunFileInfo

    async def aliyun(repo: str) -> str:
        return _newest_tag(await AliyunFileInfo.list_tags(repo))

    async def github() -> str:
        release = await _get_json(
            f"https://api.github.com/repos/{GITHUB_REPOS['bot']}/releases/latest"
        )
        return str(release.get("tag_name") or release.get("name") or "").strip()

    return await _from_sources("bot", aliyun, github, source)


async def _remote_versions(
    channel: UpdateChannel, source: UpdateSource = "aliyun"
) -> dict[str, dict[str, Any]]:
    bot_ref = await _latest_release(source) if channel == "release" else "main"
    text = await _repo_text("bot", bot_ref, "__version__", source) if bot_ref else ""
    bot_code_version = text.split(":", 1)[-1].strip() or "unknown"
    bot_version = (bot_ref or "unknown") if channel == "release" else bot_code_version

    async def _webui_manifest_and_commit() -> tuple[str | None, str]:
        if source == "aliyun" and aliyun_mirrored("webui"):
            from zhenxun.utils.github_utils.models import AliyunFileInfo

            try:
                manifest_text, commit_id = await AliyunFileInfo.get_file_with_commit(
                    "version.json",
                    GITHUB_REPOS["webui"].split("/", 1)[1],
                    "dist",
                )
                if commit_id:
                    return manifest_text, commit_id
            except Exception as exc:
                logger.warning(
                    "WebUIUpdate: 云效读取 WebUI 版本清单失败，改用分支查询（%s）",
                    exc.__class__.__name__,
                )
        sha = await _branch_commit("webui", "dist", source)
        try:
            return await _repo_text("webui", sha, "version.json", source), sha
        except Exception:
            return None, sha

    if resource_updates_disabled():
        resource_text = ""
        webui_manifest_text, webui_sha = await _webui_manifest_and_commit()
    else:
        resource_text, (webui_manifest_text, webui_sha) = await asyncio.gather(
            _repo_text("resource", "main", "__version__", source),
            _webui_manifest_and_commit(),
        )
    resource_version = resource_text.split(":", 1)[-1].strip() or "unknown"
    webui_version = "unknown"
    webui_manifest = False
    webui_api_version: int | None = None
    webui_source_commit: str | None = None
    webui_revision: str | None = None
    try:
        if webui_manifest_text is None:
            raise ValueError("webui_manifest_unavailable")
        manifest = json.loads(webui_manifest_text)
        webui_version = str(manifest.get("version") or "unknown")
        webui_manifest = True
        webui_api_version = int(manifest.get("api_version"))
        webui_source_commit = str(manifest.get("commit") or "").strip() or None
        webui_revision = str(manifest.get("revision") or "").strip() or None
    except Exception:
        if webui_sha:
            webui_version = f"dist-{webui_sha[:7]}"

    return {
        "bot": {
            "version": bot_version,
            "code_version": bot_code_version,
            "ref": bot_ref,
            "manifest": True,
        },
        "resource": {
            "version": resource_version,
            "ref": "main",
            "manifest": True,
        },
        "webui": {
            "version": webui_version,
            "ref": "dist",
            "commit": webui_source_commit,
            "revision": webui_revision,
            "dist_commit": webui_sha or None,
            "manifest": webui_manifest,
            "api_version": webui_api_version,
        },
    }


def _component_status(
    component: UpdateComponent,
    current_version: str,
    current_commit: str | None,
    remote: dict[str, Any],
    channel: UpdateChannel = "main",
    *,
    current_revision: str | None = None,
) -> dict[str, Any]:
    latest_version = str(remote.get("version") or "unknown")
    latest_commit = str(remote.get("commit") or "").strip() or None
    comparable_current = (
        current_commit
        if component == "webui" and current_commit and latest_commit
        else current_version
    )
    comparable_latest = (
        latest_commit
        if component == "webui" and current_commit and latest_commit
        else latest_version
    )
    latest_revision = remote.get("revision")
    if component == "webui" and current_revision and latest_revision:
        comparable_current, comparable_latest = current_revision, latest_revision
    comparable = comparable_current != "unknown" and comparable_latest != "unknown"
    block_reason = (
        _blocked_version_reason(component, channel, latest_version, current_version)
        if latest_version != "unknown"
        else None
    )
    if (
        component == "bot"
        and channel == "release"
        and not block_reason
        and "code_version" in remote
    ):
        block_reason = _blocked_version_reason(
            "bot", channel, remote["code_version"], current_version
        )
    return {
        "component": component,
        "current_version": current_version,
        "current_commit": current_commit,
        "latest_version": latest_version,
        "latest_commit": latest_commit,
        "current_revision": current_revision,
        "latest_revision": latest_revision,
        "ref": remote.get("ref"),
        "manifest_available": bool(remote.get("manifest")),
        "compatible": (
            component != "webui" or remote.get("api_version") == _WEBUI_API_VERSION
        ),
        "comparable": comparable,
        "update_available": (
            comparable and comparable_current != comparable_latest and not block_reason
        ),
        "blocked": bool(block_reason),
        "block_reason": block_reason,
        "source": "official",
    }


async def check_updates(
    *,
    channel: UpdateChannel = "main",
    source: UpdateSource = "aliyun",
    refresh: bool = False,
) -> dict[str, Any]:
    global _STATUS_CACHE
    async with _STATUS_LOCK:
        now = time.monotonic()
        disabled = resource_updates_disabled()
        if (
            not refresh
            and _STATUS_CACHE is not None
            and now - _STATUS_CACHE[0] < _STATUS_CACHE_SECONDS
            and _STATUS_CACHE[1].get("channel") == channel
            and _STATUS_CACHE[1].get("source") == source
            and _STATUS_CACHE[1].get("resource_updates_disabled") == disabled
        ):
            return {
                **_STATUS_CACHE[1],
                "pending_job": pending_job(),
                "resource_startup_job": resource_startup_status(),
                "webui_startup_status": webui_startup_status(),
            }

        bot_current = _read_version_file(_ROOT / "__version__")
        resource_current = "unknown"
        with suppress(OSError, UnicodeError):
            resource_current = _read_version_file(_ROOT / "resources" / "__version__")
        webui_current, webui_commit = _read_webui_version()
        errors: list[str] = []
        try:
            remote = await _remote_versions(channel, source)
        except Exception as exc:
            logger.warning(
                "WebUIUpdate: 检查官方更新失败（%s）", exc.__class__.__name__
            )
            remote = {
                name: {"version": "unknown", "ref": None, "manifest": False}
                for name in ("bot", "resource", "webui")
            }
            errors.append("official_source_unavailable")

        result = {
            "channel": channel,
            "source": source,
            "checked_at": _now_iso(),
            "cache_ttl_seconds": _STATUS_CACHE_SECONDS,
            "launcher_managed": bool(os.getenv("ZHENXUN_LAUNCHER_PID")),
            "resource_updates_disabled": disabled,
            "components": {
                "bot": _component_status(
                    "bot", bot_current, None, remote["bot"], channel
                ),
                "resource": _component_status(
                    "resource", resource_current, None, remote["resource"], channel
                ),
                "webui": _component_status(
                    "webui",
                    webui_current,
                    webui_commit,
                    remote["webui"],
                    channel,
                    current_revision=_webui_manifest(_ROOT / "data/web_ui/public").get(
                        "revision"
                    ),
                ),
            },
            "errors": errors,
            "pending_job": pending_job(),
            "resource_startup_job": resource_startup_status(),
            "webui_startup_status": webui_startup_status(),
        }
        _STATUS_CACHE = (now, result)
        return result


def _job_path(job_id: str) -> Path:
    if not job_id or any(char not in "0123456789abcdef" for char in job_id):
        raise UpdateServiceError("invalid_job_id")
    return _JOBS_ROOT / f"{job_id}.json"


def _write_json(path: Path, value: dict[str, Any]) -> None:
    write_json_locked(path, value)


def read_job(job_id: str) -> dict[str, Any]:
    path = _job_path(job_id)
    if not path.is_file():
        raise UpdateServiceError("job_not_found")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise UpdateServiceError("job_unreadable") from exc
    if not isinstance(data, dict):
        raise UpdateServiceError("job_unreadable")
    return data


def job_status(job_id: str) -> dict[str, Any]:
    """读取更新任务，准备阶段的任务已不在本进程运行时标记为中断

    参数:
        job_id: 任务 ID

    返回:
        dict[str, Any]: 任务内容
    """
    job = read_job(job_id)
    if (
        job.get("apply_mode") == "webui_refresh_pending"
        and _WEBUI_READY_MANIFEST
        and _same_webui(job.get("published_manifest") or {}, _WEBUI_READY_MANIFEST)
    ):
        job = _update_job(
            job_id,
            state="completed",
            apply_mode="webui_refresh",
            phase="completed",
            completed_at=_now_iso(),
            error=None,
        )
    if job.get("state") in _PREPARING_JOB_STATES and (
        _ACTIVE_TASK is None or _ACTIVE_TASK.done()
    ):
        job = _update_job(
            job_id,
            state="failed",
            error="update_interrupted",
            progress=100,
            apply_mode="failed",
        )
    if job.get("startup_resource") and _resource_retry_paused(job):
        return {**job, "next_retry_at": None, "retry_paused": True}
    if job.get("startup_resource") and job.get("next_retry_at"):
        latest = resource_startup_status()
        if latest and latest["job_id"] != job_id:
            job = {**job, "retry_job_id": latest["job_id"]}
    return job


def _update_job(job_id: str, **changes: Any) -> dict[str, Any]:
    job = read_job(job_id)
    job.update(changes)
    job["updated_at"] = _now_iso()
    _write_json(_job_path(job_id), job)
    if (
        job.get("state") in {"completed", "cancelled"}
        or job.get("rollback_confirmed")
        or job.get("apply_mode") == "not_applied"
    ):
        from zhenxun.utils.restart_state import clear_pending_restart_state

        try:
            clear_pending_restart_state(f"webui.update:{job_id}", preserve_tickets=True)
        except Exception as error:
            logger.warning("更新已结算，重启提示待核验: %s", type(error).__name__)
    return job


def update_in_progress() -> bool:
    """更新任务是否正在准备或应用，包含尚未生成待重启记录的阶段。"""
    return _ACTIVE_TASK is not None and not _ACTIVE_TASK.done()


def pending_job() -> dict[str, Any] | None:
    if not _PENDING_FILE.is_file():
        return None
    try:
        value = json.loads(_PENDING_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(value, dict):
        return None
    return {
        "job_id": value.get("job_id"),
        "component": value.get("component"),
        "state": "pending_restart",
    }


def applied_update_pending(*, core_synced: bool = False) -> bool:
    """已进入恢复处理的历史任务不再触发新一轮健康检查。"""
    if not _APPLIED_FILE.is_file():
        return False
    try:
        applied = json.loads(_APPLIED_FILE.read_text("utf-8"))
        job_id = str(applied["job_id"])
        job = read_job(job_id)
    except (KeyError, TypeError, OSError, ValueError, UpdateServiceError):
        return not core_synced
    if core_synced:
        return (
            job.get("job_id") == job_id
            and job.get("state") == "verifying"
            and applied.get("skip_dependency_sync") is False
        )
    return job.get("job_id") != job_id or job.get("state") != "failed"


def expected_restore_mode(record: dict | None) -> str | None:
    """只接受更新应用之前已存在的迁移维护状态，不豁免新启动故障。"""
    if not record or record.get("state") not in {"recovery_required", "rolled_back"}:
        return None
    try:
        applied = json.loads(_APPLIED_FILE.read_text("utf-8"))
        job = read_job(applied["job_id"])
        if (
            applied["component"] != "bot"
            or job["component"] != "bot"
            or job["job_id"] != applied["job_id"]
            or job["state"] != "verifying"
        ):
            return None
        since = datetime.fromisoformat(record["recovery_since"])
        when = datetime.fromisoformat(applied["applied_at"])
        if since <= when:
            if record["state"] == "recovery_required":
                return "management_only"
            if (
                record.get("setup_account")
                and record.get("rollback_confirmed")
                and when <= datetime.fromisoformat(record["updated_at"])
            ):
                return "setup_only"
    except (OSError, TypeError, ValueError, KeyError, UpdateServiceError):
        return None
    return None


def is_legacy_dependency_failure(job: dict[str, Any]) -> bool:
    """判断已启动实例上的旧更新是否只剩失败历史，不代表更新成功。"""
    return (
        job.get("component") == "bot"
        and job.get("state") == "failed"
        and job.get("apply_mode") in {"restart_requested", "restart_pending"}
        and job.get("error")
        in {"dependency_sync_failed", "dependency_tool_unavailable"}
        and not job.get("rollback_error")
        and job.get("rollback_confirmed") is not False
        and not _PENDING_FILE.exists()
        and not _APPLIED_FILE.exists()
    )


def bot_dependency_digest(root: Path) -> str | None:
    """按本体依赖文件内容判断是否需要同步，忽略 Git 与 ZIP 的换行差异。"""
    digest = hashlib.sha256()
    try:
        for name in _BOT_DEPENDENCY_FILES:
            path = root / name
            if name == "requirements.txt" and not path.exists():
                continue
            content = path.read_bytes().replace(b"\r\n", b"\n")
            if not content.strip():
                return None
            digest.update(hashlib.sha256(content).digest())
    except OSError:
        return None
    return digest.hexdigest()


def _same_bot_dependencies(other: Path) -> bool:
    """只有能完整比对两份依赖声明和锁文件时才允许跳过同步。"""
    current = bot_dependency_digest(_ROOT)
    return current is not None and current == bot_dependency_digest(other)


def _installed_package_digest(
    root: Path, *, applied_at: float | None = None
) -> str | None:
    """按当前 Git 基准和本体覆盖范围核对文件，排除插件与字节码。"""

    def unreadable(error: OSError) -> None:
        raise error

    try:
        head = subprocess.check_output(
            ["git", *safe_directory_args(_ROOT), "rev-parse", "--verify", "HEAD"],
            cwd=_ROOT,
            env=git_worktree_environment(),
            stderr=subprocess.DEVNULL,
            timeout=10,
        )
        digest = hashlib.sha256(head.strip())
        files = [root / name for name in _BOT_ROOT_FILES if (root / name).is_file()]
        package = root / "zhenxun"
        if package.is_symlink():
            return None
        for directory, children, names in os.walk(package, onerror=unreadable):
            if Path(directory) == package and "plugins" in children:
                children.remove("plugins")
            if "__pycache__" in children:
                children.remove("__pycache__")
            if any((Path(directory) / name).is_symlink() for name in children):
                return None
            files.extend(
                Path(directory) / name
                for name in names
                if not name.endswith((".pyc", ".pyo"))
            )
        for path in sorted(files):
            if path.is_symlink():
                return None
            metadata = path.stat()
            if (
                applied_at is not None
                and max(metadata.st_mtime, metadata.st_ctime) > applied_at
            ):
                return None
            digest.update(path.relative_to(root).as_posix().encode() + b"\0")
            digest.update(bytes([bool(metadata.st_mode & stat.S_IXUSR)]))
            content = hashlib.sha256()
            with path.open("rb") as stream:
                while chunk := stream.read(1024 * 1024):
                    content.update(chunk)
            digest.update(content.digest())
        return digest.hexdigest()
    except (OSError, UnicodeError, subprocess.SubprocessError):
        return None


def _git_dirty() -> bool | None:
    """检查本体改动；Git 未能读取工作区时返回 None，供来源修复后复查。"""
    if not os.path.lexists(_ROOT / ".git"):
        return False

    try:
        result = subprocess.run(
            [
                "git",
                *safe_directory_args(_ROOT),
                "status",
                "--porcelain",
                "-z",
                "--untracked-files=no",
            ],
            cwd=_ROOT,
            env=git_worktree_environment(),
            capture_output=True,
            encoding="utf-8",
            errors="surrogateescape",
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return True
    if result.returncode:
        return None
    if not result.stdout:
        return False
    # 更新只替换工作区，不改写管理员的 Git 分支和暂存区。
    for change in result.stdout.rstrip("\0").split("\0"):
        path = change[3:]
        if change[:3] not in {" M ", " D "} or not (
            path in _BOT_ROOT_FILES
            or (path.startswith("zhenxun/") and not path.startswith("zhenxun/plugins/"))
        ):
            return True
    try:
        saved = json.loads((_UPDATE_ROOT / "bot-baseline.json").read_text("utf-8"))
    except (OSError, ValueError):
        return True
    expected = saved.get("digest") if isinstance(saved, dict) else None
    return not expected or _installed_package_digest(_ROOT) != expected


async def _latest_ref(
    component: UpdateComponent,
    channel: UpdateChannel,
    source: UpdateSource = "aliyun",
) -> str:
    if component in {"webui", "resource"}:
        branch = "dist" if component == "webui" else "main"
        ref = await _branch_commit(component, branch, source)
        if not re.fullmatch(r"[0-9a-f]{40}", ref):
            raise UpdateServiceError(f"{component}_ref_invalid")
        return ref
    if channel == "main":
        return "main"
    ref = await _latest_release(source)
    if not ref:
        raise UpdateServiceError("release_not_found")
    current = _read_version_file(_ROOT / "__version__")
    if _blocked_version_reason(component, channel, ref, current):
        raise UpdateServiceError("release_blocked")
    code_version = await _repo_text("bot", ref, "__version__", source)
    if _blocked_version_reason("bot", channel, code_version, current):
        raise UpdateServiceError("release_blocked")
    return ref


async def _download_archive(
    component: UpdateComponent, ref: str, destination: Path
) -> str:
    from zhenxun.services.lifecycle.deadline import wait_for_artifacts

    kind = "heads" if ref in {"main", "dist"} else "tags"
    url = _ARCHIVE_FORMAT.format(repo=GITHUB_REPOS[component], kind=kind, ref=ref)
    if component in {"webui", "resource"}:
        url = f"https://github.com/{GITHUB_REPOS[component]}/archive/{ref}.zip"

    digest = hashlib.sha256()
    partial = destination.with_name(f".{uuid4().hex}.part")
    written = 0

    async def transfer():
        nonlocal written
        async with ManagedAsyncClient(
            timeout=_HTTP_TIMEOUT, follow_redirects=True
        ) as client:
            async with client.stream("GET", url, timeout=_HTTP_TIMEOUT) as response:
                response.raise_for_status()
                with partial.open("xb") as stream:
                    async for chunk in response.aiter_bytes():
                        written += stream.write(chunk)
                        digest.update(chunk)

    timeout = (
        _RESOURCE_DOWNLOAD_SECONDS
        if component == "resource"
        else _WEBUI_DOWNLOAD_SECONDS
    )
    task = asyncio.create_task(transfer())
    try:
        await wait_for_artifacts([task], timeout, lambda: written)
        partial.replace(destination)
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        partial.unlink(missing_ok=True)
    return digest.hexdigest()


def _safe_extract(archive: Path, destination: Path) -> Path:
    destination.mkdir(parents=True, exist_ok=True)
    root = destination.resolve()
    with zipfile.ZipFile(archive) as bundle:
        for item in bundle.infolist():
            target = (destination / item.filename).resolve()
            if target != root and root not in target.parents:
                raise UpdateServiceError("archive_path_escape")
        bundle.extractall(destination)
    roots = [path for path in destination.iterdir() if path.is_dir()]
    if len(roots) != 1:
        raise UpdateServiceError("archive_root_invalid")
    return roots[0]


class _WebUIAssetParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.paths: set[str] = set()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        target = "src" if tag == "script" else "href" if tag == "link" else None
        if target is None:
            return
        for key, value in attrs:
            if (
                key == target
                and value
                and not value.startswith(("http://", "https://", "//"))
            ):
                self.paths.add(value.split("?", 1)[0].split("#", 1)[0].lstrip("/"))


def _validate_webui_staging(root: Path) -> dict[str, Any]:
    try:
        manifest = json.loads((root / "version.json").read_text(encoding="utf-8"))
        api_version = int(manifest.get("api_version"))
        version = str(manifest.get("version") or "").strip()
        Version(version)
    except (OSError, TypeError, ValueError, AttributeError) as exc:
        raise UpdateServiceError("webui_manifest_invalid") from exc
    if not version or api_version != _WEBUI_API_VERSION:
        raise UpdateServiceError("webui_api_incompatible")

    parser = _WebUIAssetParser()
    try:
        parser.feed((root / "index.html").read_text(encoding="utf-8-sig"))
    except (OSError, ValueError) as exc:
        raise UpdateServiceError("webui_assets_incomplete") from exc
    if not parser.paths or any(
        not (root / path).resolve().is_relative_to(root.resolve())
        or not (root / path).is_file()
        for path in parser.paths
    ):
        raise UpdateServiceError("webui_assets_incomplete")
    return manifest


def webui_resources_compatible(root: Path) -> bool:
    """确认本地页面清单、接口协议及入口资源均可用。"""
    try:
        _validate_webui_staging(root)
    except UpdateServiceError:
        return False
    return True


def _bot_source_identity() -> str:
    """读取本体版本与核心源码身份，忽略运行数据和扩展插件。"""
    try:
        digest = hashlib.sha256((_ROOT / "__version__").read_bytes())
        core = _ROOT / "zhenxun"
        files = sorted(
            path
            for path in core.rglob("*.py")
            if path.relative_to(core).parts[0] != "plugins" and not path.is_symlink()
        )
        if not files:
            raise OSError("core_source_missing")
        for path in files:
            digest.update(path.relative_to(_ROOT).as_posix().encode())
            digest.update(b"\0")
            digest.update(path.read_bytes())
        if (_ROOT / ".git").exists():
            try:
                result = subprocess.run(
                    ["git", "rev-parse", "HEAD"],
                    cwd=_ROOT,
                    capture_output=True,
                    text=True,
                    timeout=5,
                    check=False,
                )
                if result.returncode == 0:
                    digest.update(result.stdout.strip().encode())
            except (OSError, subprocess.SubprocessError):
                pass
        return digest.hexdigest()
    except OSError as error:
        raise UpdateServiceError("webui_bot_identity_unavailable") from error


def _webui_manifest(root: Path) -> dict[str, Any]:
    """读取完整且兼容的本地页面身份，不可用时返回空映射。"""
    try:
        return _validate_webui_staging(root)
    except (UpdateServiceError, OSError, ValueError):
        return {}


def _same_webui(left: dict, right: dict) -> bool:
    """优先按构建修订比较页面，兼容仅记录源码提交或版本的旧清单。"""
    if left.get("version") and right.get("version"):
        if Version(str(left["version"])) != Version(str(right["version"])):
            return False
    for key in ("revision", "commit", "version"):
        if (
            left.get(key)
            and right.get(key)
            and "unknown" not in (left[key], right[key])
        ):
            return left[key] == right[key]
    return False


def record_webui_ready(manifest: dict[str, Any] | None) -> None:
    """记录页面入口与静态挂载已确认可用的发布身份。"""
    global _WEBUI_READY_MANIFEST
    _WEBUI_READY_MANIFEST = dict(manifest) if manifest else None


async def _webui_release() -> dict[str, Any]:
    """从同一不可变发布提交读取 WebUI 版本身份。"""
    ref = await _latest_ref("webui", "main")
    manifest = json.loads(await _repo_text("webui", ref, "version.json"))
    try:
        if not isinstance(manifest, dict):
            raise ValueError
        Version(str(manifest["version"]))
        if int(manifest["api_version"]) != _WEBUI_API_VERSION:
            raise UpdateServiceError("webui_api_incompatible")
        for key in ("revision", "commit"):
            if manifest.get(key) is not None and not isinstance(manifest[key], str):
                raise ValueError
    except (KeyError, ValueError, TypeError) as error:
        raise UpdateServiceError("webui_manifest_invalid") from error
    return {
        key: value
        for key, value in {**manifest, "dist_commit": ref}.items()
        if key in {"version", "commit", "revision", "api_version", "dist_commit"}
    }


def _validate_webui_check(record: Any) -> dict:
    """验证启动检查收据，不把损坏或未知版本视为未检查。"""
    if not isinstance(record, dict) or record.get("schema_version") != 1:
        raise UpdateServiceError("webui_check_record_invalid")
    for key in ("bot_identity", "checked_bot_identity", "attempt_id", "job_id"):
        if record.get(key) is not None:
            length = 64 if key.endswith("identity") else 32
            if not isinstance(record[key], str) or not re.fullmatch(
                rf"[0-9a-f]{{{length}}}", record[key]
            ):
                raise UpdateServiceError("webui_check_record_invalid")
    if record.get("target") is not None and not isinstance(record["target"], dict):
        raise UpdateServiceError("webui_check_record_invalid")
    if record.get("target") is not None:
        target = record["target"]
        try:
            Version(str(target["version"]))
            if (
                int(target["api_version"]) != _WEBUI_API_VERSION
                or not re.fullmatch(r"[0-9a-f]{40}", str(target["dist_commit"]))
                or any(
                    target.get(key) is not None and not isinstance(target[key], str)
                    for key in ("revision", "commit")
                )
            ):
                raise ValueError
        except (KeyError, TypeError, ValueError) as error:
            raise UpdateServiceError("webui_check_record_invalid") from error
    if record.get("error") is not None and not isinstance(record["error"], str):
        raise UpdateServiceError("webui_check_record_invalid")
    if record.get("state") not in {
        None,
        "checking",
        "queued",
        "publishing",
        "completed",
        "waiting_retry",
        "refresh_pending",
    }:
        raise UpdateServiceError("webui_check_record_invalid")
    if record.get("state") == "completed" and not record.get("checked_bot_identity"):
        raise UpdateServiceError("webui_check_record_invalid")
    if record.get("state") and not record.get("bot_identity"):
        raise UpdateServiceError("webui_check_record_invalid")
    if record.get("next_retry_at"):
        try:
            value = datetime.fromisoformat(record["next_retry_at"])
            if value.tzinfo is None:
                raise ValueError
        except (TypeError, ValueError) as error:
            raise UpdateServiceError("webui_check_record_invalid") from error
    return record


def _read_webui_check() -> dict:
    """读取持久化检查结果，保留不可读记录供处理。"""
    path = _JOBS_ROOT.parent / "webui-startup.json"
    if not path.parent.exists():
        return {"schema_version": 1}
    try:
        return _validate_webui_check(
            read_json_locked(path, {"schema_version": 1}, strict=True)
        )
    except (OSError, RuntimeError, TimeoutError) as error:
        raise UpdateServiceError("webui_check_record_invalid") from error


def _claim_webui_check(identity: str) -> dict:
    """为当前启动接管未完成检查，保留同一升级任务的重试时间。"""
    path = _JOBS_ROOT.parent / "webui-startup.json"
    path.parent.mkdir(parents=True, exist_ok=True)

    def claim(record: dict) -> dict:
        _validate_webui_check(record)
        if _bot_source_identity() != identity:
            raise UpdateServiceError("webui_check_superseded")
        if record.get("bot_identity") != identity or record.get("state") == "completed":
            checked = record.get("checked_bot_identity")
            record.clear()
            record.update(
                schema_version=1, checked_bot_identity=checked, state="checking"
            )
        record.update(bot_identity=identity, attempt_id=uuid4().hex)
        return dict(record)

    return mutate_json_locked(path, {"schema_version": 1}, claim, strict=True)


def _save_webui_check(check: dict, **changes: Any) -> bool:
    """仅当前源码身份及当前启动持有者可以更新检查收据。"""

    def save(record: dict) -> bool:
        _validate_webui_check(record)
        if (
            record.get("attempt_id") != check["attempt_id"]
            or record.get("bot_identity") != check["bot_identity"]
            or _bot_source_identity() != check["bot_identity"]
        ):
            return False
        record.update(changes)
        check.update(changes)
        return True

    return mutate_json_locked(
        _JOBS_ROOT.parent / "webui-startup.json",
        {"schema_version": 1},
        save,
        write_if=bool,
        strict=True,
    )


async def set_resource_updates_disabled(disabled: bool) -> None:
    """保存实例级资源策略，不打断正在写入或等待重启的资源事务。"""
    async with _JOB_LOCK:
        if disabled:
            active = _ACTIVE_TASK is not None and not _ACTIVE_TASK.done()
            if (
                RESOURCE_UPDATE_LOCK.locked()
                or (pending_job() or {}).get("component") == "resource"
                or (
                    active
                    and _ACTIVE_JOB_ID
                    and read_job(_ACTIVE_JOB_ID)["component"] == "resource"
                )
            ):
                raise UpdateServiceError("resource_update_busy")
            RESOURCE_UPDATE_DISABLED.parent.mkdir(parents=True, exist_ok=True)
            RESOURCE_UPDATE_DISABLED.touch()
            await stop_resource_update()
        else:
            RESOURCE_UPDATE_DISABLED.unlink(missing_ok=True)


def resource_update_required(root: Path | None = None) -> bool:
    """判断资源是否过旧、缺失或不满足本体要求。"""
    root = root or _ROOT / "resources"
    try:
        version = validate_resources(root, _ROOT / "resources.spec")
        return Version(version) <= _RESOURCE_LEGACY_VERSION
    except (ResourceInstallError, OSError, ValueError):
        return True


def _resource_retry_paused(job: dict[str, Any]) -> bool:
    """已停止的启动任务不再向管理页预告重试。"""
    waiting = (job.get("state") == "failed" and job.get("next_retry_at")) or (
        job.get("state") == "completed" and not job.get("runtime_ready")
    )
    return bool(waiting) and (
        _RESOURCE_STARTUP_TASK is None or _RESOURCE_STARTUP_TASK.done()
    )


def resource_startup_status() -> dict[str, Any] | None:
    """读取自动资源更新的持久化任务，供已授权管理页面续查。"""
    pointer = _JOBS_ROOT.parent / "resource-startup.json"
    if not pointer.is_file():
        return None
    try:
        value = json.loads(pointer.read_text("utf-8"))
        job = read_job(value["job_id"])
        return None if _resource_retry_paused(job) else job
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise UpdateServiceError("resource_startup_record_invalid") from exc


@contextmanager
def _resource_window():
    """与迁移占位互斥，只在锁内核对状态、登记任务或写入待重启指针。"""
    from zhenxun.services.migration import state

    try:
        with mutation_guard_lock():
            try:
                record, owner = state.current_snapshot()
            except AtomicJsonLockTimeout as error:
                raise _ResourcePaused("runtime_mutation_in_progress") from error
            except (OSError, RuntimeError) as error:
                raise _ResourcePaused("migration_recovery_required") from error
            if record and record["state"] == "recovery_required":
                raise _ResourcePaused("migration_recovery_required")
            if (record and record["state"] not in state.TERMINAL) or (
                owner and owner.get("kind") == "restore"
            ):
                raise _ResourcePaused("migration_operation_in_progress")
            if startup_coordinator.runtime_unavailable:
                raise _ResourcePaused("resource_management_only")
            yield
    except RuntimeMutationBusyError as error:
        raise _ResourcePaused("runtime_mutation_in_progress") from error


def _check_resource_access() -> None:
    """耗时工作只做前置检查，不跨扫描或下载持锁。"""
    with _resource_window():
        pass


async def _recover_resource_components() -> None:
    """资源可用后依次恢复资源检查和被阻塞的渲染组件。"""
    if lifecycle_kernel.shutdown_requested:
        raise asyncio.CancelledError
    await _webui_disk(_check_resource_access)
    await lifecycle_kernel.start_components({"warmup:resources", "warmup:renderer"})
    lifecycle_kernel.component_context("warmup:renderer")


async def _retry_resource_update() -> None:
    """暂时占用时原任务等待，维护时暂停，实际更新失败才退避重试。"""
    global _RESOURCE_ACTIVE_TASK
    try:
        previous = resource_startup_status()
    except UpdateServiceError:
        logger.exception("资源自动更新记录无法读取，已暂停自动覆盖")
        return
    if previous and previous["state"] in {"applying", "recovery_required"}:
        if previous["state"] == "applying":
            _update_job(
                previous["job_id"], state="recovery_required", next_retry_at=None
            )
        logger.error("资源更新结果待核验，已暂停自动覆盖：%s", previous["job_id"])
        return
    if resource_updates_disabled() or startup_coordinator.runtime_unavailable:
        return
    # 管理阶段先登记任务。运行阶段成功和失败都会唤醒，首次配置则跳过。
    await startup_coordinator.wait_runtime_ready()
    while (
        not lifecycle_kernel.shutdown_requested
        and not startup_coordinator.runtime_unavailable
        and not resource_updates_disabled()
    ):
        job_id = None
        started = time.monotonic()
        try:
            await _webui_disk(_check_resource_access)
            if not await _webui_disk(resource_update_required):
                current = resource_startup_status()
                if current:
                    job_id = current["job_id"]
                await _recover_resource_components()
                if job_id and current:
                    _update_job(
                        job_id,
                        runtime_ready=True,
                        next_retry_at=None,
                        runtime_error=None,
                        retry_resolved=current["state"] != "completed",
                    )
                return
            if _ACTIVE_TASK is not None and not _ACTIVE_TASK.done():
                await asyncio.gather(
                    asyncio.shield(_ACTIVE_TASK), return_exceptions=True
                )
                continue
            job = await create_update_job(
                component="resource",
                channel="main",
                method="download",
                source="aliyun",
                force=True,
                startup_resource=True,
            )
            job_id = job["job_id"]
            _RESOURCE_ACTIVE_TASK = _ACTIVE_TASK
            if _RESOURCE_ACTIVE_TASK is not None:
                await asyncio.gather(
                    asyncio.shield(_RESOURCE_ACTIVE_TASK), return_exceptions=True
                )
            job = read_job(job_id)
            if job["state"] == "recovery_required":
                return
            if job["state"] == "cancelled":
                if job.get("error") in _RESOURCE_TRANSIENT_BLOCKS:
                    raise _ResourcePaused(job["error"])
                if job.get("error") == "update_cancelled":
                    logger.info("资源自动更新已手动取消，本次运行不再自动重试")
                return
            if job["state"] != "completed":
                raise UpdateServiceError(job.get("error") or "resource_update_failed")
            await _recover_resource_components()
            _update_job(job_id, runtime_ready=True, next_retry_at=None)
            logger.info("资源自动更新完成")
            return
        except asyncio.CancelledError:
            raise
        except _ResourcePaused as exc:
            if str(exc) not in _RESOURCE_TRANSIENT_BLOCKS:
                return
            await asyncio.sleep(_RESOURCE_RESTORE_WAIT_SECONDS)
        except Exception as exc:
            code = (
                str(exc) if isinstance(exc, UpdateServiceError) else type(exc).__name__
            )
            delay = _retry_delay(started, _RESOURCE_RETRY_SECONDS)
            logger.warning("资源自动更新未完成：%s，%s 秒后重试", code, delay)
            if job_id:
                with suppress(OSError, UpdateServiceError):
                    _update_job(
                        job_id,
                        next_retry_at=datetime.fromtimestamp(
                            time.time() + delay, timezone.utc
                        ).isoformat(),
                        runtime_error=code
                        if read_job(job_id)["state"] == "completed"
                        else None,
                    )
            await asyncio.sleep(delay)


def _retry_delay(started: float, slow: int) -> int:
    """按本轮耗时决定重试间隔，很快失败的尽早重试

    参数:
        started: 本轮开始时的单调时钟读数
        slow: 长时间下载后失败的重试间隔秒数

    返回:
        int: 重试间隔秒数
    """
    quick = time.monotonic() - started < _QUICK_FAILURE_SECONDS
    return min(_QUICK_RETRY_SECONDS, slow) if quick else slow


def start_resource_update() -> None:
    """启动归属于管理生命周期的单实例资源更新任务。"""
    global _RESOURCE_STARTUP_TASK
    if _RESOURCE_STARTUP_TASK is None or _RESOURCE_STARTUP_TASK.done():
        _RESOURCE_STARTUP_TASK = lifecycle_kernel.spawn_task(
            "management:resource-update",
            _retry_resource_update(),
            name="resource-startup-update",
        )


async def stop_resource_update() -> None:
    """停止自动资源更新，等待当前文件事务完成回滚或提交。"""
    global _RESOURCE_STARTUP_TASK, _RESOURCE_ACTIVE_TASK
    tasks = [
        task
        for task in (_RESOURCE_STARTUP_TASK, _RESOURCE_ACTIVE_TASK)
        if task is not None and not task.done()
    ]
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    _RESOURCE_STARTUP_TASK = _RESOURCE_ACTIVE_TASK = None


def webui_startup_status() -> dict[str, Any]:
    """返回不含连接信息和内部路径的启动更新状态。"""
    status = dict(_WEBUI_STARTUP_STATUS)
    if job_id := status.get("job_id"):
        try:
            job = read_job(job_id)
            if status.get("state") == "queued":
                status["state"] = job.get("phase") or job["state"]
        except UpdateServiceError:
            pass
    return {key: status.get(key) for key in ("state", "reason", "next_retry_at")}


async def _webui_disk(callback: Callable, *args: Any, **kwargs: Any) -> Any:
    """取消时等待文件操作结束，避免临时目录清理与写入竞争。"""
    task = asyncio.create_task(asyncio.to_thread(callback, *args, **kwargs))
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    result = task.result()
    if cancelled:
        raise asyncio.CancelledError
    return result


async def _retry_webui_update() -> None:
    """本体升级后核对页面发布身份，未完成检查每十分钟续试。"""
    root = _ROOT / "data" / "web_ui" / "public"
    try:
        identity = await _webui_disk(_bot_source_identity)
        previous = await _webui_disk(_read_webui_check)
        if (
            previous.get("checked_bot_identity") == identity
            and previous.get("state") == "completed"
            and await _webui_disk(webui_resources_compatible, root)
        ):
            _WEBUI_STARTUP_STATUS.update(
                state="completed", reason=None, next_retry_at=None
            )
            return
        check = await _webui_disk(_claim_webui_check, identity)
    except Exception as error:
        logger.warning("WebUI 启动检查状态暂不可确认：%s", type(error).__name__)
        _WEBUI_STARTUP_STATUS.update(
            state="state_unknown",
            reason="启动检查记录或本体身份暂不可确认，请检查日志。",
            next_retry_at=None,
        )
        return
    while True:
        retry_at = check.get("next_retry_at")
        if retry_at:
            delay = datetime.fromisoformat(retry_at).timestamp() - time.time()
            _WEBUI_STARTUP_STATUS.update(
                state=check.get("state", "waiting_retry"),
                reason=_webui_failure_reason(check.get("error") or "update_failed"),
                next_retry_at=retry_at,
            )
            if delay > 0:
                await asyncio.sleep(delay)
        started = time.monotonic()
        try:
            if _ACTIVE_TASK is not None and not _ACTIVE_TASK.done():
                await asyncio.gather(
                    asyncio.shield(_ACTIVE_TASK), return_exceptions=True
                )
            if not await _webui_disk(
                _save_webui_check, check, state="checking", next_retry_at=None
            ):
                return
            _WEBUI_STARTUP_STATUS.update(
                state="checking", reason=None, next_retry_at=None
            )
            current = await _webui_disk(_webui_manifest, root)
            target = check.get("target")
            if check.get("job_id") and target and _same_webui(current, target):
                job = await _refresh_webui_job(check["job_id"])
                if job.get("apply_mode") == "webui_refresh_pending":
                    raise UpdateServiceError("webui_refresh_failed")
            else:
                target = await asyncio.wait_for(_webui_release(), 30)
                if not await _webui_disk(_save_webui_check, check, target=target):
                    return
                if not current or not (
                    _same_webui(current, target)
                    or Version(str(current["version"]))
                    > Version(str(target["version"]))
                    or (
                        Version(str(current["version"]))
                        == Version(str(target["version"]))
                        and await _webui_disk(webui_resources_compatible, root)
                    )
                ):
                    job = await create_update_job(
                        component="webui",
                        channel="main",
                        method="download",
                        source="aliyun",
                        force=False,
                        startup_webui=True,
                        webui_target=target,
                        webui_baseline=current,
                        webui_check=check,
                    )
                    job_id = job["job_id"]
                    if not await _webui_disk(_save_webui_check, check, job_id=job_id):
                        return
                    _WEBUI_STARTUP_STATUS.update(
                        state="queued", job_id=job_id, reason=None, next_retry_at=None
                    )
                    if _ACTIVE_TASK is not None:
                        await asyncio.gather(
                            asyncio.shield(_ACTIVE_TASK), return_exceptions=True
                        )
                    job = read_job(job_id)
                    if job["state"] == "cancelled":
                        logger.info("WebUI 自动更新已手动取消，本次运行不再自动重试")
                        _WEBUI_STARTUP_STATUS.update(
                            state="waiting_retry",
                            reason="更新已手动取消，重启 Bot 后重新检查。",
                            next_retry_at=None,
                        )
                        return
                    if (
                        job["state"] != "completed"
                        or job.get("apply_mode") == "webui_refresh_pending"
                    ):
                        raise UpdateServiceError(
                            job.get("error") or "webui_update_failed"
                        )
                elif _WEBUI_REFRESH is not None:
                    await _WEBUI_REFRESH()
            if await _webui_disk(
                _save_webui_check,
                check,
                state="completed",
                checked_bot_identity=identity,
                checked_at=_now_iso(),
                next_retry_at=None,
                error=None,
            ):
                _WEBUI_STARTUP_STATUS.update(
                    state="completed", reason=None, next_retry_at=None
                )
            return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            code = (
                str(exc) if isinstance(exc, UpdateServiceError) else type(exc).__name__
            )
            delay = _retry_delay(started, _WEBUI_RETRY_SECONDS)
            logger.warning("WebUI 自动更新失败：%s，%s 秒后重试", code, delay)
            retry_at = datetime.fromtimestamp(
                time.time() + delay, timezone.utc
            ).isoformat()
            _WEBUI_STARTUP_STATUS.update(
                state="refresh_pending"
                if code == "webui_refresh_failed"
                else "waiting_retry",
                next_retry_at=retry_at,
                reason=_webui_failure_reason(code),
            )
            try:
                if not await _webui_disk(
                    _save_webui_check,
                    check,
                    state=_WEBUI_STARTUP_STATUS["state"],
                    next_retry_at=retry_at,
                    error=code,
                ):
                    return
            except Exception:
                logger.exception("WebUI 更新重试信息保存失败")
                _WEBUI_STARTUP_STATUS.update(
                    state="state_unknown",
                    reason="检查记录无法保存，请检查日志。",
                    next_retry_at=None,
                )
                return


async def _refresh_webui_job(job_id: str) -> dict[str, Any]:
    """刷新已发布页面，失败保留可重试结果而不重新下载。"""
    if read_job(job_id).get("component") != "webui":
        raise UpdateServiceError("webui_check_record_invalid")
    record_webui_ready(None)
    try:
        if _WEBUI_REFRESH is None:
            raise UpdateServiceError("webui_refresh_unavailable")
        await _WEBUI_REFRESH()
    except Exception:
        logger.exception("WebUI 资源已发布，刷新待重试")
        return _update_job(
            job_id,
            state="completed",
            progress=100,
            restart_required=False,
            apply_mode="webui_refresh_pending",
            phase="refresh_pending",
            error="webui_refresh_failed",
        )
    return _update_job(
        job_id,
        state="completed",
        progress=100,
        completed_at=_now_iso(),
        restart_required=False,
        apply_mode="webui_refresh",
        phase="completed",
        error=None,
    )


def start_webui_update(refresh: Callable[[], Awaitable[Any]]) -> None:
    """注册资源刷新回调并恢复单实例启动检查。"""
    global _WEBUI_STARTUP_TASK, _WEBUI_REFRESH
    _WEBUI_REFRESH = refresh
    if _WEBUI_STARTUP_TASK is None or _WEBUI_STARTUP_TASK.done():
        _WEBUI_STARTUP_STATUS.clear()
        _WEBUI_STARTUP_TASK = lifecycle_kernel.spawn_task(
            "management:webui", _retry_webui_update(), name="webui-startup-update"
        )


async def stop_webui_update() -> None:
    """停止启动更新和未完成的页面更新任务，等待文件操作收尾。"""
    global _WEBUI_STARTUP_TASK, _WEBUI_REFRESH
    tasks = [
        task
        for task in (_WEBUI_STARTUP_TASK, _ACTIVE_TASK)
        if task and not task.done() and task is not _RESOURCE_ACTIVE_TASK
    ]
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    _WEBUI_STARTUP_TASK = None
    _WEBUI_REFRESH = None


def _webui_failure_reason(code: str) -> str:
    """将更新错误转换为公开页面可展示的固定诊断。"""
    reasons = {
        "update_origin_unverified": "无法核对本地更新源，请检查 Git 配置及写入权限",
        "webui_candidate_not_newer": "发布源尚未提供预期的新版页面",
        "webui_target_mismatch": "候选页面与本次检查的发布身份不符",
        "webui_publish_superseded": "页面已被另一项更新替换，将重新核对发布版本",
        "webui_check_superseded": "启动检查已由新的启动接管",
        "webui_refresh_failed": "页面已发布，刷新待重试，无需重启 Bot",
        "webui_api_incompatible": "发布页面与当前后端接口不兼容",
        "webui_manifest_invalid": "发布页面的版本清单缺失或无效",
        "webui_assets_incomplete": "下载的页面资源不完整",
        "staged_package_incomplete": "下载的发布包不完整",
        "update_in_progress": "另一项更新正在运行",
        "pending_update_exists": "另一项更新正在等待重启应用",
        "PermissionError": "资源目录被占用或没有写入权限",
        "TimeoutError": "下载超过本轮时间限制",
        "TimeoutExpired": "下载超过本轮时间限制",
        "migration_operation_in_progress": "恢复或切换数据库任务尚未结束",
        "runtime_mutation_in_progress": "另一项变更正在执行",
    }
    if code in reasons:
        return reasons[code] + "，稍后自动重试。"
    safe_code = code if re.fullmatch(r"[A-Za-z0-9_]{1,80}", code) else "update_failed"
    return f"更新未完成（{safe_code}），稍后自动重试。"


async def _clone(
    component: UpdateComponent, ref: str, destination: Path, source: UpdateSource
) -> Path:
    """在独立目录拉取，和商店共用包进度、超时及取消时的进程树回收。"""
    from zhenxun.utils.repo_utils.utils import (
        prepare_aliyun_url,
        run_git_command,
        update_git_transport,
    )

    repo_url = github_url(component)
    repo_url, git_env = update_git_transport(
        prepare_aliyun_url(repo_url)
        if source == "aliyun" and aliyun_mirrored(component)
        else repo_url
    )
    if component in {"webui", "resource"}:
        commands = [
            (["init", str(destination)], False),
            (["-C", str(destination), "fetch", "--depth", "1", repo_url, ref], True),
            (["-C", str(destination), "checkout", "--detach", "FETCH_HEAD"], False),
        ]
    else:
        commands = [
            (
                [
                    "clone",
                    "--depth",
                    "1",
                    "--branch",
                    ref,
                    "--single-branch",
                    repo_url,
                    str(destination),
                ],
                True,
            )
        ]
    timeout = _RESOURCE_DOWNLOAD_SECONDS if component == "resource" else 300
    for args, transfer in commands:
        success, _, stderr = await run_git_command(
            args,
            cwd=_ROOT,
            env=git_env,
            isolated_env=True,
            timeout_seconds=timeout,
            pack_root=destination if transfer else None,
        )
        if not success:
            break
    if not success:
        from zhenxun.utils.repo_utils.utils import redact_git_output

        safe_stderr = redact_git_output(stderr).strip()
        if safe_stderr:
            detail = safe_stderr.splitlines()[-1][:240]
            logger.warning(
                "WebUIUpdate: git 拉取失败 component=%s source=%s detail=%s",
                component,
                source,
                detail,
            )
        stderr = stderr.lower()
        transport_markers = (
            "could not resolve host",
            "failed to connect",
            "unable to access",
            "connection reset",
            "connection timed out",
            "operation timed out",
            "命令执行超时",
            "tls",
            "rpc failed",
            "early eof",
            "http 502",
            "http 503",
            "http 504",
        )
        raise UpdateServiceError(
            "git_transport_failed"
            if any(marker in stderr for marker in transport_markers)
            else "official_git_clone_failed"
        )
    return destination


def _validate_staging(
    component: UpdateComponent,
    root: Path,
    *,
    startup_resource: bool = False,
    webui_target: dict[str, Any] | None = None,
) -> None:
    """校验暂存包及其更新目标，复用同一次校验得到的版本和清单。"""
    if component == "bot":
        required = (root / "zhenxun", root / "pyproject.toml", root / "__version__")
    elif component == "resource":
        required = (root / "__version__",)
    else:
        required = (root / "index.html", root / "js", root / "css")
    if any(not path.exists() for path in required):
        raise UpdateServiceError("staged_package_incomplete")
    if component == "bot":
        candidate = _read_version_file(root / "__version__")
        if not version_numbers(candidate):
            raise UpdateServiceError("staged_package_incomplete")
        if _blocked_version_reason(
            "bot", "main", candidate, _read_version_file(_ROOT / "__version__")
        ):
            raise UpdateServiceError("update_source_older")
    elif component == "webui":
        manifest = _validate_webui_staging(root)
        if webui_target and not _same_webui(manifest, webui_target):
            raise UpdateServiceError("webui_target_mismatch")
    elif component == "resource":
        version = validate_resources(root, _ROOT / "resources.spec")
        if startup_resource and Version(version) <= _RESOURCE_LEGACY_VERSION:
            raise UpdateServiceError("resource_candidate_not_newer")


def _clear_readonly(function: Any, target: str, _error: Any) -> None:
    os.chmod(target, stat.S_IWRITE)
    function(target)


def _remove_entry(path: Path) -> None:
    """删除文件或目录，遇到只读文件时去掉只读属性后重试

    参数:
        path: 要删除的路径
    """
    if path.is_dir() and not path.is_symlink():
        shutil.rmtree(path, onerror=_clear_readonly)
    elif path.exists() or path.is_symlink():
        try:
            path.unlink()
        except PermissionError:
            os.chmod(path, stat.S_IWRITE)
            path.unlink()


def _remove_tree(path: Path) -> None:
    """删除目录，遇到只读文件时去掉只读属性后重试，失败只记录日志

    参数:
        path: 要删除的目录
    """
    if not path.exists():
        return
    try:
        _remove_entry(path)
    except OSError as error:
        logger.warning(
            "WebUIUpdate: 清理更新目录失败 %s（%s）", path, error.__class__.__name__
        )


def _prune_backups(keep_job_id: str) -> None:
    """清理已结算的旧备份，保留当前任务及恢复未完成的备份

    参数:
        keep_job_id: 要保留备份的任务 ID
    """
    if not _BACKUP_ROOT.is_dir():
        return
    for item in _BACKUP_ROOT.iterdir():
        if (item / "resource-startup").exists():
            continue
        if item.name == keep_job_id:
            continue
        try:
            previous = read_job(item.name)
        except UpdateServiceError:
            continue
        if previous.get("job_id") == item.name and (
            previous.get("state") in {"completed", "cancelled"}
            or previous.get("rollback_confirmed")
        ):
            _remove_tree(item)


def _remove_path(path: Path) -> None:
    if path.is_dir() and not path.is_symlink():
        shutil.rmtree(path)
    else:
        path.unlink(missing_ok=True)


def _prepare_resource_swap(job_id: str, staged: Path) -> tuple[Path, Path]:
    swap_root = _STAGING_ROOT / job_id / "resource-hot-swap"
    if swap_root.exists():
        shutil.rmtree(swap_root)
    next_root = swap_root / "next"
    old_root = swap_root / "old"
    old_root.mkdir(parents=True)
    prepare_resource_overlay(staged, _ROOT / "resources", next_root, fill_only=False)
    return next_root, old_root


def _swap_resource_entries(next_root: Path, old_root: Path) -> list[str]:
    destination_root = _ROOT / "resources"
    swapped: list[str] = []
    try:
        for name in _RESOURCE_ENTRIES:
            replacement = next_root / name
            if not replacement.exists():
                continue
            destination = destination_root / name
            displaced = old_root / name
            if destination.exists():
                os.replace(destination, displaced)
            try:
                os.replace(replacement, destination)
            except Exception:
                if displaced.exists():
                    os.replace(displaced, destination)
                raise
            swapped.append(name)
    except OSError as error:
        _rollback_resource_entries(swapped, old_root)
        raise ResourceHotSwapUnavailable("resource_file_locked") from error
    return swapped


def _rollback_resource_entries(swapped: list[str], old_root: Path) -> None:
    destination_root = _ROOT / "resources"
    for name in reversed(swapped):
        destination = destination_root / name
        displaced = old_root / name
        if destination.exists():
            _remove_path(destination)
        if displaced.exists():
            os.replace(displaced, destination)


async def _apply_resource_update_hot(job_id: str, staged: Path) -> dict[str, Any]:
    from zhenxun.configs.path_config import UI_CACHE_PATH
    from zhenxun.services.renderer import renderer_service
    from zhenxun.services.renderer.engine import drain_rendering

    target = _ROOT / "resources"
    job = read_job(job_id)
    automatic = bool(job.get("startup_resource"))
    force = bool(job.get("force"))
    ready = await asyncio.to_thread(resources_ready, target)
    work = (
        _BACKUP_ROOT / job_id / "resource-startup"
        if automatic
        else _STAGING_ROOT / job_id / "resource-transaction"
    )
    if automatic:
        _update_job(
            job_id,
            backup_path=work.relative_to(_ROOT).as_posix(),
            backup_purpose="恢复本次自动升级覆盖的资源文件",
            phase="preparing_transaction",
        )
    transaction = await _webui_disk(
        lambda: ResourceTransaction(
            staged,
            target,
            work,
            fill_only=not force and not ready,
            spec=_ROOT / "resources.spec",
            protect_modified=not force,
        )
    )
    render_ready = bool(renderer_service._initialized)
    guard = (
        drain_rendering("resource_update", timeout=15)
        if render_ready or not automatic
        else nullcontext()
    )
    try:
        async with guard:
            try:
                _update_job(job_id, phase="applying_resources")
                await _webui_disk(transaction.apply)
                if render_ready or not automatic:
                    renderer_service.clear_runtime_caches()
                    await renderer_service.reload_theme()
                    renderer_service.clear_runtime_caches()
                    await _webui_disk(shutil.rmtree, UI_CACHE_PATH, True)
                    UI_CACHE_PATH.mkdir(parents=True, exist_ok=True)
                await _webui_disk(transaction.commit)
            except BaseException as error:
                if isinstance(error, ResourceInstallError) and str(error).startswith(
                    "resource_rollback_blocked"
                ):
                    raise
                try:
                    await _webui_disk(transaction.rollback)
                except BaseException as rollback_error:
                    with suppress(OSError, UpdateServiceError):
                        _update_job(
                            job_id,
                            first_error=type(error).__name__,
                            rollback_error=type(rollback_error).__name__,
                        )
                    raise ResourceInstallError(
                        "resource_rollback_blocked"
                    ) from rollback_error
                with suppress(OSError, UpdateServiceError):
                    _update_job(
                        job_id,
                        rollback_state="confirmed",
                        first_error=type(error).__name__,
                    )
                if render_ready:
                    try:
                        renderer_service.clear_runtime_caches()
                        await renderer_service.reload_theme()
                    except Exception as reload_error:
                        with suppress(OSError, UpdateServiceError):
                            _update_job(
                                job_id,
                                rollback_runtime_error=type(reload_error).__name__,
                            )
                raise
    except TimeoutError as error:
        raise ResourceHotSwapUnavailable("resource_render_drain_timeout") from error
    except PermissionError as error:
        raise ResourceHotSwapUnavailable("resource_file_locked") from error

    return {
        "apply_mode": "hot_reloaded",
        "resource_generation": _read_version_file(_ROOT / "resources" / "__version__"),
        "fallback_reason": None,
    }


def _apply_webui(job_id: str, staged_root: Path) -> None:
    """切换同盘候选目录，失败时恢复旧目录并保留原仓库元数据。"""
    destination = _ROOT / "data" / "web_ui" / "public"
    backup = destination.parent / f".previous-{job_id}"
    if backup.exists():
        raise UpdateServiceError("webui_backup_exists")
    if (staged_root / ".git").exists():
        _remove_entry(staged_root / ".git")
    destination.parent.mkdir(parents=True, exist_ok=True)
    existed = destination.exists()
    if existed:
        os.replace(destination, backup)
    try:
        os.replace(staged_root, destination)
        if (backup / ".git").exists() and not (destination / ".git").exists():
            os.replace(backup / ".git", destination / ".git")
    except Exception:
        if destination.exists():
            os.replace(destination, staged_root)
        if existed:
            os.replace(backup, destination)
        raise
    _remove_tree(backup)


def _publish_webui_job(job_id: str, job: dict, root: Path) -> None:
    """按检查持有者和本地基线发布候选，防止迟到任务覆盖新页面。"""

    def publish() -> None:
        target = job.get("webui_target") or _webui_manifest(root)
        current = _webui_manifest(_ROOT / "data/web_ui/public")
        if not job.get("webui_check") or not _same_webui(current, target):
            if current != job.get("webui_baseline"):
                raise UpdateServiceError("webui_publish_superseded")
            _update_job(job_id, phase="publishing")
            _apply_webui(job_id, root)
        _update_job(
            job_id, published_manifest=_webui_manifest(_ROOT / "data/web_ui/public")
        )

    check = job.get("webui_check")

    def guarded_publish(record: dict) -> None:
        _validate_webui_check(record)
        if job.get("webui_owner_identity") != _bot_source_identity():
            raise UpdateServiceError("webui_check_superseded")
        if not check:
            publish()
            return
        if (
            record.get("attempt_id") != check["attempt_id"]
            or record.get("bot_identity") != check["bot_identity"]
            or _bot_source_identity() != check["bot_identity"]
        ):
            raise UpdateServiceError("webui_check_superseded")
        publish()
        record.update(
            state="refresh_pending", job_id=job_id, target=job["webui_target"]
        )

    mutate_json_locked(
        _JOBS_ROOT.parent / "webui-startup.json",
        {"schema_version": 1},
        guarded_publish,
        write_if=lambda _: bool(check),
        strict=True,
    )


async def _prepare_job(job_id: str) -> None:
    job = read_job(job_id)
    component = job["component"]
    stage = (
        _ROOT / "data" / "web_ui" / ".staging" / job_id
        if component == "webui"
        else _STAGING_ROOT / job_id
    )
    try:
        if component == "resource":
            await _webui_disk(_check_resource_access)
        _update_job(job_id, state="preparing", progress=10)
        dirty = (
            await _webui_disk(_git_dirty)
            if component == "bot" and not job["force"]
            else False
        )
        if dirty:
            raise UpdateServiceError("working_tree_dirty")
        installed = {
            "bot": _ROOT,
            "resource": _ROOT / "resources",
            "webui": _ROOT / "data/web_ui/public",
        }[component]
        if os.path.lexists(installed / ".git"):
            from zhenxun.utils.repo_utils.exceptions import RepoUpdateError
            from zhenxun.utils.repo_utils.utils import aliyun_git_url, ensure_git_origin

            url = github_url(component)
            try:
                await ensure_git_origin(
                    installed,
                    aliyun_git_url(url) if job["source"] == "aliyun" else url,
                    allow_invalid_git=True,
                )
            except RepoUpdateError as exc:
                raise UpdateServiceError("update_origin_unverified") from exc
        if dirty is None and await _webui_disk(_git_dirty) is not False:
            raise UpdateServiceError("working_tree_dirty")
        ref = (job.get("webui_target") or {}).get("dist_commit") or (
            await asyncio.wait_for(
                _latest_ref(component, job["channel"], job["source"]), 30
            )
            if component in {"webui", "resource"}
            else await _latest_ref(component, job["channel"], job["source"])
        )
        await asyncio.to_thread(_remove_tree, stage)
        stage.mkdir(parents=True, exist_ok=True)
        checksum: str | None = None
        cloned: Path | None = None
        attempted_sources = [job["source"]]
        _update_job(job_id, attempted_sources=attempted_sources)
        if job["method"] == "git":
            if component == "resource":
                await _webui_disk(_check_resource_access)
            startup = job.get("startup_resource") or job.get("startup_webui")
            effective_source = job["source"]
            source_root = stage / "source"
            logger.info("开始拉取更新 component=%s source=%s", component, job["source"])
            try:
                cloned = await _clone(component, ref, source_root, job["source"])
            except (UpdateServiceError, OSError, subprocess.TimeoutExpired) as exc:
                if job["source"] != "aliyun" or str(exc) == "update_cancelled":
                    raise
                logger.warning(
                    "阿里云镜像拉取失败，改用 GitHub（%s）",
                    str(exc)
                    if isinstance(exc, UpdateServiceError)
                    else type(exc).__name__,
                )
                attempted_sources.append("github")
                _update_job(job_id, attempted_sources=attempted_sources)
                effective_source = "github"
                await asyncio.to_thread(_remove_tree, source_root)
                if not startup:
                    if component == "resource":
                        await _webui_disk(_check_resource_access)
                    cloned = await _clone(component, ref, source_root, "github")
            if cloned is not None:
                _update_job(job_id, effective_source=effective_source)
        if cloned is not None:
            root = cloned
        else:
            archive = stage / "package.zip"
            if component == "resource":
                await _webui_disk(_check_resource_access)
            _update_job(job_id, state="preparing", phase="downloading", ref=ref)
            logger.info("开始下载更新包 component=%s ref=%s", component, ref)
            checksum = await _download_archive(component, ref, archive)
            logger.info("更新包下载完成 component=%s", component)
            extract = (
                extract_resources_zip if component == "resource" else _safe_extract
            )
            root = await _webui_disk(extract, archive, stage / "content")
            _update_job(
                job_id,
                effective_source="github",
                attempted_sources=list(dict.fromkeys([*attempted_sources, "github"])),
            )
        _update_job(job_id, phase="validating")
        await _webui_disk(
            _validate_staging,
            component,
            root,
            startup_resource=bool(job.get("startup_resource")),
            webui_target=job.get("webui_target"),
        )
        if (
            component == "bot"
            and not job.get("skip_dependency_sync")
            and not await _webui_disk(_same_bot_dependencies, root)
        ):
            await _webui_disk(_check_update_lock, root)
        root_relative = str(root.resolve().relative_to(_ROOT.resolve()))
        _update_job(
            job_id,
            state="staged",
            progress=70,
            ref=ref,
            checksum=checksum,
        )
        if component == "webui":
            # 页面目录不在备份与恢复的范围内，恢复任务占用变更归属期间仍可发布
            owner = await asyncio.to_thread(mutation_owner)
            async with (
                nullcontext()
                if owner and owner.get("kind") == "restore"
                else runtime_mutation_coordinator.operation(
                    "webui_update",
                    operation_id=job_id,
                    owner="webui.update",
                    phase="hot_apply",
                )
            ):
                async with webui_publication_lock:
                    _publish_webui_job(job_id, job, root)
                await _refresh_webui_job(job_id)
            try:
                await asyncio.to_thread(_remove_tree, stage)
            except OSError:
                logger.exception("WebUI 页面已发布，暂存目录清理待重试")
                _update_job(job_id, cleanup_pending=True)
            return

        fallback_reason: str | None = None
        if component == "resource":
            try:
                async with runtime_mutation_coordinator.operation(
                    "resource_update",
                    operation_id=job_id,
                    owner="webui.update",
                    phase="hot_apply",
                ):
                    await _webui_disk(_check_resource_access)
                    _update_job(job_id, state="applying", progress=82)
                    result = await _apply_resource_update_hot(job_id, root)
            except ResourceHotSwapUnavailable as error:
                if job.get("startup_resource"):
                    raise
                fallback_reason = str(error)
                logger.info(
                    "WebUIUpdate: 资源热更新不可用，已降级为待重启: %s",
                    fallback_reason,
                )
            else:
                _update_job(
                    job_id,
                    state="completed",
                    progress=100,
                    completed_at=_now_iso(),
                    restart_required=False,
                    **result,
                    phase="completed",
                )
                await asyncio.to_thread(_remove_tree, stage)
                return

        pending = {
            "job_id": job_id,
            "component": component,
            "staged_root": root_relative,
            "skip_dependency_sync": bool(job.get("skip_dependency_sync")),
            "created_at": _now_iso(),
        }
        if component == "bot" and (_ROOT / ".git").exists():
            pending["package_digest"] = await _webui_disk(
                _installed_package_digest, root
            )
        with _resource_window() if component == "resource" else nullcontext():
            _write_json(_PENDING_FILE, pending)
        launcher_managed = bool(os.getenv("ZHENXUN_LAUNCHER_PID"))
        _update_job(
            job_id,
            state="pending_restart",
            progress=80,
            restart_required=True,
            restart_available=launcher_managed,
            apply_mode="restart_pending",
            fallback_reason=fallback_reason,
        )
        from zhenxun.utils._restart_utils import mark_restart_pending

        mark_restart_pending(f"webui.update:{job_id}", [f"update:{component}:{job_id}"])
    except asyncio.CancelledError:
        if read_job(job_id).get("state") != "completed":
            _update_job(job_id, state="cancelled", error="update_cancelled")
        await _webui_disk(_remove_tree, stage)
        raise
    except Exception as exc:
        if component == "resource" and (
            isinstance(exc, _ResourcePaused)
            or (
                isinstance(exc, RuntimeMutationBusyError)
                and str(exc) in _RESOURCE_TRANSIENT_BLOCKS
                and read_job(job_id)["state"] == "staged"
            )
        ):
            _update_job(job_id, state="cancelled", error=str(exc), next_retry_at=None)
            await asyncio.to_thread(_remove_tree, stage)
            return
        code = (
            str(exc)
            if isinstance(exc, UpdateServiceError | ResourceInstallError)
            else f"http_status_{exc.response.status_code}"
            if isinstance(exc, httpx.HTTPStatusError)
            else exc.__class__.__name__
        )
        if code == "RuntimeMutationBusyError":
            code = str(exc) or code
        logger.error("WebUIUpdate: 更新任务失败 component=%s code=%s", component, code)
        recovery_required = component == "resource" and code.startswith(
            "resource_rollback_blocked"
        )
        if not recovery_required:
            await asyncio.to_thread(_remove_tree, stage)
        _update_job(
            job_id,
            state="recovery_required" if recovery_required else "failed",
            error=code,
            progress=100,
            apply_mode="failed",
            next_retry_at=None,
        )


async def create_update_job(
    *,
    component: UpdateComponent,
    channel: UpdateChannel,
    method: UpdateMethod,
    source: UpdateSource,
    force: bool,
    skip_dependency_sync: bool = False,
    startup_webui: bool = False,
    startup_resource: bool = False,
    webui_target: dict[str, Any] | None = None,
    webui_baseline: dict[str, Any] | None = None,
    webui_check: dict[str, Any] | None = None,
) -> dict[str, Any]:
    global _ACTIVE_TASK, _ACTIVE_JOB_ID
    async with _JOB_LOCK:
        if update_in_progress():
            raise UpdateServiceError("update_in_progress")
        if _PENDING_FILE.exists() or (component == "bot" and applied_update_pending()):
            raise UpdateServiceError("pending_update_exists")
        if component == "resource":
            if resource_updates_disabled():
                raise UpdateServiceError("resource_update_disabled")
            previous = resource_startup_status()
            if previous and previous["state"] in {"applying", "recovery_required"}:
                raise UpdateServiceError("resource_recovery_required")
            await _webui_disk(_check_resource_access)
        requested_source, requested_method = source, method
        if source == "aliyun" and not aliyun_mirrored(component):
            source = "github"
        if source == "aliyun" and method == "download":
            method = "git"
        if component == "bot" and channel == "release":
            await _latest_ref(component, channel, source)
        if webui_target and (
            component != "webui"
            or not re.fullmatch(
                r"[0-9a-f]{40}", str(webui_target.get("dist_commit", ""))
            )
        ):
            raise UpdateServiceError("webui_ref_invalid")
        webui_owner_identity = None
        if component == "webui":
            webui_owner_identity = await asyncio.to_thread(_bot_source_identity)
            if webui_baseline is None:
                webui_baseline = await asyncio.to_thread(
                    _webui_manifest, _ROOT / "data/web_ui/public"
                )
        await asyncio.to_thread(_remove_tree, _STAGING_ROOT)
        job_id = uuid4().hex
        job = {
            "job_id": job_id,
            "component": component,
            "channel": channel,
            "method": method,
            "source": source,
            "requested_method": requested_method,
            "requested_source": requested_source,
            "effective_source": None,
            "attempted_sources": [],
            "force": force,
            "skip_dependency_sync": bool(skip_dependency_sync) and component == "bot",
            "startup_webui": startup_webui and component == "webui",
            "startup_resource": startup_resource and component == "resource",
            "webui_target": webui_target,
            "webui_baseline": webui_baseline,
            "webui_owner_identity": webui_owner_identity,
            "webui_check": (
                {key: webui_check[key] for key in ("bot_identity", "attempt_id")}
                if webui_check
                else None
            ),
            "state": "queued",
            "progress": 0,
            "error": None,
            "apply_mode": None,
            "fallback_reason": None,
            "created_at": _now_iso(),
            "updated_at": _now_iso(),
        }
        with _resource_window() if component == "resource" else nullcontext():
            _write_json(_job_path(job_id), job)
            if job["startup_resource"]:
                _write_json(
                    _JOBS_ROOT.parent / "resource-startup.json", {"job_id": job_id}
                )
        _ACTIVE_TASK = lifecycle_kernel.spawn_task(
            "management:resource-update"
            if job["startup_resource"]
            else "management:webui",
            _prepare_job(job_id),
            name=f"update-{component}-{job_id[:8]}",
        )
        _ACTIVE_JOB_ID = job_id
    return job


async def cancel_update(job_id: str) -> dict[str, Any]:
    """取消更新任务：下载中的任务停止下载并删除暂存文件，等待重启应用的任务撤销应用

    参数:
        job_id: 更新任务 ID

    返回:
        dict[str, Any]: 取消后的任务
    """
    global _STATUS_CACHE
    job = read_job(job_id)
    if job.get("state") == "pending_restart":
        return await asyncio.to_thread(cancel_pending_update, job_id)
    task = _ACTIVE_TASK
    if (
        job.get("state") not in {"queued", "preparing"}
        or task is None
        or task.done()
        or _ACTIVE_JOB_ID != job_id
    ):
        raise UpdateServiceError("update_not_cancellable")
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    _STATUS_CACHE = None
    return read_job(job_id)


async def request_update_apply(job_id: str) -> tuple[bool, str, dict[str, Any]]:
    """Request the launcher to apply one validated staged update."""
    job = read_job(job_id)
    pending = pending_job()
    if (
        job.get("state") != "pending_restart"
        or pending is None
        or pending.get("job_id") != job_id
    ):
        raise UpdateServiceError("update_not_pending")
    if not os.getenv("ZHENXUN_LAUNCHER_PID"):
        return False, "当前不是 launcher 托管模式，请手动重启真寻。", job
    from zhenxun.utils._restart_utils import issue_restart_ticket, request_restart

    issue_restart_ticket("webui.update", ttl_seconds=10 * 60)
    ok, message = await request_restart("webui.update", require_ticket="webui.update")
    if ok:
        job = _update_job(
            job_id,
            state="restart_requested",
            progress=85,
            apply_mode="restart_requested",
        )
    return ok, message, job


def cancel_pending_update(job_id: str) -> dict[str, Any]:
    """取消等待重启应用的更新，删除暂存文件和待重启标记

    参数:
        job_id: 更新任务 ID

    返回:
        dict[str, Any]: 取消后的任务
    """
    global _STATUS_CACHE
    job = read_job(job_id)
    pending = pending_job()
    if (
        job.get("state") != "pending_restart"
        or pending is None
        or pending.get("job_id") != job_id
    ):
        raise UpdateServiceError("update_not_pending")
    from zhenxun.utils._restart_utils import clear_restart_pending

    _PENDING_FILE.unlink(missing_ok=True)
    clear_restart_pending(f"webui.update:{job_id}")
    _remove_tree(_STAGING_ROOT / job_id)
    _STATUS_CACHE = None
    return _update_job(
        job_id,
        state="cancelled",
        progress=100,
        apply_mode="cancelled",
        restart_required=False,
    )


def _replace_package(source: Path, destination: Path) -> None:
    """用 source 替换本体包内容，已存在的 plugins 目录保持不动

    参数:
        source: 新的 zhenxun 包目录
        destination: 要替换的 zhenxun 包目录
    """
    # 先确认备份可读，不能在回滚源缺失时清空当前本体。
    items = list(source.iterdir())
    if (destination / "cli.py").is_file() and not (source / "cli.py").is_file():
        raise UpdateServiceError("bot_package_incomplete")
    destination.mkdir(parents=True, exist_ok=True)
    keep_plugins = (destination / "plugins").exists()
    for item in destination.iterdir():
        if item.name != "plugins":
            _remove_entry(item)
    for item in items:
        if item.name == "plugins" and keep_plugins:
            continue
        target = destination / item.name
        if item.is_dir():
            shutil.copytree(item, target)
        else:
            shutil.copy2(item, target)


def _apply_bot_update(
    staged: Path, backup: Path, *, skip_dependency_sync: bool = False
) -> bool:
    """备份并替换本体，返回本次是否同步了依赖，供启动验证失败时回滚。"""
    _prune_backups(backup.parent.name)
    if backup.exists():
        _remove_entry(backup)
    backup.mkdir(parents=True, exist_ok=True)
    current_package = _ROOT / "zhenxun"
    shutil.copytree(
        current_package,
        backup / "zhenxun",
        ignore=lambda directory, _names: (
            ["plugins"] if Path(directory) == current_package else []
        ),
    )
    for name in _BOT_ROOT_FILES:
        source = _ROOT / name
        if source.exists():
            shutil.copy2(source, backup / name)
    syncing = False
    try:
        _replace_package(staged / "zhenxun", current_package)
        for name in _BOT_ROOT_FILES:
            source = staged / name
            if source.exists():
                shutil.copy2(source, _ROOT / name)
        if skip_dependency_sync:
            logger.info("WebUIUpdate: 已按更新设置跳过依赖同步")
        elif _same_bot_dependencies(backup):
            logger.info("WebUIUpdate: 本体依赖未变化，跳过依赖同步")
        else:
            syncing = True
            _sync_dependencies(backup=backup)
        return syncing
    except Exception as error:
        _restore_bot_update(backup, skip_dependency_sync=not syncing)
        code = (
            str(error)
            if isinstance(error, UpdateServiceError)
            else type(error).__name__
        )
        raise _BotUpdateRolledBack(code) from error


def _restore_bot_update(backup: Path, *, skip_dependency_sync: bool = False) -> None:
    _replace_package(backup / "zhenxun", _ROOT / "zhenxun")
    for name in _BOT_ROOT_FILES:
        source = backup / name
        destination = _ROOT / name
        if source.exists():
            shutil.copy2(source, destination)
        else:
            destination.unlink(missing_ok=True)
    if not skip_dependency_sync:
        _sync_dependencies(backup=backup, rollback=True)


def _run_update_uv(root: Path, *args: str, timeout: int) -> None:
    """使用当前项目的安装策略，只向控制台和更新任务返回分类错误码。"""
    from zhenxun.services.installer_network import (
        installer_failure_code,
        project_environment,
        resolver_failure,
        run_dependency_tool,
        uv_executable,
    )
    from zhenxun.services.network_proxy import ProxyPolicyError
    from zhenxun.services.nonebot_store.dependencies import DependencyAnalysisError

    uv = uv_executable()
    if uv is None:
        raise UpdateServiceError("dependency_tool_unavailable")
    try:
        result = run_dependency_tool(
            [uv, *args],
            cwd=root,
            stage="dependency",
            timeout=timeout,
            env=project_environment(),
        )
    except ProxyPolicyError:
        raise UpdateServiceError("dependency_proxy") from None
    except DependencyAnalysisError as error:
        raise UpdateServiceError(error.code) from None
    except OSError:
        raise UpdateServiceError("dependency_tool_unavailable") from None
    if not result.returncode:
        return
    text = result.stderr or result.stdout
    if "lockfile" in text.lower() and "needs to be updated" in text.lower():
        raise UpdateServiceError("dependency_lock_stale")
    if "incompatible with the project's python requirement" in text.lower():
        raise UpdateServiceError("dependency_python")
    if args[0] == "lock":
        raise UpdateServiceError(
            installer_failure_code(text) or "dependency_lock_unverified"
        )
    code = resolver_failure(text)["code"]
    if code == "dependency_resolution_failed":
        code = "dependency_sync_failed"
    raise UpdateServiceError(code)


def _check_update_lock(root: Path) -> None:
    """在暂存目录离线核对解释器和锁文件，不安装、构建或改写依赖。"""
    if not (root / "uv.lock").is_file():
        raise UpdateServiceError("staged_package_incomplete")
    _run_update_uv(
        root,
        "lock",
        "--check",
        "--offline",
        "--no-build",
        "--no-python-downloads",
        "--python",
        sys.executable,
        timeout=60,
    )


def _sync_dependencies(*, backup: Path | None = None, rollback: bool = False) -> None:
    """按 uv.lock 同步核心虚拟环境

    本体为可编辑安装，入口程序被运行中的启动器占用，同步时不重装本体，也不安装
    开发依赖组。本体不再依赖、也没有其他来源需要的包随之移除，锁文件之外的其他
    已安装包保留。回滚时只清理本次新装且版本仍匹配的包。

    参数:
        backup: 本次更新的备份目录，手动同步时为空
        rollback: 是否正在恢复备份
    """
    if not (_ROOT / "uv.lock").is_file():
        raise UpdateServiceError("project_lock_missing")
    from zhenxun.services.nonebot_store.dependencies import (
        DependencyAnalysisError,
        project_closure,
    )
    from zhenxun.services.nonebot_store.environment import (
        capture_environment,
        core_packages,
        dropped_core_packages,
    )

    try:
        snapshot = capture_environment()
        record = backup / "dependency-additions.json" if backup else None
        if rollback:
            added = read_json_locked(record, {}) if record else {}
            previous = {
                name
                for name, dist in snapshot.base.items()
                if isinstance(added, dict) and added.get(name) == dist.version
            }
        else:
            previous = core_packages(snapshot)
            if record:
                added = {
                    name: version
                    for name, version in project_closure().items()
                    if name not in snapshot.base
                }
                if added:
                    _write_json(record, added)
    except DependencyAnalysisError:
        previous = set()
    try:
        _run_update_uv(
            _ROOT,
            "sync",
            "--locked",
            "--inexact",
            "--no-install-project",
            "--no-dev",
            "--python",
            sys.executable,
            timeout=900,
        )
    except UpdateServiceError as error:
        if not rollback or str(error) != "dependency_lock_stale":
            raise
        restored = capture_environment()
        locked = project_closure()
        if not locked or restored.conflicts:
            raise
        if any(
            name not in restored.base or restored.base[name].version != version
            for name, version in locked.items()
        ):
            raise
        logger.warning("回滚时旧锁文件已过期，已核对当前环境符合旧版依赖和锁定版本")
    try:
        dropped = dropped_core_packages(previous)
    except DependencyAnalysisError:
        dropped = []
    if dropped:
        logger.info("移除本体不再依赖的包: %s", ", ".join(dropped))
        _run_update_uv(
            _ROOT, "pip", "uninstall", "--python", sys.executable, *dropped, timeout=300
        )


def _apply_resource_update(staged: Path, backup: Path, *, force: bool = False) -> None:
    target = _ROOT / "resources"
    transaction = ResourceTransaction(
        staged,
        target,
        backup,
        fill_only=not force and not resources_ready(target),
        spec=_ROOT / "resources.spec",
        protect_modified=not force,
    )
    transaction.apply()
    transaction.commit()


def apply_pending_update(project_root: Path | None = None) -> bool:
    """Apply a staged bot/resource update before the next worker starts."""
    if project_root is not None and project_root.resolve() != _ROOT.resolve():
        raise UpdateServiceError("project_root_mismatch")
    if not _PENDING_FILE.is_file():
        return False
    pending = json.loads(_PENDING_FILE.read_text(encoding="utf-8"))
    job_id = str(pending.get("job_id") or "")
    component = str(pending.get("component") or "")
    staged = (_ROOT / str(pending.get("staged_root") or "")).resolve()
    allowed_root = _STAGING_ROOT.resolve()
    if allowed_root not in staged.parents:
        raise UpdateServiceError("staged_path_invalid")
    job = _update_job(job_id, state="applying", progress=90)
    blocked = None
    if component == "bot":
        digest = pending.get("package_digest")
        if digest and digest != _installed_package_digest(staged):
            blocked = "update_package_changed"
        elif not job.get("force") and _git_dirty() is not False:
            blocked = "working_tree_dirty"
    elif component == "resource" and resource_updates_disabled():
        blocked = "resource_update_disabled"
    if blocked:
        _update_job(
            job_id,
            state="failed",
            error=blocked,
            restart_required=False,
            progress=100,
            apply_mode="not_applied",
        )
        _PENDING_FILE.unlink(missing_ok=True)
        _remove_tree(_STAGING_ROOT / job_id)
        logger.warning("更新复核未通过，未应用更新: %s", blocked)
        return False
    backup = _BACKUP_ROOT / job_id / component
    dependencies_synced = False
    try:
        if component == "bot":
            dependencies_synced = _apply_bot_update(
                staged,
                backup,
                skip_dependency_sync=bool(
                    pending.get("skip_dependency_sync")
                    or job.get("skip_dependency_sync")
                ),
            )
            from zhenxun.utils.bytecode import precompile_path

            precompile_path(_ROOT / "zhenxun")
        elif component == "resource":
            _apply_resource_update(staged, backup, force=bool(job.get("force")))
        else:
            raise UpdateServiceError("pending_component_invalid")
    except _BotUpdateRolledBack as exc:
        _update_job(
            job_id,
            state="failed",
            error=str(exc),
            progress=100,
            rollback_confirmed=True,
            restart_required=False,
            apply_mode="rolled_back",
        )
        _PENDING_FILE.unlink(missing_ok=True)
        _remove_tree(_STAGING_ROOT / job_id)
        logger.error("本体更新失败（%s），已回滚，继续启动原版本", exc)
        return False
    except Exception as exc:
        code = (
            str(exc)
            if isinstance(exc, UpdateServiceError | ResourceInstallError)
            else exc.__class__.__name__
        )
        _update_job(
            job_id,
            state="failed",
            error=code,
            progress=100,
            apply_mode="recovery_required",
            restart_required=False,
            backup_path=backup.relative_to(_ROOT).as_posix()
            if backup.is_dir()
            else None,
        )
        _PENDING_FILE.unlink(missing_ok=True)
        _remove_tree(_STAGING_ROOT / job_id)
        raise
    _remove_tree(_STAGING_ROOT / job_id)
    if component == "resource":
        _remove_tree(_BACKUP_ROOT / job_id)
    if component == "bot":
        _write_json(
            _APPLIED_FILE,
            {
                "job_id": job_id,
                "component": component,
                "backup": str(backup.resolve().relative_to(_ROOT.resolve())),
                "package_digest": pending.get("package_digest"),
                "skip_dependency_sync": not dependencies_synced,
                "applied_at": _now_iso(),
            },
        )
        _update_job(
            job_id,
            state="verifying",
            progress=95,
            restart_required=True,
        )
        _PENDING_FILE.unlink(missing_ok=True)
        return True
    _update_job(
        job_id,
        state="completed",
        progress=100,
        completed_at=_now_iso(),
        restart_required=False,
        apply_mode="applied",
        resource_generation=_read_version_file(_ROOT / "resources" / "__version__"),
    )
    _PENDING_FILE.unlink(missing_ok=True)
    return False


def finalize_applied_update() -> bool:
    """新 worker 验证通过后确认本体更新已生效。"""
    if not _APPLIED_FILE.is_file():
        return False
    applied = json.loads(_APPLIED_FILE.read_text(encoding="utf-8"))
    job_id = str(applied.get("job_id") or "")
    job = read_job(job_id)
    if job.get("job_id") != job_id or job.get("state") not in {
        "verifying",
        "completed",
    }:
        return False
    _update_job(
        job_id,
        state="completed",
        progress=100,
        completed_at=_now_iso(),
        restart_required=False,
        apply_mode="applied",
    )
    digest = applied.get("package_digest")
    if (
        "package_digest" not in applied
        and job.get("state") == "verifying"
        and job.get("component") == applied.get("component") == "bot"
        and (_ROOT / ".git").exists()
        and (_BACKUP_ROOT / job_id / "bot" / "zhenxun").is_dir()
    ):
        # 旧启动器没有暂存摘要。仅在本次启动核验时接收未再改写的安装结果。
        with suppress(KeyError, TypeError, ValueError, OSError, OverflowError):
            applied_at = datetime.fromisoformat(applied["applied_at"]).timestamp()
            if 0 <= time.time() - applied_at <= 600:
                digest = _installed_package_digest(_ROOT, applied_at=applied_at)
    if digest:
        try:
            _write_json(
                _UPDATE_ROOT / "bot-baseline.json", {"job_id": job_id, "digest": digest}
            )
        except Exception as error:
            logger.warning("本体更新基准未保存: %s", type(error).__name__)
    _APPLIED_FILE.unlink(missing_ok=True)
    return True


def rollback_applied_update() -> bool:
    """恢复验证失败的本体更新并记录回退结果。"""
    if not _APPLIED_FILE.is_file():
        return False
    applied = json.loads(_APPLIED_FILE.read_text(encoding="utf-8"))
    job_id = str(applied.get("job_id") or "")
    job = read_job(job_id)
    if job.get("job_id") != job_id or job.get("state") != "verifying":
        return False
    backup = (_ROOT / str(applied.get("backup") or "")).resolve()
    allowed_root = _BACKUP_ROOT.resolve()
    if allowed_root not in backup.parents:
        raise UpdateServiceError("backup_path_invalid")
    try:
        _restore_bot_update(
            backup, skip_dependency_sync=bool(applied.get("skip_dependency_sync"))
        )
    except Exception as exc:
        code = exc.__class__.__name__
        _update_job(
            job_id,
            state="failed",
            error=f"health_check_failed_rollback_failed:{code}",
            progress=100,
            restart_required=False,
            apply_mode="recovery_required",
            backup_path=applied["backup"],
        )
        _APPLIED_FILE.unlink(missing_ok=True)
        raise
    _update_job(
        job_id,
        state="failed",
        error="health_check_failed_rolled_back",
        progress=100,
        rollback_confirmed=True,
        restart_required=False,
        apply_mode="rolled_back",
    )
    _APPLIED_FILE.unlink(missing_ok=True)
    return True


__all__ = [
    "UpdateServiceError",
    "applied_update_pending",
    "apply_pending_update",
    "bot_dependency_digest",
    "cancel_pending_update",
    "cancel_update",
    "check_updates",
    "create_update_job",
    "finalize_applied_update",
    "is_legacy_dependency_failure",
    "pending_job",
    "read_job",
    "request_update_apply",
    "rollback_applied_update",
]
