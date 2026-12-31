from __future__ import annotations

import asyncio
from collections.abc import Callable
import contextlib
from copy import deepcopy
from functools import partial
from hashlib import sha256
import importlib.util
import json
import logging
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from threading import Event
from typing import Any
from uuid import uuid4

from filelock import FileLock, Timeout
from packaging.utils import canonicalize_name

from zhenxun.utils.pythonpath import (
    INSTANCE_ROOT,
    activate_dependency_layer,
    subprocess_pythonpath,
)

from .dependencies import PROJECT_NAME, protected_core, safe_process_error
from .storage import (
    LAYER_ROOT,
    PENDING_FILE,
    ROLLBACK_FILE,
    STARTUP_STATUS_FILE,
    discard_candidate,
    generation_path,
    load_manifest,
    next_generation,
    pending_transaction,
    prune_generations,
    read_json,
    remove_orm_backups,
    retry_settled_cleanup,
    same_manifest,
    save_manifest,
    startup_evidence,
    transaction_lock,
    utc_now,
    write_json,
)

_NATIVE_SUFFIXES = {".pyd", ".so", ".dylib", ".dll"}
_log = logging.getLogger(__name__)


class LayerBuildError(RuntimeError):
    def __init__(
        self,
        code: str,
        detail: str | None = None,
        *,
        details: dict[str, Any] | None = None,
    ):
        super().__init__(detail or code)
        self.code = code
        self.details = details


def recovery_required() -> bool:
    """仅在破坏性切换中断且无法自动回退时进入维护模式

    未切换依赖层且未开始修改数据库或基础环境的残余构建可直接结清。
    """
    return recovery_reason() is not None


def recovery_reason() -> str | None:
    """按实际阻断源区分依赖事务与既有的迁移维护状态。"""
    from zhenxun.services.migration import state as restore_state
    from zhenxun.services.plugin_store.plugin_store_transaction import (
        pending_transaction as source_pending,
    )
    from zhenxun.services.runtime_mutation import mutation_owner

    try:
        if (pending_transaction() or {}).get("state") in {
            "recovery_required",
            "rolling_back",
        }:
            return "dependency_transaction_recovery_required"
        if (source_pending() or {}).get("state") in {"recovery_required", "applying"}:
            return "dependency_transaction_recovery_required"
        owner = mutation_owner()
        if owner and owner.get("kind") == "runtime":
            return "dependency_transaction_recovery_required"
        restore = restore_state.load() or {}
        if restore.get("state") == "recovery_required":
            return "migration_recovery_required"
        if restore.get("state") == "applying" or (
            restore
            and restore.get("record_version") != 2
            and restore.get("state") not in restore_state.TERMINAL
        ):
            return "migration_transaction_pending"
    except OSError:
        return None
    except RuntimeError:
        return "dependency_transaction_recovery_required"
    return None


def _python_abi_tag() -> str:
    """获取当前解释器的首选 wheel ABI 标签，不扫描 site-packages"""
    from packaging.tags import sys_tags

    return str(next(iter(sys_tags())))


def environment_signature() -> dict[str, str]:
    """当前解释器与核心虚拟环境的特征，依赖层按它判断是否需要重新同步

    返回:
        dict[str, str]: python 为解释器的首选 wheel 标签，base 为核心虚拟环境
            site-packages 中除本体外的包版本摘要
    """
    from importlib import metadata
    import sysconfig

    paths = sorted({sysconfig.get_path("purelib"), sysconfig.get_path("platlib")})
    packages = sorted(
        f"{name}=={dist.version}"
        for dist in metadata.distributions(path=paths)
        if dist.name and (name := canonicalize_name(dist.name)) != PROJECT_NAME
    )
    return {
        "python": _python_abi_tag(),
        "base": sha256("\n".join(packages).encode()).hexdigest(),
    }


def environment_resync_required(*, core_synced: bool = False) -> bool:
    """本体同步、Python ABI 变化或当前依赖层目录缺失时检查是否需要重同步

    热路径仅比对解释器 ABI 标签与目录存在性，不扫描 .venv 发行版元数据。

    返回:
        bool: 是否需要执行 stage_environment_resync
    """
    from .storage import settled_transactions

    manifest = load_manifest()
    active_gen = manifest.get("active_generation")
    if not isinstance(active_gen, int) or pending_transaction():
        return False
    recorded_python = (manifest.get("environment") or {}).get("python")
    layer_missing = not generation_path(active_gen).is_dir()
    if (
        not core_synced
        and not layer_missing
        and (not recorded_python or recorded_python == _python_abi_tag())
    ):
        return False
    current = environment_signature()
    if not layer_missing and manifest.get("environment") == current:
        return False
    latest = next(iter(settled_transactions()), {})
    return not (
        latest.get("resync_environment") == current and latest.get("state") == "failed"
    )


@transaction_lock()
def stage_environment_resync() -> bool:
    """按当前解释器与核心虚拟环境重新同步依赖层

    核心虚拟环境已提供不低于依赖层版本、且满足全部依赖声明的包从依赖层移除；
    解释器变化时按原版本重新安装依赖层。需要重建时写入待应用的依赖层事务，
    由启动器构建并在 worker 启动后验证；否则只更新清单中记录的环境。

    返回:
        bool: 是否写入了待应用的依赖层事务
    """
    from packaging.requirements import Requirement
    from packaging.version import InvalidVersion, Version

    from zhenxun.services.launcher.maintenance import protect_maintenance_commit

    from .environment import capture_environment, managed_projects
    from .policy import ORM_PACKAGES, retained_conflicts
    from .storage import defer_transaction, draft_transaction

    manifest = load_manifest()
    if not isinstance(manifest.get("active_generation"), int) or pending_transaction():
        return False
    current = environment_signature()
    recorded = manifest.get("environment") or {}
    missing = not generation_path(manifest["active_generation"]).is_dir()
    if recorded == current and not missing:
        return False
    snapshot = capture_environment(manifest=manifest)
    target = deepcopy(manifest)
    dropped = []
    managed = managed_projects(manifest)
    # 发行元数据和文件声明在快照中，真寻商店与 ZIP 的约束来自有效收据。
    requirements: dict[str, list[Requirement]] = {}
    for item in snapshot.declarations:
        if item["name"] in snapshot.layer:
            requirements.setdefault(item["name"], []).append(
                Requirement(item["requirement"])
            )
    for values in snapshot.store_inputs.values():
        for raw in values:
            req = Requirement(raw)
            if not req.marker or req.marker.evaluate():
                requirements.setdefault(canonicalize_name(req.name), []).append(req)
    for name, dist in snapshot.layer.items():
        base = snapshot.base.get(name)
        if (
            base is None
            or name in ORM_PACKAGES
            or name in managed
            or name not in target["packages"]
        ):
            continue
        try:
            newer = Version(base.version) >= Version(dist.version)
        except InvalidVersion:
            continue
        if newer and all(
            not requirement.url
            and requirement.specifier.contains(base.version, prereleases=True)
            for requirement in requirements.get(name, ())
        ):
            target["packages"].pop(name)
            dropped.append(name)
    protect_maintenance_commit()
    abi_changed = recorded.get("python", current["python"]) != current["python"]
    if not missing and not dropped and not abi_changed:
        manifest["environment"] = current
        save_manifest(manifest)
        return False
    target["dependency_warnings"] = retained_conflicts(snapshot, dropped)
    transaction = draft_transaction(
        None,
        target,
        action="environment_repair",
        resync_environment=current,
        remaining_conflicts=deepcopy(target["dependency_warnings"]),
        source_build_confirmed=True,
        operations=[
            {
                "kind": "environment_repair",
                "name": "依赖层同步：解释器或核心依赖已变化",
                "released": sorted(dropped),
                "target_manifest": deepcopy(target),
                "created_at": utc_now(),
            }
        ],
    )
    defer_transaction(transaction)
    return True


def rollback_for_launcher(failed: list[dict[str, Any]] | None = None) -> bool:
    """回滚未通过启动验证的依赖层事务，回滚失败时保留为待恢复状态

    参数:
        failed: launcher 记录的失败项

    返回:
        bool: 是否已回滚
    """
    try:
        rollback_pending_transaction(failed)
    except Exception:
        return False
    return True


def _active_path(manifest: dict[str, Any] | None = None) -> Path | None:
    manifest = manifest or load_manifest()
    generation = manifest.get("active_generation")
    if not isinstance(generation, int):
        return None
    path = generation_path(generation).resolve()
    return path if path.is_dir() else None


def activate_current_generation() -> Path | None:
    """Put exactly one managed dependency generation at the front of sys.path."""
    return activate_dependency_layer(_active_path())


def referenced_generations() -> set[int]:
    """Return generations still referenced by modules loaded in this process."""
    layer_root = LAYER_ROOT.resolve()
    generations: set[int] = set()
    for module in tuple(sys.modules.values()):
        if module is None:
            continue
        candidates: list[Any] = [getattr(module, "__file__", None)]
        module_path = getattr(module, "__path__", None)
        if module_path is not None:
            try:
                candidates.extend(tuple(module_path))
            except (KeyError, TypeError):
                pass
        for candidate in candidates:
            if not isinstance(candidate, str | os.PathLike):
                continue
            try:
                relative = Path(candidate).resolve().relative_to(layer_root)
            except (OSError, ValueError):
                continue
            if not relative.parts or not relative.parts[0].startswith("generation-"):
                continue
            try:
                generations.add(int(relative.parts[0].removeprefix("generation-")))
            except ValueError:
                continue
    return generations


def module_source_path(module_name: str, root: Path | None = None) -> Path | None:
    root = root or _active_path()
    if root is None:
        return None
    parts = module_name.split(".")
    package = root.joinpath(*parts)
    if (package / "__init__.py").is_file():
        return package
    module = package.with_suffix(".py")
    return module if module.is_file() else None


def generation_native_extensions(root: Path | None = None) -> set[str]:
    root = root or _active_path()
    if root is None:
        return set()
    metadata = read_json(root / ".zhenxun-generation.json", {})
    values = metadata.get("native_extensions", [])
    return {str(item) for item in values} if isinstance(values, list) else set()


def _scan_native_extensions(root: Path) -> list[str]:
    return [
        str(path.relative_to(root)).replace("\\", "/")
        for path in root.rglob("*")
        if path.suffix.casefold() in _NATIVE_SUFFIXES and path.is_file()
    ]


def layer_digest(root: Path) -> str:
    digest = sha256()
    for path in sorted(item for item in root.rglob("*") if item.is_file()):
        if path.suffix == ".pyc":
            try:
                source = Path(importlib.util.source_from_cache(str(path)))
            except ValueError:
                source = path.with_suffix(".py")
            if source.is_file():
                continue
        digest.update(str(path.relative_to(root)).replace("\\", "/").encode())
        with path.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
    return digest.hexdigest()


def _check_startup_base(manifest: dict) -> None:
    """私有构建和暂存期间旧代也可能被手动修改，不能只比对清单。"""
    digest = manifest.get("generation_digest")
    if digest and digest != layer_digest(
        generation_path(manifest["active_generation"])
    ):
        raise LayerBuildError("dependency_layer_state_mismatch")


def _reusable_distribution(distribution) -> list[tuple[Path, Path]] | None:
    """列出当前依赖层中可以直接沿用到新依赖层的包文件

    包的 wheel 标签不适用于当前解释器、安装记录中有依赖层以外或已缺失的文件时
    不能沿用。

    参数:
        distribution: 当前依赖层中的包

    返回:
        list[tuple[Path, Path]] | None: (源文件, 相对依赖层的路径) 列表，不能沿用时
            为 None
    """
    from packaging.tags import sys_tags

    from .environment import _layer_relative, _recorded_files, wheel_compatible

    if not wheel_compatible(distribution, set(sys_tags())):
        return None
    root = Path(distribution.locate_file("")).resolve()
    files = []
    for file in _recorded_files(distribution):
        if not _layer_relative(file):
            return None
        if "__pycache__" in file.parts:
            continue
        source = Path(distribution.locate_file(file)).resolve()
        if not source.is_relative_to(root) or not source.is_file():
            return None
        files.append((source, source.relative_to(root)))
    return files


def _copy_files(files: list[tuple[Path, Path]], staging: Path) -> None:
    """复用本地包文件，但不让候选代的原地写入污染活动代

    参数:
        files: (源文件, 相对依赖层的路径) 列表
        staging: 候选依赖层目录
    """
    for source, relative in files:
        destination = staging / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)


def _discard_staging(path: Path) -> None:
    """清理私有构建材料，文件被占用时留给下次启动重试。"""
    try:
        if path.resolve() != LAYER_ROOT.resolve() / path.name:
            return
        if path.is_dir():
            shutil.rmtree(path)
        else:
            path.unlink(missing_ok=True)
    except (OSError, RuntimeError) as error:
        _log.warning("依赖构建临时文件清理失败 %s: %s", path.name, error)


def prune_staging() -> None:
    """启动时回收私有临时目录，并重试已归档事务的文件清理。"""
    if not LAYER_ROOT.is_dir():
        return
    try:
        with FileLock(LAYER_ROOT / ".build.lock", timeout=0):
            for path in LAYER_ROOT.glob("generation-*"):
                if (
                    re.fullmatch(r"generation-\d+-[a-z0-9_]{8}", path.name)
                    and path.is_dir()
                ) or (
                    re.fullmatch(r"generation-\d+\.requirements\.txt", path.name)
                    and path.is_file()
                ):
                    _discard_staging(path)
            retry_settled_cleanup(referenced_generations)
    except Timeout:
        return
    except (OSError, RuntimeError, ValueError) as error:
        _log.warning("依赖文件清理未完成: %s", type(error).__name__)


@contextlib.contextmanager
def _staging_directory(generation: int):
    """构建与启动清理互斥，清理异常不覆盖安装或校验的原始异常。"""
    lock = FileLock(LAYER_ROOT / ".build.lock", timeout=5)
    try:
        lock.acquire()
    except Timeout as error:
        raise LayerBuildError(
            "dependency_layer_build_busy",
            "依赖层构建锁正被其他任务占用，请稍后重试",
        ) from error
    try:
        staging = Path(
            tempfile.mkdtemp(prefix=f"generation-{generation}-", dir=LAYER_ROOT)
        )
        try:
            yield staging
        finally:
            _discard_staging(staging)
    finally:
        lock.release()


def build_generation(
    transaction: dict[str, Any], *, cancel_requested: Callable[[], bool] | None = None
) -> dict[str, Any]:
    """按事务的目标清单构建新的依赖层

    版本未变化且适用于当前解释器的包复用当前依赖层文件，其余包重新安装。

    参数:
        transaction: 依赖层事务
        cancel_requested: 返回是否已请求取消

    返回:
        dict[str, Any]: 依赖层编号、目录、原生扩展与摘要
    """
    return _build_generation(transaction, cancel_requested=cancel_requested)


async def prepare_generation(
    transaction: dict[str, Any],
    *,
    cancel_requested: Callable[[], bool] | None = None,
    private_root: Path | None = None,
) -> dict[str, Any]:
    """在线程中构建；私有暂存不占代号，不要求运行时变更权，由调用方回收。"""
    from zhenxun.services.runtime_mutation import runtime_mutation_coordinator

    cancel = Event()
    build = (
        partial(_build_generation, private_root=private_root)
        if private_root is not None
        else build_generation
    )
    task = asyncio.create_task(
        asyncio.to_thread(
            build,
            transaction,
            cancel_requested=lambda: cancel.is_set()
            or (
                private_root is None
                and runtime_mutation_coordinator.cancellation_requested
            )
            or bool(cancel_requested and cancel_requested()),
        )
    )
    built = None
    try:
        built = await asyncio.shield(task)
        if private_root is None:
            runtime_mutation_coordinator.checkpoint()
        return built
    except asyncio.CancelledError:
        cancel.set()
        if built is None:
            with contextlib.suppress(Exception):
                built = await asyncio.shield(task)
        if built is not None and private_root is None:
            discard_candidate(built["generation"])
        raise


@contextlib.asynccontextmanager
async def private_candidate(transaction: dict[str, Any]):
    """启动补依赖先私有构建，退出时只回收本次暂存目录。"""
    LAYER_ROOT.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix="generation-0-", dir=LAYER_ROOT))
    try:
        yield await prepare_generation(transaction, private_root=root)
    finally:
        await asyncio.to_thread(_discard_staging, root)


def _run_installer(
    command: list[str],
    environment: dict[str, str],
    cancel_requested: Callable[[], bool] | None,
    *,
    staging: Path | None = None,
) -> subprocess.CompletedProcess:
    """运行正式安装或卸载，向依赖层事务返回统一的阶段错误。"""
    from zhenxun.services.installer_network import run_dependency_tool

    from .dependencies import DependencyAnalysisError

    try:
        return run_dependency_tool(
            command,
            stage="dependency_layer_build",
            cwd=INSTANCE_ROOT,
            env=environment,
            timeout=900,
            install_target=staging,
            cancel_requested=cancel_requested,
        )
    except DependencyAnalysisError as error:
        raise LayerBuildError(error.code, details=error.details) from None


def _build_generation(
    transaction: dict[str, Any],
    *,
    cancel_requested: Callable[[], bool] | None = None,
    private_root: Path | None = None,
) -> dict[str, Any]:
    from zhenxun.services.installer_network import (
        UV_BINARY_POLICY_VERSION,
        installer_environment,
        installer_failure_code,
        resolver_configuration_error,
        uv_binary_options,
        uv_command,
        uv_version,
    )
    from zhenxun.services.launcher.maintenance import maintenance_stage

    packages = transaction.get("target_manifest", {}).get("packages", {})
    if not isinstance(packages, dict):
        raise LayerBuildError("dependency_plan_invalid")
    from .dependencies import FORBIDDEN_LAYER_PACKAGES
    from .environment import capture_environment
    from .policy import startup_additions

    before = capture_environment()
    if transaction.get("base_manifest") and not same_manifest(
        transaction["base_manifest"], before.manifest
    ):
        raise LayerBuildError("dependency_transaction_changed")
    strict = bool(transaction.get("startup_requirements"))
    if strict:
        startup_additions(before, transaction["target_manifest"])
        _check_startup_base(before.manifest)
    core = protected_core().keys() | FORBIDDEN_LAYER_PACKAGES
    reused: dict[str, list[tuple[Path, Path]]] = {}
    requested: list[str] = []
    for raw_name, info in sorted(packages.items()):
        name = canonicalize_name(str(raw_name))
        if name in core:
            raise LayerBuildError("core_dependency_in_layer")
        if not isinstance(info, dict) or not info.get("version"):
            raise LayerBuildError("dependency_plan_invalid")
        current = before.layer.get(name)
        if current is not None and current.version == str(info["version"]):
            files = _reusable_distribution(current)
            if files is not None:
                reused[name] = files
                continue
            if strict:
                raise LayerBuildError("dependency_layer_state_mismatch")
        requested.append(f"{name}=={info['version']}")

    if private_root is None:
        generation = next_generation(load_manifest())
        LAYER_ROOT.mkdir(parents=True, exist_ok=True)
        final_path = generation_path(generation)
        if final_path.exists():
            raise LayerBuildError("generation_already_exists")
        directory = _staging_directory(generation)
    else:
        generation = None
        final_path = private_root / "layer"
        final_path.mkdir()
        directory = contextlib.nullcontext(final_path)

    def copy_reused(staging: Path) -> None:
        if not reused:
            return
        with maintenance_stage(f"复用 {len(reused)} 个依赖包"):
            for files in reused.values():
                if strict and any((staging / dest).exists() for _, dest in files):
                    raise LayerBuildError("dependency_module_collision")
                _copy_files(files, staging)

    with directory as staging:
        if not strict:
            copy_reused(staging)
        if requested:
            requirements = staging.parent / (
                "requirements.txt"
                if private_root
                else f"generation-{generation}.requirements.txt"
            )
            requirements.write_text("\n".join(requested) + "\n", encoding="utf-8")
            command = uv_command(
                "pip",
                "install",
                "--target",
                str(staging),
                "--link-mode",
                "copy",
                "--requirements",
                str(requirements),
                "--no-deps",
                "--strict",
                "--python",
                sys.executable,
            )
            command.extend(uv_binary_options(wheels_only=strict))
            try:
                with maintenance_stage(f"安装 {len(requested)} 个依赖包"):
                    completed = _run_installer(
                        command,
                        installer_environment(),
                        cancel_requested,
                        staging=staging,
                    )
            finally:
                if private_root is None:
                    _discard_staging(requirements)
            if completed.returncode:
                detail = safe_process_error(completed.stderr or completed.stdout)
                if resolver_configuration_error(detail):
                    raise LayerBuildError(
                        "dependency_resolver_configuration",
                        (
                            f"uv={uv_version()} "
                            f"binary_policy={UV_BINARY_POLICY_VERSION}: {detail}"
                        ),
                    )
                raise LayerBuildError(
                    installer_failure_code(detail) or "dependency_layer_build_failed",
                    detail,
                    details={
                        "stage": "dependency_build",
                        "exit_code": completed.returncode,
                        "diagnostic": detail,
                    },
                )
        # 自动补齐先安装新增包，再检查与旧文件的路径冲突。
        if strict:
            copy_reused(staging)
        from .environment import validate_candidate

        with maintenance_stage("检查候选依赖环境"):
            snapshot = capture_environment(
                manifest=transaction["target_manifest"], candidate_path=staging
            )
            validate_candidate(staging, transaction, snapshot=snapshot, baseline=before)
            native_files = _scan_native_extensions(staging)
        (staging / ".zhenxun-generation.json").write_text(
            json.dumps({"native_extensions": native_files}, indent=2), encoding="utf-8"
        )
        with maintenance_stage("计算依赖层完整性摘要"):
            digest = layer_digest(staging)
        if private_root is None:
            with maintenance_stage("发布候选依赖目录"):
                staging.replace(final_path)
    build = {
        "generation": generation,
        "path": final_path,
        "native_extensions": native_files,
        "digest": digest,
    }
    if private_root is not None:
        from .dependencies import shared_dependencies
        from .environment import distribution_modules

        added = packages.keys() - before.layer.keys()
        build["new_modules"] = {
            module
            for key in added
            for module in distribution_modules(snapshot.layer[key])
        }
        reasons = []
        previous = _active_path(before.manifest)
        old_native = set(_scan_native_extensions(previous)) if previous else set()
        if set(native_files) != old_native:
            reasons.append("native_extensions_changed")
        if any(final_path.glob("*.pth")):
            reasons.append("site_path_hooks")
        owners = {
            owner
            for item in transaction["startup_requirements"].values()
            for owner in item["owners"]
        }
        if added.intersection(shared_dependencies()) or any(
            item["name"] in added and item["owner"] not in owners
            for item in before.declarations
        ):
            reasons.append("shared_dependencies")
        build["restart_reasons"] = reasons
    return build


def _validate_generation(transaction: dict[str, Any], build: dict[str, Any]) -> None:
    from .environment import validate_candidate

    path = generation_path(int(build["generation"]))
    if layer_digest(path) != build.get("digest"):
        raise LayerBuildError("dependency_layer_state_mismatch")
    validate_candidate(path, transaction)


@transaction_lock()
def commit_generation(
    transaction: dict[str, Any], build: dict[str, Any], *, verify_on_start: bool
) -> dict[str, Any]:
    """把已构建的依赖层设为当前清单

    build 须为刚构建或经 _staged_build 校验过的依赖层，这里不再重复校验。
    回滚清单在每个事务中只写入一次并在事务中标记；提交后进程中断再次提交时，
    沿用已保存的回滚清单，不会用已提交的清单覆盖它。

    参数:
        transaction: 待提交的依赖事务
        build: 已构建的依赖层
        verify_on_start: 是否需要启动验证

    返回:
        dict[str, Any]: 新的清单
    """
    from zhenxun.utils.atomic_json import read_json_locked

    current = pending_transaction() or {}
    if current.get("revision") != transaction.get("revision") or current.get(
        "record_revision", 0
    ) != transaction.get("record_revision", 0):
        raise LayerBuildError("dependency_transaction_changed")
    previous = (
        read_json_locked(ROLLBACK_FILE, None, strict=True)
        if transaction.get("rollback_saved")
        else None
    )
    if transaction.get("rollback_saved") and not isinstance(previous, dict):
        raise LayerBuildError("dependency_rollback_receipt_missing")
    if not isinstance(previous, dict):
        previous = load_manifest()
        if transaction.get("base_manifest") and not same_manifest(
            previous, transaction["base_manifest"]
        ):
            raise LayerBuildError("dependency_transaction_changed")
        write_json(ROLLBACK_FILE, previous)
        transaction["rollback_saved"] = True
        write_json(PENDING_FILE, transaction)
    target = deepcopy(transaction["target_manifest"])
    target["active_generation"] = int(build["generation"])
    target["previous_generation"] = previous.get("active_generation")
    target["pending_verification"] = bool(verify_on_start)
    target.pop("verified_transaction_revision", None)
    target["generation_digest"] = build["digest"]
    if removals := target.pop("base_removals", {}):
        transaction["base_uninstalled"] = uninstall_base_packages(removals)
        write_json(PENDING_FILE, transaction)
    target["environment"] = environment_signature()
    save_manifest(target)
    return target


@transaction_lock()
def stage_generation(
    transaction: dict[str, Any], build: dict[str, Any], *, verify_now: bool = False
) -> None:
    """保存刚构建的依赖层，默认留待重启后提交

    参数:
        transaction: 依赖层事务
        build: 刚构建的依赖层
        verify_now: 当前进程即将提交并验证，先持久化验证状态
    """
    previous = transaction.get("generation")
    transaction["generation"] = int(build["generation"])
    transaction["generation_digest"] = str(build["digest"])
    transaction["native_extensions"] = list(build.get("native_extensions") or [])
    if verify_now:
        transaction["state"] = "verification_pending"
    else:
        transaction["state"] = (
            "preparing" if transaction.get("preparation_only") else "pending_restart"
        )
    write_json(PENDING_FILE, transaction)
    if isinstance(previous, int) and previous != build["generation"]:
        discard_candidate(previous)


def _startup_switched(transaction: dict, manifest: dict, rollback: object) -> bool:
    """核对待验证层与提交时写入的代号、摘要和回滚基线。"""
    return bool(
        manifest.get("pending_verification")
        and manifest.get("active_generation") == transaction.get("generation")
        and manifest.get("generation_digest") == transaction.get("generation_digest")
        and manifest.get("previous_generation")
        == transaction["base_manifest"]["active_generation"]
        and transaction.get("rollback_saved")
        and isinstance(rollback, dict)
        and same_manifest(transaction["base_manifest"], rollback)
    )


def _abort_uncommitted(transaction: dict, code: str) -> None:
    """已确认仍在原层时，仅结算本次未提交的候选，保留失败证据供启动器归档。"""
    transaction.update(state="failed", rollback_confirmed=True, error_code=code)
    write_json(PENDING_FILE, transaction)
    if code != "dependency_publish_failed":
        discard_candidate(transaction["generation"])
    if transaction.get("rollback_saved") and same_manifest(
        transaction["base_manifest"], read_json(ROLLBACK_FILE, {}) or {}
    ):
        ROLLBACK_FILE.unlink(missing_ok=True)


def _check_revision(current: dict | None, expected: dict) -> dict:
    if not current or any(
        current.get(key) != expected.get(key)
        for key in ("revision", "record_revision", "generation")
    ):
        raise LayerBuildError("dependency_transaction_changed")
    return current


def _resolve_interrupted_commit(transaction: dict, code: str) -> bool:
    """热路径先写待验证，冷路径后写；中断时按清单证据续接，不重新安装。"""
    _check_revision(pending_transaction(), transaction)
    manifest = load_manifest()
    if _startup_switched(transaction, manifest, read_json(ROLLBACK_FILE, None)):
        if transaction["state"] != "verification_pending":
            transaction["state"] = "verification_pending"
            write_json(PENDING_FILE, transaction)
        return True
    if same_manifest(manifest, transaction["base_manifest"]):
        _abort_uncommitted(transaction, code)
    else:
        transaction.update(
            state="recovery_required", error_code="dependency_transaction_changed"
        )
        write_json(PENDING_FILE, transaction)
    return False


def publish_startup_candidate(
    transaction: dict,
    build: dict,
    *,
    restart: bool,
    cancel_requested: Callable[[], bool] | None = None,
) -> None:
    """在变更域内发布私有候选。仅热路径切换并结清，插件加载另行处理。"""
    _check_startup_base(transaction["base_manifest"])
    with transaction_lock(timeout=0):
        current = load_manifest()
        if pending_transaction() or not same_manifest(
            transaction["base_manifest"], current
        ):
            raise LayerBuildError("dependency_transaction_changed")
        generation = next_generation(current, LAYER_ROOT)
        path = generation_path(generation)
        if cancel_requested and cancel_requested():
            raise asyncio.CancelledError
        # 先绑定代号。进程在改名两侧退出时，启动器均能识别该候选的归属。
        build["generation"] = generation
        stage_generation(transaction, build, verify_now=not restart)
        try:
            build["path"].rename(path)
            build["path"] = path
        except OSError as error:
            _abort_uncommitted(transaction, "dependency_publish_failed")
            raise LayerBuildError("dependency_publish_failed") from error
    if restart:
        return

    try:
        commit_generation(transaction, build, verify_on_start=True)
        if activate_current_generation() != path.resolve():
            raise LayerBuildError("dependency_generation_not_loaded")
        _validate_generation(transaction, build)
    except Exception as error:
        with transaction_lock():
            try:
                _check_revision(pending_transaction(), transaction)
            except LayerBuildError as changed:
                raise LayerBuildError("dependency_recovery_unconfirmed") from changed
            if same_manifest(current, load_manifest()):
                _abort_uncommitted(transaction, "dependency_commit_failed")
                raise LayerBuildError("dependency_commit_failed") from error
        try:
            rollback_pending_transaction(expected=transaction)
            restored = activate_current_generation()
            if restored != _active_path(current) or not same_manifest(
                current, load_manifest()
            ):
                raise LayerBuildError("dependency_recovery_unconfirmed")
        except Exception as recovery:
            raise LayerBuildError("dependency_recovery_unconfirmed") from recovery
        raise LayerBuildError("dependency_activation_rolled_back") from error
    try:
        finalize_pending_transaction(expected=transaction)
    except Exception as error:
        raise LayerBuildError("dependency_settlement_pending") from error


def _staged_build(transaction: dict[str, Any]) -> dict[str, Any] | None:
    if startup_evidence(transaction):
        from zhenxun.services.startup_sources import staged_sources_match

        if transaction.get("startup_requirements"):
            _check_startup_base(transaction["base_manifest"])
        try:
            matches = staged_sources_match(transaction)
        except (OSError, RuntimeError, ValueError, KeyError, TypeError) as error:
            raise LayerBuildError("dependency_startup_source_changed") from error
        if not matches:
            raise LayerBuildError("dependency_startup_source_changed")
    generation = transaction.get("generation")
    if not isinstance(generation, int):
        return None
    path = generation_path(generation)
    digest = str(transaction.get("generation_digest") or "")
    if not path.is_dir() or not digest:
        return None
    build = {
        "generation": generation,
        "path": path,
        "digest": digest,
        "native_extensions": list(transaction.get("native_extensions") or []),
    }
    try:
        _validate_generation(transaction, build)
    except LayerBuildError:
        return None
    return build


def _startup_without_migration(transaction: dict) -> bool:
    """启动补依赖只切换包层，不产生需要跨进程清理的 ORM 事务。"""
    return bool(transaction.get("startup_requirements")) and not transaction.get(
        "database_migration_possible"
    )


def _stop_orm_preparation(path: Path, observed: dict, process) -> None:
    """只中止同一轮停滞的准备；升级、补偿和已提交结果均不可打断。"""
    from zhenxun.utils.atomic_json import mutate_json_locked

    def stop(current):
        if current != observed or not current.get("preparing") or "result" in current:
            return False
        if not current.get("stop_requested"):
            current["stop_requested"] = True
            return True
        # 协作宽限后仍卡在准备，且子进程尚未取得写入权。
        # 不伪造完成收据，父事务仍按结果未确认处理。
        if process.poll() is None:
            process.kill()
        return False

    mutate_json_locked(path, {}, stop, strict=True, write_if=bool)


def _run_orm_migration(action: str) -> tuple[int, str]:
    """在子进程中执行 ORM 迁移操作

    参数:
        action: apply / restore / finalize

    返回:
        tuple[int, str]: 退出码，失败时的诊断输出
    """
    transaction = pending_transaction() or {}
    if _startup_without_migration(transaction):
        return 0, ""
    from zhenxun.services.lifecycle.deadline import (
        IDLE_LIMITS,
        SUPERVISOR_GRACE,
        ProgressWindow,
    )

    revision = str(transaction.get("revision") or "")
    with tempfile.TemporaryDirectory(prefix="zx-orm-") as directory:
        path = Path(directory) / "progress.json"
        window = ProgressWindow((revision, action))
        try:
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "zhenxun.services.nonebot_store.orm_migration",
                    action,
                ],
                cwd=str(INSTANCE_ROOT),
                env={
                    **os.environ,
                    "PYTHONPATH": subprocess_pythonpath(),
                    "ZHENXUN_ORM_TRANSACTION_REVISION": revision,
                    "ZHENXUN_ORM_PROGRESS": str(path),
                },
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
        except OSError as error:
            return 124, type(error).__name__
        with process:
            while True:
                try:
                    stdout, stderr = process.communicate(timeout=5)
                    break
                except subprocess.TimeoutExpired:
                    receipt = read_json(path, {})
                    if receipt.get("position"):
                        window.advance(
                            (receipt["revision"], receipt["action"]),
                            tuple(receipt["position"]),
                        )
                    level = window.notice(IDLE_LIMITS)
                    if level:
                        _log.warning(
                            "ORM %s/%s 已 %.0f 秒未见进度，等待执行端确认",
                            action,
                            receipt.get("step", "启动"),
                            window.idle,
                        )
                    if (
                        action == "apply"
                        and receipt.get("preparing")
                        and (receipt.get("revision"), receipt.get("action"))
                        == window.identity
                        and window.idle
                        >= IDLE_LIMITS[-1]
                        + (SUPERVISOR_GRACE if receipt.get("stop_requested") else 0)
                    ):
                        _stop_orm_preparation(path, receipt, process)
        receipt = read_json(path, {})
        code = int(process.returncode)
        if (receipt.get("revision"), receipt.get("action"), receipt.get("result")) != (
            revision,
            action,
            code,
        ):
            # 崩溃或意外 exit(0) 均不能作为成功或已回滚的证据。
            return 5, "orm_result_unconfirmed: " + safe_process_error(
                stderr or stdout or ""
            )[-4000:]
        return code, safe_process_error(stderr or stdout or "")[-4000:] if code else ""


def finalize_orm_migration() -> None:
    code, diagnostic = _run_orm_migration("finalize")
    if code:
        raise LayerBuildError("database_migration_cleanup_failed", diagnostic)


def record_manual_operations(transaction: dict, mode: str, status: str) -> None:
    """记录同一依赖层事务中各商店与手动操作的最终结果

    生效时附带启动验证的告警并标记未能加载的插件，回滚时附带失败说明。

    参数:
        transaction: 依赖层事务
        mode: 生效方式
        status: 操作状态
    """
    operations = [
        item
        for item in transaction.get("operations", [])
        if item.get("operation_id")
        and (
            item.get("kind") in {"manual_dependencies", "environment_repair"}
            or item.get("project_link")
        )
    ]
    if not operations:
        return
    from zhenxun.services.plugin_store.operation_journal import (
        operation_status,
        record_operation,
    )

    applied = mode == "applied"
    load_failures = (load_manifest().get("load_failures") or {}) if applied else {}
    details = transaction.get("warnings" if applied else "error_details") or []
    for operation in operations:
        identity = operation["operation_id"]
        previous = (operation_status(identity) or {}).get("result") or {}
        previous.pop("cleanup_error", None)
        if isinstance(details, dict):
            previous["diagnostic"] = safe_process_error(
                str(details.get("diagnostic") or "")
            )
        elif applied or details:
            previous["diagnostic"] = "；".join(map(str, details))
        previous["load_failed"] = operation.get("module_name") in load_failures
        previous["base_uninstalled"] = transaction.get("base_uninstalled", [])
        record_operation(
            "dependencies:manual"
            if operation.get("kind") == "manual_dependencies"
            else "dependencies:repair"
            if operation.get("kind") == "environment_repair"
            else f"nonebot:{operation['project_link']}",
            {
                **previous,
                "operation_id": identity,
                "apply_mode": mode,
                "status": status,
                "restart_required": mode == "restart_pending",
                "restart_available": mode == "restart_pending",
                "request_binding": operation.get("request_binding")
                or previous.get("request_binding"),
                "reason": transaction.get("error_code"),
            },
        )


def reconcile_operation(value: dict[str, Any]) -> bool:
    """按依赖层事务、清单与修复状态更新依赖相关操作的记录

    参数:
        value: 操作记录

    返回:
        bool: 记录状态已由依赖层确定
    """
    if value.get("store_key") == "dependencies:manual":
        receipt = (
            load_manifest()
            .get("declaration_receipts", {})
            .get(value.get("operation_id"))
        )
        if isinstance(receipt, dict):
            value.update(
                status="completed", apply_mode="applied", result=deepcopy(receipt)
            )
            return True
    if value.get("store_key") == "dependencies:repair":
        from .storage import dependency_sync_status

        sync = dependency_sync_status()
        if sync.get("operation_id") == value.get("operation_id"):
            state = sync.get("status")
            mode, status = "verifying", "running"
            if state == "prepared":
                mode, status = "restart_pending", "pending"
            elif state == "canceled":
                mode, status = "rolled_back", "canceled"
            elif state == "failed":
                mode, status = "failed", "failed"
            elif state == "succeeded":
                from zhenxun.services.startup import startup_coordinator

                if startup_coordinator.runtime_ready:
                    mode, status = "applied", "completed"
            value["status"], value["apply_mode"] = status, mode
            value.setdefault("result", {}).update(
                status=status,
                apply_mode=mode,
                restart_required=mode == "restart_pending",
                restart_available=mode == "restart_pending",
            )
            if sync.get("code"):
                value["result"]["reason"] = sync["code"]
            return True
    transaction = pending_transaction() or {}
    if not any(
        item.get("operation_id") == value.get("operation_id")
        for item in transaction.get("operations", [])
    ):
        from .storage import settled_transactions

        transaction = next(
            (
                record
                for record in settled_transactions()
                if any(
                    item.get("operation_id") == value.get("operation_id")
                    for item in record.get("operations", [])
                )
            ),
            {},
        )
    if any(
        item.get("operation_id") == value.get("operation_id")
        for item in transaction.get("operations", [])
    ):
        state = transaction.get("state")
        mode, status = {
            "pending_restart": ("restart_pending", "pending"),
            "migration_blocked": ("restart_pending", "pending"),
            "building": ("preparing", "running"),
            "verification_pending": ("verifying", "running"),
            "recovery_required": ("recovery_required", "recovery_required"),
            "failed": (
                "rolled_back" if transaction.get("rollback_confirmed") else "failed",
                "failed",
            ),
            "committed": ("applied", "completed"),
            "cleanup_pending": ("applied", "completed"),
        }.get(state or "", (value.get("apply_mode"), value.get("status")))
        value["status"], value["apply_mode"] = status, mode
        value.setdefault("result", {}).update(
            status=status,
            apply_mode=mode,
            restart_required=mode == "restart_pending",
            restart_available=mode == "restart_pending",
        )
        value["result"]["transaction_state"] = state
        value["result"]["base_uninstalled"] = transaction.get("base_uninstalled", [])
        if state in {"failed", "recovery_required"} and transaction.get("error_code"):
            value["result"]["reason"] = transaction["error_code"]
            details = transaction.get("error_details")
            if isinstance(details, dict) and details.get("diagnostic"):
                value["result"]["diagnostic"] = safe_process_error(
                    str(details["diagnostic"])
                )
        if state == "migration_blocked":
            value["result"].update(
                reason="external_database_manual_migration_required",
                restart_available=False,
            )
        if transaction.get("cleanup_error"):
            value["result"]["cleanup_error"] = transaction["cleanup_error"]
        else:
            value["result"].pop("cleanup_error", None)
        if state != "building":
            return True
    return False


def _finish_failed_build(transaction: dict, code: str) -> None:
    """仅在原代仍生效且没有未确认的外部写入时结清失败构建。"""
    manifest = load_manifest()
    base = transaction.get("base_manifest") or {}
    # 两种预检拒绝都发生在调用卸载器之前；中断时则不能依赖事后写入的收据。
    removing = (
        transaction.get("rollback_saved")
        and (transaction.get("target_manifest") or {}).get("base_removals")
        and code not in {"dependency_core_protected", "dependency_preview_changed"}
    )
    unchanged = (
        not manifest.get("pending_verification")
        and manifest.get("active_generation") == base.get("active_generation")
        and not transaction.get("orm_write_started")
        and not transaction.get("base_uninstalled")
        and not removing
    )
    transaction.update(
        state="failed" if unchanged else "recovery_required",
        rollback_confirmed=unchanged,
        error_code=code,
    )
    write_json(PENDING_FILE, transaction)
    generation = transaction.get("generation")
    if unchanged and type(generation) is int and transaction.get("generation_digest"):
        discard_candidate(generation)


@transaction_lock()
def fail_timed_out_build(expected: dict[str, Any]) -> None:
    """维护进程停止后，仅结算本轮尚未进入正式切换的依赖构建。"""
    current = pending_transaction()
    if not current or current.get("revision") != expected.get("revision"):
        raise LayerBuildError("dependency_transaction_changed")
    if current.get("state") not in {"pending_restart", "building", "migration_blocked"}:
        return
    current["error_details"] = {"stage": "dependency_build"}
    _finish_failed_build(current, "dependency_maintenance_timeout")


def apply_pending_transaction() -> bool:
    """launcher 停止旧 worker 后构建并提交待应用的依赖层

    失败时活动依赖层未切换、数据库未迁移或迁移已自行恢复的事务记为已确认回滚，
    由之后的事务操作自动归档，不再阻挡新的依赖操作。

    返回:
        bool: 是否已提交并等待启动验证
    """
    import psutil

    from zhenxun.services.launcher.maintenance import (
        maintenance_stage,
        protect_maintenance_commit,
    )

    with transaction_lock():
        transaction = pending_transaction()
        if transaction and transaction.get("parent_operation_id"):
            from zhenxun.services.migration import state as restore_state

            parent = restore_state.load(transaction["parent_operation_id"]) or {}
            if parent.get("state") == "preparing":
                return False
            if transaction.get("preparation_only"):
                raise LayerBuildError("migration_candidate_not_authorized")
        if (
            transaction
            and transaction.get("startup_requirements")
            and transaction.get("state") in {"verification_pending", "building"}
        ):
            _resolve_interrupted_commit(transaction, "dependency_commit_interrupted")
            return False
        if transaction and transaction.get("state") == "building":
            transaction["error"] = "上次依赖构建中断"
            _finish_failed_build(transaction, "dependency_build_interrupted")
            return False
        if transaction and transaction.get("state") in {
            "pending_restart",
            "migration_blocked",
        }:
            transaction.update(
                state="building",
                executor={
                    "pid": os.getpid(),
                    "created_at": psutil.Process().create_time(),
                },
            )
            write_json(PENDING_FILE, transaction)
    if transaction is None:
        return False
    if transaction.get("state") in {"committed", "cleanup_pending", "settling"}:
        protect_maintenance_commit()
        finalize_pending_transaction()
        return False
    if transaction.get("state") not in {
        "pending_restart",
        "building",
        "migration_blocked",
    }:
        return False
    try:
        build = _staged_build(transaction)
        if build is None and transaction.get("startup_requirements"):
            raise LayerBuildError("dependency_layer_state_mismatch")
        if build is None and transaction.get("prepared_for_migration"):
            raise LayerBuildError("migration_prepared_candidate_changed")
        build = build or build_generation(transaction)
        protect_maintenance_commit()
        if transaction.get("database_migration_possible"):
            transaction["generation"] = int(build["generation"])
            transaction["generation_digest"] = str(build["digest"])
            transaction["native_extensions"] = list(
                build.get("native_extensions") or []
            )
            write_json(PENDING_FILE, transaction)
            with maintenance_stage("迁移插件数据库"):
                migration_result, diagnostic = _run_orm_migration("apply")
            with transaction_lock():
                updated = pending_transaction()
                if (
                    not updated
                    or updated.get("revision") != transaction.get("revision")
                    or updated.get("parent_operation_id")
                    != transaction.get("parent_operation_id")
                    or updated.get("generation") != build["generation"]
                ):
                    raise LayerBuildError("dependency_transaction_changed")
                transaction = updated
            if migration_result:
                transaction["error"] = diagnostic
                transaction["error_code"] = "database_migration_failed"
                if migration_result == 3:
                    transaction["state"] = "migration_blocked"
                    transaction["error_code"] = (
                        "external_database_manual_migration_required"
                    )
                elif migration_result == 2:
                    transaction["state"] = "failed"
                    transaction["rollback_confirmed"] = True
                elif migration_result == 5 or transaction.get("orm_write_started"):
                    transaction["state"] = "recovery_required"
                else:
                    transaction["state"] = "failed"
                write_json(PENDING_FILE, transaction)
                return False
        with maintenance_stage("切换活动依赖层"):
            commit_generation(transaction, build, verify_on_start=True)
    except Exception as error:
        if transaction.get("startup_requirements"):
            with transaction_lock():
                return _resolve_interrupted_commit(
                    transaction, getattr(error, "code", "dependency_commit_failed")
                )
        transaction["error"] = safe_process_error(str(error))
        transaction["error_details"] = json.loads(
            json.dumps(getattr(error, "details", None), default=str)
        )
        _finish_failed_build(transaction, getattr(error, "code", type(error).__name__))
        return False
    transaction["state"] = "verification_pending"
    transaction["generation"] = build["generation"]
    write_json(PENDING_FILE, transaction)
    return True


def load_managed_plugins() -> dict[str, Any]:
    """Load managed modules without allowing one broken plugin to stop the worker."""
    manifest = load_manifest()
    generation = manifest.get("active_generation")
    loaded: list[str] = []
    failed: list[dict[str, str]] = []
    if generation is not None:
        for store_key, plugin in sorted(manifest.get("plugins", {}).items()):
            if not isinstance(plugin, dict) or plugin.get("state") != "managed":
                continue
            module_name = str(plugin.get("module_name") or "")
            if not module_name:
                failed.append({"store_key": store_key, "code": "module_name_missing"})
                continue
            try:
                _load_managed_plugin(module_name)
                loaded.append(module_name)
            except Exception as error:
                from nonebot import logger

                failure = _safe_plugin_import_failure(error)
                if reason := plugin_config_reason(failure):
                    logger.error(f"WebUI 托管的 NoneBot 插件 {module_name}: {reason}")
                else:
                    logger.opt(exception=error).error(
                        f"WebUI 托管的 NoneBot 插件 {module_name} 加载失败"
                    )
                failed.append(
                    {
                        "store_key": store_key,
                        "module_name": module_name,
                        **failure,
                    }
                )
    status = {
        "generation": generation,
        "loaded": loaded,
        "failed": failed,
        "checked_at": utc_now(),
    }
    if manifest.get("pending_verification"):
        from .dependencies import DependencyAnalysisError
        from .environment import base_paths, capture_environment

        try:
            paths = base_paths()
            snapshot = capture_environment(manifest=manifest, paths=paths)
            status["loaded_mismatches"] = snapshot.loaded_mismatches
            status["environment_paths"] = paths
            status["environment_versions"] = snapshot.versions
        except DependencyAnalysisError as error:
            status["environment_error"] = {"code": error.code, "details": error.details}
    write_json(STARTUP_STATUS_FILE, status)
    return status


def _load_managed_plugin(module_name: str, *, purge: bool = True) -> None:
    """Load with NoneBot's finder while preserving the original import error."""
    from nonebot.plugin import _managers
    from nonebot.plugin.manager import PluginManager
    from nonebot.plugin.model import Plugin

    manager = PluginManager([module_name])
    _managers.append(manager)
    try:
        module = importlib.import_module(module_name)
        plugin = getattr(module, "__plugin__", None)
        if not isinstance(plugin, Plugin):
            raise RuntimeError("nonebot_plugin_registration_missing")
    except BaseException:
        with contextlib.suppress(ValueError):
            _managers.remove(manager)
        if purge:
            from zhenxun.services.plugin_host.host import purge_failed_import

            purge_failed_import(module_name)
        raise


_LOCALSTORE_DEFAULT_PATH_KEY = "I_AM_SURE_I_WANT_TO_USE_DEFAULT_LOCALSTORE_FILE_PATH"


def missing_config_key(error: BaseException) -> str | None:
    """导入失败原因是缺少 NoneBot 全局配置项时，返回对应的环境变量名

    包括读取了未配置的配置项，以及 cookit 系插件拒绝使用 localstore 默认存储位置。

    参数:
        error: 导入时的异常

    返回:
        str | None: 环境变量名
    """
    from nonebot.config import Config

    current: BaseException | None = error
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if (
            isinstance(current, AttributeError)
            and isinstance(getattr(current, "obj", None), Config)
            and current.name
        ):
            return current.name.upper()
        # 确认使用默认存储位置不会改变已安装插件的 localstore 数据目录
        if isinstance(current, RuntimeError) and _LOCALSTORE_DEFAULT_PATH_KEY in str(
            current
        ):
            return _LOCALSTORE_DEFAULT_PATH_KEY
        current = current.__cause__ or current.__context__
    return None


_PROBE_MARKER = "ZX_CONFIG_PROBE "


async def probe_plugin_import(module_name: str, layer: Path) -> dict[str, Any] | None:
    """在独立子进程中按正式启动的配置试导入候选依赖层里的插件，返回导入失败说明

    超时或子进程异常时不作判断，交由重启后的启动验证处理。

    参数:
        module_name: 插件模块名
        layer: 候选依赖层目录

    返回:
        dict[str, Any] | None: 导入失败说明，格式同启动状态中的加载失败项
    """
    from .dependencies import DependencyAnalysisError, _dependency_process

    code = (
        "import sys;"
        "from zhenxun.services.nonebot_store.runtime import _probe_config_main;"
        "_probe_config_main(sys.argv[1], sys.argv[2])"
    )
    try:
        completed = await _dependency_process(
            [sys.executable, "-c", code, module_name, str(layer)],
            stage="plugin_import",
            cwd=INSTANCE_ROOT,
            env={**os.environ, "PYTHONPATH": subprocess_pythonpath()},
            timeout=120,
        )
    except DependencyAnalysisError as error:
        if error.code == "dependency_tool_cleanup_unconfirmed":
            raise
        _log.warning("插件试导入未完成，交由启动验证处理：%s", error.code)
        return None
    except OSError:
        return None
    for line in reversed((completed.stdout or "").splitlines()):
        if line.startswith(_PROBE_MARKER):
            with contextlib.suppress(ValueError):
                failure = json.loads(line[len(_PROBE_MARKER) :]).get("failure")
                return failure if isinstance(failure, dict) else None
    return None


def _probe_config_main(module_name: str, layer: str) -> None:
    """试导入子进程入口，结果以标记行写入标准输出后立即退出

    参数:
        module_name: 插件模块名
        layer: 候选依赖层目录
    """
    failure = None
    try:
        sys.path.insert(0, layer)
        import nonebot

        from zhenxun.configs.environment import environment_file, migrate_orm_data_dir

        nonebot.init(_env_file=environment_file())
        migrate_orm_data_dir()
        _load_managed_plugin(module_name, purge=False)
    except Exception as error:
        failure = {"module_name": module_name, **_safe_plugin_import_failure(error)}
    sys.stdout.write(f"\n{_PROBE_MARKER}{json.dumps({'failure': failure})}\n")
    sys.stdout.flush()
    os._exit(0)


def import_error_summary(error: BaseException) -> str:
    """把插件导入异常整理为脱敏后的简短说明

    参数:
        error: 导入时的异常

    返回:
        str: 异常类型与说明
    """
    text = safe_process_error(str(error))[:300]
    return f"{type(error).__name__}: {text}" if text else type(error).__name__


def plugin_config_errors(error: BaseException) -> list[tuple[str, bool]] | None:
    """从 NoneBot 配置解析或 Pydantic 校验异常中提取字段路径和缺失标记。"""
    from nonebot.config import SettingsError

    if isinstance(error, SettingsError):
        match = re.fullmatch(r'error parsing env var "(\w+)"', str(error))
        return [(match[1], False)] if match else []
    errors = getattr(error, "errors", None)
    if not callable(errors) or not type(error).__module__.startswith("pydantic"):
        return None
    try:
        entries = errors(include_url=False, include_context=False, include_input=False)
    except TypeError:
        # Pydantic v1 不接受 include_*，仅提取错误类型和路径。
        entries = errors()
    except ValueError:
        return []
    issues = []
    for entry in entries if isinstance(entries, list) else ():
        if not isinstance(entry, dict):
            continue
        path = ".".join(
            str(part)
            for part in entry.get("loc") or ()
            if isinstance(part, str | int) and len(str(part)) <= 80
        )
        issues.append((path, entry.get("type") in {"missing", "value_error.missing"}))
    return issues


def _safe_plugin_import_failure(error: Exception) -> dict[str, Any]:
    """把插件导入失败整理为错误码、缺少或无效的配置项与异常摘要

    参数:
        error: 导入时的异常

    返回:
        dict[str, Any]: code、paths，无法归为配置问题时附带 detail
    """
    if key := missing_config_key(error):
        return {"code": "plugin_configuration_required", "paths": [key]}
    current: BaseException | None = error
    seen: set[int] = set()
    dependency_error = None
    for _ in range(8):
        if current is None or id(current) in seen:
            break
        seen.add(id(current))
        if isinstance(current, ImportError) and dependency_error is None:
            dependency_error = current
        issues = plugin_config_errors(current)
        if issues is not None:
            missing = any(required for _, required in issues)
            return {
                "code": (
                    "plugin_configuration_required"
                    if missing
                    else "plugin_configuration_invalid"
                ),
                "paths": sorted({path for path, _ in issues if path})[:20],
            }
        current = current.__cause__ or current.__context__
    if dependency_error is not None:
        return {
            "code": "dependency_import_failed",
            "paths": [],
            "detail": import_error_summary(dependency_error),
        }
    return {
        "code": "plugin_import_failed",
        "paths": [],
        "detail": import_error_summary(error),
    }


def safe_config_field(path: str) -> bool:
    """只展示字段路径和数组下标，不回显配置值或任意错误文本。"""
    return 0 < len(path) <= 120 and all(
        part.isidentifier() or part.isdecimal() for part in path.split(".")
    )


def plugin_config_reason(failure: dict[str, Any]) -> str | None:
    """将配置错误码和字段路径编码为商店操作的失败原因。"""
    code = failure.get("code")
    if code not in {"plugin_configuration_required", "plugin_configuration_invalid"}:
        return None
    paths = []
    for path in failure.get("paths") or ():
        if isinstance(path, str) and safe_config_field(path):
            name, separator, suffix = path.partition(".")
            paths.append(name.upper() + separator + suffix)
    return f"{code}:{'、'.join(paths)}" if paths else code


def startup_failure_reason(code: str) -> str:
    """自动补齐、启动器和下次启动共用的简短原因，不展示安装器原文。"""
    return {
        "dependency_existing_change": "需要调整已有包或受保护依赖",
        "dependency_no_additions": "没有可新增的包，请检查现有安装是否损坏",
        "dependency_layer_state_mismatch": "依赖文件与清单不一致",
        "dependency_module_unmatched": "声明的依赖未提供缺失模块",
        "dependency_module_collision": "模块重名或无法确认归属",
        "dependency_plugin_self_install": "依赖闭包包含插件自身，请检查循环依赖",
        "dependency_source_required": "缺少兼容的 wheel，不自动编译",
        "dependency_startup_source_changed": "插件来源或商店依赖已变化，未启用候选层",
        "dependency_wheel_incompatible": "候选依赖与当前解释器不兼容",
        "dependency_resolution_failed": "依赖求解失败",
        "third_party_dependency_conflict": "与现有插件的依赖约束冲突",
        "core_dependency_conflict": "与受保护的本体依赖冲突",
        "dependency_batch_incomplete": "同批其他插件依赖未通过，本插件尚未完成补齐",
        "current_environment_dependency_conflict": "候选依赖与现有环境不兼容",
        "dependency_network": "连接依赖源失败，请检查网络和下载源",
        "dependency_tls": "依赖源证书校验失败",
        "dependency_disk_full": "依赖安装空间不足",
        "dependency_permission": "无权写入依赖目录",
        "dependency_tool_unavailable": "安装工具不可用",
        "dependency_resolve_timeout": "依赖求解超时",
        "dependency_layer_build_timeout": "构建依赖层超时",
        "dependency_layer_build_failed": "构建依赖层失败",
        "dependency_publish_failed": "暂存失败，未切换原依赖层",
        "dependency_commit_failed": "依赖提交失败，原依赖层未变",
        "dependency_file_locked": "依赖文件被其他进程占用",
        "dependency_lock_timeout": "等待依赖安装锁超时",
        "dependency_layer_build_busy": "依赖层正在构建",
        "dependency_proxy_auth": "代理认证失败",
        "dependency_index_auth": "依赖源拒绝访问，请检查凭据或权限",
        "dependency_python": "依赖不支持当前 Python 版本",
        "dependency_conflict": "依赖版本约束冲突",
        "dependency_resolver_configuration": "安装工具参数或配置不兼容",
        "dependency_operation_interrupted": "安装操作中断",
        "dependency_tool_cleanup_unconfirmed": "安装进程退出状态未确认",
        "dependency_tool_child_incomplete": "安装子进程未正常结束",
        "dependency_process_start_failed": "安装进程启动失败",
        "dependency_working_directory_missing": "安装工作目录不存在",
        "dependency_maintenance_timeout": "重启时准备依赖超时",
        "dependency_build_interrupted": "依赖构建被中断",
        "dependency_commit_interrupted": "依赖层提交被中断",
        "dependency_plan_invalid": "依赖计划与候选内容不一致",
        "database_migration_failed": "插件数据库迁移失败",
        "dependency_transaction_changed": "依赖事务或清单已变化",
        "dependency_recovery_unconfirmed": "依赖层恢复结果未确认",
        "dependency_settlement_pending": "依赖层已切换但尚未确认结清",
        "worker_startup_failed": "进程启动检查失败，已回滚",
        "plugin_startup_verification_failed": "插件启动验证失败，已回滚",
    }.get(code, "依赖补齐未完成")


def issue_text(item: dict[str, Any]) -> str:
    """把启动验证中的问题整理为简短说明

    参数:
        item: 启动状态中 failures / warnings 的一项

    返回:
        str: 说明
    """
    code = str(item.get("code") or "")
    if item.get("module_name") or item.get("store_key"):
        name = item.get("module_name") or item.get("store_key")
        if reason := plugin_config_reason(item):
            paths = reason.partition(":")[2]
            message = (
                "缺少配置项"
                if code == "plugin_configuration_required"
                else "配置项格式无效"
            )
            return f"插件 {name} {message} {paths}".rstrip()
        detail = f"：{item['detail']}" if item.get("detail") else ""
        return f"插件 {name} 加载失败（{code}）{detail}"
    if code == "loaded_source_mismatch":
        return (
            f"{item.get('name')} 已从 {item.get('loaded_path')} 加载，"
            "依赖层中的版本未生效"
        )
    if code == "plugin_not_loaded":
        return f"插件未加载：{'、'.join(map(str, item.get('modules') or []))}"
    parts = []
    details = item.get("details")
    for detail in details if isinstance(details, list) else []:
        if not isinstance(detail, dict):
            continue
        actual = detail.get("actual") or "未安装"
        if detail.get("requirement"):
            parts.append(
                f"{detail.get('owner')} 需要 {detail['requirement']}，当前为 {actual}"
            )
        elif detail.get("expected"):
            parts.append(
                f"{detail.get('name')} 应为 {detail['expected']}，当前为 {actual}"
            )
    return f"{code}：{'；'.join(parts[:5])}" if parts else code


def startup_verification() -> tuple[bool, dict[str, Any]]:
    """检查重启后依赖层与托管插件的加载结果

    worker 未使用当前依赖层、依赖层文件与记录不符、核心依赖被改动或未从依赖层加载、
    运行环境在加载后发生变化时验证失败。插件加载失败、非核心依赖冲突与非核心包未从
    依赖层加载记为告警：恢复备份的事务保留依赖层并记录告警，其他事务只允许本次新装
    插件与此前已记录插件的加载失败，新装插件保留安装、跳过加载。

    返回:
        tuple[bool, dict[str, Any]]: 是否通过，启动状态；failures 为导致验证失败的
            问题，warnings 为保留依赖层时记录的告警
    """
    from .dependencies import DependencyAnalysisError
    from .environment import base_paths, capture_environment, validate_candidate

    manifest = load_manifest()
    status = read_json(STARTUP_STATUS_FILE, {})
    transaction = read_json(PENDING_FILE, {})
    expected = manifest.get("active_generation")
    core = protected_core()
    fatal: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []

    def conflicts(code: str, details) -> None:
        items = details if isinstance(details, list) else []
        broken = [
            item
            for item in items
            if isinstance(item, dict) and item.get("name") in core
        ]
        rest = [item for item in items if item not in broken]
        if broken:
            fatal.append({"code": code, "details": broken})
        if rest or not items:
            warnings.append({"code": code, "details": rest or details})

    failed = status.get("failed")
    if status.get("generation") != expected or not isinstance(failed, list):
        fatal.append({"code": "dependency_generation_not_loaded"})
        failed = []
    failed = [item for item in failed if isinstance(item, dict)]
    warnings.extend(failed)
    managed = {
        str(item.get("module_name") or "")
        for item in manifest.get("plugins", {}).values()
        if item.get("state") == "managed"
    }
    attempted = set(status.get("loaded", [])) | {
        str(item.get("module_name") or "") for item in failed
    }
    if not managed <= attempted:
        fatal.append(
            {"code": "plugin_not_loaded", "modules": sorted(managed - attempted)}
        )
    try:
        if isinstance(expected, int):
            if layer_digest(generation_path(expected)) != manifest.get(
                "generation_digest"
            ):
                raise DependencyAnalysisError("dependency_layer_state_mismatch")
            path = generation_path(expected)
            snapshot = capture_environment(manifest=manifest, candidate_path=path)
            check = validate_candidate(
                path, {**transaction, "target_manifest": manifest}, snapshot=snapshot
            )
        else:
            snapshot = capture_environment(manifest=manifest)
            check = {
                "state": "failed" if snapshot.conflicts else "passed",
                "remaining_conflicts": snapshot.conflicts,
            }
        status["dependency_verification"] = check
        if check["state"] == "failed":
            conflicts(
                "current_environment_dependency_conflict", check["remaining_conflicts"]
            )
        paths = status.get("environment_paths")
        # worker 的搜索路径可能不同；只有相同时才可复用刚验证过的快照。
        if isinstance(paths, list) and paths != base_paths():
            snapshot = capture_environment(
                manifest=manifest, paths=[str(item) for item in paths]
            )
        versions = snapshot.versions
        loaded_versions = status.get("environment_versions")
        if status.get("environment_error"):
            fatal.append(dict(status["environment_error"]))
        elif loaded_versions != versions:
            loaded_versions = (
                loaded_versions if isinstance(loaded_versions, dict) else {}
            )
            names = set(loaded_versions) | set(versions)
            fatal.append(
                {
                    "code": "environment_changed_after_load",
                    "details": [
                        {
                            "name": name,
                            "expected": loaded_versions.get(name) or "未安装",
                            "actual": versions.get(name),
                        }
                        for name in sorted(names)
                        if loaded_versions.get(name) != versions.get(name)
                    ],
                }
            )
        for item in status.get("loaded_mismatches") or []:
            (fatal if item.get("name") in core else warnings).append(
                {"code": "loaded_source_mismatch", **item}
            )
    except DependencyAnalysisError as error:
        status["dependency_verification"] = {
            "state": "failed",
            "code": error.code,
            "details": error.details,
        }
        if error.code == "current_environment_dependency_conflict":
            conflicts(error.code, error.details)
        else:
            fatal.append({"code": error.code, "details": error.details})
    known = set(manifest.get("load_failures") or {}) | {
        str(item.get("module_name"))
        for item in transaction.get("operations") or []
        if isinstance(item, dict)
        and item.get("action") == "install"
        and item.get("module_name")
    }
    rejected = (
        []
        if transaction.get("restore")
        else [item for item in warnings if item.get("module_name") not in known]
    )
    status["failures"] = [*fatal, *rejected]
    status["warnings"] = [item for item in warnings if item not in rejected]
    status["plugin_verification"] = "passed" if not failed else "failed"
    write_json(STARTUP_STATUS_FILE, status)
    return not status["failures"], status


def finalize_pending_transaction(*, expected: dict | None = None) -> None:
    """持久化验证与提交证据，ORM 清理在文件锁外完成并可重放"""
    import psutil

    with transaction_lock():
        transaction = pending_transaction()
        if expected is not None:
            _check_revision(transaction, expected)
        if not transaction:
            return
        if transaction.get("state") not in {
            "verification_pending",
            "settling",
            "committed",
            "cleanup_pending",
        }:
            raise LayerBuildError("dependency_verification_not_confirmed")
        if transaction.get("state") == "settling":
            executor = transaction.get("settlement_executor") or {}
            try:
                process = psutil.Process(int(executor["pid"]))
                if process.create_time() == executor["created_at"]:
                    raise LayerBuildError("dependency_settlement_in_progress")
            except psutil.NoSuchProcess:
                pass
            except (psutil.Error, KeyError, TypeError, ValueError) as error:
                raise LayerBuildError("dependency_executor_unconfirmed") from error
        manifest = load_manifest()
        if transaction.get("startup_requirements") and not (
            _startup_switched(transaction, manifest, read_json(ROLLBACK_FILE, None))
            or (
                manifest.get("verified_transaction_revision") == transaction["revision"]
                and manifest["active_generation"] == transaction.get("generation")
            )
        ):
            raise LayerBuildError("dependency_transaction_changed")
        manifest["pending_verification"] = False
        manifest["previous_generation"] = None
        if transaction.get("revision"):
            manifest["verified_transaction_revision"] = transaction["revision"]
        status = read_json(STARTUP_STATUS_FILE, {})
        if status.get("generation") == manifest.get("active_generation"):
            manifest["load_failures"] = {
                str(item["module_name"]): str(item.get("code") or "")
                for item in status.get("failed") or []
                if isinstance(item, dict) and item.get("module_name")
            }
            if status.get("warnings"):
                transaction["warnings"] = [
                    issue_text(item) for item in status["warnings"][:20]
                ]
        save_manifest(manifest)
        transaction.pop("cleanup_error", None)
        if _startup_without_migration(transaction):
            # 无外部清理，直接在原锁内归档，避免让出锁后重试被自己的 PID 阻塞。
            _commit_verified(transaction)
            return
        transaction.update(state="settling", verification_confirmed=True)
        transaction["settlement_executor"] = {
            "pid": os.getpid(),
            "created_at": psutil.Process().create_time(),
        }
        write_json(PENDING_FILE, transaction)
    cleanup_error = None
    try:
        finalize_orm_migration()
    except Exception as error:
        cleanup_error = {
            "code": getattr(error, "code", type(error).__name__),
            "diagnostic": safe_process_error(str(error)),
        }
    with transaction_lock():
        current = _check_revision(pending_transaction(), transaction)
        _commit_verified(current, cleanup_error)


def _commit_verified(transaction: dict, cleanup_error: dict | None = None) -> None:
    """持有事务锁时写入确认结果并回收不再使用的依赖层。"""
    from .storage import archive_settled

    transaction.update(state="committed", verification_confirmed=True)
    try:
        write_json(PENDING_FILE, transaction)
        record_manual_operations(transaction, "applied", "completed")
    except Exception as error:
        cleanup_error = {
            "code": "dependency_commit_receipt_pending",
            "diagnostic": safe_process_error(str(error)),
        }
    else:
        cleanup_error = _cleanup_layers() or cleanup_error
    if cleanup_error:
        transaction.update(state="cleanup_pending", cleanup_error=cleanup_error)
        write_json(PENDING_FILE, transaction)
    archive_settled()


def _cleanup_layers(
    *, rollback: bool = False, candidates: set[int] | None = None
) -> dict | None:
    """只记录确实未能删除的旧代，启动重试不重新枚举正式目录。"""
    failed = []
    try:
        active = load_manifest().get("active_generation")
        failed = prune_generations(
            {active} if isinstance(active, int) else set(),
            referenced_generations,
            candidates,
        )
        ROLLBACK_FILE.unlink(missing_ok=True)
        if rollback:
            remove_orm_backups()
        if not failed:
            return None
        diagnostic = "部分旧依赖层仍被引用或未能删除，下次启动时重试清理"
    except (OSError, RuntimeError) as error:
        diagnostic = safe_process_error(str(error))
    return {
        "code": "dependency_rollback_cleanup_pending"
        if rollback
        else "dependency_commit_cleanup_pending",
        "generations": failed,
        "diagnostic": diagnostic,
    }


def rollback_pending_transaction(
    failed: list[dict[str, Any]] | None = None, *, expected: dict | None = None
) -> None:
    """回滚待验证的依赖层事务并记录失败原因

    worker 未能完成启动时记录为 worker_startup_failed，否则记录启动验证中导致
    失败的问题及说明。

    参数:
        failed: launcher 记录的失败项
        expected: 热切换时持有的事务修订，防止误回滚其他事务
    """
    from zhenxun.utils.atomic_json import read_json_locked

    with transaction_lock():
        transaction = pending_transaction()
        if expected is not None:
            _check_revision(transaction, expected)
        if not transaction:
            return
        if transaction.get("state") == "rolling_back":
            raise LayerBuildError("dependency_rollback_in_progress")
        rollback = read_json_locked(ROLLBACK_FILE, None, strict=True)
        if transaction.get("startup_requirements") and not _startup_switched(
            transaction, load_manifest(), rollback
        ):
            transaction.update(
                state="recovery_required", error_code="dependency_recovery_unconfirmed"
            )
            write_json(PENDING_FILE, transaction)
            raise LayerBuildError("dependency_recovery_unconfirmed")
        if not transaction.get("rollback_confirmed") and not isinstance(rollback, dict):
            transaction.update(
                state="recovery_required",
                error_code="dependency_rollback_receipt_missing",
            )
            write_json(PENDING_FILE, transaction)
            raise LayerBuildError("dependency_rollback_receipt_missing")
        transaction["state"] = "rolling_back"
        transaction["rollback_attempt"] = uuid4().hex
        write_json(PENDING_FILE, transaction)
    binding = ("revision", "parent_operation_id", "generation", "rollback_attempt")
    try:
        code, diagnostic = (
            (0, "")
            if transaction.get("rollback_confirmed")
            else _run_orm_migration("restore")
        )
        with transaction_lock():
            current = pending_transaction()
            if (
                not current
                or any(current.get(key) != transaction.get(key) for key in binding)
                or current.get("state") != "rolling_back"
            ):
                raise LayerBuildError("dependency_transaction_changed")
            if code:
                raise LayerBuildError("database_migration_rollback_failed", diagnostic)
            if transaction.get("startup_requirements") and not _startup_switched(
                transaction, load_manifest(), rollback
            ):
                raise LayerBuildError("dependency_transaction_changed")
            _finish_rollback(current, rollback, failed)
    except Exception as error:
        with transaction_lock():
            current = pending_transaction()
            if (
                current
                and all(current.get(key) == transaction.get(key) for key in binding)
                and current.get("state") == "rolling_back"
                and not current.get("rollback_confirmed")
            ):
                current.update(
                    state="recovery_required",
                    error_code=getattr(error, "code", type(error).__name__),
                    rollback_error=safe_process_error(str(error)),
                    rollback_confirmed=False,
                )
                current["error_details"] = {"diagnostic": current["rollback_error"]}
                write_json(PENDING_FILE, current)
                with contextlib.suppress(Exception):
                    record_manual_operations(
                        current, "recovery_required", "recovery_required"
                    )
        raise


@transaction_lock()
def uninstall_base_packages(versions: dict[str, str]) -> list[str]:
    """安全卸载基础环境中的非核心依赖包

    严格校验目标包不在本体依赖闭包与受保护工具中，仅移除当前确实存在于
    基础环境（.venv）内的非核心包。

    参数:
        versions: 预演确认的基础包名和版本

    返回:
        list[str]: 实际已从基础环境卸载的包名列表
    """
    from zhenxun.services.installer_network import (
        installer_environment,
        uv_command,
    )

    from .dependencies import DependencyAnalysisError
    from .environment import capture_environment
    from .policy import removal_protected

    normalized = sorted(versions)
    if not normalized:
        return []
    blocked = sorted(set(normalized) & removal_protected())
    if blocked:
        raise DependencyAnalysisError("dependency_core_protected", details=blocked)
    snapshot = capture_environment()
    if any(
        name not in snapshot.base or snapshot.base[name].version != versions[name]
        for name in normalized
    ):
        raise DependencyAnalysisError("dependency_preview_changed")
    targets = normalized
    command = uv_command(
        "pip",
        "uninstall",
        "--python",
        sys.executable,
        *targets,
    )
    completed = _run_installer(command, installer_environment(), None)
    if completed.returncode:
        detail = safe_process_error(completed.stderr or completed.stdout)
        raise LayerBuildError(
            "dependency_base_uninstall_failed",
            detail,
            details={
                "stage": "base_uninstall",
                "packages": targets,
                "diagnostic": detail,
            },
        )
    return targets


def _check_base_rollback(transaction: dict) -> None:
    """回退依赖层不能补回基础包，按卸载前的版本确认人工恢复结果。"""
    from .environment import base_distributions

    expected = (transaction.get("target_manifest") or {}).get("base_removals", {})
    names = set(expected) | set(transaction.get("base_uninstalled", []))
    if not names:
        return
    base, _ = base_distributions()
    missing = [
        name
        for name in sorted(names)
        if name not in base or base[name].version != expected.get(name)
    ]
    if missing:
        packages = ", ".join(
            f"{name}=={expected[name]}" if name in expected else name
            for name in missing
        )
        raise LayerBuildError(
            "dependency_base_restore_required",
            f"旧依赖层已恢复，但基础环境仍需手动恢复：{packages}",
        )


def _finish_rollback(transaction: dict, rollback: dict | None, failed: list | None):
    """核对 ORM 子进程结果后结算依赖回滚与本任务清理"""
    current = load_manifest()
    failed_generation = transaction.get("generation", current.get("active_generation"))
    failed_status = read_json(STARTUP_STATUS_FILE, {})
    if isinstance(rollback, dict) and not transaction.get("rollback_confirmed"):
        save_manifest(rollback)
    _check_base_rollback(transaction)
    worker_failed = any(
        item.get("code") == "worker_health_check_failed" for item in failed or []
    )
    if transaction:
        transaction.pop("rollback_error", None)
        transaction["state"] = "failed"
        transaction["rollback_confirmed"] = True
        transaction["error_code"] = (
            "worker_startup_failed"
            if worker_failed
            else "plugin_startup_verification_failed"
        )
        failures = [
            item
            for item in failed_status.get("failures") or []
            if isinstance(item, dict)
        ][:10]
        if worker_failed:
            transaction["failure_reasons"] = [{"code": "worker_startup_failed"}]
        else:
            transaction["failure_reasons"] = [
                {
                    "code": str(item.get("code") or "plugin_import_failed"),
                    "store_key": str(item.get("store_key") or ""),
                    "module_name": str(item.get("module_name") or ""),
                    "paths": [
                        str(path)
                        for path in item.get("paths", [])
                        if isinstance(path, str)
                    ][:20],
                    "detail": issue_text(item),
                }
                for item in failures
            ] or [{"code": "plugin_startup_verification_failed"}]
            transaction["error_details"] = [
                item["detail"]
                for item in transaction["failure_reasons"]
                if item.get("detail")
            ]
        write_json(PENDING_FILE, transaction)
        record_manual_operations(transaction, "rolled_back", "failed")
    candidates = None
    if transaction.get("startup_requirements"):
        candidates = {failed_generation} if type(failed_generation) is int else set()
    cleanup = _cleanup_layers(rollback=True, candidates=candidates)
    if cleanup:
        transaction["cleanup_error"] = cleanup
    elif not transaction.pop("cleanup_error", None):
        return
    with contextlib.suppress(OSError):
        write_json(PENDING_FILE, transaction)
