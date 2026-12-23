"""Resolve explicit package requests into the shared managed generation."""

from __future__ import annotations

from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
from typing import Any

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

from .storage import transaction_lock


def normalize_requirements(values: list[str], action: str) -> dict[str, list[str]]:
    """Accept package requirements, never installer arguments or direct URLs."""
    from .dependencies import (
        FORBIDDEN_LAYER_PACKAGES,
        DependencyAnalysisError,
        parse_requirement,
    )

    if action not in {"install", "uninstall"} or not values:
        raise DependencyAnalysisError("dependency_request_invalid")
    result: dict[str, list[str]] = {}
    for value in values:
        requirement = parse_requirement(value)
        name = requirement.name
        if name in FORBIDDEN_LAYER_PACKAGES:
            raise DependencyAnalysisError("dependency_requirement_unsupported", name)
        if action == "uninstall" and (
            requirement.specifier or requirement.extras or requirement.marker
        ):
            raise DependencyAnalysisError("dependency_uninstall_name_required", name)
        raw = str(requirement)
        if raw not in result.setdefault(name, []):
            result[name].append(raw)
    return {name: sorted(items) for name, items in sorted(result.items())}


def manual_requirements(manifest: dict[str, Any]) -> dict[str, list[str]]:
    from .dependencies import DependencyAnalysisError

    values = manifest.get("manual_requirements", {})
    if not isinstance(values, dict):
        raise DependencyAnalysisError("manual_dependency_manifest_invalid")
    result = {}
    for name, requirements in values.items():
        if not isinstance(requirements, list) or not requirements:
            raise DependencyAnalysisError("manual_dependency_manifest_invalid")
        normalized = normalize_requirements(requirements, "install")
        if set(normalized) != {name}:
            raise DependencyAnalysisError("manual_dependency_manifest_invalid")
        result.update(normalized)
    return result


def request_digest(
    action: str,
    values: list[str],
    remove_conflicts: list[str] | None = None,
    resolution: dict | None = None,
) -> str:
    payload: list[Any] = [
        action,
        normalize_requirements(values, action) if values else {},
    ]
    if resolution and not remove_conflicts:
        payload.append(resolution)
    if remove_conflicts:
        payload.append(sorted(normalize_requirements(remove_conflicts, "uninstall")))
    return sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def _guard_manual_uninstall(
    snapshot, names: set[str], sources: dict[str, list[str]]
) -> None:
    """仅允许商店移除独立登记的手动包，基础环境和其他依赖来源不受影响。"""
    from .dependencies import DependencyAnalysisError

    manifest = snapshot.manifest
    if (
        not names <= manifest.get("manual_requirements", {}).keys()
        or not names <= manifest.get("packages", {}).keys()
    ):
        raise DependencyAnalysisError("dependency_manual_layer_required")
    used = {
        item["name"]
        for item in snapshot.declarations
        if item["owner"] != f"manual:{item['name']}"
    }
    used.update(
        canonicalize_name(plugin["project_link"])
        for plugin in manifest.get("plugins", {}).values()
    )
    for requirements in sources.values():
        for raw in requirements:
            req = Requirement(raw)
            if not req.marker or req.marker.evaluate():
                used.add(canonicalize_name(req.name))
    if names & used:
        raise DependencyAnalysisError("dependency_in_use_blocked")


async def preview_manual_dependencies(
    values: list[str],
    action: str,
    *,
    manifest: dict[str, Any] | None = None,
    restore: bool = False,
    preferences: dict[str, str] | None = None,
    remove_conflicts: list[str] | None = None,
    manual_only: bool = False,
    resolution: dict | None = None,
) -> dict[str, Any]:
    """生成手动依赖的安装或卸载计划，不安装也不修改当前清单

    安装时与其他依赖来源一起解析，可选同时移除用户确认的非核心冲突包；
    卸载时允许卸载任意非核心依赖（含依赖层与基础环境中的非本体核心包），
    并对仍被本地插件导入、加载或依赖的包返回影响提示。

    参数:
        values: 依赖声明
        action: install 或 uninstall
        manifest: 作为基线的依赖层清单，为空时使用当前清单
        restore: 是否为恢复备份生成的计划
        preferences: 当前环境中没有的包优先选用的版本
        remove_conflicts: 安装时一并移除的非核心冲突包名
        manual_only: 商店仅卸载已登记且独占的依赖层手动包

    返回:
        dict[str, Any]: 依赖计划
    """
    from zhenxun.services.plugin_store.plugin_store_receipts import (
        receipt_dependency_inputs,
    )

    from .dependencies import (
        FORBIDDEN_LAYER_PACKAGES,
        SOLVER_POLICY_VERSION,
        DependencyAnalysisError,
        environment_report,
        project_closure,
        resolve_layer,
    )
    from .environment import capture_environment, package_inventory, released_packages
    from .policy import ORM_PACKAGES, retained_conflicts, summary_revision

    if resolution and action != "install":
        raise DependencyAnalysisError("dependency_request_invalid")
    requested = (
        {}
        if not values and (resolution or {}).get("resume")
        else normalize_requirements(values, action)
    )
    conflict_removals = (
        normalize_requirements(remove_conflicts, "uninstall")
        if remove_conflicts
        else {}
    )
    snapshot = capture_environment()
    report = environment_report(snapshot=snapshot)
    core_closure = set(project_closure()) | FORBIDDEN_LAYER_PACKAGES | ORM_PACKAGES
    target = deepcopy(manifest if manifest is not None else snapshot.manifest)
    original = deepcopy(target)
    roots = manual_requirements(target)
    mismatches = report["layer_mismatch"]
    missing = {
        item["name"]
        for item in mismatches
        if item["actual"] is None and item["recorded"]
    }
    requested_names = set(requested)
    stale = bool(missing) and (
        action == "uninstall"
        and requested_names <= missing
        and requested_names <= roots.keys()
        and target == snapshot.manifest
    )
    if (mismatches and not stale) or report["immutable_drift"]:
        raise DependencyAnalysisError("dependency_environment_repair_required")
    if manual_only and (action != "uninstall" or target != snapshot.manifest):
        raise DependencyAnalysisError("dependency_manual_layer_required")
    current = snapshot.versions
    base = {name: dist.version for name, dist in snapshot.base.items()}
    retained: list[dict[str, Any]] = []
    impact_warnings: list[dict[str, Any]] = []
    diagnostic = ""
    source_build_required = False
    result: dict[str, Any] = {}
    if action == "install":
        if conflict_removals:
            if resolution:
                raise DependencyAnalysisError("dependency_request_invalid")
            resolution = {"packages": dict.fromkeys(conflict_removals, "remove")}
        roots.update(requested)
        target["manual_requirements"] = roots
        result = await resolve_layer(
            [raw for items in requested.values() for raw in items],
            snapshot=snapshot,
            manifest=target,
            sources=receipt_dependency_inputs(),
            resolution=resolution,
            allow_build=True,
            restore=restore,
            preferences=preferences,
        )
        target.update(result["adjustments"])
        roots = manual_requirements(target)
        target["packages"] = result["packages"]
        source_build_required = result["source_build_required"]
        diagnostic = result["diagnostic"]
    else:
        protected_hits = sorted(set(requested) & core_closure)
        if protected_hits:
            raise DependencyAnalysisError(
                "dependency_core_protected", details=protected_hits
            )
        if manual_only and not stale:
            _guard_manual_uninstall(
                snapshot, requested_names, receipt_dependency_inputs()
            )
        inv_by_name = (
            {}
            if stale
            else {item["name"]: item for item in package_inventory(snapshot)["items"]}
        )
        packages = target.setdefault("packages", {})
        for name in requested:
            roots.pop(name, None)
            packages.pop(name, None)
            if name in base and not manual_only and not stale:
                target.setdefault("base_removals", {}).setdefault(name, base[name])
            info = inv_by_name.get(name)
            if manual_only and info and info.get("imported_by"):
                raise DependencyAnalysisError("dependency_in_use_blocked")
            if info and info.get("risk") == "in_use_warning":
                impact_warnings.append(
                    {
                        "name": name,
                        "version": info.get("version"),
                        "tags": info.get("tags", []),
                        "imported_by": info.get("imported_by", {}),
                        "loaded_modules": info.get("loaded_modules", []),
                        "dependents": info.get("dependents", []),
                        "owners": info.get("owners", []),
                    }
                )
        target["manual_requirements"] = roots
        if not stale:
            try:
                sources = receipt_dependency_inputs()
                released, imported = released_packages(
                    original, target, sources_before=sources, sources_after=sources
                )
            except (DependencyAnalysisError, OSError, KeyError, TypeError):
                if manual_only:
                    raise
                released, imported = [], []
            for name in released:
                packages.pop(name, None)
            retained.extend(imported)
    base_uninstall = sorted(target.get("base_removals", {}))
    effective = (
        current
        if stale
        else {
            **{
                name: ver
                for name, ver in base.items()
                if name not in set(base_uninstall)
            },
            **{name: info["version"] for name, info in target["packages"].items()},
        }
    )
    changes = [
        {
            "name": name,
            "from": current.get(name),
            "to": effective.get(name),
            "source": "managed"
            if name in target["packages"]
            else "base"
            if effective.get(name)
            else "removed",
        }
        for name in sorted(set(current) | set(effective))
        if current.get(name) != effective.get(name)
    ]
    if not stale:
        target["dependency_warnings"] = retained_conflicts(
            snapshot, {item["name"] for item in changes}
        )
    no_change = target == original and not base_uninstall
    layer_changed = not stale and any(
        target.get(k) != original.get(k)
        for k in ("packages", "paused_plugins", "plugins")
    )
    plan = {
        "resolution": resolution,
        "impacts": result.get("impacts", {}),
        "target_manifest": target,
        "fingerprint": report["fingerprint"],
        "request_digest": request_digest(
            action,
            values,
            remove_conflicts=list(conflict_removals),
            resolution=resolution,
        ),
        "solver_policy_version": SOLVER_POLICY_VERSION,
        "changes": changes,
        "missing_registrations": sorted(requested_names & missing),
        "retained": retained,
        "base_uninstall": base_uninstall,
        "base_removals": target.get("base_removals", {}),
        "removed_plugins": result.get("removed_plugins", []),
        "remove_conflicts": sorted(conflict_removals),
        "impact_warnings": impact_warnings,
        "manual_requirements": roots,
        "source_build_required": source_build_required,
        "database_migration_possible": restore
        and action == "install"
        and "nonebot-plugin-orm" in result["resolved"],
        "diagnostic": diagnostic,
        "no_change": no_change,
        "blocked_reasons": [],
        "remaining_conflicts": target.get("dependency_warnings", []),
        "restart_required": bool(changes or layer_changed or base_uninstall),
        "declaration_only": not changes and not layer_changed and not base_uninstall,
    }
    plan["summary_revision"] = summary_revision(plan)
    return plan


@transaction_lock()
def stage_requirement_files(files: list[Path]) -> bool:
    """按插件 requirements 文件更新依赖声明，写入待应用的依赖层事务

    每个文件的依赖记在该文件路径名下，替换它此前的声明；文件已删除或为空时移除
    声明。不再被任何来源需要、也未被源码插件导入的依赖层包随之释放。依赖不变且
    没有待应用事务时直接保存清单；否则由启动器在下次启动 worker 前构建依赖层，
    核心虚拟环境不会被修改。

    参数:
        files: requirements 文件，路径相对于项目根目录

    返回:
        bool: 是否写入了待应用的事务
    """
    import asyncio

    from zhenxun.services.plugin_store.plugin_store_receipts import (
        receipt_dependency_inputs,
    )

    from .dependencies import (
        DependencyAnalysisError,
        read_requirement_files,
        resolve_layer,
    )
    from .environment import capture_environment, released_packages
    from .policy import retained_conflicts
    from .storage import (
        defer_transaction,
        draft_transaction,
        load_manifest,
        pending_transaction,
        save_manifest,
        utc_now,
    )

    pending = pending_transaction()
    if pending and pending.get("state") != "pending_restart":
        raise DependencyAnalysisError("dependency_transaction_pending")
    original = (pending or {}).get("target_manifest") or load_manifest()
    target = deepcopy(original)
    declared = target.setdefault("plugin_requirements", {})
    owners = {path.as_posix() for path in files}
    requests = []
    for path in files:
        values = read_requirement_files([path]) if path.is_file() else []
        if values:
            declared[path.as_posix()] = values
            if path.parent.name not in target.get("paused_plugins", []):
                requests.extend(values)
        else:
            declared.pop(path.as_posix(), None)
    if target == original:
        return False
    snapshot = capture_environment()
    sources = receipt_dependency_inputs()
    if requests:
        result = asyncio.run(
            resolve_layer(
                requests,
                snapshot=snapshot,
                manifest=target,
                sources=sources,
                replaced=frozenset(owners),
                allow_build=True,
            )
        )
        target["packages"] = result["packages"]
    released, _ = released_packages(
        original, target, sources_before=sources, sources_after=sources
    )
    for name in released:
        target.get("packages", {}).pop(name, None)
    from zhenxun.services.launcher.maintenance import protect_maintenance_commit

    protect_maintenance_commit()
    before, after = original.get("packages", {}), target.get("packages", {})
    if not pending and before == after:
        save_manifest(target)
        return False
    changed = {
        name for name in set(before) | set(after) if before.get(name) != after.get(name)
    }
    transaction = draft_transaction(
        pending,
        target,
        action="plugin_requirements",
        remaining_conflicts=retained_conflicts(snapshot, changed),
    )
    transaction["operations"].append(
        {
            "kind": "plugin_requirements",
            "action": "install",
            "name": ", ".join(sorted(owners)),
            "created_at": utc_now(),
            "target_manifest": deepcopy(target),
            "database_migration_possible": False,
            "source_build_confirmed": False,
        }
    )
    defer_transaction(transaction)
    return True


@transaction_lock()
def stage_plan(
    plan: dict[str, Any],
    requirements: list[str],
    pending: dict | None = None,
    *,
    restore: bool = False,
    parent_operation_id: str | None = None,
) -> bool:
    """把依赖计划写入待应用的依赖层事务，由启动器在下次启动 worker 前构建

    恢复备份的计划允许构建源码包，核心及 ORM 包仍受版本保护；
    目标依赖包含 nonebot-plugin-orm 时，启动器在启动 worker 前执行数据库迁移，
    迁移时同时加载带迁移脚本的源码插件。

    参数:
        plan: preview_manual_dependencies 返回的计划
        requirements: 本次登记的依赖声明
        pending: 当前待重启的事务，在其基础上追加
        restore: 是否为恢复备份生成的计划

    返回:
        bool: 是否写入了待应用的事务
    """
    from packaging.utils import canonicalize_name

    from .dependencies import DependencyAnalysisError, orm_database_type
    from .storage import (
        active_transaction,
        defer_transaction,
        draft_transaction,
        utc_now,
    )

    current = active_transaction()
    if current and (
        pending is None or current.get("revision") != pending.get("revision")
    ):
        raise DependencyAnalysisError("dependency_transaction_pending")
    if (
        restore
        and current
        and current.get("parent_operation_id") != parent_operation_id
    ):
        raise DependencyAnalysisError("cross_store_restore_owned")

    if plan["no_change"]:
        return False
    migration = restore and (
        plan.get("database_migration_possible", False)
        or "nonebot-plugin-orm"
        in {
            canonicalize_name(name)
            for name in plan["target_manifest"].get("packages", {})
        }
    )
    transaction = draft_transaction(
        pending,
        plan["target_manifest"],
        action="manual_dependencies",
        remaining_conflicts=deepcopy(plan.get("remaining_conflicts", [])),
        **(
            {
                "source_build_confirmed": True,
                "orm_packages_allowed": False,
                "restore": True,
                "parent_operation_id": parent_operation_id,
                "preparation_only": bool(parent_operation_id),
            }
            if restore
            else {}
        ),
    )
    if migration:
        transaction.update(
            database_migration_possible=True,
            database_migration_confirmed=True,
            database_type=orm_database_type(),
        )
    transaction["operations"].append(
        {
            "kind": "manual_dependencies",
            "action": "install",
            "name": ", ".join(requirements),
            "created_at": utc_now(),
            "target_manifest": deepcopy(plan["target_manifest"]),
            "database_migration_possible": False,
            "source_build_confirmed": restore,
        }
    )
    defer_transaction(transaction)
    return True
