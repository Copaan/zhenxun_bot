"""Resolve explicit package requests into the shared managed generation."""

from __future__ import annotations

import asyncio
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
from typing import Any

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

from .dependencies import manual_requirements, normalize_requests
from .storage import transaction_lock


def request_digest(
    action: str,
    values: list[str],
    remove_conflicts: list[str] | None = None,
    resolution: dict | None = None,
) -> str:
    payload: list[Any] = [
        action,
        normalize_requests(values, action) if values else {},
    ]
    if resolution and not remove_conflicts:
        payload.append(resolution)
    if remove_conflicts:
        payload.append(sorted(normalize_requests(remove_conflicts, "uninstall")))
    return sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def _guard_manual_uninstall(
    snapshot, names: set[str], sources: dict[str, list[str]], replaced: set[str]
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
        if item["owner"] != f"manual:{item['name']}" and item["owner"] not in replaced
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
    snapshot=None,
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
        remove_conflicts: 安装时一并移除的非核心冲突包名
        manual_only: 商店仅卸载已登记且独占的依赖层手动包

    返回:
        dict[str, Any]: 依赖计划
    """
    from .dependencies import (
        SOLVER_POLICY_VERSION,
        DependencyAnalysisError,
        environment_report,
        layer_changes,
        resolve_layer,
    )
    from .environment import capture_environment, package_inventory, released_packages
    from .policy import removal_protected, retained_conflicts, summary_revision

    if (resolution or remove_conflicts) and action != "install":
        raise DependencyAnalysisError("dependency_request_invalid")
    requested = (
        {}
        if not values and (resolution or {}).get("resume")
        else normalize_requests(values, action)
    )
    conflict_removals = (
        normalize_requests(remove_conflicts, "uninstall") if remove_conflicts else {}
    )
    snapshot = snapshot or await asyncio.to_thread(capture_environment)
    report = environment_report(snapshot=snapshot)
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
    replaced = (
        snapshot.missing_owners
        if target == snapshot.manifest and not target.get("pending_verification")
        else set()
    )
    for owner in replaced:
        target["plugin_requirements"].pop(owner, None)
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
            replaced=frozenset(replaced),
            resolution=resolution,
            allow_build=True,
        )
        target = result["target_manifest"]
        roots = manual_requirements(target)
        source_build_required = result["source_build_required"]
        diagnostic = result["diagnostic"]
    else:
        protected_hits = sorted(set(requested) & removal_protected())
        if protected_hits:
            raise DependencyAnalysisError(
                "dependency_core_protected", details=protected_hits
            )
        if manual_only and not stale:
            _guard_manual_uninstall(
                snapshot, requested_names, snapshot.store_inputs, replaced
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
                sources = snapshot.store_inputs
                released, imported = released_packages(
                    original,
                    target,
                    snapshot=snapshot,
                    sources_before=sources,
                    sources_after=sources,
                )
            except (DependencyAnalysisError, OSError, KeyError, TypeError):
                if manual_only:
                    raise
                released, imported = [], []
            for name in released:
                packages.pop(name, None)
            retained.extend(imported)
    base_uninstall = sorted(target.get("base_removals", {}))
    changes = (
        []
        if stale
        else [
            {
                **change,
                "source": "managed"
                if change["name"] in target["packages"]
                else "base"
                if change["to"]
                else "removed",
            }
            for change in (
                result["changes"] if result else layer_changes(snapshot, target)
            )
        ]
    )
    if not stale:
        warnings = retained_conflicts(
            snapshot, {item["name"] for item in changes}
        ) + result.get("trial_warnings", [])
        if warnings or "dependency_warnings" in target:
            target["dependency_warnings"] = warnings
    no_change = target == original and not base_uninstall
    layer_changed = not stale and any(
        target.get(k) != original.get(k)
        for k in ("packages", "paused_plugins", "plugins")
    )
    plan = {
        "resolution": resolution,
        "impacts": result.get("impacts", {}),
        "released_owners": sorted(replaced),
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
        "database_migration_possible": False,
        "diagnostic": diagnostic,
        "no_change": no_change,
        "blocked_reasons": [],
        "remaining_conflicts": target.get("dependency_warnings", []),
        "restart_required": bool(changes or layer_changed or base_uninstall),
        "declaration_only": not (
            no_change or changes or layer_changed or base_uninstall
        ),
    }
    plan["summary_revision"] = summary_revision(plan)
    return plan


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
    from zhenxun.services.plugin_declarations import (
        DECLARATION_FILES,
        declaration_files,
        read_declarations,
    )
    from zhenxun.services.plugin_store.plugin_store_receipts import (
        active_receipts,
        receipt_dependency_inputs,
        receipt_owners,
    )

    from .dependencies import (
        DependencyAnalysisError,
        resolve_layer,
    )
    from .environment import SOURCE_PLUGIN_ROOT, capture_environment, released_packages
    from .storage import (
        defer_transaction,
        load_manifest,
        pending_transaction,
        requirement_transaction,
        same_manifest,
        save_manifest,
    )

    with transaction_lock():
        pending = pending_transaction()
        if pending and pending.get("state") != "pending_restart":
            raise DependencyAnalysisError("dependency_transaction_pending")
        base = load_manifest()
    original = (pending or {}).get("target_manifest") or base
    target = deepcopy(original)
    declared = target.setdefault("plugin_requirements", {})
    owners = set()
    requests = []
    active = active_receipts()
    receipts = receipt_owners(active)
    for directory in dict.fromkeys(path.parent for path in files):
        local = read_declarations(declaration_files(directory))
        # 以插件为单位同步，改名、删除文件时也一并释放旧声明。
        keys = {(directory / name).as_posix() for name in DECLARATION_FILES}
        managed = receipts.get(directory.name)
        if directory.parent == SOURCE_PLUGIN_ROOT and (
            local.owners or managed is not None
        ):
            keys.add(directory.as_posix())
        for key in keys.intersection(declared):
            del declared[key]
            owners.add(key)
        for path, values in local.owners.items():
            if managed:
                values = [value for value in values if value not in managed]
            if values:
                declared[path] = values
                owners.add(path)
                if directory.name not in target.get("paused_plugins", []):
                    requests.extend(values)
    if target == original:
        return False
    snapshot = capture_environment(manifest=base)
    sources = receipt_dependency_inputs(receipts=active)
    if requests:
        result = asyncio.run(
            resolve_layer(
                list(dict.fromkeys(requests)),
                snapshot=snapshot,
                manifest=target,
                sources=sources,
                replaced=frozenset(owners),
                allow_build=True,
            )
        )
        target = result["target_manifest"]
    released, _ = released_packages(
        original,
        target,
        snapshot=snapshot,
        sources_before=sources,
        sources_after=sources,
    )
    for name in released:
        target.get("packages", {}).pop(name, None)
    from zhenxun.services.launcher.maintenance import protect_maintenance_commit

    # 求解期间不持有事务锁；只允许把结果提交到规划时的那一版。
    with transaction_lock():
        if (
            pending_transaction() != pending
            or not same_manifest(base, load_manifest())
            or active_receipts() != active
        ):
            raise DependencyAnalysisError("dependency_transaction_changed")
        protect_maintenance_commit()
        if not pending and original.get("packages", {}) == target.get("packages", {}):
            save_manifest(target)
            return False
        defer_transaction(requirement_transaction(snapshot, target, owners, pending))
        return True
