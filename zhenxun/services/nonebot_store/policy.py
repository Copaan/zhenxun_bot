"""Shared boundaries for scoped dependency changes and compatibility trials."""

from hashlib import sha256
from itertools import combinations
import json
import os
from pathlib import Path
import shlex
import sys

from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet
from packaging.utils import canonicalize_name

# 正式安装允许正常求解；自动补齐、放宽上限和通用卸载不接管迁移工具。
ORM_PACKAGES = frozenset({"nonebot-plugin-orm", "sqlalchemy", "alembic"})


def addition_conflicts(
    requirements: dict[str, list[str]], versions: dict[str, str]
) -> dict[str, tuple[str, str]]:
    """先排除已装版本不兼容项，再同时报告互斥双方，不能按插件顺序选赢家。"""
    reasons: dict[str, tuple[str, str]] = {}
    groups: dict[str, dict[str, SpecifierSet]] = {}
    for key, values in requirements.items():
        for value in values:
            req = Requirement(value)
            current = versions.get(req.name)
            if current:
                if not req.specifier.contains(current, prereleases=True):
                    reasons[key] = (
                        "dependency_existing_change",
                        f"已装 {req.name}=={current}，需要 {req.name}{req.specifier}",
                    )
            elif req.specifier:
                group = groups.setdefault(req.name, {})
                group[key] = group.get(key, SpecifierSet()) & req.specifier
    # packaging 26.1 起可证明无解；旧环境的未知情况仍交给原求解器。
    impossible = getattr(SpecifierSet, "is_unsatisfiable", lambda _: False)
    for name, group in groups.items():
        for key, spec in group.items():
            if impossible(spec):
                reasons.setdefault(
                    key,
                    ("dependency_resolution_failed", f"本插件声明无交集：{name}{spec}"),
                )
    excluded = set(reasons)
    for name, group in groups.items():
        constraints = {k: v for k, v in group.items() if k not in excluded}
        if len(constraints) < 2:
            continue
        combined = SpecifierSet(",".join(map(str, constraints.values())))
        if not impossible(combined):
            continue
        involved = set()
        for (left, a), (right, b) in combinations(constraints.items(), 2):
            if impossible(a & b):
                involved.update((left, right))
        # 多方共同无解时，不能任意选择其中一方放行。
        involved = involved or set(constraints)
        detail = "；".join(f"{k} 需要 {name}{constraints[k]}" for k in sorted(involved))
        for key in involved:
            reasons.setdefault(
                key, ("dependency_resolution_failed", f"版本约束无交集：{detail}")
            )
    return reasons


def startup_additions(snapshot, target: dict) -> set[str]:
    """确认安装层和旧清单一致，目标层仅增加当前环境没有的包。"""
    from .dependencies import FORBIDDEN_LAYER_PACKAGES, DependencyAnalysisError

    old = snapshot.manifest["packages"]
    packages = target["packages"]
    if {key: item["version"] for key, item in old.items()} != {
        key: dist.version for key, dist in snapshot.layer.items()
    }:
        raise DependencyAnalysisError("dependency_layer_state_mismatch")
    if any(packages.get(key) != item for key, item in old.items()):
        raise DependencyAnalysisError("dependency_existing_change")
    added = packages.keys() - old.keys()
    if not added:
        raise DependencyAnalysisError("dependency_no_additions")
    if (
        added.intersection(snapshot.selected)
        or added & (ORM_PACKAGES | FORBIDDEN_LAYER_PACKAGES)
        or target.get("base_removals")
    ):
        raise DependencyAnalysisError("dependency_existing_change")
    return added


def removal_protected() -> set[str]:
    """通用管理不可移除的包；保护卸载不等于禁止共享依赖参与正式求解。"""
    from .dependencies import FORBIDDEN_LAYER_PACKAGES, project_closure

    return set(project_closure()) | FORBIDDEN_LAYER_PACKAGES | ORM_PACKAGES


def scoped_roots(requirements, scope) -> list[str]:
    return [
        raw for raw in requirements if canonicalize_name(Requirement(raw).name) in scope
    ]


def retained_conflicts(snapshot, affected) -> list[dict]:
    """Carry only unchanged issues outside the mutation's consumers and packages."""
    affected = set(affected)
    return [
        {**item, "baseline": conflict_evidence(snapshot, item)}
        for item in snapshot.conflicts
        if item["owner"] not in affected
        and item["name"] not in affected
        and not item.get("kind")
    ]


def external_requirements(
    snapshot, scope, replaced=frozenset()
) -> list[tuple[str, str]]:
    """解析范围外的来源对范围内包的依赖声明，已存在的冲突不计入

    参数:
        snapshot: 环境快照
        scope: 解析范围内的包
        replaced: 声明不再参与解析的来源

    返回:
        list[tuple[str, str]]: 来源与依赖声明
    """
    conflicts = {(i["owner"], i["requirement"]) for i in snapshot.conflicts}
    return [
        (item["owner"], item["requirement"])
        for item in snapshot.declarations
        if item["name"] in scope
        and item["owner"] not in scope
        and item["owner"] not in replaced
        and not item["owner"].startswith("manual:")
        and (item["owner"], item["requirement"]) not in conflicts
    ]


def conflict_evidence(snapshot, issue: dict) -> dict:
    """记录冲突双方当前的版本与来源

    参数:
        snapshot: 环境快照
        issue: 依赖冲突

    返回:
        dict: 包名到版本与来源的映射
    """
    return {
        name: {
            "version": snapshot.versions.get(name),
            "source": snapshot.sources.get(name, {}).get("layer"),
        }
        for name in {issue["owner"], issue["name"]}
    }


def _same_state(recorded: dict | None, current: dict) -> bool:
    """只按当前记录的键比较已保存状态

    参数:
        recorded: 已保存的状态
        current: 当前状态

    返回:
        bool: 当前状态中的每个键是否都与已保存状态一致
    """
    return isinstance(recorded, dict) and all(
        key in recorded and recorded[key] == value for key, value in current.items()
    )


def unchanged_conflict(snapshot, issue: dict, permitted: list[dict]) -> bool:
    """判断冲突是否为已允许且双方版本与来源均未变化的冲突

    参数:
        snapshot: 环境快照
        issue: 依赖冲突
        permitted: 已允许保留的冲突

    返回:
        bool: 是否可以继续保留
    """
    from .environment import conflict_key

    evidence = conflict_evidence(snapshot, issue)
    return any(
        conflict_key(item) == conflict_key(issue)
        and all(
            _same_state((item.get("baseline") or {}).get(name), value)
            for name, value in evidence.items()
        )
        for item in permitted
    )


def trial_evidence(
    name: str,
    owner_version: str | None,
    owner_source: str | None,
    version: str | None,
    source: str | None,
) -> dict | None:
    """记录当前包的适用规则和双方身份，与安装计划的全局修订号无关。"""
    from .dependencies import (
        FORBIDDEN_LAYER_PACKAGES,
        _project_requirement_map,
        dependency_floors,
        protected_core,
    )

    if (
        name in ORM_PACKAGES
        or name in FORBIDDEN_LAYER_PACKAGES
        or name in protected_core()
    ):
        return None
    floor = dependency_floors().get(name)
    project = _project_requirement_map().get(name)
    bounds = SpecifierSet(floor or "")
    if project:
        bounds &= project.specifier
    if (
        not version
        or not owner_version
        or owner_source not in {"active_generation", "base"}
        or source not in {"active_generation", "base"}
        or not bounds.contains(version, prereleases=True)
    ):
        return None
    return {
        "schema": 1,
        "constraint": str(bounds) if floor is not None or project else None,
        "owner_version": owner_version,
        "owner_source": owner_source,
        "dependency_version": version,
        "dependency_source": source,
    }


def unresolved_conflict(snapshot, conflict: dict, permitted: list[dict]) -> dict | None:
    """判断依赖冲突是否必须阻断安装

    仅对涉及本体核心保护包或 Python 版本不兼容的冲突进行阻断；历史残留或非核心
    包的元数据版本上限告警仅作提示，不阻断正常安装。
    """
    from .dependencies import protected_core

    if conflict.get("kind") in {"requires_python", "missing"}:
        return conflict
    core = protected_core()
    name = conflict.get("name")
    owner = conflict.get("owner")
    if name not in core and owner != "pyproject.toml":
        return None
    if unchanged_conflict(snapshot, conflict, permitted):
        return None
    return conflict


def summary_revision(value: dict) -> str:
    """Fingerprint user-visible effects independently of transient preview IDs."""
    keys = (
        "changes",
        "declaration_only",
        "no_change",
        "impact_warnings",
        "adjustments",
        "base_removals",
        "removed_plugins",
        "released_owners",
        "missing_registrations",
        "resolution",
        "impacts",
        "retained",
        "manual_requirements",
        "remaining_conflicts",
        "package_changes",
        "compatibility_overrides",
        "source_build_required",
        "database_type",
        "database_migration_possible",
        "warnings",
        "restart_required",
        "resolved_packages",
        "solver_policy_version",
        "plugin",
        "artifact_hashes",
    )
    return sha256(
        json.dumps(
            {key: value.get(key) for key in keys}, sort_keys=True, default=str
        ).encode()
    ).hexdigest()


def orm_console_instructions(transaction: dict) -> dict | None:
    if transaction.get("state") != "migration_blocked":
        return None
    arguments = [
        sys.executable,
        "-m",
        "zhenxun.services.nonebot_store.orm_migration",
        "manual-upgrade",
        "--revision",
        transaction["revision"],
        "--backup-confirmed",
    ]
    command = (
        ("& " + " ".join("'" + part.replace("'", "''") + "'" for part in arguments))
        if os.name == "nt"
        else shlex.join(arguments)
    )
    return {
        "working_directory": str(Path.cwd().resolve()),
        "command": command,
        "requires_stopped_instance": True,
        "requires_database_backup": True,
    }
