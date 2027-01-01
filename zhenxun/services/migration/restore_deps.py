"""恢复备份时的依赖解析：把备份中的依赖解析为当前环境可用的版本"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from functools import cache, partial
from pathlib import Path
import platform
import re
import sys

from packaging.requirements import InvalidRequirement, Requirement
from packaging.specifiers import SpecifierSet
from packaging.utils import canonicalize_name
from packaging.version import InvalidVersion, Version

from .deps import KINDS, _safe_url, plugin_requirement_files

_NEARBY_LIMIT = 5
_Planner = Callable[[dict, dict], Awaitable[dict]]
_IMPLIED_KINDS = {"venv", "layer"}
"""自动记录的依赖来源：被其他依赖间接需要时只作为子依赖，无法安装时总是跳过"""
_UNAVAILABLE = re.compile(
    r"([A-Za-z0-9][A-Za-z0-9._-]*)(?:==\S+)?\s+ha(?:s|ve)\s+no\s+wheels\s+with\s+"
    r"a\s+matching\s+(platform|Python)"
)


def describe(details) -> str:
    """把依赖错误的详情整理为简短说明

    参数:
        details: DependencyAnalysisError.details

    返回:
        str: 说明，没有可读详情时为空
    """
    items = details if isinstance(details, list) else [details]
    parts = []
    for item in items[:5]:
        if isinstance(item, str):
            parts.append(item)
        elif not isinstance(item, dict):
            continue
        elif item.get("owner") and item.get("requirement"):
            actual = item.get("actual")
            parts.append(
                f"{item['owner']} 需要 {item['requirement']}，"
                + (f"当前为 {actual}" if actual else "当前未安装")
            )
        elif item.get("name") or item.get("package"):
            parts.append(str(item.get("name") or item.get("package")))
    if len(items) > 5 and parts:
        parts.append(f"等 {len(items)} 项")
    return "、".join(parts)


def public_diagnostic(value: str) -> str:
    """展示已记录的业务说明，过滤本机路径、连接配置和凭证。"""
    from zhenxun.services.nonebot_store.dependencies import safe_process_error

    text = safe_process_error(str(value))
    if re.search(
        r"(?i)://|[a-z]:[\\/]|\\\\|(?:^|[\s:：'\"(])/|"
        r"\b(?:db_url|api[_-]?key|passwd|cookie|dsn)\s*[:=]|[a-f0-9]{64}",
        text,
    ):
        return "含敏感信息，详情请在本机核对"
    return text


def verification_failure(request: dict) -> str | None:
    """只有父任务确实在启动验证失败时，才解释启动器记录的失败项。"""
    if request.get("error") != "migration_worker_verification_failed":
        return None
    failures = [
        item
        for item in request.get("verification_failures") or []
        if isinstance(item, dict)
    ]
    if any(item.get("code") == "worker_health_check_failed" for item in failures):
        return "worker"
    return "plugin" if failures else "unknown"


def _failure_kind(transaction: dict, request: dict) -> str | None:
    """区分依赖自身失败与父任务中止后撤销候选，不用 failed 反推安装失败。"""
    code = transaction.get("error_code") or ""
    if code == "worker_startup_failed":
        return "worker"
    if code in {
        "dependency_recovery_unconfirmed",
        "dependency_rollback_receipt_missing",
    }:
        return "unknown"
    if code in {
        "database_migration_failed",
        "external_database_manual_migration_required",
    }:
        return "orm"
    if code == "plugin_startup_verification_failed":
        # 旧回滚流程即使没有插件失败，也会填入一个只有通用码的占位项。
        if any(
            item.get("module_name")
            or item.get("store_key")
            or item.get("code") not in {None, code}
            for item in transaction.get("failure_reasons") or []
            if isinstance(item, dict)
        ):
            return "plugin"
        return verification_failure(request)
    if code.startswith("dependency_") or code.endswith("_dependency_conflict"):
        return "dependency"
    return "unknown" if code or transaction.get("error") else None


def layer_status(revision: str, *, request: dict | None = None) -> dict:
    """读取依赖层结果，恢复视图区分原始失败类型和候选回退结果。

    参数:
        revision: 事务修订号
        request: 需要核验归属的父任务

    返回:
        dict: 仅在父任务视图中细分 rolled_back 和 unconfirmed，保留原错误码。
    """
    from zhenxun.services.nonebot_store.storage import (
        is_settled,
        pending_transaction,
        settled_transactions,
    )

    def matches(item):
        return item.get("revision") == revision and (
            request is None
            or (
                bool(request.get("operation_id"))
                and item.get("parent_operation_id") == request["operation_id"]
            )
        )

    transaction = pending_transaction()
    archived = not transaction or not matches(transaction)
    if archived:
        transaction = next(
            (item for item in settled_transactions() if matches(item)),
            None,
        )
    if not transaction:
        return {"state": "unknown"}
    state = transaction.get("state")
    settled = archived or is_settled(transaction)
    if state in {
        "failed",
        "recovery_required",
        "migration_blocked",
        "rolling_back",
    } or transaction.get("rollback_confirmed"):
        modules = [
            str(item.get("module_name") or item.get("store_key"))
            for item in transaction.get("failure_reasons") or []
            if isinstance(item, dict)
            and (item.get("module_name") or item.get("store_key"))
        ]
        detail = describe(transaction.get("error_details")) or transaction.get("error")
        detail = detail or (f"加载失败的插件：{'、'.join(modules)}" if modules else "")
        result = {
            "state": "failed",
            "error_code": transaction.get("error_code"),
            "detail": public_diagnostic(detail),
        }
        if request is not None:
            rollback = (request.get("rollback_components") or {}).get("dependencies")
            confirmed = (
                settled
                and transaction.get("rollback_confirmed")
                and rollback not in {"pending", "unconfirmed"}
            )
            result["state"] = "rolled_back" if confirmed else "unconfirmed"
            result["failure_kind"] = _failure_kind(transaction, request)
        return result
    if not settled:
        return {"state": "pending"}
    if not transaction.get("verification_confirmed"):
        return {"state": "unknown"}
    warnings = transaction.get("warnings")
    return {
        "state": "done",
        **({"warnings": [public_diagnostic(w) for w in warnings]} if warnings else {}),
    }


def _roots(saved: dict) -> dict[str, dict]:
    """备份中需要恢复的顶层依赖：商店插件、手动依赖与其他依赖

    备份时随本体安装、当前本体已不再包含的顶层包按虚拟环境中的包恢复。随本体
    安装的包不按备份版本固定，由解析器优先沿用当前环境中的版本。

    参数:
        saved: 备份中的 dependencies.json

    返回:
        dict[str, dict]: 键 -> {kind, name, requirements, version, url, plugin,
            unsupported}，商店插件以插件键为键，其余以包名为键
    """
    from zhenxun.services.nonebot_store.dependencies import project_closure

    shared = set(project_closure())
    foreign = _foreign_core(saved)
    dropped = [
        (name, {"kind": "venv", **item})
        for name, item in (saved.get("core") or {}).items()
        if name not in shared and name not in foreign
    ]
    roots: dict[str, dict] = {}
    for key, plugin in saved["plugins"].items():
        roots[key] = {
            "kind": "nonebot_plugin",
            "name": canonicalize_name(plugin["project_link"]),
            "requirements": [],
            "version": plugin["version"],
            "url": None,
            "plugin": plugin,
        }
    items = [
        (
            canonicalize_name(name),
            {
                "kind": "manual",
                "requirements": list(values),
                "version": (saved["packages"].get(canonicalize_name(name)) or {}).get(
                    "version"
                ),
            },
        )
        for name, values in saved["manual_requirements"].items()
    ]
    for name, item in [*dropped, *items, *saved["extra_requirements"].items()]:
        roots[name] = {
            "kind": item.get("kind") or "venv",
            "name": name,
            "requirements": list(item.get("requirements") or []),
            "version": None if name in shared else item.get("version"),
            "url": _safe_url(item["url"]) if item.get("url") else None,
            "plugin": None,
            "unsupported": item.get("unsupported"),
        }
    return roots


def _foreign_core(saved: dict) -> set[str]:
    """备份时随本体安装、当前本体仍然声明但不适用于当前平台的包

    参数:
        saved: 备份中的 dependencies.json

    返回:
        set[str]: 规范化包名
    """
    from zhenxun.services.nonebot_store.dependencies import (
        _lock_packages,
        project_closure,
    )

    locked = set(_lock_packages()[1]) - set(project_closure())
    return {name for name in saved.get("core") or {} if name in locked}


def _implicit_roots(saved: dict, files: Path | None, roots: dict) -> dict:
    """恢复的插件源码直接导入、备份时由本体间接带入、当前环境已不再提供的包

    按模块名与包名相同的约定匹配（如 pydantic_settings 对应 pydantic-settings），
    作为虚拟环境中的包恢复，无法安装时跳过。

    参数:
        saved: 备份中的 dependencies.json
        files: 备份包解压后的 files 目录，未恢复插件代码时为 None
        roots: 已确定的顶层依赖

    返回:
        dict: 键 -> 顶层依赖
    """
    from zhenxun.services.nonebot_store.dependencies import (
        FORBIDDEN_LAYER_PACKAGES,
        _lock_packages,
    )
    from zhenxun.services.nonebot_store.environment import (
        base_distributions,
        imported_modules,
    )

    installed = saved.get("installed") or {}
    if files is None or not installed:
        return {}
    present = set(base_distributions()[0]) | set(_lock_packages()[1])
    present |= {root["name"] for root in roots.values()} | set(saved["packages"])
    result = {}
    for module in imported_modules([files / "zhenxun/plugins"]):
        name = canonicalize_name(module)
        if (
            name in installed
            and name not in present
            and name not in FORBIDDEN_LAYER_PACKAGES
        ):
            result[name] = {
                "kind": "venv",
                "name": name,
                "requirements": [],
                "version": str(installed[name]),
                "url": None,
                "plugin": None,
                "unsupported": None,
            }
    return result


def _root_requirements(root: dict, pin: str | None) -> list[str]:
    """顶层依赖参与解析的依赖声明

    参数:
        root: 顶层依赖
        pin: 选定的版本，为 None 时按声明解析

    返回:
        list[str]: 依赖声明
    """
    plugin = root["plugin"]
    if plugin is not None:
        if pin is None:
            raise ValueError("migration_plugin_version_missing")
        values = []
        found = False
        name = canonicalize_name(plugin["project_link"])
        for raw in plugin.get("resolution_inputs") or []:
            requirement = Requirement(raw)
            if canonicalize_name(requirement.name) == name:
                from zhenxun.services.nonebot_store.dependencies import (
                    DependencyAnalysisError,
                )

                found = True
                if (requirement.specifier and pin not in requirement.specifier) or (
                    requirement.url and pin != plugin["version"]
                ):
                    raise DependencyAnalysisError(
                        "dependency_explicit_version_conflict",
                        details=[f"{name} 的安装声明 {raw} 不包含版本 {pin}"],
                    )
                if not requirement.url:
                    requirement.specifier = SpecifierSet(f"=={pin}")
            values.append(str(requirement))
        if not found:
            values.append(f"{plugin['project_link']}=={pin}")
        return values
    declared = root["requirements"] or [root["name"]]
    if pin is None:
        return list(declared)
    result = []
    for raw in declared:
        requirement = Requirement(raw)
        if canonicalize_name(requirement.name) == root["name"]:
            if requirement.specifier and pin not in requirement.specifier:
                from zhenxun.services.nonebot_store.dependencies import (
                    DependencyAnalysisError,
                )

                raise DependencyAnalysisError(
                    "dependency_explicit_version_conflict",
                    details=[f"{root['name']} 的声明 {raw} 不包含版本 {pin}"],
                )
            requirement.specifier = SpecifierSet(f"=={pin}")
        if str(requirement) not in result:
            result.append(str(requirement))
    return result


def _restore_snapshot():
    """一次恢复规划只检查一次本机环境，不跨任务或提交复用。"""
    from zhenxun.services.nonebot_store.dependencies import (
        DependencyAnalysisError,
        environment_report,
    )
    from zhenxun.services.nonebot_store.environment import capture_environment

    snapshot = capture_environment()
    report = environment_report(snapshot=snapshot)
    if report["layer_mismatch"] or report["immutable_drift"]:
        raise DependencyAnalysisError("dependency_environment_repair_required")
    return snapshot


async def _plan(
    roots: dict,
    pins: dict,
    preferences: dict,
    *,
    replaced_receipts: frozenset[str] = frozenset(),
    snapshot_provider: Callable = _restore_snapshot,
) -> dict:
    """按选定版本解析顶层依赖，子依赖由解析器补齐，核心依赖保持当前版本

    参数:
        roots: 参与解析的顶层依赖
        pins: 键 -> 选定版本
        preferences: 子依赖优先选用的备份时版本
        replaced_receipts: 随备份插件文件一起覆盖的商店回执键
        snapshot_provider: 本轮联合求解、单项回退与合并共用的环境快照

    返回:
        dict: 依赖计划，requirements 为参与解析的依赖声明
    """
    from copy import deepcopy

    from zhenxun.services.nonebot_store.dependencies import (
        DependencyAnalysisError,
        normalize_requests,
        resolve_layer,
    )
    from zhenxun.services.nonebot_store.policy import ORM_PACKAGES, retained_conflicts

    plugins, values, manual = {}, [], {}
    for key, root in roots.items():
        values.extend(_root_requirements(root, pins[key]))
        plugin = root["plugin"]
        if plugin is None:
            if root["kind"] != "store":
                manual.update(
                    normalize_requests(
                        root["requirements"] or [root["name"]], "install"
                    )
                )
        elif pins[key] == plugin["version"]:
            plugins[key] = plugin
        else:
            plugins[key] = {
                **{k: v for k, v in plugin.items() if k != "resolution_inputs"},
                "version": pins[key],
            }
    snapshot = await asyncio.to_thread(snapshot_provider)
    base = deepcopy(snapshot.manifest)
    replaced: set[str] = set()
    supplement = any(root.get("supplement") for root in roots.values())
    if supplement:
        for key, plugin in plugins.items():
            existing = base["plugins"].get(key)
            if existing and any(
                existing.get(field) != plugin.get(field)
                for field in ("version", "module_name", "project_link")
            ):
                raise DependencyAnalysisError(
                    "dependency_explicit_version_conflict",
                    details=[f"{key} 已在当前实例安装其他版本"],
                )
            base["plugins"].setdefault(key, plugin)
        manual = {**manual, **base.get("manual_requirements", {})}
    else:
        # 完整恢复重建整个依赖层；基础环境和未覆盖的商店回执仍然生效。
        replaced.update(snapshot.layer)
        replaced.update(base.get("plugin_requirements", {}))
        replaced.update(f"source:{key}" for key in replaced_receipts)
        base.pop("release_digests", None)
        base.update(
            plugins=plugins, packages={}, manual_requirements={}, plugin_requirements={}
        )
    base["manual_requirements"] = manual
    requested = normalize_requests(values, "install")
    plan = await resolve_layer(
        [raw for lines in requested.values() for raw in lines],
        manifest=base,
        snapshot=snapshot,
        mode="restore",
        replaced=frozenset(replaced),
        preferences=preferences,
    )

    current = snapshot.versions
    if supplement:
        changes = [
            item["name"] for item in plan["changes"] if item.get("from") is not None
        ]
        for plugin in plugins.values():
            name = canonicalize_name(plugin["project_link"])
            if name in current and current[name] != str(plugin["version"]):
                changes.append(name)
        if changes:
            raise DependencyAnalysisError(
                "dependency_explicit_version_conflict",
                details=[
                    "补充恢复不能替换现有依赖：" + "、".join(sorted(set(changes)))
                ],
            )
        plan["added_packages"] = sorted(
            plan["target_manifest"]["packages"].keys() - snapshot.layer.keys()
        )
    changes = [
        f"{name} 已安装 {current[name]}，备份需要 {item['version']}，只能在控制台变更"
        for name, item in plan["target_manifest"]["packages"].items()
        if name in ORM_PACKAGES
        and current.get(name)
        and current[name] != str(item["version"])
    ]
    if changes:
        raise DependencyAnalysisError(
            "orm_dependency_console_required", details=changes
        )
    target = plan["target_manifest"]
    warnings = retained_conflicts(snapshot, {item["name"] for item in plan["changes"]})
    if warnings or "dependency_warnings" in target:
        target["dependency_warnings"] = warnings
    return {
        **plan,
        "base_manifest": snapshot.manifest,
        "requirements": values,
        "remaining_conflicts": warnings,
        "database_migration_possible": "nonebot-plugin-orm" in plan["resolved"],
        "no_change": target == snapshot.manifest,
    }


async def _nearby(root: dict) -> list[str]:
    """包索引中与备份时版本相近的版本

    先取次版本号相同的版本，再取主版本号相同的版本，各自按与备份时版本的距离
    排列，距离相同时较新的在前。备份时不是预发布版本的不取预发布版本。

    参数:
        root: 顶层依赖

    返回:
        list[str]: 依次尝试的版本
    """
    from bisect import bisect_left, bisect_right

    import httpx

    from zhenxun.services.nonebot_store.source_metadata import index_versions

    try:
        current = Version(root["version"])
        versions = await index_versions(root["name"])
    except (InvalidVersion, httpx.HTTPError, OSError, ValueError):
        return []
    left, right = bisect_left(versions, current), bisect_right(versions, current)
    ranked = []
    for index, version in enumerate(versions):
        if (
            version == current
            or version.major != current.major
            or (version.is_prerelease and not current.is_prerelease)
        ):
            continue
        declarations = [
            *root["requirements"],
            *((root.get("plugin") or {}).get("resolution_inputs") or []),
        ]
        if any(
            canonicalize_name(Requirement(raw).name) == root["name"]
            and (
                Requirement(raw).url
                or (
                    Requirement(raw).specifier
                    and version not in Requirement(raw).specifier
                )
            )
            for raw in declarations
        ):
            continue
        newer = version > current
        steps = index - right + 1 if newer else left - index
        minor = version.release[:2] != current.release[:2]
        ranked.append(((minor, steps, not newer), str(version)))
    return [version for _, version in sorted(ranked)][:_NEARBY_LIMIT]


def _applies(raw: str) -> bool:
    """依赖声明的平台条件是否适用于当前环境

    参数:
        raw: 依赖声明

    返回:
        bool: 没有平台条件或条件成立时为 True
    """
    marker = Requirement(raw).marker
    return marker is None or marker.evaluate({"extra": ""})


def _reason(error: Exception) -> str:
    """依赖错误的简短说明，当前平台或 Python 版本没有可用安装包时直接指出

    参数:
        error: 依赖错误

    返回:
        str: 说明
    """
    details = getattr(error, "details", None)
    match = _UNAVAILABLE.search(f"{error} {details or ''}")
    if match:
        name = canonicalize_name(match.group(1))
        if match.group(2) == "platform":
            current = f"{sys.platform}-{platform.machine()}".lower()
            return f"当前平台（{current}）没有 {name} 可用的安装包"
        python = f"{sys.version_info.major}.{sys.version_info.minor}"
        return f"当前 Python {python} 没有 {name} 可用的安装包"
    detail = describe(details) or str(error).split("╰─▶", 1)[-1].strip()
    return detail if len(detail) <= 300 else detail[:300] + "…"


def _fallback_or_raise(error) -> None:
    """仅对已确认的包解析冲突、声明与备份版本不一致和已安装 ORM 包的版本变更
    尝试降级方案，环境与网络故障保持失败"""
    if error.code not in {
        "dependency_resolution_failed",
        "third_party_dependency_conflict",
        "registry_version_not_on_pypi",
        "orm_dependency_console_required",
        "dependency_explicit_version_conflict",
    }:
        raise error


async def _choose(
    root: dict, key: str, solve: _Planner
) -> tuple[str | None, str, dict]:
    """单独解析一个顶层依赖：先试备份时的版本，再依次试相近版本，商店插件以外的
    依赖最后放开版本由解析器选择

    参数:
        root: 顶层依赖
        key: 顶层依赖的键
        solve: 绑定本次恢复范围和版本偏好的求解函数

    返回:
        tuple[str | None, str, dict]: 选定版本（None 为不固定版本）、失败原因与
            解析出的包版本，没有可用版本时原因不为空
    """
    from zhenxun.services.nonebot_store.dependencies import DependencyAnalysisError

    reason, tried = "", []
    candidates = [root["version"]]
    while candidates:
        pin = candidates.pop(0)
        if pin in tried:
            continue
        tried.append(pin)
        try:
            plan = await solve({key: root}, {key: pin})
            return pin, "", plan["target_manifest"]["packages"]
        except DependencyAnalysisError as error:
            _fallback_or_raise(error)
            reason = reason or _reason(error)
        if pin is not None and pin == root["version"]:
            unpinned = [None] if root["plugin"] is None else []
            candidates = [*await _nearby(root), *unpinned]
    return None, reason or "包索引中没有相近的版本", {}


async def _combine(
    roots: dict,
    pins: dict,
    solve: _Planner,
    skip: Callable[[str, str], None],
    singles: dict[str, dict] | None = None,
) -> dict | None:
    """解析全部顶层依赖；整体失败时逐个加入，与已加入依赖冲突的项先放开版本
    （商店插件改试相近版本），仍冲突的跳过

    按来源（见 KINDS）先后加入，同一来源中单独解析时与其他依赖版本分歧少的先加入。

    参数:
        roots: 顶层依赖，被跳过的项会从中移除
        pins: 键 -> 选定版本，放开或改用相近版本时随之更新
        solve: 绑定本次恢复范围和版本偏好的求解函数
        skip: 记录跳过的顶层依赖
        singles: 键 -> 单独解析时的包版本

    返回:
        dict | None: 依赖计划，没有可安装的依赖时为 None
    """
    from zhenxun.services.nonebot_store.dependencies import DependencyAnalysisError

    try:
        return await solve(roots, pins)
    except DependencyAnalysisError as error:
        _fallback_or_raise(error)
    singles = singles or {}

    def disagreements(key: str) -> int:
        packages = singles.get(key) or {}
        return sum(
            any(
                name in items and items[name]["version"] != value["version"]
                for name, value in packages.items()
            )
            for other, items in singles.items()
            if other != key and other in roots
        )

    order = sorted(
        roots,
        key=lambda key: (KINDS.index(roots[key]["kind"]), disagreements(key), key),
    )
    plan, accepted = None, {}
    for key in order:
        root, reason, tried = roots[key], "", []
        candidates = [pins[key]]
        while candidates:
            pin = candidates.pop(0)
            if pin in tried:
                continue
            tried.append(pin)
            try:
                plan = await solve({**accepted, key: root}, {**pins, key: pin})
            except DependencyAnalysisError as error:
                _fallback_or_raise(error)
                reason = reason or _reason(error)
                if len(tried) == 1:
                    candidates = (
                        [None] if root["plugin"] is None else await _nearby(root)
                    )
                continue
            accepted[key], pins[key] = root, pin
            break
        else:
            skip(key, f"与其他依赖冲突：{reason}")
            roots.pop(key)
    return plan


def _declared_files(
    files: Path | None, packages: dict, releases: dict | None = None
) -> dict[str, list[str]]:
    """核验恢复后的本地声明和无声明插件的发行归属

    文件中的依赖声明都有效，且适用于当前环境的依赖都能由恢复后的环境满足时登记。

    参数:
        files: 备份包解压后的 files 目录，未恢复插件代码时为 None
        packages: 恢复后依赖层中的包
        releases: 备份中带源码摘要的发行依赖

    返回:
        dict[str, list[str]]: 文件路径 -> 依赖声明
    """
    from zhenxun.services.nonebot_store.dependencies import (
        DependencyAnalysisError,
        parse_requirement,
    )
    from zhenxun.services.nonebot_store.environment import base_distributions

    if files is None:
        return {}
    versions = {name: dist.version for name, dist in base_distributions()[0].items()}
    versions.update({name: str(item["version"]) for name, item in packages.items()})
    result: dict[str, list[str]] = {}
    for path, lines in plugin_requirement_files(files, releases).items():
        try:
            requirements = [parse_requirement(line) for line in lines]
        except DependencyAnalysisError:
            continue
        if requirements and all(
            not _applies(str(item))
            or (
                item.name in versions
                and item.specifier.contains(versions[item.name], prereleases=True)
            )
            for item in requirements
        ):
            result[path] = [str(item) for item in requirements]
    return result


def _saved_dependents(saved: dict, roots: dict) -> tuple[dict[str, set[str]], str]:
    """按目标平台读取包中静态依赖关系，缺失元数据时保留未知状态。"""
    metadata = saved.get("distributions")
    if not isinstance(metadata, dict):
        return {}, "unavailable"
    graph: dict[str, set[str]] = {}
    active: dict[str, set[str]] = {}
    complete = True
    pending = []
    for root in roots.values():
        inputs = root["requirements"] or [root["name"]]
        if root["plugin"]:
            inputs = [root["name"], *(root["plugin"].get("resolution_inputs") or [])]
        for raw in inputs:
            pending.append((None, raw, frozenset({""})))
    while pending:
        owner, raw, contexts = pending.pop()
        try:
            requirement = Requirement(raw)
            if requirement.marker and not any(
                requirement.marker.evaluate({"extra": extra}) for extra in contexts
            ):
                continue
        except (InvalidRequirement, ValueError, TypeError):
            complete = False
            continue
        name = canonicalize_name(requirement.name)
        if owner and owner != name:
            graph.setdefault(name, set()).add(owner)
        wanted = {""} | {canonicalize_name(extra) for extra in requirement.extras}
        new = wanted - active.setdefault(name, set())
        if not new:
            continue
        active[name].update(new)
        item = metadata.get(name)
        if not isinstance(item, dict) or not isinstance(
            item.get("requires_dist"), list
        ):
            complete = False
            continue
        complete = complete and item.get("metadata_complete") is True
        pending.extend((name, child, frozenset(new)) for child in item["requires_dist"])
    return graph, "complete" if complete else "partial"


def _implied(roots: dict, graph: dict[str, set[str]]) -> dict[str, str]:
    """被其他顶层依赖间接需要的顶层依赖

    依赖关系成环的顶层依赖互不视为被需要。

    参数:
        roots: 顶层依赖
        graph: 包名 -> 直接依赖它的包名

    返回:
        dict[str, str]: 键 -> 需要它的最上层顶层依赖的键
    """
    keys = {root["name"]: key for key, root in roots.items()}
    above: dict[str, set[str]] = {}
    for key, root in roots.items():
        seen: set[str] = set()
        queue = list(graph.get(root["name"], ()))
        while queue:
            name = queue.pop()
            if name not in seen:
                seen.add(name)
                queue.extend(graph.get(name, ()))
        above[key] = {keys[name] for name in seen if name in keys and keys[name] != key}
    owners = {
        key: sorted(item for item in above[key] if key not in above[item])
        for key in roots
    }
    return {
        key: next((item for item in items if not owners[item]), items[0])
        for key, items in owners.items()
        if items
    }


def _source_identity(root: Path, directory: Path) -> str | None:
    """与启动补齐使用同一份本地证据，发行元数据不属于源码自身。"""
    from zhenxun.services.nonebot_store.dependencies import DependencyAnalysisError
    from zhenxun.services.plugin_declarations import (
        declaration_files,
        read_declarations,
    )
    from zhenxun.services.startup_sources import SourceDeclaration

    try:
        folder = root / directory
        if folder.resolve() != folder.absolute():
            return None
        local = read_declarations(declaration_files(folder))
        return SourceDeclaration(
            directory.name, "", local.owners, local.project, local.version
        ).attempt_fingerprint(root)
    except (OSError, ValueError, RuntimeError, DependencyAnalysisError):
        return None


def bind_skipped_sources(
    links: dict, files: Path | None, saved: dict, supplement: dict | None
) -> None:
    """仅凭实际恢复的声明、已校验的发行来源或明确模块关联跳过项。"""
    from zhenxun.services.nonebot_store.environment import SOURCE_PLUGIN_ROOT

    if supplement:
        for item in supplement["items"]:
            if item["name"] in links and "sources" in item:
                links[item["name"]]["sources"] = item["sources"]
        return
    for link in links.values():
        link["sources"] = {}
    if not files:
        return
    owners: dict[Path, set[str]] = {}
    for path, lines in plugin_requirement_files(
        files, saved.get("release_requirements")
    ).items():
        directory = Path(path)
        if directory.parent != SOURCE_PLUGIN_ROOT:
            directory = directory.parent
        for raw in lines:
            try:
                req = Requirement(raw)
            except InvalidRequirement:
                continue
            if req.marker is None or req.marker.evaluate({"extra": ""}):
                owners.setdefault(directory, set()).add(canonicalize_name(req.name))
    for folder in (files / SOURCE_PLUGIN_ROOT).glob("*"):
        directory = folder.relative_to(files)
        names = owners.get(directory, set())
        modules = {folder.name, ".".join(directory.parts)}
        matches = [
            link
            for link in links.values()
            if link.get("module") in modules or link.get("package") in names
        ]
        if matches and (identity := _source_identity(files, directory)):
            for link in matches:
                link["sources"][folder.name] = identity


def plugin_associations(saved: dict, tables: dict, selected: set[str]) -> dict:
    """以模型全限定名识别所属插件，静态包依赖只用于提示，不推断表归属。"""
    plugins = saved["plugins"]
    roots = _roots(saved)
    graph, metadata = _saved_dependents(saved, roots)
    by_module: dict[str, list[str]] = {}
    for key, plugin in plugins.items():
        if module := plugin.get("module_name"):
            by_module.setdefault(module, []).append(key)
    ownership: dict[str, list[str]] = {}
    for name in sorted(selected):
        module = str(tables[name].get("model", "")).rpartition(".")[0]
        while module:
            if matches := by_module.get(module):
                if len(matches) == 1:
                    ownership.setdefault(matches[0], []).append(name)
                break
            module = module.rpartition(".")[0]
    result = {}
    for key, root in roots.items():
        module = (plugins.get(key) or {}).get("module_name")
        owned = ownership.get(key, [])
        direct = graph.get(root["name"], set())
        owners = set()
        queue = list(direct)
        while queue:
            name = queue.pop()
            if name not in owners:
                owners.add(name)
                queue.extend(graph.get(name, ()))
        dependents = sorted(
            other
            for other in plugins
            if other != key and roots[other]["name"] in owners
        )
        result[key] = {
            "module": module,
            "package": root["name"],
            "tables": owned,
            "rows": {name: tables[name]["rows"] for name in owned},
            "dependents": dependents,
            "direct_dependents": [k for k in dependents if roots[k]["name"] in direct],
            "metadata": metadata,
        }
    return result


def _stage_plan(plan: dict, *, parent_operation_id: str | None = None) -> bool:
    """把恢复候选交给启动器；沿用历史记录格式，父任务确认前不可激活。"""
    from copy import deepcopy

    from zhenxun.services.nonebot_store import storage
    from zhenxun.services.nonebot_store.dependencies import (
        DependencyAnalysisError,
        orm_database_type,
    )

    with storage.transaction_lock():
        if not storage.same_manifest(plan["base_manifest"], storage.load_manifest()):
            raise DependencyAnalysisError("dependency_transaction_changed")
        if plan["no_change"]:
            return False
        if storage.active_transaction():
            raise DependencyAnalysisError("dependency_transaction_pending")
        target = plan["target_manifest"]
        migration = plan.get("database_migration_possible", False) or any(
            canonicalize_name(name) == "nonebot-plugin-orm"
            for name in target.get("packages", {})
        )
        transaction = storage.draft_transaction(
            None,
            target,
            action="manual_dependencies",
            remaining_conflicts=plan.get("remaining_conflicts", []),
            source_build_confirmed=True,
            restore=True,
            parent_operation_id=parent_operation_id,
            preparation_only=bool(parent_operation_id),
            database_migration_possible=migration,
            database_migration_confirmed=migration,
            database_type=orm_database_type() if migration else "none",
        )
        transaction["operations"].append(
            {
                "kind": "manual_dependencies",
                "action": "install",
                "name": ", ".join(plan["requirements"]),
                "created_at": storage.utc_now(),
                "target_manifest": deepcopy(target),
                "database_migration_possible": migration,
                "source_build_confirmed": True,
            }
        )
        storage.defer_transaction(transaction)
    return True


async def stage_restore(
    saved: dict,
    skip_failed: bool = False,
    files: Path | None = None,
    *,
    parent_operation_id: str | None = None,
    omitted: dict[str, str] | None = None,
    on_failure: Callable[[str, str], None] | None = None,
    choices=None,
    progress=None,
) -> dict:
    """把备份中的依赖解析为当前环境可用的版本，写入待应用的依赖层事务

    平台条件由目标环境判断，依赖关系仅从包内静态元数据读取。元数据缺失时保留
    未确认状态，目标解析仍继续。显式声明保持约束，历史版本作为偏好；可选组件
    失败时按 skip_failed 处理，网络及工具故障保持失败。核心和 ORM 依赖保持目标
    环境约束，源码包通过候选环境的隔离构建处理。

    参数:
        saved: 备份中的 dependencies.json
        skip_failed: 是否跳过无法安装的插件与声明的依赖，虚拟环境包与依赖层包
            总是跳过
        files: 备份包解压后的 files 目录，恢复插件代码时传入

    返回:
        dict: {staged, revision, restored, implied, nearby, platform_only,
            skipped_plugins, skipped_requirements, skip_reasons,
            unsupported_requirements}，implied 为作为子依赖处理的顶层依赖 -> 需要
            它的顶层依赖，nearby 为改用其他版本的顶层依赖 -> [备份时版本, 安装版本]，
            platform_only 为只适用于其他平台的依赖 -> 平台条件
    """
    from zhenxun.services.nonebot_store.dependencies import (
        FORBIDDEN_LAYER_PACKAGES,
        DependencyAnalysisError,
        prebuild_packages,
        safe_process_error,
    )
    from zhenxun.services.nonebot_store.storage import pending_transaction

    supplement = choices and choices.supplement
    selected = choices.dependencies if choices and supplement else set()
    roots = {} if supplement and not selected else _roots(saved)
    implicit = {} if supplement else _implicit_roots(saved, files, roots)
    roots.update(implicit)
    if supplement:
        if selected - roots.keys():
            raise RuntimeError("原备份中无法定位补充依赖，请在插件商店手动处理")
        roots = {key: {**roots[key], "supplement": True} for key in sorted(selected)}
    tools = {
        key
        for key, root in roots.items()
        if root["name"] in FORBIDDEN_LAYER_PACKAGES or root.get("unsupported")
    }
    report = {
        "staged": False,
        "restored": [],
        "implied": {},
        "nearby": {},
        "platform_only": {},
        "skipped_plugins": [],
        "skipped_requirements": [],
        "skip_reasons": {},
        "manual_only": [],
        "unsupported_requirements": sorted(
            tools | set(saved.get("unsupported_requirements") or {})
        ),
    }
    if supplement:
        report["unsupported_requirements"] = sorted(tools)
    for key in tools:
        roots.pop(key)
    for name in sorted(_foreign_core(saved) if not supplement else ()):
        report["platform_only"][name] = "本体依赖，不适用于当前平台"
    for key, root in list(roots.items()):
        applicable = [raw for raw in root["requirements"] if _applies(raw)]
        if root["requirements"] and not applicable:
            markers = {str(Requirement(raw).marker) for raw in root["requirements"]}
            report["platform_only"][key] = "；".join(sorted(markers))
            roots.pop(key)
        else:
            root["requirements"] = applicable

    def skip(key: str, reason: str) -> None:
        root = roots.get(key, {})
        url = root.get("url")
        if key in implicit or (url and not root["requirements"]):
            report["manual_only"].append(key)
        if on_failure:
            reason = safe_process_error(reason)
            if supplement or root.get("kind") not in _IMPLIED_KINDS:
                on_failure(key, reason)
        elif not skip_failed and root.get("kind") not in _IMPLIED_KINDS:
            raise DependencyAnalysisError(
                "dependency_restore_failed", details=[f"{key}：{reason}"]
            )
        kind = "skipped_plugins" if key in saved["plugins"] else "skipped_requirements"
        report[kind].append(key)
        report["skip_reasons"][key] = reason + (
            f"；原安装地址 {url}" if url and not on_failure else ""
        )

    for key, root in list(roots.items()):
        if omitted and key in omitted:
            skip(key, omitted[key])
            roots.pop(key)
            continue
        if root.get("url") and not root["requirements"]:
            skip(
                key,
                "原依赖来自直链或本地路径，需在目标环境提供可信来源，未改为同名索引包",
            )
            roots.pop(key)
    preferences = {
        **{name: value["version"] for name, value in saved["packages"].items()},
        **(saved.get("installed") or {}),
    }
    solve = partial(
        _plan,
        snapshot_provider=cache(_restore_snapshot),
        preferences=preferences,
        replaced_receipts=frozenset(saved.get("store_receipts") or {})
        if files
        else frozenset(),
    )
    graph, report["metadata_state"] = _saved_dependents(saved, roots)
    if len(roots) > 1:
        for key, owner in _implied(roots, graph).items():
            if roots[key]["kind"] in _IMPLIED_KINDS:
                report["implied"][key] = owner
                roots.pop(key)
            elif roots[key]["plugin"] is None:
                roots[key]["version"] = None
    pins = {key: root["version"] for key, root in roots.items()}
    plan, singles = None, {}
    if roots:
        if progress:
            progress("联合解析", 0, len(roots))
        try:
            plan = await solve(roots, pins)
        except DependencyAnalysisError as error:
            _fallback_or_raise(error)
            total = len(roots)
            for index, (key, root) in enumerate(list(roots.items()), 1):
                if progress:
                    progress(key, index, total)
                pins[key], reason, singles[key] = await _choose(root, key, solve)
                if reason:
                    skip(key, reason)
                    roots.pop(key)
            plan = await _combine(roots, pins, solve, skip, singles) if roots else None
    while plan and plan["source_build_required"]:
        if progress:
            progress("预构建源码包", 0, None)
        failed = await prebuild_packages(
            {
                name: str(value["version"])
                for name, value in plan["target_manifest"]["packages"].items()
                if not supplement or name in plan["added_packages"]
            }
        )
        if not failed:
            break
        owners = {}
        for key, root in list(roots.items()):
            single = await solve({key: root}, pins)
            names = sorted(set(failed) & set(single["target_manifest"]["packages"]))
            if names:
                owners[key] = names
        if not owners:
            raise DependencyAnalysisError(
                "dependency_restore_failed",
                details=["构建失败且归属未知：" + "、".join(sorted(failed))],
            )
        for key, names in owners.items():
            skip(key, f"源码构建失败：{'、'.join(names)}（{failed[names[0]][-300:]}）")
            roots.pop(key)
        plan = await _combine(roots, pins, solve, skip, singles) if roots else None
    report["restored"] = sorted(roots)
    report["skipped_plugins"].sort()
    report["skipped_requirements"].sort()
    report["implied"] = {
        key: owner for key, owner in report["implied"].items() if owner in roots
    }
    packages = plan["target_manifest"]["packages"] if plan else {}
    report["nearby"] = {
        key: [
            root["version"],
            pins[key]
            or (packages.get(root["name"]) or {}).get("version")
            or "当前环境中的版本",
        ]
        for key, root in roots.items()
        if root["version"] and pins[key] != root["version"]
    }
    if plan and not (choices and choices.pending):
        from zhenxun.services.nonebot_store.environment import SOURCE_PLUGIN_ROOT
        from zhenxun.services.plugin_store.plugin_store_receipts import receipt_owners

        target = plan["target_manifest"]
        # 补充恢复只解压所选数据，不重新解压插件；按当前源码核验原发行摘要。
        releases = saved.get("release_requirements")
        declared_files = _declared_files(
            Path.cwd() if supplement else files, packages, releases
        )
        skipped = set(report["skipped_requirements"])
        restored = {root["name"] for root in roots.values()}
        existing_manual = set()
        if supplement:
            from zhenxun.services.nonebot_store.storage import load_manifest

            existing_manual = set(load_manifest()["manual_requirements"])
            # 旧备份仅认可带源码摘要的发行归属；文件声明须匹配上次跳过的源码。
            evidence = {
                name: digest
                for item in supplement["items"]
                for name, digest in item.get("sources", {}).items()
            }
            declared_files = {
                key: values
                for key, values in declared_files.items()
                if (
                    Path(key).parent == SOURCE_PLUGIN_ROOT
                    and isinstance(releases, dict)
                    and key in releases
                )
                or (
                    (directory := Path(key).parent).name in evidence
                    and _source_identity(Path.cwd(), directory)
                    == evidence[directory.name]
                )
            }
        receipts = receipt_owners(saved.get("store_receipts") or {})
        declared = set()
        for key, values in declared_files.items():
            path = Path(key)
            if path.name in receipts:
                # 整个目录键代表旧发行来源，商店接管后不再恢复。
                continue
            if owned := receipts.get(path.parent.name):
                values = [value for value in values if value not in owned]
                if not values:
                    continue
            names = {canonicalize_name(Requirement(raw).name) for raw in values}
            if names & skipped or (supplement and not names & restored):
                continue
            if key not in target["plugin_requirements"]:
                target["plugin_requirements"][key] = values
                if path.parent == SOURCE_PLUGIN_ROOT and isinstance(releases, dict):
                    target.setdefault("release_digests", {})[key] = releases[key][
                        "source_digest"
                    ]
                plan["no_change"] = False
            if target["plugin_requirements"][key] == values:
                declared.update(names)
        declared -= existing_manual
        for root in roots.values():
            if root["kind"] == "plugin" and root["name"] in declared:
                target["manual_requirements"].pop(root["name"], None)
        report["staged"] = _stage_plan(plan, parent_operation_id=parent_operation_id)
    if report["staged"]:
        report["revision"] = (pending_transaction() or {}).get("revision")
    return report
