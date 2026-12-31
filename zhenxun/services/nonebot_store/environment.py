"""Distribution views shared by dependency analysis and generation verification."""

from __future__ import annotations

import ast
from collections.abc import Iterable
import csv
from dataclasses import dataclass, field
from functools import cached_property
from importlib.machinery import EXTENSION_SUFFIXES, PathFinder
import importlib.metadata as metadata
import json
from pathlib import Path, PurePosixPath
import sys
from typing import Any, NoReturn
from urllib.parse import urldefrag

from packaging.markers import default_environment
from packaging.requirements import InvalidRequirement, Requirement
from packaging.specifiers import InvalidSpecifier, SpecifierSet
from packaging.utils import canonicalize_name
from packaging.version import InvalidVersion, Version

from .storage import LAYER_ROOT, generation_path, load_manifest

SOURCE_PLUGIN_ROOT = Path("zhenxun") / "plugins"
BUILTIN_PLUGIN_ROOT = Path("zhenxun") / "builtin_plugins"

_AST_IMPORT_CACHE: dict[Path, tuple[int, int, tuple[str, ...]]] = {}
"""按文件 mtime 与字节大小缓存的静态顶层导入模块表"""


def _invalid(owner: str, value: str) -> NoReturn:
    from .dependencies import DependencyAnalysisError

    raise DependencyAnalysisError(
        "dependency_metadata_invalid",
        details={"owner": owner, "declaration": value[:200]},
    )


class _CachedDistribution(metadata.PathDistribution):
    """只解析一次元数据的发行包"""

    @cached_property
    def metadata(self):  # pyright: ignore[reportIncompatibleMethodOverride]
        return super().metadata


def _recorded_files(distribution) -> list[PurePosixPath]:
    """读取包安装记录中的文件路径，不逐个检查文件是否存在

    参数:
        distribution: 已安装的包

    返回:
        list: 相对包安装目录的文件路径
    """
    text = distribution.read_text("RECORD")
    # 部分 Windows wheel 的 RECORD 使用反斜杠，包括同一条记录内混用分隔符。
    paths = (
        (str(file) for file in distribution.files or ())
        if text is None
        else (row[0] for row in csv.reader(text.splitlines()) if row)
    )
    return [PurePosixPath(path.replace("\\", "/")) for path in paths]


def _layer_relative(file: PurePosixPath) -> bool:
    """依赖层文件只允许相对路径，避免盘符或父目录在拼接时改变根目录。"""
    return (
        bool(file.parts)
        and not file.is_absolute()
        and all(part != ".." and ":" not in part for part in file.parts)
    )


def distributions(paths=None) -> tuple[dict, dict]:
    """Select the first distribution on each search path, retaining duplicates."""
    selected, duplicates = {}, {}
    for distribution in metadata.distributions(
        path=paths if paths is not None else sys.path
    ):
        if not isinstance(distribution, _CachedDistribution) and hasattr(
            distribution, "_path"
        ):
            distribution = _CachedDistribution(distribution._path)  # pyright: ignore[reportAttributeAccessIssue]
        raw_name = distribution.metadata.get("Name")
        if not raw_name:
            continue
        try:
            name = canonicalize_name(raw_name, validate=True)
            Version(distribution.version)
        except (ValueError, TypeError):
            _invalid(str(raw_name), str(distribution.version))
        if name in selected:
            if distribution.version == selected[name].version and str(
                getattr(distribution, "_path", distribution.locate_file(""))
            ) == str(getattr(selected[name], "_path", selected[name].locate_file(""))):
                continue
            duplicates.setdefault(name, []).append(str(distribution.locate_file("")))
        else:
            selected[name] = distribution
    return selected, duplicates


def base_paths() -> list[str]:
    """当前进程 sys.path 中核心虚拟环境的搜索路径

    不含依赖层，也不含包内自带的私有依赖目录（如 setuptools 导入时追加的
    setuptools/_vendor）。

    返回:
        list[str]: 搜索路径
    """
    root = LAYER_ROOT.resolve()
    paths = []
    for value in sys.path:
        path = Path(value).resolve()
        if path.is_relative_to(root) or (path.parent / "__init__.py").is_file():
            continue
        paths.append(value)
    return paths


def base_distributions(paths: list[str] | None = None) -> tuple[dict, dict]:
    """核心虚拟环境中的包，不含依赖层

    参数:
        paths: 搜索路径，为空时使用当前进程的 base_paths

    返回:
        tuple[dict, dict]: 包名 -> 已安装的包，以及重复安装的包所在路径
    """
    return distributions(base_paths() if paths is None else paths)


def managed_projects(manifest: dict) -> set[str]:
    """返回依赖层必须保留托管身份的发行包。"""
    return {
        canonicalize_name(plugin["project_link"])
        for plugin in manifest.get("plugins", {}).values()
        if plugin.get("state") == "managed" and plugin.get("project_link")
    }


def dependency_roots(
    manifest: dict[str, Any], sources: dict[str, list[str]] | None = None
) -> list[tuple[str, str]]:
    """收集各依赖来源声明的依赖

    来源包括核心 pyproject.toml、手动依赖、插件 requirements 文件、托管的 NoneBot
    插件，以及传入的商店插件依赖。

    参数:
        manifest: 依赖层清单
        sources: 商店插件依赖，键为 store_key

    返回:
        list[tuple[str, str]]: (来源, 依赖声明) 列表
    """
    from .dependencies import manual_requirements, project_requirements

    roots = [("pyproject.toml", raw) for raw in project_requirements()]
    roots.extend(
        (f"manual:{name}", raw)
        for name, requirements in manual_requirements(manifest).items()
        for raw in requirements
    )
    roots.extend(
        (str(path), str(raw))
        for path, requirements in sorted(
            (manifest.get("plugin_requirements") or {}).items()
        )
        for raw in requirements
    )
    for plugin in manifest.get("plugins", {}).values():
        if plugin.get("state") == "managed":
            roots.extend(
                (canonicalize_name(plugin["project_link"]), raw)
                for raw in (
                    plugin.get("resolution_inputs")
                    or [f"{plugin['project_link']}=={plugin['version']}"]
                )
            )
    for key, values in sorted((sources or {}).items()):
        roots.extend((f"source:{key}", str(raw)) for raw in values)
    if paused := manifest.get("paused_plugins"):
        from .resolution import plugin_name

        roots = [
            (owner, raw) for owner, raw in roots if plugin_name(owner) not in paused
        ]
    return roots


def reachable_packages(roots: Iterable[str], selected: dict) -> set[str]:
    """从依赖声明出发，沿已安装包的依赖元数据计算可达的包

    参数:
        roots: 依赖声明
        selected: 已安装的包

    返回:
        set[str]: 可达的规范化包名
    """
    active: dict[str, set[str]] = {}
    pending: list[tuple[str, frozenset[str]]] = [
        (raw, frozenset({""})) for raw in roots
    ]
    while pending:
        raw, contexts = pending.pop()
        try:
            requirement = Requirement(raw)
            if requirement.marker and not any(
                requirement.marker.evaluate({"extra": extra}) for extra in contexts
            ):
                continue
        except (InvalidRequirement, ValueError):
            continue
        name = canonicalize_name(requirement.name)
        wanted = {""} | {canonicalize_name(extra) for extra in requirement.extras}
        new = wanted - active.setdefault(name, set())
        if not new:
            continue
        active[name].update(new)
        if (distribution := selected.get(name)) is not None:
            pending.extend(
                (value, frozenset(new)) for value in distribution.requires or []
            )
    return set(active)


def distribution_modules(
    distribution, *, files: list[PurePosixPath] | None = None
) -> set[str]:
    """读取包提供的顶层模块名

    参数:
        distribution: 已安装的包
        files: 已读取的安装记录，供候选验证复用

    返回:
        set[str]: 顶层模块名
    """
    text = distribution.read_text("top_level.txt")
    if text:
        modules = {line.strip() for line in text.splitlines()}
    else:
        modules = set()
        if files is None:
            files = _recorded_files(distribution)
        for file in files:
            parts = file.parts
            if not _layer_relative(file):
                continue
            top = parts[0]
            if top.endswith((".dist-info", ".data")):
                continue
            modules.add(top if len(parts) > 1 else top.split(".")[0])
    return {module for module in modules if module.isidentifier()}


def wheel_compatible(distribution, supported) -> bool:
    """按发行包实际 WHEEL 标签判断兼容性，允许通用 wheel 和稳定 ABI。"""
    from packaging.tags import parse_tag

    try:
        return any(
            not parse_tag(line.partition(":")[2].strip()).isdisjoint(supported)
            for line in (distribution.read_text("WHEEL") or "").splitlines()
            if line.startswith("Tag:")
        )
    except ValueError:
        return False


def _validate_startup_modules(
    path: Path, transaction: dict, baseline, snapshot
) -> None:
    """按每个插件自己的依赖闭包核对模块提供者，不执行候选层代码。"""
    from packaging.tags import sys_tags

    from .dependencies import DependencyAnalysisError
    from .policy import startup_additions

    target = transaction["target_manifest"]
    added = startup_additions(baseline, target)
    supported = set(sys_tags())
    if any(not wheel_compatible(dist, supported) for dist in snapshot.layer.values()):
        raise DependencyAnalysisError("dependency_wheel_incompatible")
    providers: dict[tuple[str, ...], set[str]] = {}
    concrete = set()
    recorded = set()
    # 启动器复验时，候选自身可能已在搜索路径上。
    path = path.resolve()
    existing = [value for value in sys.path if Path(value).resolve() != path]
    if baseline.layer:
        existing.append(str(generation_path(baseline.manifest["active_generation"])))
    for name in added:
        dist = snapshot.layer[name]
        files = _recorded_files(dist)
        if not files:
            raise DependencyAnalysisError("dependency_module_collision")
        modules = distribution_modules(dist, files=files)
        for file in files:
            parts = file.parts
            if not _layer_relative(file):
                raise DependencyAnalysisError("dependency_module_collision")
            if "__pycache__" in parts:
                continue
            relative = Path(file)
            if relative in recorded or (len(parts) == 1 and file.suffix == ".pth"):
                raise DependencyAnalysisError("dependency_module_collision")
            recorded.add(relative)
            suffix = next(
                (
                    ext
                    for ext in (".py", ".pyc", *EXTENSION_SUFFIXES)
                    if file.name.endswith(ext)
                ),
                None,
            )
            if not suffix:
                continue
            stem = file.name.removesuffix(suffix)
            key = (
                parts[:-1]
                if stem == "__init__" and len(parts) > 1
                else (*parts[:-1], stem)
            )
            if not key[0].isidentifier():
                continue
            actual = (path / file).resolve()
            if (
                key[0] not in modules
                or key[0] in sys.stdlib_module_names
                or not actual.is_relative_to(path)
                or not actual.is_file()
            ):
                raise DependencyAnalysisError("dependency_module_collision")
            for depth in range(1, len(key) + 1):
                providers.setdefault(key[:depth], set()).add(name)
            concrete.add(key)

    # 每层只有隐式命名空间可共享。按父目录逐层查找，不导入父包或执行候选代码。
    locations: dict[tuple[str, ...], list[str]] = {(): existing}
    for key, owners in providers.items():
        module = ".".join(key)
        namespace = key not in concrete
        if not namespace and len(owners) > 1:
            raise DependencyAnalysisError("dependency_module_collision")
        parent = locations.get(key[:-1])
        spec = PathFinder.find_spec(key[-1], parent) if parent else None
        if spec is not None:
            if (
                not namespace
                or spec.loader is not None
                or not spec.submodule_search_locations
            ):
                raise DependencyAnalysisError("dependency_module_collision")
            locations[key] = list(spec.submodule_search_locations)
        if module in sys.modules:
            loaded = sys.modules[module]
            origin = getattr(loaded, "__file__", None)
            if origin and Path(origin).resolve().is_relative_to(path):
                continue
            loaded_spec = getattr(loaded, "__spec__", None)
            if not (
                namespace
                and not origin
                and loaded_spec
                and loaded_spec.origin is None
                and loaded_spec.submodule_search_locations
                and all(
                    Path(p).resolve() == path.joinpath(*key)
                    or p in locations.get(key, ())
                    for p in loaded_spec.submodule_search_locations
                )
            ):
                raise DependencyAnalysisError("dependency_module_collision")

    unmatched = []
    used = set()
    for plugin, item in transaction["startup_requirements"].items():
        roots = (
            raw
            for owner in item["owners"]
            for raw in target["plugin_requirements"][owner]
        )
        reachable = reachable_packages(roots, snapshot.selected)
        used.update(reachable)
        if not providers.get((item["module"],), set()).intersection(reachable):
            unmatched.append(plugin)
    if unmatched:
        raise DependencyAnalysisError(
            "dependency_module_unmatched", details={"plugins": unmatched}
        )
    if added - used:
        raise DependencyAnalysisError("dependency_plan_invalid")


def _file_imported_modules(file: Path, resolved: Path) -> tuple[str, ...]:
    """读取单个 Python 文件的静态顶层导入模块，按 mtime 与大小做内存缓存"""
    try:
        stat = resolved.stat()
    except OSError:
        _AST_IMPORT_CACHE.pop(resolved, None)
        return ()
    cached = _AST_IMPORT_CACHE.get(resolved)
    if (
        cached is not None
        and cached[0] == stat.st_mtime_ns
        and cached[1] == stat.st_size
    ):
        return cached[2]
    try:
        tree = ast.parse(file.read_bytes())
    except (OSError, SyntaxError, ValueError):
        return ()
    found: list[str] = []
    seen: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and not node.level:
            names = [node.module or ""]
        else:
            continue
        for name in names:
            if (module := name.split(".")[0]) and module not in seen:
                seen.add(module)
                found.append(module)
    modules = tuple(found)
    _AST_IMPORT_CACHE[resolved] = (stat.st_mtime_ns, stat.st_size, modules)
    return modules


def imported_modules_detailed(
    paths: Iterable[Path],
    excluded: Iterable[Path] = (),
    *,
    max_files_per_module: int = 12,
) -> dict[str, list[str]]:
    """静态扫描源码导入的顶层模块及其全部导入文件列表

    参数:
        paths: 源码文件或目录
        excluded: 跳过的文件或目录
        max_files_per_module: 每个模块最多记录的文件数量

    返回:
        dict[str, list[str]]: 顶层模块名到导入文件路径列表的映射
    """
    skipped = [Path(path).resolve() for path in excluded]
    result: dict[str, list[str]] = {}
    for root in paths:
        root = Path(root)
        if root.is_file():
            files = [root]
        elif root.is_dir():
            files = sorted(root.rglob("*.py"))
        else:
            continue
        for file in files:
            resolved = file.resolve()
            if "__pycache__" in file.parts or any(
                resolved == item or resolved.is_relative_to(item) for item in skipped
            ):
                continue
            posix = file.as_posix()
            for module in _file_imported_modules(file, resolved):
                bucket = result.setdefault(module, [])
                if len(bucket) < max_files_per_module and posix not in bucket:
                    bucket.append(posix)
    return result


def imported_modules(
    paths: Iterable[Path], excluded: Iterable[Path] = ()
) -> dict[str, str]:
    """静态扫描源码导入的顶层模块，不执行任何代码

    参数:
        paths: 源码文件或目录
        excluded: 跳过的文件或目录

    返回:
        dict[str, str]: 顶层模块名到首个导入它的文件
    """
    detailed = imported_modules_detailed(paths, excluded, max_files_per_module=1)
    return {module: files[0] for module, files in detailed.items() if files}


def loaded_plugin_source_paths() -> list[Path]:
    """收集当前进程已加载插件的实际源码路径，覆盖自定义目录与手动安装的插件

    返回:
        list[Path]: 已加载插件的源码文件或包目录列表
    """
    try:
        import nonebot

        plugins = nonebot.get_loaded_plugins()
    except Exception:
        return []
    paths: list[Path] = []
    seen: set[Path] = set()
    for plugin in plugins:
        module_file = getattr(plugin.module, "__file__", None)
        if not module_file:
            continue
        path = Path(module_file).resolve()
        root = path.parent if path.name == "__init__.py" else path
        if root not in seen and root.exists():
            seen.add(root)
            paths.append(root)
    return paths


def package_inventory(
    snapshot: EnvironmentSnapshot | None = None,
    *,
    extra_scan_paths: Iterable[Path] = (),
) -> dict[str, Any]:
    """汇总当前环境所有已安装包的所在层、核心保护状态与使用来源

    通过本体依赖闭包判定核心不可卸载包；通过静态源码导入（覆盖手动插件与已加载
    插件目录）、运行时 sys.modules 及商店/手动声明，仅从真实活跃根向下传播计算
    活跃非核心包，避免孤立残留包把子依赖误判为使用中。

    参数:
        snapshot: 环境快照，为空时自动采集
        extra_scan_paths: 额外扫描的源码目录

    返回:
        dict[str, Any]: 包含 total、counts、items 的依赖清单视图
    """
    from .dependencies import PROJECT_NAME, dev_packages
    from .policy import removal_protected

    snapshot = snapshot or capture_environment()
    core_closure = removal_protected()
    dev_only = dev_packages()

    scan_paths: list[Path] = []
    for candidate in (
        SOURCE_PLUGIN_ROOT,
        BUILTIN_PLUGIN_ROOT,
        *loaded_plugin_source_paths(),
        *extra_scan_paths,
    ):
        if Path(candidate).exists():
            scan_paths.append(Path(candidate))
    imports_detailed = imported_modules_detailed(scan_paths)
    imports = {mod: files[0] for mod, files in imports_detailed.items() if files}
    loaded_mods = set(sys.modules)

    mod_map: dict[str, set[str]] = {}
    for name, dist in snapshot.selected.items():
        if name == PROJECT_NAME:
            continue
        mod_map[name] = distribution_modules(dist)

    dependents_map: dict[str, set[str]] = {}
    requires_map: dict[str, set[str]] = {}
    for name, dist in snapshot.selected.items():
        for raw in dist.requires or ():
            try:
                req = Requirement(raw)
            except InvalidRequirement:
                continue
            if req.marker and not req.marker.evaluate():
                continue
            dep_name = canonicalize_name(req.name)
            if dep_name in snapshot.selected:
                requires_map.setdefault(name, set()).add(dep_name)
                dependents_map.setdefault(dep_name, set()).add(name)

    declared_by: dict[str, set[str]] = {}
    for item in snapshot.declarations:
        declared_by.setdefault(item["name"], set()).add(item["owner"])

    # require 等动态导入未必留下静态 import，仍应计入活跃插件及其传递依赖。
    plugin_owners = snapshot.manifest.get("plugin_requirements", {})
    plugin_roots = {
        name
        for name, owners in declared_by.items()
        if owners.intersection(plugin_owners)
    }
    manual_roots = set(snapshot.manifest.get("manual_requirements", {}))
    managed_plugins = managed_projects(snapshot.manifest)
    store_declared: set[str] = set()
    for key, vals in snapshot.store_inputs.items():
        for raw in vals:
            try:
                req = Requirement(raw)
                if req.marker and not req.marker.evaluate({"extra": ""}):
                    continue
                name = canonicalize_name(req.name)
                store_declared.add(name)
                declared_by.setdefault(name, set()).add(f"source:{key}")
            except InvalidRequirement:
                continue

    direct_imported = {
        name for name, mods in mod_map.items() if any(m in imports for m in mods)
    }
    direct_loaded = {
        name for name, mods in mod_map.items() if any(m in loaded_mods for m in mods)
    }
    active_non_core_roots = (
        (
            direct_imported
            | direct_loaded
            | managed_plugins
            | manual_roots
            | plugin_roots
            | store_declared
        )
        - core_closure
        - dev_only
    )
    active_non_core_closure = (
        reachable_packages(sorted(active_non_core_roots), snapshot.selected)
        - core_closure
    )
    dev_closure = (
        reachable_packages(sorted(dev_only), snapshot.selected)
        - core_closure
        - active_non_core_closure
    )

    conflict_owners = {item["owner"] for item in snapshot.conflicts}
    conflict_targets = {item["name"] for item in snapshot.conflicts}

    items: list[dict[str, Any]] = []
    for name in sorted(mod_map):
        mods = mod_map[name]
        in_layer = name in snapshot.layer
        in_base = name in snapshot.base
        is_core = name in core_closure
        imp_files = {m: imports[m] for m in sorted(mods) if m in imports}
        imp_all_files = {
            m: imports_detailed[m] for m in sorted(mods) if m in imports_detailed
        }
        ld_mods = sorted(m for m in mods if m in loaded_mods)
        owners = sorted(declared_by.get(name, set()))
        active_dependents = sorted(
            d
            for d in dependents_map.get(name, set())
            if d in active_non_core_closure or d in core_closure
        )
        direct_requires = sorted(requires_map.get(name, set()))
        pkg_conflicts = [
            item
            for item in snapshot.conflicts
            if item.get("owner") == name or item.get("name") == name
        ]
        dist_obj = snapshot.selected[name]
        dist_path = str(getattr(dist_obj, "_path", ""))
        location_path = str(Path(dist_path).parent) if dist_path else ""

        tags: list[str] = []
        if is_core:
            tags.append("core_protected")
        if name in dev_closure:
            tags.append("dev_group")
        if name in managed_plugins:
            tags.append("managed_plugin")
        if name in store_declared:
            tags.append("store_plugin_dep")
        if name in manual_roots:
            tags.append("manual")
        if imp_files:
            tags.append("source_imported")
        if ld_mods:
            tags.append("runtime_loaded")
        if (
            not is_core
            and name in active_non_core_closure
            and not imp_files
            and not ld_mods
            and name not in managed_plugins
            and name not in store_declared
            and name not in manual_roots
            and name not in plugin_roots
        ):
            tags.append("transitive_of_used")
        if name in conflict_owners or name in conflict_targets:
            tags.append("has_conflict")

        if is_core:
            risk = "protected"
        elif name in active_non_core_closure:
            risk = "in_use_warning"
        elif name in dev_closure:
            risk = "dev_only"
        else:
            risk = "unreferenced"

        items.append(
            {
                "name": name,
                "version": snapshot.selected[name].version,
                "location": (
                    "both"
                    if (in_layer and in_base)
                    else ("layer" if in_layer else "base")
                ),
                "core_protected": is_core,
                "removable": not is_core,
                "risk": risk,
                "tags": tags,
                "modules": sorted(mods),
                "imported_by": imp_files,
                "imported_files": imp_all_files,
                "loaded_modules": ld_mods,
                "requires": direct_requires,
                "dependents": active_dependents,
                "owners": owners,
                "conflicts": pkg_conflicts,
                "location_path": location_path,
            }
        )

    return {
        "paused_plugins": snapshot.manifest.get("paused_plugins", []),
        "total": len(items),
        "counts": {
            "core_protected": sum(1 for x in items if x["risk"] == "protected"),
            "in_use_warning": sum(1 for x in items if x["risk"] == "in_use_warning"),
            "dev_only": sum(1 for x in items if x["risk"] == "dev_only"),
            "unreferenced": sum(1 for x in items if x["risk"] == "unreferenced"),
            "has_conflict": sum(
                1 for x in items if "has_conflict" in (x.get("tags") or ())
            ),
            "layer": sum(1 for x in items if x["location"] != "base"),
        },
        "items": items,
    }


def identify_conflict_blockers(
    snapshot: EnvironmentSnapshot,
    diagnostic: str,
    *,
    requested_names: Iterable[str] = (),
) -> list[dict[str, Any]]:
    """根据解析失败诊断与当前环境识别可卸载的非核心冲突包

    参数:
        snapshot: 当前环境快照
        diagnostic: uv 解析失败诊断文本
        requested_names: 本次请求的包名，存在手动约束时允许调整版本

    返回:
        list[dict[str, Any]]: 非核心可卸载的冲突候选包列表（未引用优先）
    """
    import re

    requested = {canonicalize_name(name) for name in requested_names}
    inventory = package_inventory(snapshot)
    by_name = {item["name"]: item for item in inventory["items"]}

    mentioned: set[str] = set()
    for token in re.findall(r"[A-Za-z0-9][A-Za-z0-9._-]{1,80}", diagnostic or ""):
        cand = canonicalize_name(token)
        if cand in by_name and (
            cand not in requested or "manual" in by_name[cand]["tags"]
        ):
            mentioned.add(cand)

    for issue in snapshot.conflicts:
        owner = canonicalize_name(str(issue.get("owner") or ""))
        target = canonicalize_name(str(issue.get("name") or ""))
        if target in mentioned or target in requested:
            if owner in by_name and owner not in requested:
                mentioned.add(owner)

    # uv 可能只报告目标包的两条互斥约束，不含消费方的名称。
    mentioned.update(
        item["owner"]
        for item in snapshot.declarations
        if item["name"] in requested
        and item["owner"] not in requested
        and item["name"] in diagnostic.lower()
    )
    # 同时找出反向依赖了被提及冲突目标的非核心包
    extra: set[str] = set()
    for name, dist in snapshot.selected.items():
        if name in requested or name not in by_name:
            continue
        for raw in dist.requires or ():
            try:
                req = Requirement(raw)
            except InvalidRequirement:
                continue
            if canonicalize_name(req.name) in mentioned:
                extra.add(name)
                break
    mentioned |= extra

    order = {"unreferenced": 0, "dev_only": 1, "in_use_warning": 2}
    blockers = [
        by_name[name]
        for name in mentioned
        if name in by_name and by_name[name]["removable"]
    ]
    blockers.sort(key=lambda item: (order.get(item["risk"], 9), item["name"]))
    return blockers


def _restorable_downgrades(snapshot, kept: set[str], roots: list[str]) -> list[str]:
    """依赖层中低于本体版本、且剩余依赖都接受本体版本的包

    参数:
        snapshot: 变化前的环境快照
        kept: 变化后仍被需要的包
        roots: 变化后各来源的依赖声明

    返回:
        list[str]: 可以从依赖层释放、改回本体版本的包
    """
    downgraded = {}
    for name, distribution in snapshot.layer.items():
        if (base := snapshot.base.get(name)) is None:
            continue
        try:
            if Version(distribution.version) < Version(base.version):
                downgraded[name] = base.version
        except InvalidVersion:
            continue
    if not downgraded:
        return []
    values = list(roots)
    for name in kept:
        if (distribution := snapshot.selected.get(name)) is not None:
            values.extend(distribution.requires or [])
    specifiers: dict[str, list[SpecifierSet]] = {name: [] for name in downgraded}
    for raw in values:
        try:
            requirement = Requirement(raw)
        except InvalidRequirement:
            continue
        if (name := canonicalize_name(requirement.name)) in specifiers:
            specifiers[name].append(requirement.specifier)
    return sorted(
        name
        for name, version in downgraded.items()
        if all(item.contains(version, prereleases=True) for item in specifiers[name])
    )


def released_packages(
    before: dict[str, Any],
    after: dict[str, Any],
    *,
    snapshot: EnvironmentSnapshot | None = None,
    sources_before: dict[str, list[str]] | None = None,
    sources_after: dict[str, list[str]] | None = None,
    removed_paths: Iterable[Path] = (),
    added_paths: Iterable[Path] = (),
    exclusive_only: bool = False,
) -> tuple[list[str], list[dict[str, Any]]]:
    """计算依赖来源变化后可以从依赖层释放的包

    只释放变化前有来源需要、变化后不再被任何来源需要的包；变化前就没有来源需要
    的包及其依赖视为保留来源。仍被源码插件导入的包不会释放。依赖层中低于本体
    版本的包，在变化后的依赖都接受本体版本时一并释放，改回使用本体版本。

    参数:
        before: 变化前的清单
        after: 变化后的清单
        sources_before: 变化前的商店插件依赖
        sources_after: 变化后的商店插件依赖
        removed_paths: 将被移除的插件源码，不参与导入扫描
        added_paths: 将被加入的插件源码
        exclusive_only: 仅释放不再被引用的独占包

    返回:
        tuple[list[str], list[dict[str, Any]]]: 可释放的包，因仍被导入而保留的包
    """
    from .dependencies import protected_core
    from .policy import ORM_PACKAGES

    snapshot = snapshot or capture_environment(manifest=before)
    selected = snapshot.selected
    layer = set(snapshot.layer)

    def roots(manifest: dict[str, Any], sources) -> list[str]:
        values = [raw for _, raw in dependency_roots(manifest, sources)]
        values.extend(sorted(managed_projects(manifest)))
        return values

    needed = reachable_packages(roots(before, sources_before), selected)
    remaining_roots = roots(after, sources_after)
    keep_roots = [*remaining_roots, *sorted(layer - needed)]
    if exclusive_only:
        keep_roots.extend(snapshot.base.keys() - after.get("base_removals", {}).keys())
    kept = reachable_packages(keep_roots, selected)
    candidates = (needed - kept) & layer - set(protected_core()) - ORM_PACKAGES
    released = (
        []
        if exclusive_only
        else _restorable_downgrades(snapshot, kept, remaining_roots)
    )
    if not candidates:
        return released, []
    imports = imported_modules(
        [SOURCE_PLUGIN_ROOT, *added_paths], excluded=removed_paths
    )
    retained: list[dict[str, Any]] = []
    for name in sorted(candidates - set(released)):
        modules = sorted(distribution_modules(selected[name]) & set(imports))
        if not modules:
            released.append(name)
            continue
        retained.append(
            {
                "name": name,
                "version": selected[name].version,
                "owners": [f"插件导入 {module}" for module in modules],
                "imported_modules": modules,
                "files": sorted({imports[module] for module in modules}),
            }
        )
    if exclusive_only and retained:
        used = reachable_packages([item["name"] for item in retained], selected)
        released = [name for name in released if name not in used]
    return sorted(released), retained


@dataclass
class EnvironmentSnapshot:
    manifest: dict
    base: dict
    layer: dict
    selected: dict
    declarations: list[dict]
    conflicts: list[dict]
    sources: dict
    duplicates: dict
    loaded_mismatches: list[dict]
    layer_duplicates: dict = field(default_factory=dict)

    @cached_property
    def missing_owners(self) -> set[str]:
        """识别已删除的标准插件入口，供显式变更及预览指纹共用。"""
        from zhenxun.services.plugin_declarations import DECLARATION_FILES

        declared = self.manifest.get("plugin_requirements", {})
        if not declared:
            return set()
        try:
            present = set(SOURCE_PLUGIN_ROOT.iterdir())
        except OSError:
            return set()
        missing = set()
        for key in declared:
            path = Path(key)
            if path.name in DECLARATION_FILES:
                path = path.parent
            if path.parent != SOURCE_PLUGIN_ROOT or not path.name.isidentifier():
                continue
            if path not in present and path.with_suffix(".py") not in present:
                missing.add(key)
        return missing

    @cached_property
    def store_receipts(self) -> dict:
        """固定本次规划所用的有效商店回执。"""
        from zhenxun.services.plugin_store.plugin_store_receipts import active_receipts

        return active_receipts()

    @cached_property
    def store_inputs(self) -> dict[str, list[str]]:
        """仅在本次快照内复用源码商店约束，不跨预览、提交或验证。"""
        from zhenxun.services.plugin_store.plugin_store_receipts import (
            receipt_dependency_inputs,
        )

        return receipt_dependency_inputs(receipts=self.store_receipts)

    @property
    def versions(self) -> dict[str, str]:
        return {
            name: distribution.version for name, distribution in self.selected.items()
        }


def capture_environment(
    *,
    manifest=None,
    candidate_path: Path | None = None,
    paths: list[str] | None = None,
) -> EnvironmentSnapshot:
    """读取核心环境与依赖层的包元数据并收集各来源的依赖声明，不导入插件

    本体的依赖以 pyproject.toml 为准，不读取已安装本体元数据中的依赖声明。

    参数:
        manifest: 依赖层清单，为空时使用当前清单
        candidate_path: 代替激活代的候选依赖层目录
        paths: 核心虚拟环境的搜索路径，为空时使用当前进程的 base_paths

    返回:
        EnvironmentSnapshot: 环境快照
    """
    from .dependencies import PROJECT_NAME

    manifest = load_manifest() if manifest is None else manifest
    base, duplicates = base_distributions(paths)
    generation = manifest.get("active_generation")
    layer_path = candidate_path
    if layer_path is None and isinstance(generation, int):
        layer_path = generation_path(generation)
    layer, layer_duplicates = (
        distributions([str(layer_path)]) if layer_path is not None else ({}, {})
    )
    selected = {**base, **layer}

    roots = dependency_roots(manifest)
    requirements = {}
    for name, distribution in selected.items():
        if name != PROJECT_NAME:
            requirements[name] = list(distribution.requires or [])
    extras: dict[str, set[str]] = {}
    declarations: dict[tuple[str, str], dict] = {}
    pending = roots + [
        (owner, raw) for owner, values in requirements.items() for raw in values
    ]
    while True:
        expanded = False
        for owner, raw in pending:
            try:
                requirement = Requirement(raw)
                contexts = {"", *extras.get(owner, set())}
                if requirement.marker and not any(
                    requirement.marker.evaluate(
                        {**default_environment(), "extra": extra}
                    )
                    for extra in contexts
                ):
                    continue
            except (InvalidRequirement, ValueError):
                _invalid(owner, raw)
            name = canonicalize_name(requirement.name)
            new_extras = {
                canonicalize_name(extra) for extra in requirement.extras
            } - extras.setdefault(name, set())
            if new_extras:
                extras[name].update(new_extras)
                expanded = True
            declarations[owner, str(requirement)] = {
                "owner": owner,
                "name": name,
                "requirement": str(requirement),
                "owner_version": selected[owner].version if owner in selected else None,
            }
        if not expanded:
            break
    sources = {
        name: {
            "version": dist.version,
            "layer": "active_generation" if name in layer else "base",
            "path": str(dist.locate_file("")),
        }
        for name, dist in selected.items()
    }
    conflicts = []
    for declaration in declarations.values():
        name = declaration["name"]
        requirement = Requirement(declaration["requirement"])
        actual = selected[name].version if name in selected else None
        try:
            compatible = actual is not None and requirement.specifier.contains(
                actual, prereleases=True
            )
        except InvalidVersion:
            _invalid(name, str(actual))
        if requirement.url and name in selected:
            try:
                direct = json.loads(selected[name].read_text("direct_url.json") or "{}")
            except (ValueError, TypeError):
                _invalid(name, "direct_url.json")
            if urldefrag(requirement.url).url != urldefrag(direct.get("url", "")).url:
                conflicts.append(
                    {
                        **declaration,
                        "actual": actual,
                        "kind": "source_unverified",
                        "layer": sources[name]["layer"],
                    }
                )
        if not compatible:
            conflicts.append(
                {
                    **declaration,
                    "actual": actual,
                    "layer": "active_generation" if name in layer else "base",
                }
            )
    loaded = []
    for name, dist in selected.items():
        python = dist.metadata.get("Requires-Python")
        try:
            if python and not SpecifierSet(python).contains(
                default_environment()["python_full_version"], prereleases=True
            ):
                conflicts.append(
                    {
                        "owner": name,
                        "name": name,
                        "actual": dist.version,
                        "requirement": f"Python{python}",
                        "kind": "requires_python",
                        "layer": sources[name]["layer"],
                    }
                )
        except InvalidSpecifier:
            _invalid(name, python)
        for file in _recorded_files(dist):
            parts = file.parts
            if not (
                (len(parts) == 2 and parts[1] == "__init__.py")
                or (len(parts) == 1 and parts[0].endswith(".py"))
            ):
                continue
            module_name = parts[0].removesuffix(".py")
            module = sys.modules.get(module_name)
            actual_path = getattr(module, "__file__", None)
            if not actual_path:
                continue
            expected_path = Path(dist.locate_file(file)).resolve()
            if expected_path.exists() and Path(actual_path).resolve() != expected_path:
                loaded.append(
                    {
                        "name": name,
                        "module": module_name,
                        "loaded_path": str(actual_path),
                        "expected_path": str(expected_path),
                    }
                )
    return EnvironmentSnapshot(
        manifest,
        base,
        layer,
        selected,
        list(declarations.values()),
        conflicts,
        sources,
        {**duplicates, **layer_duplicates},
        loaded,
        layer_duplicates,
    )


def core_environment_summary(
    snapshot: EnvironmentSnapshot, protected: dict[str, str], report: dict
) -> dict:
    """Summarize protected packages without attributing plugin constraints to core."""
    relevant = set(protected)
    relevant.update(
        item["name"] for item in snapshot.declarations if item["owner"] in protected
    )
    issues = [{**item, "kind": "core_version"} for item in report["immutable_drift"]]
    issues.extend(
        {"kind": "requirement_conflict", **item}
        for item in snapshot.conflicts
        if item["owner"] in protected
        or (item["owner"] == "pyproject.toml" and item["name"] in protected)
    )
    uncertain = [item for item in issues if item["kind"] == "source_unverified"]
    for flag in ("interpreter_mismatch", "project_lock_stale"):
        if report[flag]:
            uncertain.append({"kind": flag})
    if not protected:
        uncertain.append({"kind": "core_scope_unavailable"})
    uncertain.extend(
        {**item, "kind": "layer_mismatch"}
        for item in report["layer_mismatch"]
        if item["name"] in relevant
    )
    for name in sorted(relevant):
        if name in snapshot.selected and not snapshot.sources.get(name, {}).get("path"):
            uncertain.append({"name": name, "kind": "source_unverified"})
        if snapshot.duplicates.get(name):
            uncertain.append({"name": name, "kind": "duplicate_metadata"})
    uncertain.extend(
        {**item, "kind": "loaded_source_mismatch"}
        for item in snapshot.loaded_mismatches
        if item["name"] in relevant
    )
    issues.extend(item for item in uncertain if item not in issues)
    return {
        "status": "unconfirmed"
        if uncertain
        else "incompatible"
        if issues
        else "healthy",
        "checked_count": len(protected),
        "issues": issues,
    }


def conflict_key(issue: dict) -> tuple:
    return tuple(
        issue.get(key)
        for key in (
            "owner",
            "owner_version",
            "name",
            "requirement",
            "actual",
            "kind",
            "layer",
        )
    )


def core_packages(snapshot: EnvironmentSnapshot) -> set[str]:
    """按核心虚拟环境中已安装的本体元数据计算本体依赖的包

    依赖同步不重装本体，已安装本体的元数据保留上次完整安装时的依赖声明。

    参数:
        snapshot: 环境快照

    返回:
        set[str]: 本体及其依赖的规范化包名
    """
    from .dependencies import PROJECT_NAME

    return reachable_packages([PROJECT_NAME], snapshot.base)


def dropped_core_packages(previous: set[str]) -> list[str]:
    """本体依赖变化后可以从核心虚拟环境移除的包

    只移除变化前属于本体依赖、变化后不再被任何依赖来源（含当前 pyproject.toml）
    需要的包；被源码插件导入的包，以及 ORM 包保留。

    参数:
        previous: 变化前本体依赖的包，见 core_packages

    返回:
        list[str]: 可以移除的包
    """
    from zhenxun.services.plugin_store.plugin_store_receipts import (
        receipt_dependency_inputs,
    )

    from .dependencies import FORBIDDEN_LAYER_PACKAGES, PROJECT_NAME
    from .policy import ORM_PACKAGES

    snapshot = capture_environment()
    candidates = previous & snapshot.base.keys()
    candidates -= FORBIDDEN_LAYER_PACKAGES | ORM_PACKAGES
    if not candidates:
        return []
    roots = [
        raw
        for _, raw in dependency_roots(snapshot.manifest, receipt_dependency_inputs())
    ]
    roots.extend(sorted(snapshot.layer))
    # --inexact 保留的额外发行包仍可能依赖旧核心包；本体旧元数据不能反向保留它们。
    roots.extend(snapshot.base.keys() - candidates - {PROJECT_NAME})
    candidates -= reachable_packages(roots, snapshot.selected)
    imports = set(imported_modules([SOURCE_PLUGIN_ROOT]))
    return sorted(
        name
        for name in candidates
        if not distribution_modules(snapshot.base[name]) & imports
    )


def verify_effective_environment() -> dict:
    """Verify the base and active layer after a dependency synchronization."""
    from .dependencies import DependencyAnalysisError, environment_report
    from .policy import unresolved_conflict

    snapshot = capture_environment()
    report = environment_report(snapshot=snapshot)
    permitted = snapshot.manifest.get("dependency_warnings", [])
    failures = [
        *report["layer_mismatch"],
        *report["immutable_drift"],
        *report["incompatible_shared_drift"],
        *[
            error
            for item in snapshot.conflicts
            if (error := unresolved_conflict(snapshot, item, permitted))
        ],
    ]
    if failures:
        raise DependencyAnalysisError(
            "current_environment_dependency_conflict", details=failures
        )
    return report


def validate_candidate(
    path: Path,
    transaction: dict[str, Any],
    *,
    snapshot: EnvironmentSnapshot | None = None,
    baseline: EnvironmentSnapshot | None = None,
) -> dict:
    """校验候选依赖层：包版本与计划一致，不引入新的依赖冲突

    参数:
        path: 候选依赖层目录
        transaction: 依赖层事务
        snapshot: 已按目标清单与候选依赖层采集的环境快照
        baseline: 本次构建读取的原环境，提交和重启复核时重新采集

    返回:
        dict: state 为 passed / partial，remaining_conflicts 为保留的冲突
    """
    from .dependencies import (
        FORBIDDEN_LAYER_PACKAGES,
        DependencyAnalysisError,
        _project_requirement_map,
        _version_compatible_with_project,
        protected_core,
    )

    snapshot = snapshot or capture_environment(
        manifest=transaction["target_manifest"], candidate_path=path
    )
    expected = {
        canonicalize_name(name): item["version"]
        for name, item in transaction["target_manifest"].get("packages", {}).items()
    }
    if {name: dist.version for name, dist in snapshot.layer.items()} != expected:
        raise DependencyAnalysisError("dependency_layer_state_mismatch")
    if removals := transaction["target_manifest"].get("base_removals"):
        consumers = {
            d["name"] for d in snapshot.declarations if d["owner"] not in removals
        }
        if set(removals) & (consumers | expected.keys()):
            raise DependencyAnalysisError("dependency_in_use_blocked")
    if snapshot.layer_duplicates:
        raise DependencyAnalysisError(
            "dependency_layer_state_mismatch", details=snapshot.layer_duplicates
        )
    from .policy import trial_evidence, unresolved_conflict

    if baseline is None:
        baseline = capture_environment(
            manifest=transaction.get("base_manifest") or load_manifest()
        )
    if transaction.get("startup_requirements"):
        _validate_startup_modules(path, transaction, baseline, snapshot)
    previous = {conflict_key(item) for item in baseline.conflicts}
    permitted = transaction.get(
        "remaining_conflicts", snapshot.manifest.get("dependency_warnings", [])
    )
    remaining_core = []
    project_reqs = _project_requirement_map()
    protected = protected_core()
    shadowed = snapshot.layer.keys() & (protected.keys() | FORBIDDEN_LAYER_PACKAGES)
    if shadowed:
        raise DependencyAnalysisError(
            "core_dependency_in_layer", details=sorted(shadowed)
        )
    versions = snapshot.versions
    for name, version in protected.items():
        actual_version = versions.get(name)
        if actual_version != version and not _version_compatible_with_project(
            actual_version, project_reqs.get(name)
        ):
            unchanged = next(
                (
                    item
                    for item in permitted
                    if item.get("tier") == "immutable_core"
                    and item["name"] == name
                    and item.get("expected") == version
                    and item.get("actual") == actual_version
                    and name not in snapshot.layer
                ),
                None,
            )
            if unchanged:
                remaining_core.append(unchanged)
                continue
            raise DependencyAnalysisError(
                "core_dependency_conflict",
                details=[
                    {
                        "name": name,
                        "actual": actual_version,
                        "expected": version,
                    }
                ],
            )
    # 旧环境的非核心告警可保留；新冲突只能是本次明确预演过的上限试运行。
    trials = {
        conflict_key(item): item["trial_evidence"]
        for item in permitted
        if item.get("trial_evidence")
    }
    errors = []
    for item in snapshot.conflicts:
        key = conflict_key(item)
        if key in previous:
            if error := unresolved_conflict(snapshot, item, permitted):
                errors.append(error)
            continue
        evidence = trials.get(key)
        if (
            transaction.get("startup_requirements")
            or not evidence
            or evidence
            != trial_evidence(
                item["name"],
                item.get("owner_version"),
                snapshot.sources.get(item["owner"], {}).get("layer"),
                item.get("actual"),
                item.get("layer"),
            )
        ):
            errors.append(item)
    if errors:
        raise DependencyAnalysisError(
            "current_environment_dependency_conflict", details=errors
        )
    return {
        "state": "partial" if snapshot.conflicts or remaining_core else "passed",
        "remaining_conflicts": [*snapshot.conflicts, *remaining_core],
    }
