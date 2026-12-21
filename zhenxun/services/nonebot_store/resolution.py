"""将冲突处理选项合并到当前依赖层的求解输入。"""

from copy import deepcopy
import re

from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet
from packaging.utils import canonicalize_name
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from .dependencies import (
    FORBIDDEN_LAYER_PACKAGES,
    DependencyAnalysisError,
    parse_requirement,
    project_closure,
)
from .policy import ORM_PACKAGES


class Resolution(BaseModel):
    """包名对应 auto、upgrade、remove 或目标依赖声明。试运行只放宽指定消费方的上限。"""

    model_config = ConfigDict(extra="forbid")
    packages: dict[str, str] = Field(default_factory=dict)
    pause: list[str] = Field(default_factory=list)
    resume: list[str] = Field(default_factory=list)
    trials: dict[str, str] = Field(default_factory=dict)


def plugin_name(owner: str) -> str:
    """只识别外置源码插件的登记路径和商店来源。"""
    match = re.search(
        r"(?:^source:[\w-]+:|(?:^|/)plugins/)(\w+)(?:/requirements\.txt)?$",
        owner.replace("\\", "/"),
    )
    return match[1] if match else ""


def affected_plugins(roots, snapshot, name: str) -> list[str]:
    """沿包依赖反查受影响的源码插件。"""
    parents = {name}
    while True:
        new = {
            d["owner"] for d in snapshot.declarations if d["name"] in parents
        } - parents
        if not new:
            break
        parents.update(new)
    return sorted(
        {
            plugin_name(owner)
            for owner, raw in roots
            if plugin_name(owner)
            and canonicalize_name(Requirement(raw).name) in parents
        }
    )


def prepare(resolution, manifest, sources, snapshot, requests, replaced):
    """仅编辑副本，返回需要求解的声明、移除项和随事务提交的清单差异。"""
    from .environment import SOURCE_PLUGIN_ROOT, dependency_roots, released_packages
    from .manual import manual_requirements

    try:
        choices = Resolution.model_validate(resolution)
    except ValidationError as error:
        raise DependencyAnalysisError("dependency_request_invalid") from error
    target = deepcopy(manifest)
    paused = set(target.get("paused_plugins", []))
    pause, resume = set(choices.pause), set(choices.resume)
    previous_roots = dependency_roots(target, sources)
    available = {plugin_name(owner) for owner, _ in previous_roots}
    if not pause <= available - {""} or not resume <= paused or pause & resume:
        raise DependencyAnalysisError("dependency_request_invalid")
    delta = {}
    if pause or resume:
        from zhenxun.services.startup_load import startup_load_planner

        paused = (paused | pause) - resume
        for entry in startup_load_planner.entries.values():
            if entry.plugin_id not in paused and entry.dependencies & paused:
                raise DependencyAnalysisError(
                    "dependency_in_use_blocked", entry.plugin_id
                )
        target["paused_plugins"] = delta["paused_plugins"] = sorted(paused)
    roots = dependency_roots(target, sources)
    active = [raw for owner, raw in roots if plugin_name(owner) in resume]
    protected = set(project_closure()) | FORBIDDEN_LAYER_PACKAGES | set(ORM_PACKAGES)
    managed = {
        canonicalize_name(p["project_link"]): key
        for key, p in target.get("plugins", {}).items()
        if p.get("state") == "managed"
    }
    manual = manual_requirements(target)
    removed = set()
    impacts = {}
    current = snapshot.versions
    for key, action in choices.packages.items():
        name = canonicalize_name(key)
        if name not in current or name in protected or name in replaced:
            raise DependencyAnalysisError("dependency_core_protected", name)
        impacts[name] = affected_plugins(previous_roots, snapshot, name)
        if (name in managed) != (action == "uninstall"):
            raise DependencyAnalysisError("dependency_request_invalid", name)
        if action == "uninstall":
            target["plugins"].pop(managed[name])
            delta["plugins"] = target["plugins"]
        if action in ("remove", "uninstall"):
            req = None
        elif action in ("auto", "upgrade"):
            req = parse_requirement(
                name + (">" + current[name] if action == "upgrade" else "")
            )
        else:
            req = parse_requirement(action)
            if req.marker or req.extras or req.name in protected or req.name in managed:
                raise DependencyAnalysisError(
                    "dependency_requirement_unsupported", name
                )
        if not req or req.name != name:
            if name in snapshot.base:
                target.setdefault("base_removals", {})[name] = snapshot.base[
                    name
                ].version
                delta["base_removals"] = target["base_removals"]
            removed.add(name)
            target.setdefault("packages", {}).pop(name, None)
            manual.pop(name, None)
        if req:
            active.append(str(req))
            if req.name != name:
                manual.setdefault(req.name, [str(req)])
            elif name in manual:
                manual[name] = [name if action in ("upgrade", "auto") else str(req)]
    if manual != manual_requirements(target):
        target["manual_requirements"] = delta["manual_requirements"] = manual
    for owner, name in choices.trials.items():
        if owner not in snapshot.layer or {owner, name} & protected or owner in removed:
            raise DependencyAnalysisError("dependency_requirement_unsupported", owner)
        if not any(
            d["owner"] == owner and d["name"] == name and "<" in d["requirement"]
            for d in snapshot.declarations
        ):
            raise DependencyAnalysisError("dependency_request_invalid")
        impacts[owner] = affected_plugins(previous_roots, snapshot, owner)
        active.append(name)
    if pause or "plugins" in delta:
        released, _ = released_packages(
            manifest,
            target,
            sources_before=sources,
            sources_after=sources,
            removed_paths=[
                SOURCE_PLUGIN_ROOT / (plugin + suffix)
                for plugin in paused
                for suffix in ("", ".py")
            ],
            exclusive_only=True,
        )
        for name in released:
            if name not in snapshot.base and name not in protected:
                target["packages"].pop(name, None)
    for owner, raw in dependency_roots(target, sources):
        if (
            owner not in replaced
            and canonicalize_name(Requirement(raw).name) in removed
        ):
            req = Requirement(raw)
            if not req.marker or req.marker.evaluate():
                raise DependencyAnalysisError(
                    "dependency_in_use_blocked", plugin_name(owner) or req.name
                )
    return target, [*requests, *active], removed, delta, impacts


def without_upper_bounds(req: Requirement) -> SpecifierSet:
    """保留下限、排除项及精确版本约束。"""
    return SpecifierSet(
        ",".join(str(s) for s in req.specifier if s.operator not in ("<", "<="))
    )


def relax(inputs, trials):
    """对范围外、已安装的指定依赖方只去掉 < 和 <= 约束。"""
    result = []
    for owner, raw in inputs:
        if owner in trials:
            req = Requirement(raw)
            if canonicalize_name(req.name) == trials[owner]:
                req.specifier = without_upper_bounds(req)
                raw = str(req)
        result.append((owner, raw))
    return result
