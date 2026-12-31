"""恢复模式与历史任务的固定执行策略。"""

from __future__ import annotations

MODES = frozenset(
    {"empty", "replace_database", "replace_tables", "merge_upsert", "merge_skip"}
)


def mode(request: dict) -> str:
    """读取已绑定模式，历史任务沿用原先的空库或包表替换行为。"""
    value = request.get("restore_mode")
    if value is None:
        return (
            "replace_tables"
            if request.get("kind") == "restore" and request.get("snapshot_required")
            else "empty"
        )
    if value not in MODES:
        raise RuntimeError("migration_restore_mode_invalid")
    return value


def requires_empty(request: dict) -> bool:
    return request.get("kind") == "switch" or mode(request) == "empty"


def original_snapshot(request: dict) -> bool:
    return bool(
        request.get("original_snapshot_required", request.get("snapshot_required"))
    )


def target_backup(request: dict) -> bool:
    if "restore_mode" not in request or requires_empty(request):
        return False
    return mode(request) == "replace_database" and request.get(
        "backup_before_replace", True
    )


def selected_tables(request: dict, available) -> set[str]:
    tables = set(available)
    selected = request.get("included_tables")
    if request.get("supplement") and selected == []:
        return set()
    if selected is None:
        if not tables:
            return tables
        selected = list(tables)
    if (
        not isinstance(selected, list)
        or not selected
        or any(not isinstance(name, str) or not name for name in selected)
    ):
        raise RuntimeError("migration_included_tables_invalid")
    selected = set(selected)
    if selected - tables:
        raise RuntimeError("migration_included_table_missing")
    selected.difference_update(request.get("excluded_tables") or ())
    if mode(request) == "replace_database" and selected != tables:
        raise RuntimeError("migration_database_replace_requires_all_tables")
    return selected


class OptionalFailure(RuntimeError):
    """仅在线准备阶段可交由用户决定的单项失败。"""

    def __init__(self, kind: str, name: str, reason: str, tables=()):
        super().__init__(reason)
        self.item = {
            "kind": kind,
            "name": name,
            "reason": reason,
            "tables": sorted(tables),
        }


class Choices:
    """将跳过范围绑定到本任务中由服务端识别的失败项。"""

    def __init__(self, request: dict):
        self.omissions = dict(request.get("omissions") or {})
        self.automatic = set(request.get("skip_all") or ())
        self.categories = set(request.get("categories") or ())
        self.counts: dict[str, int] = {}
        self.batch = request.get("batch_preflight", False)
        self.pending: list[dict] = []
        self.supplement = request.get("supplement")
        items = (self.supplement or {}).get("items", [])
        self.files = {i["name"] for i in items if i["kind"] in {"resources", "data"}}
        self.dependencies = {
            i["name"] for i in items if i["kind"] in {"plugin", "requirement"}
        }

    def skip(self, kind: str, name: str, reason: str, tables=()) -> None:
        if kind not in self.automatic and name not in self.omissions.get(kind, {}):
            failure = OptionalFailure(kind, name, reason, tables)
            if not self.batch:
                raise failure
            self.pending.append(failure.item)
            return
        self.omissions.setdefault(kind, {})[name] = reason

    def omitted(self, path: str) -> bool:
        if self.supplement and path not in self.files:
            return True
        return any(path in self.omissions.get(k, {}) for k in ("resources", "data"))


def select_items(items: list[dict], indices: list[int]) -> list[dict]:
    """只允许引用当前任务给出的条目，不接受客户端指定路径、模块或表名。"""
    if not indices or any(
        type(i) is not int or not 0 <= i < len(items) for i in indices
    ):
        raise RuntimeError("请选择有效的恢复项目")
    return [items[i] for i in sorted(set(indices))]


def skipped_sources(request: dict) -> dict[str, set[str | None]]:
    """返回尚未补充恢复的源码证据；失败的补充任务不撤销原跳过决定。"""
    if request.get("state") == "done_partial":
        items = remaining(request)
    elif request.get("state") in {"canceled", "rolled_back", "failed"}:
        scope = request.get("supplement") or {}
        items = scope.get("items", []) + scope.get("deferred", [])
    else:
        return {}
    result: dict[str, set[str | None]] = {}
    for item in items:
        if item["kind"] not in {"plugin", "requirement"}:
            continue
        for key, digest in item.get("sources", {}).items():
            result.setdefault(key, set()).add(digest)
        if "sources" not in item and item["kind"] == "plugin" and item.get("module"):
            result.setdefault(item["module"], set()).add(None)
    return result


def remaining(request: dict) -> list[dict]:
    """只保留真实失败且来源仍在备份中的项目；未选择的表不属于失败。"""
    supplement = request.get("supplement") or {}
    items = list(supplement.get("deferred", []))
    for kind in ("resources", "data"):
        for name, reason in request.get("omissions", {}).get(kind, {}).items():
            items.append({"kind": kind, "name": name, "reason": reason})
    deps = request.get("dependencies") or {}
    for kind, field in (
        ("plugin", "skipped_plugins"),
        ("requirement", "skipped_requirements"),
    ):
        for name in deps.get(field, []):
            if name in deps.get("manual_only", []):
                continue
            items.append(
                {
                    "kind": kind,
                    "name": name,
                    "reason": deps.get("skip_reasons", {}).get(name, "无法安装"),
                    **request.get("associations", {}).get(name, {}),
                }
            )
    return items
