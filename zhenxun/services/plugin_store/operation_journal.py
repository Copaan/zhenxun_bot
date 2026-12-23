"""Persistent store operation results shared by workers and the launcher."""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import uuid

from zhenxun.utils.atomic_json import mutate_json_locked, read_json_locked

_JOURNAL_FILE = Path("data/runtime/plugin-store-operations-v1.json")
_LIVE_PROGRESS: dict[str, dict[str, Any]] = {}
_MAX_LIVE_PROGRESS = 64


def set_operation_progress(
    operation_id: str | None,
    *,
    stage: str,
    steps: list[tuple[str, str] | dict[str, str]],
    percent: int,
    detail: str = "",
) -> None:
    """更新运行中插件操作的内存阶段进度，供前端轮询实时展示

    参数:
        operation_id: 操作 ID，为空时忽略
        stage: 当前所处阶段键名
        steps: 阶段序列，支持 (key, label) 或包含 key/label/status 的字典
        percent: 当前进度百分比（0-100）
        detail: 当前阶段说明文本
    """
    if not operation_id:
        return
    normalized: list[dict[str, str]] = []
    keys: list[str] = []
    for item in steps:
        if isinstance(item, tuple):
            key, label = item
            explicit_status = ""
        else:
            key = str(item.get("key") or "")
            label = str(item.get("label") or key)
            explicit_status = str(item.get("status") or "")
        keys.append(key)
        normalized.append({"key": key, "label": label, "status": explicit_status})
    active_index = keys.index(stage) if stage in keys else -1
    active_label = ""
    for index, step in enumerate(normalized):
        if not step["status"]:
            if active_index >= 0:
                if index < active_index:
                    step["status"] = "done"
                elif index == active_index:
                    step["status"] = "active"
                else:
                    step["status"] = "pending"
            else:
                step["status"] = "pending"
        if step["key"] == stage:
            active_label = step["label"]
    _LIVE_PROGRESS[operation_id] = {
        "stage": stage,
        "label": active_label,
        "percent": max(0, min(100, int(percent))),
        "detail": detail,
        "steps": normalized,
        "updated_at": _now(),
    }
    while len(_LIVE_PROGRESS) > _MAX_LIVE_PROGRESS:
        oldest = next(iter(_LIVE_PROGRESS))
        _LIVE_PROGRESS.pop(oldest, None)


def clear_operation_progress(operation_id: str | None) -> None:
    """清除指定操作的内存实时进度

    参数:
        operation_id: 操作 ID
    """
    if operation_id:
        _LIVE_PROGRESS.pop(operation_id, None)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _boot_id() -> str:
    """Identify this worker process for journal reconciliation.

    Imported lazily so the journal stays usable in contexts that never start a
    worker, such as the launcher applying a pending transaction.
    """
    try:
        from zhenxun.services.startup import startup_coordinator

        return str(startup_coordinator.boot_id or "")
    except Exception:
        return ""


def _reconciled(value: dict[str, Any]) -> dict[str, Any]:
    """Reconcile durable generation state before detecting an abandoned worker."""
    if str(value.get("store_key") or "").startswith(("dependencies:", "nonebot:")):
        from zhenxun.services.nonebot_store.runtime import reconcile_operation

        if reconcile_operation(value):
            return value
    else:
        from .plugin_store_transaction import reconcile_operation

        if reconcile_operation(value):
            return value
    if value.get("status") != "running":
        return value
    boot_id = _boot_id()
    if not boot_id or value.get("boot_id") in {None, "", boot_id}:
        return value
    value["status"] = "interrupted"
    result = value.get("result")
    if isinstance(result, dict):
        result["status"] = "interrupted"
        result.setdefault("reason", "plugin_operation_interrupted")
    return value


def begin_operation(
    store_key: str,
    action: str,
    operation_id: str | None = None,
    *,
    download_source: str = "auto",
) -> str:
    operation_id = operation_id or uuid.uuid4().hex
    record_operation(
        store_key,
        {
            "operation_id": operation_id,
            "status": "running",
            "action": action,
            "download_source": download_source,
            "apply_mode": None,
        },
    )
    return operation_id


def record_operation(store_key: str, result: dict[str, Any]) -> str:
    operation_id = str(result.get("operation_id") or uuid.uuid4().hex)
    result["operation_id"] = operation_id
    if result.get("status") in {"failed", "interrupted"}:
        progress = _LIVE_PROGRESS.get(operation_id)
        if progress:
            result["failed_stage"] = progress["stage"]

    def update(state: dict[str, Any]) -> None:
        operations = state.setdefault("operations", {})
        prior = operations.get(operation_id, {}).get("result", {})
        for key in ("download_source", "request_binding"):
            if key in prior and key not in result:
                result[key] = prior[key]
        operations[operation_id] = {
            "operation_id": operation_id,
            "store_key": store_key,
            "status": result.get("status") or "completed",
            "apply_mode": result.get("apply_mode"),
            "result": deepcopy(result),
            "updated_at": _now(),
            # Recorded so a ``running`` entry left behind by a crash can be told
            # apart from one that is genuinely in flight in this process.
            "boot_id": _boot_id(),
        }
        order = [item for item in state.get("order", []) if item != operation_id]
        order.append(operation_id)
        state["order"] = order[-100:]
        for stale in set(operations) - set(state["order"]):
            operations.pop(stale, None)

    mutate_json_locked(_JOURNAL_FILE, {}, update)
    if (result.get("status") or "completed") != "running":
        clear_operation_progress(operation_id)
    return operation_id


def settle_operations(
    operation_ids: list[str],
    status: str,
    apply_mode: str,
    reason: str = "",
    *,
    diagnostic: str = "",
    startup_errors: dict[str, str] | None = None,
) -> None:
    """更新待重启操作的最终状态

    参数:
        operation_ids: 操作 ID
        status: 操作状态
        apply_mode: 生效方式
        reason: 失败原因
        startup_errors: 按操作 ID 记录的插件初始化错误
    """
    if not operation_ids:
        return

    def update(state: dict[str, Any]) -> None:
        for operation_id in operation_ids:
            entry = state.get("operations", {}).get(operation_id)
            if not isinstance(entry, dict):
                continue
            changes = {"status": status, "apply_mode": apply_mode}
            entry.update(changes, updated_at=_now())
            result = entry.setdefault("result", {})
            result.update(changes, restart_required=False, restart_available=False)
            if startup_errors and operation_id in startup_errors:
                result.update(
                    load_failed=True, startup_error=startup_errors[operation_id]
                )
            if reason:
                result.update(reason=reason, reason_codes=[reason])
            if diagnostic:
                result["diagnostic"] = diagnostic

    mutate_json_locked(_JOURNAL_FILE, {}, update)
    for operation_id in operation_ids:
        clear_operation_progress(operation_id)


def operation_status(
    operation_id: str, *, include_live_only: bool = False
) -> dict[str, Any] | None:
    """查询操作状态；默认仅返回持久化记录，避免内存临时进度干扰幂等校验

    参数:
        operation_id: 操作 ID
        include_live_only: 尚无持久化记录时是否返回纯内存实时进度

    返回:
        dict[str, Any] | None: 操作状态
    """
    state = read_json_locked(_JOURNAL_FILE, {})
    value = state.get("operations", {}).get(operation_id)
    live = _LIVE_PROGRESS.get(operation_id)
    if isinstance(value, dict):
        entry = _reconciled(deepcopy(value))
        if entry.get("status") == "running" and live is not None:
            progress = deepcopy(live)
            entry["progress"] = progress
            if isinstance(entry.get("result"), dict):
                entry["result"]["progress"] = deepcopy(progress)
        return entry
    if include_live_only and live is not None:
        progress = deepcopy(live)
        return {
            "operation_id": operation_id,
            "status": "running",
            "apply_mode": "preparing",
            "progress": progress,
            "result": {
                "status": "running",
                "apply_mode": "preparing",
                "progress": deepcopy(progress),
            },
        }
    return None


__all__ = [
    "begin_operation",
    "clear_operation_progress",
    "operation_status",
    "record_operation",
    "set_operation_progress",
    "settle_operations",
]
