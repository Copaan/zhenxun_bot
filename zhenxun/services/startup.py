from __future__ import annotations

import asyncio
import contextlib
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import sys
from threading import RLock
import time
from typing import Any, Literal
import uuid

StartupState = Literal[
    "starting",
    "management_ready",
    "runtime_ready",
    "warmup_ready",
    "degraded",
    "failed",
]
StartupStage = Literal["management", "runtime", "warmup"]


@dataclass(slots=True)
class OperationRecord:
    name: str
    stage: str
    state: str
    duration_ms: float
    priority: int | None = None
    error_code: str | None = None
    details: dict[str, Any] | None = None


@dataclass(slots=True)
class StartupDiagnostic:
    diagnostic_id: str
    occurred_at: str
    stage: str
    source_type: str
    source_id: str
    code: str
    error_type: str
    summary: str
    details: dict[str, Any]
    resolved_at: str | None = None


class StartupCheckError(RuntimeError):
    """启动检查对管理面公开的稳定错误码和安全说明。"""

    def __init__(self, code: str, summary: str):
        super().__init__(code)
        self.code = code
        self.summary = summary


_WINDOWS_PATH_PATTERN = re.compile(r"(?i)(?:[a-z]:[\\/]|\\\\)[^\r\n\t\"'<>|]+")
_POSIX_PATH_PATTERN = re.compile(r"(?<![:\w])/(?:[^/\s]+/)+[^\s:]+")
_SECRET_PATTERN = re.compile(
    r"(?i)\b(token|api[_-]?key|secret|password|authorization)\b\s*[:=]\s*[^\s,;]+"
)


def _sanitize_diagnostic_text(value: object, *, limit: int = 240) -> str:
    text = " ".join(str(value or "").split())
    text = _WINDOWS_PATH_PATTERN.sub("[path]", text)
    text = _POSIX_PATH_PATTERN.sub("[path]", text)
    text = _SECRET_PATTERN.sub(lambda match: f"{match.group(1)}=[redacted]", text)
    return text[:limit]


def _diagnostic_payload(
    error: BaseException | None, code: str
) -> tuple[str, str, dict[str, Any]]:
    if error is None:
        return "StartupDegradation", f"启动能力降级：{code}", {}
    error_type = type(error).__name__
    if isinstance(error, StartupCheckError):
        return error_type, _sanitize_diagnostic_text(error.summary), {}
    if isinstance(error, ModuleNotFoundError):
        module = _sanitize_diagnostic_text(error.name or "unknown", limit=120)
        return error_type, f"缺少 Python 模块：{module}", {"missing_module": module}
    if isinstance(error, SyntaxError):
        details = {
            k: v
            for k, v in (
                ("filename", Path(str(error.filename or "")).name or None),
                ("line", error.lineno),
                ("column", error.offset),
            )
            if v is not None
        }
        return (
            error_type,
            _sanitize_diagnostic_text(error.msg or "Python 语法错误"),
            details,
        )
    if error_type == "ValidationError" and callable(
        errors := getattr(error, "errors", None)
    ):
        try:
            raw_errors = errors(include_url=False, include_input=False)
        except TypeError:
            raw_errors = errors()
        fields = [
            _sanitize_diagnostic_text(
                ".".join(str(p) for p in item.get("loc", ())), limit=120
            )
            for item in (raw_errors[:20] if isinstance(raw_errors, list) else ())
            if isinstance(item, dict) and item.get("loc")
        ]
        summary = f"配置校验失败：{', '.join(fields[:5])}" if fields else "配置校验失败"
        return error_type, summary, {"fields": fields}
    return error_type, f"{error_type} 导致启动能力降级，请使用诊断ID查看本地日志", {}


class StartupCoordinator:
    def __init__(self) -> None:
        self.boot_id = uuid.uuid4().hex
        self.pid = os.getpid()
        self.started_at = datetime.now(timezone.utc).isoformat()
        self._started_monotonic = time.monotonic()
        self._finished_monotonic: float | None = None
        self._state: StartupState = "starting"
        self._stage_started: dict[str, float] = {}
        self._stages: dict[str, dict[str, Any]] = {}
        self._operations: list[OperationRecord] = []
        self._degraded_reasons: list[dict[str, str]] = []
        self._diagnostics: list[StartupDiagnostic] = []
        self._current_operation: dict[str, Any] | None = None
        self._load_planner: Any | None = None
        self._management_complete = False
        self._server_bound = False
        self._setup_required = False
        self._stopping = False
        self._events: set[asyncio.Task] = set()
        self._lock = RLock()
        self._server_bound_event: asyncio.Event | None = None
        self._runtime_event: asyncio.Event | None = None
        self._warmup_event: asyncio.Event | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    @property
    def state(self) -> StartupState:
        with self._lock:
            return self._state

    @property
    def runtime_unavailable(self) -> bool:
        """本次启动仅保留管理面或首次配置，不包括正常启动中的等待。"""
        with self._lock:
            return self._setup_required or self._state == "failed"

    @property
    def runtime_ready(self) -> bool:
        from zhenxun.services.migration.restore import business_blocked

        return (
            not self._stopping
            and not business_blocked(max_age=0.5)
            and self.state in {"runtime_ready", "warmup_ready", "degraded"}
        )

    def begin_shutdown(self) -> None:
        """进入关闭阶段，之后 runtime_ready 为 False，新的 Bot 事件被拒绝"""
        with self._lock:
            self._stopping = True

    @contextlib.contextmanager
    def event_scope(self):
        """登记当前任务正在处理的 Bot 事件，关闭时由 drain_events 等待其结束"""
        task = asyncio.current_task()
        added = task is not None and task not in self._events
        if added:
            self._events.add(task)  # type: ignore[arg-type]
        try:
            yield
        finally:
            if added:
                self._events.discard(task)  # type: ignore[arg-type]

    async def drain_events(self, timeout: float) -> int:
        """等待在途的 Bot 事件处理结束，超时后取消剩余事件并等待其收尾

        参数:
            timeout: 最长等待秒数

        返回:
            int: 超时后被取消的事件数
        """
        current = asyncio.current_task()
        pending = {
            task for task in self._events if task is not current and not task.done()
        }
        if not pending:
            return 0
        _, pending = await asyncio.wait(pending, timeout=max(0.0, timeout))
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.wait(pending, timeout=5)
        return len(pending)

    def begin_stage(self, stage: StartupStage) -> None:
        with self._lock:
            self._stage_started[stage] = time.monotonic()
            self._stages[stage] = {"state": "running", "duration_ms": None}

    def finish_stage(self, stage: StartupStage) -> None:
        with self._lock:
            started = self._stage_started.get(stage, time.monotonic())
            self._stages[stage] = {
                "state": "completed",
                "duration_ms": round((time.monotonic() - started) * 1000, 2),
            }
            if stage == "management":
                self._management_complete = True
                if self._server_bound:
                    self._state = "management_ready"
            elif stage == "runtime":
                self._state = "runtime_ready"
                self._set_event(self._runtime_event)
            else:
                self._state = "degraded" if self._degraded_reasons else "warmup_ready"
                if self._finished_monotonic is None:
                    self._finished_monotonic = time.monotonic()
                self._set_event(self._warmup_event)
        self.reconcile_restart_state()

    def reconcile_restart_state(self) -> None:
        """管理模块可用时核验当前 worker 已采用的配置变更。"""
        module = sys.modules.get("zhenxun.builtin_plugins.web_ui.restart_evidence")
        reconcile = getattr(module, "reconcile_configuration_restarts", None)
        if reconcile is not None:
            try:
                reconcile()
            except Exception:
                # 状态接口继续呈现待核验记录，不影响管理面启动。
                pass

    def enter_setup_mode(self) -> None:
        """Keep the minimal management surface alive until first setup restarts."""
        with self._lock:
            self._setup_required = True
            skipped = {
                "state": "skipped",
                "duration_ms": 0.0,
                "reason_code": "initial_setup_required",
            }
            self._stages.setdefault("runtime", dict(skipped))
            self._stages.setdefault("warmup", dict(skipped))
            if self._management_complete and self._server_bound:
                self._state = "management_ready"
                if self._finished_monotonic is None:
                    self._finished_monotonic = time.monotonic()

    def fail_stage(
        self,
        stage: StartupStage,
        error_code: str,
        *,
        fatal: bool = True,
        source_type: str = "stage",
        source_id: str | None = None,
        display_name: str | None = None,
        error: BaseException | None = None,
    ) -> None:
        added = False
        with self._lock:
            started = self._stage_started.get(stage, time.monotonic())
            self._stages[stage] = {
                "state": "failed",
                "duration_ms": round((time.monotonic() - started) * 1000, 2),
                "error_code": error_code,
            }
            added = self._append_degraded_reason_locked(
                stage,
                error_code,
                source_type=source_type,
                source_id=source_id,
                display_name=display_name,
                error=error,
            )
            self._state = "failed" if fatal else "degraded"
            if self._finished_monotonic is None:
                self._finished_monotonic = time.monotonic()
            if stage == "runtime":
                self._set_event(self._runtime_event)
            if stage == "warmup":
                self._set_event(self._warmup_event)
            reason = dict(self._degraded_reasons[-1]) if added else None
        if added:
            self._log_degraded_reason(reason or {}, error=error)

    def record_operation(
        self,
        name: str,
        stage: str,
        state: str,
        duration_ms: float,
        *,
        priority: int | None = None,
        error_code: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        record = OperationRecord(
            name=name,
            stage=stage,
            state=state,
            duration_ms=round(duration_ms, 2),
            priority=priority,
            error_code=error_code,
            details=details,
        )
        with self._lock:
            self._operations.append(record)
            self._operations = self._operations[-1000:]
            if self._current_operation and self._current_operation.get("name") == name:
                self._current_operation = None

    def begin_operation(self, name: str, stage: str, **details: Any) -> None:
        with self._lock:
            self._current_operation = {
                "name": name,
                "stage": stage,
                "started_at": datetime.now(timezone.utc).isoformat(),
                "details": details,
            }

    def set_load_plan(self, planner: Any) -> None:
        with self._lock:
            self._load_planner = planner

    def clear_plugin_failures(self, owners: set[str]) -> None:
        """插件热重载提交成功后解除对应告警。"""
        self.resolve_failures("plugin", owners)

    def update_plugin_failure(
        self,
        owner: str,
        previous: str,
        code: str,
        summary: str,
        *,
        missing_module: str | None = None,
        fields: list[str] | None = None,
        dependency_source: str | None = None,
    ) -> None:
        """在原插件诊断上更新恢复结果，不重开已解除的告警或覆盖其他故障。"""
        with self._lock:
            for reason in self._degraded_reasons:
                if (
                    reason["source_type"] != "plugin"
                    or reason["source_id"] != owner
                    or reason["code"] != previous
                ):
                    continue
                message = _sanitize_diagnostic_text(summary)
                reason.update(code=code, summary=message)
                for item in self._diagnostics:
                    if item.diagnostic_id == reason["diagnostic_id"]:
                        item.details.setdefault("original_code", item.code)
                        item.details.setdefault("original_summary", item.summary)
                        if dependency_source:
                            item.details["dependency_source"] = (
                                _sanitize_diagnostic_text(dependency_source)
                            )
                        if fields or missing_module:
                            if original := item.details.pop("missing_module", None):
                                item.details.setdefault(
                                    "original_missing_module", original
                                )
                        if missing_module:
                            item.details["missing_module"] = missing_module
                        if fields:
                            item.details["fields"] = fields
                        item.code = code
                        item.summary = message
                        break
                return

    def resolve_failures(
        self, source_type: Literal["plugin", "component"], ids: set[str]
    ) -> None:
        """仅解除实际恢复的来源，本次启动的诊断记录仍可追溯。"""
        with self._lock:
            resolved = {
                reason["diagnostic_id"]
                for reason in self._degraded_reasons
                if reason["source_type"] == source_type and reason["source_id"] in ids
            }
            if not resolved:
                return
            self._degraded_reasons = [
                reason
                for reason in self._degraded_reasons
                if reason["diagnostic_id"] not in resolved
            ]
            now = datetime.now(timezone.utc).isoformat()
            for item in self._diagnostics:
                if item.diagnostic_id in resolved:
                    item.resolved_at = now
                    if item.code == "plugin_dependency_installed":
                        item.summary = "依赖已安装，插件已恢复"
            if (
                self._state == "degraded"
                and not self._degraded_reasons
                and self._stages.get("warmup", {}).get("state") == "completed"
            ):
                self._state = "warmup_ready"
        self.reconcile_restart_state()

    def record_error(
        self,
        stage: str,
        error_code: str,
        *,
        source_type: str = "operation",
        source_id: str | None = None,
        display_name: str | None = None,
        error: BaseException | None = None,
    ) -> None:
        with self._lock:
            added = self._append_degraded_reason_locked(
                stage,
                error_code,
                source_type=source_type,
                source_id=source_id,
                display_name=display_name,
                error=error,
            )
            if added and self._state == "warmup_ready":
                self._state = "degraded"
            reason = dict(self._degraded_reasons[-1]) if added else None
        if added:
            self._log_degraded_reason(reason or {}, error=error)

    def _append_degraded_reason_locked(
        self,
        stage: str,
        error_code: str,
        *,
        source_type: str,
        source_id: str | None,
        display_name: str | None,
        error: BaseException | None,
    ) -> bool:
        normalized_source_id = str(source_id or "").strip() or "unknown"
        reason = {
            "stage": str(stage),
            "source_type": str(source_type or "operation"),
            "source_id": normalized_source_id,
            "code": str(error_code),
            "display_name": str(display_name or normalized_source_id),
        }
        identity = (
            reason["stage"],
            reason["source_type"],
            reason["source_id"],
            reason["code"],
        )
        if any(
            (
                item["stage"],
                item["source_type"],
                item["source_id"],
                item["code"],
            )
            == identity
            for item in self._degraded_reasons
        ):
            return False
        occurred_at = datetime.now(timezone.utc).isoformat()
        diagnostic_id = f"diag-{uuid.uuid4().hex[:12]}"
        error_type, summary, details = _diagnostic_payload(error, str(error_code))
        if isinstance(error, StartupCheckError):
            reason["summary"] = summary
        reason["diagnostic_id"] = diagnostic_id
        reason["occurred_at"] = occurred_at
        self._degraded_reasons.append(reason)
        self._diagnostics.append(
            StartupDiagnostic(
                diagnostic_id=diagnostic_id,
                occurred_at=occurred_at,
                stage=str(stage),
                source_type=str(source_type or "operation"),
                source_id=normalized_source_id,
                code=str(error_code),
                error_type=error_type,
                summary=summary,
                details=details,
            )
        )
        self._diagnostics = self._diagnostics[-100:]
        return True

    @staticmethod
    def _log_degraded_reason(
        reason: dict[str, str], *, error: BaseException | None = None
    ) -> None:
        try:
            from zhenxun.services.log import logger

            logger.error(
                "启动能力降级 | "
                f"diagnostic_id={reason.get('diagnostic_id', 'unknown')} | "
                f"stage={reason['stage']} | source={reason['source_type']}:"
                f"{reason['source_id']} | code={reason['code']}",
                "Startup",
                e=error
                if isinstance(error, Exception)
                and not getattr(error, "_startup_trace_logged", False)
                else None,
            )
            if error is not None:
                error._startup_trace_logged = True
        except Exception:
            pass

    def mark_server_bound(self) -> None:
        with self._lock:
            self._server_bound = True
            if self._management_complete and self._state == "starting":
                self._state = "management_ready"
                if self._setup_required and self._finished_monotonic is None:
                    self._finished_monotonic = time.monotonic()
            self._set_event(self._server_bound_event)

    async def wait_server_bound(self) -> None:
        await self._event("server").wait()

    async def wait_runtime_ready(self) -> None:
        await self._event("runtime").wait()

    async def wait_bot_admission(self, timeout: float | None = None) -> bool:
        """等待运行时阶段结束（完成或失败），此后接入的 Bot 会执行全部插件的连接钩子

        参数:
            timeout: 最长等待秒数，None 为一直等待

        返回:
            bool: 是否可以接入 Bot，首次配置模式下直接返回 True
        """
        loop = asyncio.get_running_loop()
        deadline = None if timeout is None else loop.time() + timeout
        event = self._event("runtime")
        while not event.is_set() or not self.runtime_ready:
            with self._lock:
                if self._setup_required:
                    from zhenxun.services.migration.restore import business_blocked

                    return not business_blocked()
            step = 1.0 if deadline is None else min(1.0, deadline - loop.time())
            if step <= 0:
                return False
            if event.is_set():
                await asyncio.sleep(min(step, 0.2))
            else:
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(asyncio.shield(event.wait()), step)
        return self.runtime_ready

    async def wait_final_available(self) -> bool:
        """Wait until startup reaches its final user-facing usable state."""
        with self._lock:
            setup_required = self._setup_required
        if setup_required:
            await self.wait_server_bound()
            with self._lock:
                return (
                    self._management_complete
                    and self._server_bound
                    and self._state == "management_ready"
                )
        await self.wait_runtime_ready()
        with self._lock:
            if self._stages.get("runtime", {}).get("state") != "completed":
                return False
        await self._event("warmup").wait()
        with self._lock:
            return self._state in {"warmup_ready", "degraded"}

    def _event(self, kind: str) -> asyncio.Event:
        with self._lock:
            self._loop = asyncio.get_running_loop()
            if kind == "server":
                if self._server_bound_event is None:
                    self._server_bound_event = asyncio.Event()
                    if self._server_bound:
                        self._server_bound_event.set()
                return self._server_bound_event
            if kind == "runtime":
                if self._runtime_event is None:
                    self._runtime_event = asyncio.Event()
                    if self._stages.get("runtime", {}).get("state") in {
                        "completed",
                        "failed",
                    }:
                        self._runtime_event.set()
                return self._runtime_event
            if self._warmup_event is None:
                self._warmup_event = asyncio.Event()
                if self._stages.get("warmup", {}).get("state") in {
                    "completed",
                    "failed",
                }:
                    self._warmup_event.set()
            return self._warmup_event

    def _set_event(self, event: asyncio.Event | None) -> None:
        if event is not None:
            loop = self._loop
            try:
                current_loop = asyncio.get_running_loop()
            except RuntimeError:
                current_loop = None
            if loop is not None and current_loop is not loop and not loop.is_closed():
                loop.call_soon_threadsafe(event.set)
            else:
                event.set()

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            operations = [asdict(item) for item in self._operations]
            slow = sorted(
                operations, key=lambda item: float(item["duration_ms"]), reverse=True
            )[:20]
            result = {
                "boot_id": self.boot_id,
                "launcher_boot_id": os.getenv("ZHENXUN_LAUNCHER_BOOT_ID", ""),
                "startup_id": os.getenv("ZHENXUN_WORKER_STARTUP_ID", ""),
                "pid": self.pid,
                "state": self._state,
                "started_at": self.started_at,
                "elapsed_ms": round(
                    (
                        (self._finished_monotonic or time.monotonic())
                        - self._started_monotonic
                    )
                    * 1000,
                    2,
                ),
                "stages": dict(self._stages),
                "errors": [
                    {"stage": item["stage"], "code": item["code"]}
                    for item in self._degraded_reasons
                ],
                "degraded_reasons": list(self._degraded_reasons),
                "slow_operations": slow,
                "current_operation": dict(self._current_operation)
                if self._current_operation
                else None,
                "server_bound": self._server_bound,
                "operating_mode": (
                    "management_only"
                    if self._state == "failed"
                    else "setup_only"
                    if self._setup_required
                    else "normal"
                ),
                "accepts_bot_events": self.runtime_ready,
                "failure_terminal": self._state == "failed",
                "setup_required": self._setup_required,
            }
            if self._load_planner is not None:
                result["load_plan"] = self._load_planner.summary()
            try:
                from zhenxun.services.lifecycle import lifecycle_kernel

                components = lifecycle_kernel.status()["components"]
                result["completed_components"] = sum(
                    item["state"] == "ready" for item in components
                )
                result["running_operations"] = [
                    {
                        "name": item["component_id"],
                        "component_id": item["component_id"],
                        "stage": item["stage"],
                    }
                    for item in components
                    if item["state"] == "starting"
                ]
            except Exception:
                pass
            return result

    def report(self) -> dict[str, Any]:
        with self._lock:
            result = self.snapshot()
            result["operations"] = [asdict(item) for item in self._operations]
            result["diagnostics"] = [asdict(item) for item in self._diagnostics]
        return result


startup_coordinator = StartupCoordinator()

__all__ = [
    "StartupCheckError",
    "StartupCoordinator",
    "StartupDiagnostic",
    "startup_coordinator",
]
