"""启动缺失依赖的诊断、只新增求解与插件恢复。"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import dataclass, field, replace
from importlib.util import find_spec
import sys
from threading import Event

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

from zhenxun.configs.config import BotConfig
from zhenxun.services.lifecycle import lifecycle_kernel
from zhenxun.services.log import logger
from zhenxun.services.nonebot_store import dependencies, environment, runtime, storage
from zhenxun.services.nonebot_store.dependencies import DependencyAnalysisError
from zhenxun.services.nonebot_store.policy import addition_conflicts
from zhenxun.services.plugin_declarations import DECLARATION_ERRORS
from zhenxun.services.plugin_policy import plugin_policy_service
from zhenxun.services.plugin_store import plugin_store_transaction
from zhenxun.services.plugin_store.plugin_store_receipts import (
    receipt_dependency_inputs,
)
from zhenxun.services.runtime_mutation import (
    RuntimeMutationBusyError,
    StoreOperationBusyError,
    mutation_guard,
    runtime_mutation_coordinator,
    store_operation,
)
from zhenxun.services.startup import startup_coordinator
from zhenxun.services.startup_load import PlannedPlugin, StartupLoadPlanner
from zhenxun.services.startup_sources import (
    SourceDeclaration,
    managed_modules,
    receipt_digest,
    source_declarations,
)
from zhenxun.utils.atomic_json import (
    AtomicJsonLockTimeout,
    AtomicJsonRecordError,
)

from . import registry
from .classifier import find_plugin
from .host import plugin_host
from .models import ApplyMode

_LOG = "插件依赖"


@dataclass
class _Batch:
    declarations: dict[str, SourceDeclaration]
    missing: dict[str, str]
    manifest: dict
    sources: dict[str, list[str]]
    entries: dict[str, PlannedPlugin]
    fingerprints: dict[str, str] = field(default_factory=dict)
    snapshot: environment.EnvironmentSnapshot | None = None

    def environment_snapshot(self) -> environment.EnvironmentSnapshot:
        """只有需要核验发行版本或求解时才采集，本批共用。"""
        if self.snapshot is None:
            self.snapshot = environment.capture_environment()
        return self.snapshot

    def evidence(self, key: str) -> dict:
        """热提交与待重启事务使用同一份插件来源证据。"""
        return {
            "module": self.missing[key],
            "attempt_fingerprint": self.fingerprints.get(key),
            **self.declarations[key].evidence(),
        }

    def without(self, excluded: set[str]) -> _Batch | None:
        """在求解前移除不符合条件的声明。"""
        if not excluded:
            return self
        if not self.declarations.keys() - excluded:
            return None
        return replace(
            self,
            declarations={
                k: v for k, v in self.declarations.items() if k not in excluded
            },
            missing={k: v for k, v in self.missing.items() if k not in excluded},
            entries={k: v for k, v in self.entries.items() if k not in excluded},
            fingerprints={
                k: v for k, v in self.fingerprints.items() if k not in excluded
            },
        )


def _update_failure(
    entry: PlannedPlugin,
    code: str,
    message: str,
    *,
    missing_module: str | None = None,
    fields: list[str] | None = None,
) -> None:
    """关联原导入诊断；只有宿主确实提交恢复才解除降级。"""
    if entry.status != "failed":
        return
    startup_coordinator.update_plugin_failure(
        entry.plugin_id,
        entry.startup_error,
        code,
        message,
        missing_module=missing_module,
        fields=fields,
    )
    entry.startup_error = code
    entry.missing_dependency = None


def _inspect(
    entries: list[PlannedPlugin],
    excluded: set[str],
    *,
    recheck: bool = False,
    quiet: bool = False,
) -> _Batch:
    """仅检查本次启动失败的插件，逐项隔离声明读取错误。"""
    manifest = storage.load_manifest()
    managed = managed_modules(manifest)
    from zhenxun.services.migration import policy, state

    restore = state.load() or {}
    skipped = policy.skipped_sources(restore)
    candidates = {}
    missing = {}
    for entry in entries:
        name = entry.missing_dependency
        if not name or entry.status != "failed":
            continue
        try:
            identity = {entry.module_name, entry.plugin_id}
            if identity & excluded:
                reason = "插件已停用或迁移时已跳过，不参与自动修复"
            elif identity & managed:
                reason = "插件已托管或暂停，不参与自动修复"
            elif name in sys.modules or find_spec(name) is not None:
                reason = "顶层模块已存在，请检查子模块或版本兼容性"
            elif recheck and not entry.source_unchanged():
                continue
            else:
                source, reason = source_declarations(
                    entry.plugin_id, entry.module_name, entry.root, entry.source_digest
                )
                matches = skipped.get(entry.plugin_id) or skipped.get(entry.module_name)
                if (
                    source
                    and matches
                    and (None in matches or source.attempt_fingerprint() in matches)
                ):
                    reason = "迁移已跳过此源码的依赖，请使用补充恢复或手动安装"
                elif source:
                    candidates[entry.plugin_id] = source
                    missing[entry.plugin_id] = name
                    if source.owners:
                        count = len(source.requirements)
                        reason = (
                            f"已读取 {count} 条依赖声明（{source.label}），尚未核验"
                        )
                    elif BotConfig.auto_install_plugin_dependencies:
                        reason = "无本地依赖声明，待核验发行来源"
        except DependencyAnalysisError as error:
            reason = DECLARATION_ERRORS.get(error.code, "依赖声明不可用")
            reason += f"（{error.code}），请检查插件的依赖文件"
        except (OSError, ValueError, RuntimeError, ImportError, KeyError) as error:
            reason = f"无法确认依赖声明（{type(error).__name__}）"
        if not recheck and (not quiet or entry.plugin_id not in candidates):
            logger.warning(
                f"{entry.plugin_id} [{entry.phase}] 模块 {name} 导入失败：{reason}",
                _LOG,
            )
    return _Batch(
        candidates,
        missing,
        manifest,
        receipt_dependency_inputs(),
        {e.plugin_id: e for e in entries if e.plugin_id in candidates},
    )


def _excluded() -> set[str]:
    excluded = set(plugin_host.stopped) | set(plugin_host.parked)
    for module, row in plugin_policy_service.global_disabled_rows():
        excluded.update((module, row.module_path))
    return excluded


def _pending_reason(batch: _Batch) -> str | None:
    """仅在读事务修订时持有短锁，不跨扫描、求解或下载。"""
    from zhenxun.services.migration import restore, state
    from zhenxun.services.update import update_service
    from zhenxun.utils import restart_state

    if (state.load() or {}).get("state") in restore.RUNNING:
        return "备份恢复尚未结束"
    if (
        update_service.update_in_progress()
        or update_service.pending_job()
        or update_service.applied_update_pending()
    ):
        return "版本更新尚未完成验证"
    if restart_state.read_restart_state().get(restart_state._LAUNCHER_ACTION_KEY):
        return "启动器已有待执行操作"
    if plugin_store_transaction.pending_transaction():
        return "插件商店已有待处理事务"
    with storage.transaction_lock(timeout=0):
        manifest = storage.load_manifest()
        pending = storage.pending_transaction()
        if pending:
            state = pending.get("state")
            if state == "pending_restart":
                return "依赖变更已准备，等待手动重启后生效"
            if pending.get("rollback_confirmed"):
                return "上次依赖变更已回滚，请在依赖管理中检查"
            if pending.get("verification_confirmed"):
                return "上次依赖变更已验证，正在结清"
            if state in {"failed", "recovery_required", "rolling_back"}:
                return "上次依赖变更未确认恢复，请先检查依赖管理"
            return "依赖层已有待处理或待验证事务"
        if manifest.get("pending_verification"):
            return "依赖层尚未完成启动验证"
        if storage.dependency_sync_status().get("status") in {
            "prepared",
            "pending",
            "running",
        }:
            return "正在同步依赖"
        if not storage.same_manifest(batch.manifest, manifest):
            return "依赖层已变化"
    return None


def _validate_batch(batch: _Batch, excluded: set[str]) -> str | None:
    current = _inspect(list(batch.entries.values()), excluded, recheck=True)
    if current.missing != batch.missing:
        return "插件源码、依赖声明或启用状态已变化"
    for key, expected in batch.declarations.items():
        source = current.declarations[key]
        if not source.recheck(batch.evidence(key), expected.owners):
            return "插件源码或依赖来源已变化"
    if current.sources != batch.sources:
        return "商店插件依赖已变化"
    return _pending_reason(batch)


async def _recheck(planner: StartupLoadPlanner, batch: _Batch) -> bool:
    """取得变更权后及提交前，按最初选中的插件复核，不吸收新的失败项。"""
    runtime_mutation_coordinator.checkpoint()
    reason = await _owned_thread(_validate_batch, batch, _excluded())
    runtime_mutation_coordinator.checkpoint()
    excluded = _excluded()
    if not reason and (
        not BotConfig.auto_install_plugin_dependencies
        or any(
            planner.entries.get(key) is not e
            or key not in planner.failed_plugins
            or e.status != "failed"
            or e.missing_dependency != batch.missing[key]
            or {key, e.module_name} & excluded
            for key, e in batch.entries.items()
        )
    ):
        reason = "插件源码、依赖声明或启用状态已变化"
    if reason:
        logger.warning(f"{reason}，跳过本轮依赖修复。", _LOG)
        return False
    return True


async def diagnose_startup_dependencies(
    planner: StartupLoadPlanner, *, quiet: bool = False
) -> _Batch | None:
    """只读筛选手动源码插件，不让诊断错误覆盖启动失败原因。

    参数:
        planner: 当前启动加载计划

    返回:
        启动候选批次，保留尚无本地声明的合格目录
    """
    entries = [
        entry
        for key in sorted(planner.failed_plugins)
        if (entry := planner.entries.get(key)) is not None
        and entry.status == "failed"
        and entry.missing_dependency
    ]
    if not entries:
        return None
    try:
        batch = await asyncio.to_thread(_inspect, entries, _excluded(), quiet=quiet)
    except Exception as error:
        logger.warning(
            f"无法确认插件归属或启用状态，跳过依赖诊断（{type(error).__name__}）",
            _LOG,
        )
        return None
    ready = sum(bool(source.owners) for source in batch.declarations.values())
    if ready and not quiet:
        setting = (
            "已开启自动补齐，本轮尚未安装"
            if BotConfig.auto_install_plugin_dependencies
            else "未安装，仅可信插件可开启 AUTO_INSTALL_PLUGIN_DEPENDENCIES=True"
        )
        logger.warning(f"{ready} 个插件有适用声明，{setting}。", _LOG)
    return batch if batch.declarations else None


def _claim_attempts(batch: _Batch) -> dict[str, str] | None:
    """锁外计算指纹，登记机会前在同一变更边界检查占用和待办。"""
    for key, source in batch.declarations.items():
        try:
            batch.fingerprints[key] = source.attempt_fingerprint()
        except (OSError, ValueError):
            logger.warning(f"{key}：无法核对源码，跳过自动补齐。", _LOG)

    with mutation_guard():
        if (
            runtime_mutation_coordinator.status()
            or lifecycle_kernel.shutdown_requested
            or not BotConfig.auto_install_plugin_dependencies
        ):
            raise RuntimeMutationBusyError("startup_dependencies_unavailable")
        if reason := _pending_reason(batch):
            logger.warning(
                f"{'、'.join(batch.declarations)}：{reason}，跳过本轮修复。", _LOG
            )
            return None
        return storage.claim_startup_attempts(batch.fingerprints, batch.missing)


def _previous_message(code: str) -> str:
    """重启只报告上次处理结论，不把旧结果当作本轮加载成功。"""
    reason = {
        "plugin_recovered": "上次已恢复，本次仍缺模块",
        "plugin_dependency_installed": "依赖已安装但模块仍不可用",
        "plugin_restart_pending": "上次已暂存，请检查重启结果",
        "plugin_dependency_unresolved": "上次未能核实发行来源",
        "dependency_attempt_interrupted": "上次补齐中断或未完成",
        "plugin_configuration_required": "上次依赖已装，插件缺少配置",
        "plugin_configuration_invalid": "上次依赖已装，插件配置无效",
        "plugin_load_failed": "上次依赖已装，插件初始化失败",
        "plugin_dependency_missing": "上次依赖已装，插件仍缺模块",
        "dependency_activation_rolled_back": "上次自动补齐已回滚",
    }.get(code)
    if not reason:
        reason = "上次" + runtime.startup_failure_reason(code)
    return f"{reason}，源码和声明未变，未重复安装，请在依赖管理中检查"


async def _finish_attempts(batch: _Batch, keys) -> None:
    results = {}
    for key in keys:
        entry = batch.entries[key]
        if entry.status == "loaded":
            code = "plugin_recovered"
        elif entry.startup_error == "plugin_import_failed":
            continue
        else:
            code = entry.startup_error
        results[key] = (batch.fingerprints[key], code)
    if results:
        try:
            await _owned_thread(storage.finish_startup_attempts, results)
        except (OSError, AtomicJsonRecordError, KeyError, TypeError, AttributeError):
            logger.warning("启动依赖结果未写入，保留已尝试标记。", _LOG)


async def _prepare_batch(planner: StartupLoadPlanner) -> _Batch | None:
    """锁外准备；首条群消息初始化成员关系也会申请运行时变更权。"""
    batch = await diagnose_startup_dependencies(
        planner, quiet=BotConfig.auto_install_plugin_dependencies
    )
    if not batch or not BotConfig.auto_install_plugin_dependencies:
        return None
    try:
        previous = await _owned_thread(_claim_attempts, batch)
        if previous is None:
            return None
    except (
        OSError,
        AtomicJsonRecordError,
        KeyError,
        TypeError,
        AttributeError,
    ) as error:
        logger.warning(
            f"启动尝试记录不可用（{type(error).__name__}），未自动安装。", _LOG
        )
        return None
    for key, code in previous.items():
        message = _previous_message(code)
        _update_failure(batch.entries[key], "plugin_dependency_unresolved", message)
        logger.warning(f"{key}：{message}", _LOG)
    batch = batch.without(
        (batch.entries.keys() - batch.fingerprints.keys()) | previous.keys()
    )
    if not batch:
        return None
    unresolved = {k: s for k, s in batch.declarations.items() if not s.owners}
    if unresolved:
        from .startup_releases import resolve_releases

        resolved, errors = await resolve_releases(
            unresolved, batch.missing, batch.environment_snapshot
        )
        if (
            lifecycle_kernel.shutdown_requested
            or not BotConfig.auto_install_plugin_dependencies
        ):
            return None
        for key, source in resolved.items():
            batch.declarations[key] = source
            logger.info(
                f"{key}：已核验 {source.project} {source.version} 发行声明。", _LOG
            )
        for key in unresolved.keys() - resolved.keys():
            reason = errors.get(key, "发行来源未确认")
            message = (
                f"缺少模块 {batch.missing[key]}，{reason}，"
                "请检查插件版本或提供本地依赖声明"
            )
            _update_failure(
                batch.entries[key],
                "plugin_dependency_unresolved",
                message,
                missing_module=batch.missing[key],
            )
            logger.warning(f"{key}：{message}。", _LOG)
        rejected = unresolved.keys() - resolved.keys()
        await _finish_attempts(batch, rejected)
        batch = batch.without(rejected)
        if not batch:
            return None
    for key, source in batch.declarations.items():
        entry = batch.entries[key]
        startup_coordinator.update_plugin_failure(
            key,
            entry.startup_error,
            entry.startup_error,
            f"缺少模块 {batch.missing[key]}，已识别 {source.label}，等待依赖核验",
            dependency_source=source.label,
        )
    return batch


async def _plan(batch: _Batch, snapshot) -> dict:
    """按插件合并求解，保留原环境约束和各声明文件的归属。"""
    target = deepcopy(snapshot.manifest)
    replaced = set()
    requests = []
    for source in batch.declarations.values():
        replaced.update(source.replace_owners(target["plugin_requirements"]))
        if source.verified_digest:
            target.setdefault("release_digests", {})[source.directory] = (
                source.verified_digest
            )
        requests.extend(source.requirements)
    result = await dependencies.resolve_layer(
        list(dict.fromkeys(requests)),
        snapshot=snapshot,
        manifest=target,
        sources=batch.sources,
        replaced=frozenset(replaced),
        mode="auto_add",
    )
    target = result["target_manifest"]
    added = target["packages"].keys() - snapshot.manifest["packages"].keys()
    if any(
        source.project in added or canonicalize_name(key) in added
        for key, source in batch.declarations.items()
    ):
        raise DependencyAnalysisError("dependency_plugin_self_install")
    transaction = await asyncio.to_thread(
        storage.requirement_transaction, snapshot, target, replaced
    )
    if not storage.same_manifest(batch.manifest, transaction["base_manifest"]):
        raise DependencyAnalysisError("dependency_transaction_changed")
    transaction["startup_receipts"] = receipt_digest(batch.sources)
    transaction["startup_requirements"] = {
        key: batch.evidence(key) for key in batch.declarations
    }
    return transaction


def _failure_message(code: str) -> str:
    """控制台和启动诊断只使用稳定错误码，不拼接安装器输出。"""
    if code == "dependency_transaction_changed":
        return "依赖事务或清单已变化，已停止本轮操作"
    if code == "dependency_activation_rolled_back":
        return "依赖层切换失败，已回滚，请重启核验"
    if code == "dependency_recovery_unconfirmed":
        return "依赖层恢复结果未确认，已停止热加载，请重启核验"
    if code == "dependency_settlement_pending":
        return "依赖层已切换但尚未确认结清，已停止热加载，请重启核验"
    return runtime.startup_failure_reason(code) + "，请在依赖管理中处理"


def _failure_targets(batch: _Batch, error: DependencyAnalysisError) -> dict[str, str]:
    """仅从本地声明和原导入记录取名称，不展示安装器输出或猜测同批归属。"""
    details = error.details if isinstance(error.details, dict) else {}
    targets = {}
    if error.code == "dependency_module_unmatched":
        for key in details.get("plugins", ()):
            if key in batch.missing and batch.missing[key].isidentifier():
                targets[key] = f"模块 {batch.missing[key]}"
    elif error.code in {"dependency_resolution_failed", "dependency_existing_change"}:
        absent = set(details.get("absent", ()))
        if absent:
            for key, source in batch.declarations.items():
                names = {
                    canonicalize_name(Requirement(v).name) for v in source.requirements
                }
                if missing := names & absent:
                    targets[key] = "缺包 " + "、".join(sorted(missing))
    return targets


@asynccontextmanager
async def _candidate(batch: _Batch):
    """直接冲突在求解前排除；余下一次联合求解、一次私有构建。"""
    snapshot = await asyncio.to_thread(batch.environment_snapshot)
    if not storage.same_manifest(batch.manifest, snapshot.manifest):
        raise DependencyAnalysisError("dependency_transaction_changed")
    conflicts = addition_conflicts(
        {key: source.requirements for key, source in batch.declarations.items()},
        snapshot.versions,
    )
    if conflicts:
        for key, (code, reason) in conflicts.items():
            message = f"{reason}，请在依赖管理中处理"
            _update_failure(batch.entries[key], code, message)
            logger.warning(f"{key}：{message}（{code}）。", _LOG)
        selected = batch.without(set(conflicts))
        if not selected:
            codes = {code for code, _ in conflicts.values()}
            raise DependencyAnalysisError(
                codes.pop() if len(codes) == 1 else "dependency_resolution_failed"
            )
        batch = selected
    transaction = await _plan(batch, snapshot)
    async with runtime.private_candidate(transaction) as build:
        yield batch, transaction, build


async def _owned_thread(func, *args, on_cancel=None, **kwargs):
    """停机取消时先等读写线程退出，再交还变更权。"""
    task = asyncio.create_task(asyncio.to_thread(func, *args, **kwargs))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        if on_cancel:
            on_cancel()
        await asyncio.gather(task, return_exceptions=True)
        raise


def _residue(entry: PlannedPlugin) -> list[str]:
    """仅观察导入失败后的现场，不清理插件自己的任务或剩余注册。"""
    own = registry.Ownership.build(
        [entry.module_name], [entry.plugin_id], [entry.root / "__init__.py"]
    )
    reasons = [key for key, values in registry.collect(own).items() if values]
    if own.modules() or find_plugin(entry.module_name) is not None:
        reasons.append("模块仍在使用")
    background, handling = registry.owned_tasks(own)
    if background or handling or any(not t.done() for t in entry.import_tasks or ()):
        reasons.append("仍有运行中的任务")
    elif (
        entry.import_scope and (scope := entry.import_scope()) and scope.has_new_work()
    ):
        reasons.append("导入时创建的异步上下文仍被持有")
    return reasons


def _source_reasons(entries: list[PlannedPlugin]) -> dict[str, list[str]]:
    """沿用宿主分类，启动前置阶段已错过的插件也等下一次启动。"""
    result = {}
    for entry in entries:
        classification = plugin_host.classification_for_source(
            entry.module_name, entry.root, dependencies_verified=True
        )
        reasons = list(classification["reload_reasons"])
        if entry.phase == "critical_preload":
            reasons.append("需要启动预载")
        result[entry.plugin_id] = reasons
    return result


def _not_recovered(entry: PlannedPlugin, reason: str) -> None:
    """新层已结清，插件失败不再当成原先的缺包故障。"""
    code, _, detail = reason.partition(":")
    reasons = {
        "plugin_configuration_required": "仍缺少配置，请补齐后重新加载插件",
        "plugin_configuration_invalid": "配置无效，请修正后重新加载插件",
        "plugin_dependency_missing": "仍缺少模块，请检查插件依赖声明",
        "plugin_source_missing": "插件源码不存在，请检查插件目录",
        "plugin_restart_pending": "需要手动重启才能加载",
        "plugin_state_changed": "插件状态已变化，未再次加载，请检查插件状态",
    }
    if code not in reasons:
        code = "plugin_load_failed"
    message = "依赖已安装，" + reasons.get(code, "插件仍未恢复，请检查插件初始化和配置")
    missing = None
    fields = []
    if (
        code == "plugin_dependency_missing"
        and detail.isidentifier()
        and len(detail) <= 120
    ):
        missing = detail
        message = f"依赖已安装，仍缺少模块 {missing}，请检查插件依赖声明"
    elif code in {"plugin_configuration_required", "plugin_configuration_invalid"}:
        fields = [p for p in detail.split("、") if runtime.safe_config_field(p)][:20]
        if fields:
            message += f"（配置项：{'、'.join(fields[:5])}）"
    _update_failure(entry, code, message, missing_module=missing, fields=fields)
    logger.warning(f"{entry.plugin_id}：{message}（{code}）。", _LOG)


async def _recover(planner: StartupLoadPlanner, entry: PlannedPlugin) -> None:
    """依赖已结清；只尝试一次，其他插件可能已经通过 require 连带加载它。"""
    key, module = entry.plugin_id, entry.module_name
    if entry.status == "loaded" and planner.plugin_available(module):
        logger.info(f"{key} 已随其他插件恢复。", _LOG)
        return
    if (
        not await asyncio.to_thread(entry.source_unchanged)
        or planner.entries.get(key) is not entry
        or key not in planner.failed_plugins
        or entry.status != "failed"
        or {key, module} & _excluded()
        or _residue(entry)
    ):
        _not_recovered(entry, "plugin_state_changed")
        return
    runtime_mutation_coordinator.checkpoint()
    operation = await plugin_host.load_new_plugin(
        module,
        entry.root,
        submit_restart=False,
        dependencies_verified=True,
        log_trace=False,
    )
    if operation.mode == ApplyMode.HOT_RELOADED and planner.plugin_available(module):
        logger.info(f"{key} 已热加载并恢复。", _LOG)
    elif operation.mode == ApplyMode.RESTART_PENDING:
        _not_recovered(entry, "plugin_restart_pending")
    else:
        _not_recovered(entry, operation.reason or "")


async def _apply(
    planner: StartupLoadPlanner, batch: _Batch, transaction: dict, build: dict
) -> None:
    """共享一笔候选；有任一冷启动原因时整批暂存，不提前加载其中的插件。"""
    entries = list(batch.entries.values())
    reasons = await _owned_thread(_source_reasons, entries)
    if not await _recheck(planner, batch):
        return
    blockers = list(build["restart_reasons"])
    if build["new_modules"].intersection(sys.modules):
        blockers.append("新增模块名已被占用")
    for entry in entries:
        issues = reasons[entry.plugin_id] + _residue(entry)
        if issues:
            blockers.append(f"{entry.plugin_id}（{'、'.join(issues)}）")
    runtime_mutation_coordinator.checkpoint()
    cancel = Event()
    try:
        await _owned_thread(
            runtime.publish_startup_candidate,
            transaction,
            build,
            restart=bool(blockers),
            on_cancel=cancel.set,
            cancel_requested=lambda: cancel.is_set()
            or lifecycle_kernel.shutdown_requested
            or runtime_mutation_coordinator.cancellation_requested,
        )
    except asyncio.CancelledError:
        if transaction.get("generation") is not None:
            logger.warning(
                "提交期间收到停止请求，未继续热加载，请在下次启动时核验。", _LOG
            )
        raise
    count = len(transaction["target_manifest"]["packages"]) - len(
        batch.manifest["packages"]
    )
    if blockers:
        labels = {
            "native_extensions_changed": "原生扩展发生变化",
            "site_path_hooks": "有启动路径钩子",
            "shared_dependencies": "影响共享依赖",
            "orm_model_new_plugin": "包含新数据库模型",
            "external_patch": "修改了外部模块",
        }
        detail = "；".join(blockers)
        for code, label in labels.items():
            detail = detail.replace(code, label)
        message = f"已准备 {count} 个新增包，整批等待手动重启后生效。原因：{detail}"
        for entry in entries:
            _update_failure(entry, "plugin_restart_pending", message)
        logger.warning(
            f"{len(entries)} 个插件（{'、'.join(batch.declarations)}）：{message}。",
            _LOG,
        )
        return
    logger.info(f"新增 {count} 个依赖包已生效，开始恢复 {len(entries)} 个插件。", _LOG)
    for entry in entries:
        _update_failure(
            entry, "plugin_dependency_installed", "依赖已安装，等待插件恢复"
        )
    for entry in entries:
        runtime_mutation_coordinator.checkpoint()
        if lifecycle_kernel.shutdown_requested:
            logger.warning("正在停机，剩余插件留待下次启动加载。", _LOG)
            return
        try:
            await _recover(planner, entry)
        except RuntimeMutationBusyError:
            raise
        except Exception:
            _not_recovered(entry, "plugin_load_failed")


async def run_startup_dependencies(planner: StartupLoadPlanner) -> None:
    """等待运行和预热结束后检查一批插件；失败不改变启动阶段状态。"""
    batch = None
    try:
        if not await startup_coordinator.wait_final_available():
            return
        batch = await _prepare_batch(planner)
        if batch is None or not startup_coordinator.runtime_ready:
            return
        async with _candidate(batch) as (selected, transaction, build):
            async with store_operation(owner="startup_dependencies"):
                await _apply(planner, selected, transaction, build)
    except (DependencyAnalysisError, runtime.LayerBuildError) as error:
        if lifecycle_kernel.shutdown_requested:
            logger.info("正在停机，已中止依赖准备，未继续加载插件。", _LOG)
            raise asyncio.CancelledError from error
        reason = _failure_message(error.code)
        failed = [
            e
            for e in (batch.entries.values() if batch else ())
            if e.missing_dependency and e.status == "failed"
        ]
        attributed = (
            _failure_targets(batch, error)
            if batch and isinstance(error, DependencyAnalysisError)
            else {}
        )
        if attributed:
            for entry in failed:
                target = attributed.get(entry.plugin_id)
                code = error.code if target else "dependency_batch_incomplete"
                message = f"{target}：{reason}" if target else _failure_message(code)
                _update_failure(entry, code, message)
                logger.warning(f"{entry.plugin_id}：{message}（{code}）。", _LOG)
        elif failed or not batch:
            for entry in failed:
                _update_failure(entry, error.code, reason)
            owners = "、".join(e.plugin_id for e in failed) or "启动依赖检查"
            logger.warning(f"{owners}：{reason}（{error.code}）。", _LOG)
    except (StoreOperationBusyError, RuntimeMutationBusyError, AtomicJsonLockTimeout):
        logger.warning("已有运行时变更，跳过本轮依赖修复。", _LOG)
    except Exception as error:
        logger.warning(f"启动依赖检查未完成（{type(error).__name__}）", _LOG)
    finally:
        if batch:
            await _finish_attempts(batch, batch.entries)
