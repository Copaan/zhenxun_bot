from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Awaitable, Callable, Iterable
from contextvars import ContextVar
from dataclasses import dataclass, field
import hashlib
import importlib.util
from pathlib import Path
import re
import sys
from threading import get_ident
import time
from typing import Any
from weakref import ReferenceType, WeakSet, ref

from nonebot.log import logger as nonebot_logger
from nonebot.utils import is_coroutine_callable, run_sync

from zhenxun.utils.atomic_json import read_json_locked, write_json_locked

from .startup import StartupCheckError, startup_coordinator
from .startup_sources import source_stamps, source_unchanged

_INDEX_PATH = Path("data/runtime/startup-load-index-v1.json")
_INDEX_VERSION = 5
_CORE_BUILTINS = {"hooks", "init", "nonebot_store", "web_ui"}
_NATIVE_HOOK_CONCURRENCY = 4
_NATIVE_HOOK_TIMEOUT = 45.0
_NATIVE_HOOK_LAG_ALLOWANCE = 15.0
_LAZY_STARTUP_HOOKS = {
    ("nonebot_plugin_htmlrender", "init"),
}
_PREBIND_HOOK_PREFIXES = (
    "nonebot_plugin_orm",
    "nonebot.drivers",
    "zhenxun.services.db_context",
)
_PRELOAD_MARKERS = {
    b"db_model.add_model": "orm_model",
    b"register_adapter": "adapter_registration",
    b"add_middleware": "fastapi_route",
    b".middleware(": "fastapi_route",
    b"add_exception_handler": "fastapi_route",
}
_ORM_MODEL_CLASS_PATTERN = re.compile(rb"class[ \t]+\w+\([^)]*\bModel\b")
# 导入或 require 库插件的语句，仅出现库名（如字符串常量）不算使用
_LIBRARY_PATTERN = re.compile(
    rb"^[ \t]*(?:from|import)[ \t][^\n]*?\b(nonebot_plugin_orm)\b"
    rb"|require\([ \t]*[\"'](nonebot_plugin_orm)[\"']",
    re.MULTILINE,
)


class _ImportScope:
    """随导入期间创建的任务和回调传递；宿主只持有弱引用。"""

    previous: WeakSet[asyncio.Task]

    def has_new_work(self) -> bool:
        current = asyncio.current_task()
        return any(
            task is not current and task not in self.previous
            for task in asyncio.all_tasks()
        )


_import_scope: ContextVar[_ImportScope] = ContextVar("plugin_import_scope")


def _load_plugin_with_error(
    manager: Any, plugin_id: str
) -> tuple[Any, BaseException | None]:
    """仅提取本次同步导入的异常，并保留 require 吞掉的目标缺包证据。"""
    from nonebot.plugin.manager import PluginManager

    owner = get_ident()
    failure: BaseException | None = None
    nested: ModuleNotFoundError | None = None

    def capture(message: Any) -> None:
        nonlocal failure, nested
        if get_ident() != owner:
            return
        error = getattr(message.record.get("exception"), "value", None)
        if not isinstance(error, BaseException) or not error.__traceback__:
            return
        frame = error.__traceback__.tb_frame
        if frame.f_code is not getattr(PluginManager.load_plugin, "__code__", None):
            return
        args = frame.f_locals
        if args.get("self") is manager and args.get("name") == plugin_id:
            failure = error
        elif isinstance(error, ModuleNotFoundError) and error.name == args.get("name"):
            nested = error
        else:
            nested = None

    sink_id = nonebot_logger.add(capture, level="ERROR", catch=True)
    try:
        result = manager.load_plugin(plugin_id)
    finally:
        nonebot_logger.remove(sink_id)
    if result is not None:
        return result, None
    if isinstance(failure, RuntimeError):
        from .plugin_host.host import _required_plugin, _required_plugin_absent

        module = manager.controlled_modules.get(plugin_id, plugin_id)
        if target := _required_plugin(failure, module):
            if nested and nested.name == target and _required_plugin_absent(target):
                return None, nested
            return None, StartupCheckError(
                "plugin_import_failed",
                f"NoneBot 依赖插件 {target} 加载失败，未确认缺包，请检查其导入日志",
            )
    return result, failure


@dataclass(slots=True)
class PlannedPlugin:
    source: str
    plugin_id: str
    module_name: str
    root: Path
    manager: Any
    phase: str = "runtime_load"
    reasons: set[str] = field(default_factory=set)
    status: str = "pending"
    startup_error: str = ""
    missing_dependency: str | None = field(default=None, init=False)
    """仅记录此次启动导入失败时缺失的外部顶层模块名"""
    import_tasks: WeakSet[asyncio.Task] | None = field(
        default=None, init=False, repr=False
    )
    import_scope: ReferenceType[_ImportScope] | None = field(
        default=None, init=False, repr=False
    )
    duration_ms: float | None = None
    source_digest: str = ""
    """源码文件路径与状态的摘要"""
    imports: set[str] | None = None
    """源码导入或 require 的模块，未解析时为 None"""
    _dependencies: set[str] | None = field(default=None, repr=False)

    def source_unchanged(self) -> bool:
        """只复核目标插件，沿用启动扫描的路径、大小和修改时间摘要。"""
        return source_unchanged(self.root, self.source_digest)

    @property
    def dependencies(self) -> set[str]:
        """插件源码导入或 require 的其他插件 id"""
        if self._dependencies is None:
            self._dependencies = startup_load_planner.dependencies_of(self)
        return self._dependencies


@dataclass(slots=True)
class NativeHook:
    owner: str
    func: Callable[..., Any]
    hook_type: str


async def _wait_native_hook(call: Awaitable[Any]) -> None:
    """按钩子独立计时，有限补偿事件循环被同步工作占用的时间。"""
    task = asyncio.ensure_future(call)
    loop = asyncio.get_running_loop()
    remaining = _NATIVE_HOOK_TIMEOUT
    deadline = loop.time() + remaining + _NATIVE_HOOK_LAG_ALLOWANCE
    try:
        while not task.done():
            started = loop.time()
            interval = min(1.0, remaining, deadline - started)
            if interval <= 0:
                raise asyncio.TimeoutError
            await asyncio.wait({task}, timeout=interval)
            # 正常的网络、文件等待计入预算，只豁免定时器本身晚唤醒的部分。
            remaining -= interval
        task.result()
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


class StartupLoadPlanner:
    def __init__(self) -> None:
        self.entries: dict[str, PlannedPlugin] = {}
        self.order: list[str] = []
        self._native_hooks: list[NativeHook] = []
        self.failed_plugins: set[str] = set()
        self.fingerprint = ""
        self.prepared = False
        self._stamps: dict[str, tuple[int, int]] = {}
        self._model_hashes: dict[str, str] = {}
        self._libraries: set[str] = set()
        self._entry_libraries: dict[str, set[str]] = {}

    def reset(self) -> None:
        self.entries.clear()
        self.order.clear()
        self._native_hooks.clear()
        self.failed_plugins.clear()
        self.fingerprint = ""
        self.prepared = False
        self._stamps.clear()
        self._model_hashes.clear()
        self._libraries.clear()
        self._entry_libraries.clear()

    def prepare(self, roots: Iterable[tuple[str, Path]]) -> None:
        """登记各来源的插件，并划分 HTTP 绑定前预载与运行期加载

        核心内置插件、声明 ORM 模型、注册适配器或中间件的插件，
        以及上次启动时被发现需要提前加载的插件在 HTTP 绑定前加载。
        源码文件 mtime 与大小未变化时复用上次扫描结果，避免重复全量读取。

        参数:
            roots: 插件来源与目录
        """
        from nonebot.plugin import _managers
        from nonebot.plugin.manager import PluginManager

        self.reset()
        cached = read_json_locked(_INDEX_PATH, {}, quarantine_corrupt=True)
        if cached.get("version") != _INDEX_VERSION:
            cached = {}
        learned = cached.get("critical", {})
        known_imports = cached.get("imports", {})
        scan_cache = cached.get("scan_cache", {})
        digest = hashlib.sha256()
        from zhenxun.services.nonebot_store.storage import load_manifest

        paused = set(load_manifest().get("paused_plugins", []))
        for source, raw_root in roots:
            root = raw_root.resolve()
            if not root.is_dir():
                continue
            manager = PluginManager(search_path=[str(root)])
            _managers.append(manager)
            for plugin_id, module_name in sorted(manager.controlled_modules.items()):
                plugin_root = self._source_path(module_name, root)
                if plugin_root is None:
                    continue
                entry = PlannedPlugin(
                    source=source,
                    plugin_id=plugin_id,
                    module_name=module_name,
                    root=plugin_root,
                    manager=manager,
                )
                if source != "builtin" and plugin_id in paused:
                    entry.status = "unloaded"
                self._scan(entry, digest, cached_entry=scan_cache.get(plugin_id))
                known = known_imports.get(plugin_id) or {}
                if known.get("digest") == entry.source_digest:
                    entry.imports = set(known.get("modules", []))
                if reason := learned.get(plugin_id):
                    entry.reasons.add(str(reason))
                if source == "builtin" and plugin_id in _CORE_BUILTINS:
                    entry.reasons.add("core_builtin")
                if entry.reasons:
                    entry.phase = "critical_preload"
                digest.update(f"{plugin_id}:{entry.phase}".encode())
                self.entries[plugin_id] = entry
                self.order.append(plugin_id)
        self.fingerprint = digest.hexdigest()
        self.prepared = True
        self._persist_index(cached)
        startup_coordinator.set_load_plan(self)

    @staticmethod
    def _source_path(module_name: str, root: Path) -> Path | None:
        leaf = module_name.rsplit(".", 1)[-1]
        package = root / leaf
        if (package / "__init__.py").is_file():
            return package.resolve()
        module = root / f"{leaf}.py"
        return module.resolve() if module.is_file() else None

    def _scan(
        self,
        entry: PlannedPlugin,
        digest: Any,
        *,
        cached_entry: dict[str, Any] | None = None,
    ) -> None:
        """按源码标记判断插件是否需要在 HTTP 绑定前加载，并记录文件状态

        文件大小与修改时间摘要命中缓存时直接复用标记结果，跳过字节读取。

        参数:
            entry: 插件加载项
            digest: 插件集合指纹
            cached_entry: 上次持久化的单插件扫描缓存
        """
        source_digest = hashlib.sha256()
        readable_files: list[Path] = []
        for path, stamp, signature in source_stamps(entry.root):
            self._stamps[str(path)] = stamp
            digest.update(signature)
            source_digest.update(signature)
            readable_files.append(path)
        entry.source_digest = source_digest.hexdigest()

        if (
            isinstance(cached_entry, dict)
            and cached_entry.get("digest") == entry.source_digest
        ):
            cached_reasons = {
                str(r) for r in cached_entry.get("reasons", []) if isinstance(r, str)
            }
            cached_libs = {
                str(lib)
                for lib in cached_entry.get("libraries", [])
                if isinstance(lib, str)
            }
            entry.reasons.update(cached_reasons)
            self._entry_libraries[entry.plugin_id] = cached_libs
            self._libraries.update(cached_libs)
            return

        entry_libs: set[str] = set()
        for path in readable_files:
            try:
                data = path.read_bytes()
            except OSError:
                continue
            entry.reasons.update(
                reason for marker, reason in _PRELOAD_MARKERS.items() if marker in data
            )
            if (
                b"tortoise" in data or b"db_context" in data
            ) and _ORM_MODEL_CLASS_PATTERN.search(data):
                entry.reasons.add("orm_model")
            libraries = {
                (match[1] or match[2]).decode()
                for match in _LIBRARY_PATTERN.finditer(data)
            }
            if "nonebot_plugin_orm" in libraries:
                entry.reasons.add("nonebot_plugin_orm")
            entry_libs.update(libraries)
        self._entry_libraries[entry.plugin_id] = entry_libs
        self._libraries.update(entry_libs)

    def dependencies_of(self, entry: PlannedPlugin) -> set[str]:
        """解析插件源码导入或 require 的其他插件

        首次需要时一次解析全部未缓存导入的插件，并写入启动索引供下次启动复用。

        参数:
            entry: 插件加载项

        返回:
            set[str]: 插件 id
        """
        from zhenxun.services.plugin_host import plugin_host

        if entry.imports is None:
            for item in self.entries.values():
                if item.imports is None:
                    item.imports = plugin_host.classifier.source_imports(
                        item.module_name, item.root
                    )
            self._persist_index()
        module_to_id = {
            item.module_name: plugin_id for plugin_id, item in self.entries.items()
        }
        resolved: set[str] = set()
        for imported in entry.imports or ():
            candidate = imported
            while candidate:
                owner = module_to_id.get(candidate) or (
                    candidate if candidate in self.entries else None
                )
                if owner:
                    resolved.add(owner)
                    break
                candidate = candidate.rpartition(".")[0]
        return resolved - {entry.plugin_id}

    def startup_stamp(self, path: Path) -> tuple[int, int] | None:
        """启动时记录的源码文件大小与修改时间

        参数:
            path: 源码文件

        返回:
            tuple[int, int] | None: 文件状态，未记录时为 None
        """
        return self._stamps.get(str(path))

    def startup_model_hash(self, module_name: str) -> str | None:
        """启动时记录的 ORM 模型模块内容哈希

        参数:
            module_name: 模型模块名

        返回:
            str | None: SHA-256 十六进制摘要，未记录时为 None
        """
        return self._model_hashes.get(module_name)

    def _record_entry_model_hashes(self, module_name: str) -> None:
        """记录插件已加载 Tortoise 模型模块的源码内容哈希"""
        from tortoise.models import Model

        prefix = f"{module_name}."
        for name, mod in list(sys.modules.items()):
            if name != module_name and not name.startswith(prefix):
                continue
            if mod is None or name in self._model_hashes:
                continue
            file = getattr(mod, "__file__", None)
            if not file or not any(
                isinstance(value, type)
                and issubclass(value, Model)
                and value.__module__ == name
                for value in list(vars(mod).values())
            ):
                continue
            try:
                self._model_hashes[name] = hashlib.sha256(
                    Path(file).read_bytes()
                ).hexdigest()
            except OSError:
                continue

    def load_critical(self, *, management_only: bool = False) -> None:
        for plugin_id in self.order:
            entry = self.entries[plugin_id]
            if management_only and "core_builtin" not in entry.reasons:
                continue
            if entry.phase == "critical_preload":
                self._load_entry(entry)

    def prepare_library_plugins(self) -> None:
        """在外部插件执行前注册库插件

        localstore 总是预加载，避免插件直接导入后 NoneBot 不再视其为插件；
        ORM 仅在有插件使用时预加载。
        """
        import nonebot

        for library in ("nonebot_plugin_localstore", "nonebot_plugin_orm"):
            if importlib.util.find_spec(library) is None:
                continue
            if library == "nonebot_plugin_orm" and library not in self._libraries:
                continue
            try:
                nonebot.require(library)
            except Exception as error:
                nonebot_logger.opt(exception=error).error(
                    f"核心依赖插件预加载失败: {library} ({type(error).__name__})"
                )

    async def load_runtime(self) -> None:
        for plugin_id in self.order:
            entry = self.entries[plugin_id]
            if entry.phase == "runtime_load":
                self._load_entry(entry)
                await asyncio.sleep(0)
        await self._run_native_hooks()

    def _load_entry(self, entry: PlannedPlugin) -> None:
        if entry.status != "pending":
            return
        driver = __import__("nonebot").get_driver()
        before_startup = set(driver._lifespan._startup_funcs)
        before_ready = set(driver._lifespan._ready_funcs)
        before_models: list[str] = []
        before_adapters = dict(getattr(driver, "_adapters", {}))
        before_tasks = None
        if entry.phase == "runtime_load":
            from zhenxun.configs.config import BotConfig
            from zhenxun.services.db_context.config import db_model

            before_models = list(db_model.models)
            if entry.source == "source" and BotConfig.auto_install_plugin_dependencies:
                before_tasks = asyncio.all_tasks()
        startup_coordinator.begin_operation(
            f"plugin_import:{entry.plugin_id}",
            "worker" if entry.phase == "critical_preload" else "runtime",
            plugin_id=entry.plugin_id,
            phase=entry.phase,
        )
        started = time.monotonic()
        # 子任务即使只运行第三方库代码，仍会继承导入上下文。不能依赖父任务存活。
        token = _import_scope.set(_ImportScope()) if before_tasks is not None else None
        try:
            result, import_error = _load_plugin_with_error(
                entry.manager, entry.plugin_id
            )
            if result is None and token is not None and before_tasks is not None:
                # 仅对确实派生任务的失败导入保留证据，日志等也可能复制上下文。
                spawned = asyncio.all_tasks() - before_tasks
                if spawned:
                    entry.import_tasks = WeakSet(spawned)
                    _import_scope.get().previous = WeakSet(before_tasks)
                    entry.import_scope = ref(_import_scope.get())
        finally:
            if token is not None:
                _import_scope.reset(token)
        entry.missing_dependency = None
        entry.duration_ms = round((time.monotonic() - started) * 1000, 2)
        entry.status = "loaded" if result is not None else "failed"
        if result is None:
            from zhenxun.services.plugin_host.host import purge_failed_import

            purge_failed_import(entry.module_name)
            self.mark_failed(
                entry.plugin_id, "plugin_import_failed", error=import_error
            )
            if self.is_core_plugin(entry.plugin_id):
                raise RuntimeError(f"core_plugin_import_failed:{entry.plugin_id}")
        elif entry.phase == "runtime_load":
            from zhenxun.services.db_context.config import db_model

            classification_miss = None
            if set(db_model.models) - set(before_models):
                classification_miss = "classification_miss:orm_model"
            elif dict(getattr(driver, "_adapters", {})) != before_adapters:
                classification_miss = "classification_miss:adapter_registration"
            if classification_miss:
                self._handle_classification_miss(entry, classification_miss)
                result = None
        if result is not None and "orm_model" in entry.reasons:
            self._record_entry_model_hashes(entry.module_name)
        self._capture_native_hooks(
            entry,
            driver,
            before_startup,
            before_ready,
        )
        startup_coordinator.record_operation(
            f"plugin_import:{entry.plugin_id}",
            "worker" if entry.phase == "critical_preload" else "runtime",
            "completed" if result is not None else "failed",
            entry.duration_ms,
            error_code=None if result is not None else "plugin_import_failed",
            details={"plugin_id": entry.plugin_id, "phase": entry.phase},
        )

    def _handle_classification_miss(self, entry: PlannedPlugin, reason: str) -> None:
        """插件需要在 HTTP 绑定前加载却被分到运行期：停用并登记重启

        参数:
            entry: 插件加载项
            reason: 遗漏原因
        """
        from zhenxun.services.plugin_host.host import plugin_host

        entry.reasons.add(reason)
        self.mark_failed(entry.plugin_id, reason)
        self._persist_index()
        plugin_host.pending_restart.add("plugin_classification_miss")
        nonebot_logger.warning(
            f"插件 {entry.plugin_id} 需要在启动早期加载（{reason}），"
            "已暂停使用，重启后生效"
        )

    def _capture_native_hooks(
        self,
        entry: PlannedPlugin,
        driver: Any,
        before_startup: set[Callable[..., Any]],
        before_ready: set[Callable[..., Any]],
    ) -> None:
        force_prebind = bool(entry.reasons & {"adapter_registration", "fastapi_route"})
        for hook_type, registry, previous in (
            ("startup", driver._lifespan._startup_funcs, before_startup),
            ("ready", driver._lifespan._ready_funcs, before_ready),
        ):
            for func in list(registry):
                if func in previous:
                    continue
                module = str(getattr(func, "__module__", ""))
                func_name = str(getattr(func, "__name__", ""))
                if (
                    hook_type == "startup"
                    and (module, func_name) in _LAZY_STARTUP_HOOKS
                ):
                    registry.remove(func)
                    continue
                if (
                    hook_type == "startup"
                    and func_name == "_run_tests"
                    and module.startswith("nonebot_plugin_alconna")
                    and not getattr(getattr(func, "__self__", None), "_tests", None)
                ):
                    registry.remove(func)
                    continue
                if force_prebind or module.startswith(_PREBIND_HOOK_PREFIXES):
                    continue
                registry.remove(func)
                self._native_hooks.append(
                    NativeHook(owner=entry.plugin_id, func=func, hook_type=hook_type)
                )

    async def _run_native_hooks(self) -> None:
        """分批并发执行插件原生 startup 与 ready 钩子，带并发上限与单钩子超时保护"""
        semaphore = asyncio.Semaphore(_NATIVE_HOOK_CONCURRENCY)

        async def _execute_one(hook: NativeHook) -> None:
            if hook.owner in self.failed_plugins:
                return
            name = (
                f"native_{hook.hook_type}:{hook.owner}:"
                f"{getattr(hook.func, '__name__', '?')}"
            )
            async with semaphore:
                if hook.owner in self.failed_plugins:
                    return
                startup_coordinator.begin_operation(
                    name, "runtime", plugin_id=hook.owner
                )
                started = time.monotonic()
                state = "completed"
                error_code = None
                try:
                    call = (
                        hook.func()
                        if is_coroutine_callable(hook.func)
                        else run_sync(hook.func)()
                    )
                    await _wait_native_hook(call)
                    if hook.owner in self.failed_plugins:
                        state = "failed"
                        error_code = "plugin_lifecycle_failed"
                except Exception as error:
                    state = "failed"
                    error_code = f"plugin_startup_hook_failed:{type(error).__name__}"
                    self.mark_failed(hook.owner, error_code, error=error)
                startup_coordinator.record_operation(
                    name,
                    "runtime",
                    state,
                    (time.monotonic() - started) * 1000,
                    error_code=error_code,
                    details={"plugin_id": hook.owner, "hook_type": hook.hook_type},
                )

        # NoneBot completes the startup phase before invoking ready callbacks.
        for phase_type in ("startup", "ready"):
            batch = [h for h in self._native_hooks if h.hook_type == phase_type]
            if batch:
                await asyncio.gather(*(_execute_one(hook) for hook in batch))

    def summary(self) -> dict[str, Any]:
        counts = defaultdict(int)
        status_counts = {"loaded": 0, "failed": 0, "pending": 0, "unloaded": 0}
        completed = 0
        for entry in self.entries.values():
            counts[entry.phase] += 1
            completed += int(entry.status in {"loaded", "failed"})
            state = (
                "failed"
                if entry.plugin_id in self.failed_plugins or entry.status == "failed"
                else entry.status
                if entry.status in {"loaded", "unloaded"}
                else "pending"
            )
            status_counts[state] += 1
        return {
            "fingerprint": self.fingerprint,
            "counts": dict(counts),
            "status_counts": status_counts,
            "total": len(self.entries),
            "completed": completed,
            "failed_plugins": sorted(self.failed_plugins),
        }

    def owner_for_module(self, module_name: str) -> str | None:
        best: tuple[int, str] | None = None
        for plugin_id, entry in self.entries.items():
            if module_name == entry.module_name or module_name.startswith(
                f"{entry.module_name}."
            ):
                candidate = (len(entry.module_name), plugin_id)
                if best is None or candidate[0] > best[0]:
                    best = candidate
        return best[1] if best else None

    def plugin_available(self, module_name: str) -> bool:
        owner = self.owner_for_module(module_name)
        if owner in self.failed_plugins or module_name in self.failed_plugins:
            return False
        if owner is not None and self.entries[owner].status != "loaded":
            return False
        return not any(
            module_name == entry.module_name
            or module_name.startswith(f"{entry.module_name}.")
            for plugin_id, entry in self.entries.items()
            if plugin_id in self.failed_plugins
        )

    def mark_failed(
        self,
        plugin_id: str,
        error_code: str,
        *,
        error: BaseException | None = None,
    ) -> None:
        self.failed_plugins.add(plugin_id)
        entry = self.entries.get(plugin_id)
        if entry is not None:
            entry.status = "failed"
            entry.startup_error = error_code
            entry.missing_dependency = None
            if (
                entry.source == "source"
                and error_code == "plugin_import_failed"
                and isinstance(error, ModuleNotFoundError)
            ):
                from zhenxun.services.plugin_host.host import _missing_dependency

                name = _missing_dependency(error, entry.module_name)
                if (
                    name
                    and name.isidentifier()
                    and name != entry.plugin_id
                    and name not in sys.stdlib_module_names
                ):
                    entry.missing_dependency = name
        startup_coordinator.record_error(
            "runtime",
            error_code,
            source_type="plugin",
            source_id=plugin_id,
            display_name=plugin_id,
            error=error,
        )

    def commit_runtime_recovery(
        self,
        module_names: set[str],
        *,
        plugin_ids: set[str] | None = None,
    ) -> None:
        """热重载成功后恢复插件可用状态并清除其降级原因

        参数:
            module_names: 重新加载的模块
            plugin_ids: 重新加载的插件 id
        """
        owners = {
            owner for name in module_names if (owner := self.owner_for_module(name))
        } | (plugin_ids or set())
        for owner in owners:
            self.failed_plugins.discard(owner)
            if entry := self.entries.get(owner):
                entry.status = "loaded"
                entry.startup_error = ""
                entry.missing_dependency = None
        self.failed_plugins.difference_update(module_names)
        startup_coordinator.clear_plugin_failures(owners)

    def is_core_plugin(self, plugin_id: str) -> bool:
        entry = self.entries.get(plugin_id)
        return bool(entry and entry.source == "builtin" and plugin_id in _CORE_BUILTINS)

    def _persist_index(self, previous: dict[str, Any] | None = None) -> None:
        """记录需要在 HTTP 绑定前加载的插件与各插件的导入，内容未变化时跳过

        参数:
            previous: 启动时读到的旧记录
        """
        payload = {
            "version": _INDEX_VERSION,
            "critical": {
                plugin_id: reason
                for plugin_id, entry in self.entries.items()
                for reason in sorted(entry.reasons)
                if reason.startswith("classification_miss")
            },
            "imports": {
                plugin_id: {
                    "digest": entry.source_digest,
                    "modules": sorted(entry.imports),
                }
                for plugin_id, entry in self.entries.items()
                if entry.imports is not None
            },
            "scan_cache": {
                plugin_id: {
                    "digest": entry.source_digest,
                    "reasons": sorted(
                        r
                        for r in entry.reasons
                        if r != "core_builtin"
                        and not r.startswith("classification_miss")
                    ),
                    "libraries": sorted(self._entry_libraries.get(plugin_id, ())),
                }
                for plugin_id, entry in self.entries.items()
                if entry.source_digest
            },
        }
        if payload != previous:
            write_json_locked(_INDEX_PATH, payload)


startup_load_planner = StartupLoadPlanner()

__all__ = ["PlannedPlugin", "StartupLoadPlanner", "startup_load_planner"]
