from __future__ import annotations

from collections import Counter
from collections.abc import Collection, Iterable
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from functools import wraps
import hashlib
import json
from typing import Any, Literal

import nonebot
from tortoise.backends.base.client import BaseDBAsyncClient
from tortoise.expressions import F
from tortoise.transactions import in_transaction

from zhenxun.models.bot_console import BotConsole
from zhenxun.models.plugin_info import PluginInfo
from zhenxun.models.plugin_policy import BotPluginPolicyBinding, PluginPolicy
from zhenxun.models.task_info import TaskInfo
from zhenxun.services.cache.runtime_cache import BotMemoryCache
from zhenxun.services.db_context.write import current_connection, defer
from zhenxun.services.log import logger
from zhenxun.services.runtime_mutation import runtime_mutation_coordinator
from zhenxun.utils.enum import BlockType, PluginType
from zhenxun.utils.platform import PlatformUtils

FeatureKind = Literal["plugins", "tasks"]
CatalogModules = tuple[set[str], set[str]]
_MANAGED_PLUGIN_TYPES = {
    PluginType.NORMAL,
    PluginType.DEPENDANT,
    PluginType.ADMIN,
    PluginType.SUPERUSER,
    PluginType.SUPER_AND_ADMIN,
}


class PluginPolicyError(ValueError):
    code = "plugin_policy_invalid"

    def __init__(self, message: str, *, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.details = details or {}


class PluginPolicyNotReady(PluginPolicyError):
    code = "plugin_policy_not_ready"


class PluginPolicyConflict(PluginPolicyError):
    code = "plugin_policy_revision_conflict"


class PluginPolicyNotFound(PluginPolicyError):
    code = "plugin_policy_not_found"


class PluginPolicyInUse(PluginPolicyError):
    code = "plugin_policy_in_use"


def _normalize_modules(values: Iterable[str] | None) -> list[str]:
    return sorted({str(value).strip() for value in values or [] if str(value).strip()})


def _decode_modules(value: str | None) -> list[str]:
    return _normalize_modules(BotConsole.convert_module_format(value or ""))


def _module_set(obj: Any, name: str) -> Collection[str]:
    """读取模块列表字段，运行态快照优先使用预解析的集合

    参数:
        obj: 模型或运行态快照
        name: 字段名

    返回:
        Collection[str]: 模块集合
    """
    parsed = getattr(obj, f"{name}_set", None)
    if parsed is not None:
        return parsed
    return _decode_modules(getattr(obj, name, ""))


def _module_identity(owner: str) -> str:
    """去掉插件 id 或模块名的插件包前缀

    参数:
        owner: 插件 id 或模块名

    返回:
        str: 插件标识
    """
    value = owner.split(":", 1)[0]
    for prefix in ("zhenxun.plugins.", "zhenxun.builtin_plugins."):
        if value.startswith(prefix):
            return value[len(prefix) :]
    return value


def _encode_modules(values: Iterable[str]) -> str:
    return str(BotConsole.convert_module_format(_normalize_modules(values)))


def _revision(payload: dict[str, Any]) -> str:
    content = json.dumps(
        payload, ensure_ascii=True, sort_keys=True, separators=(",", ":")
    )
    return hashlib.sha256(content.encode()).hexdigest()


@asynccontextmanager
async def policy_transaction():
    from zhenxun.services.db_context.write import (
        current_connection,
        in_write_transaction,
    )

    if in_write_transaction():
        connection = current_connection()
        try:
            yield connection
        except BaseException:
            if not connection._finalized:
                await connection.rollback()
            raise
    else:
        async with in_transaction() as connection:
            yield connection


def _policy_transaction(method):
    @wraps(method)
    async def wrapped(self, *args, **kwargs):
        # Management operations can affect shared templates and multiple bots.
        # Lock in one order before checking revisions, including nested imports.
        async with runtime_mutation_coordinator.operation("plugin_policy_write"):
            async with policy_transaction() as connection:
                await (
                    PluginPolicy.all()
                    .using_db(connection)
                    .select_for_update()
                    .order_by("id")
                )
                await (
                    BotConsole.all()
                    .using_db(connection)
                    .select_for_update()
                    .order_by("id")
                )
                result = await method(self, *args, **kwargs)
            if isinstance(result, dict):
                result["publication_pending"] = bool(BotMemoryCache._publication_failed)
            return result

    return wrapped


def plugin_block_type(status: bool, block_type: BlockType | None) -> BlockType | None:
    """将历史启停字段按实际场景限制映射为四种可用范围。"""
    if block_type in {BlockType.PRIVATE, BlockType.GROUP}:
        return block_type
    return None if status else BlockType.ALL


def scene_global_state(
    status: bool, block_type: BlockType | None, scene: BlockType, enabled: bool
) -> tuple[bool, BlockType | None]:
    """按群聊/私聊两个场景开关计算新的全局状态

    参数:
        status: 当前全局开关
        block_type: 当前全局禁用范围
        scene: 本次操作的场景，ALL 表示群聊和私聊
        enabled: 允许或禁止该场景

    返回:
        tuple[bool, BlockType | None]: 新的全局开关与禁用范围
    """
    all_off = not status and block_type in {None, BlockType.ALL}
    group_ok = not all_off and block_type != BlockType.GROUP
    private_ok = not all_off and block_type != BlockType.PRIVATE
    if scene in {BlockType.ALL, BlockType.GROUP}:
        group_ok = enabled
    if scene in {BlockType.ALL, BlockType.PRIVATE}:
        private_ok = enabled
    if group_ok and private_ok:
        return True, None
    if not group_ok and not private_ok:
        return False, BlockType.ALL
    return True, BlockType.PRIVATE if group_ok else BlockType.GROUP


def block_reasons(
    module: str,
    *,
    load_status: bool,
    status: bool,
    block_type: Any,
    private: bool | None,
    account: Collection[str] = (),
    forced: Collection[str] = (),
    local: Collection[str] = (),
    super_group: bool = False,
    bot_enabled: bool = True,
) -> list[str]:
    """按统一顺序列出插件/被动技能不可用的原因

    参数:
        module: 模块名
        load_status: 是否已加载
        status: 全局开关
        block_type: 全局禁用范围，ALL/GROUP/PRIVATE 或空
        private: 私聊为 True，群聊为 False，账号层不区分场景时为 None
        account: 账号禁用的模块
        forced: 超级管理员在当前场景禁用的模块
        local: 当前场景禁用的模块
        super_group: 当前群是否为超级群，超级群不受全局关闭影响
        bot_enabled: 账号的全局开关是否开启

    返回:
        list[str]: 不可用原因，为空表示可用
    """
    block_type = getattr(block_type, "value", block_type)
    reasons = []
    if not load_status:
        reasons.append("not_loaded")
    if not bot_enabled:
        reasons.append("bot_disabled")
    if not status and block_type in {None, "ALL"}:
        if not (super_group and block_type == "ALL"):
            reasons.append("global_disabled")
    elif private is True and block_type == "PRIVATE":
        reasons.append("global_private_disabled")
    elif private is False and block_type == "GROUP":
        reasons.append("global_group_disabled")
    if module in account:
        reasons.append("account_disabled")
    if module in forced:
        reasons.append("administrator_disabled")
    if module in local:
        reasons.append("private_disabled" if private else "group_disabled")
    return reasons


def _parents(plugin, by_path):
    """沿注册时记录的父模块路径回溯，按 NoneBot 插件 ID 从根到叶排列。"""
    parents = []
    seen = {plugin.module_path}
    while plugin.parent and plugin.parent not in seen:
        parent = by_path.get(plugin.parent)
        if not parent:
            return []
        seen.add(parent.module_path)
        parents.append(parent)
        plugin = parent
    return list(reversed(parents)) if not plugin.parent else []


def _plugin_constraints(plugin, by_path):
    """普通成员的权限与父级限制，独立于各层开关。"""
    constraints = []
    parents = _parents(plugin, by_path)
    if plugin.parent and not parents:
        constraints.append({"code": "parent_unknown"})
    for parent in parents:
        # owner_blocked 对冒号分隔的 ID 只检查根插件全局开关。
        if (
            parent is parents[0]
            and not parent.status
            and parent.block_type in {None, BlockType.ALL}
        ):
            constraints.append(
                {
                    "code": "parent_disabled",
                    "module": parent.module,
                    "super_group_exempt": parent.block_type == BlockType.ALL,
                }
            )
        if parent.limit_superuser:
            constraints.append({"code": "parent_superuser", "module": parent.module})
    if plugin.plugin_type == PluginType.SUPERUSER:
        constraints.append({"code": "builtin_superuser"})
    if plugin.limit_superuser:
        constraints.append({"code": "superuser_required"})
    if (plugin.admin_level or 0) > 0:
        constraints.append({"code": "admin_required"})
    return constraints


def _scene_constraints(item, *, group, private, super_group, qq_api):
    """补充当前场景可核对的限制，不改变通用开关决策和运行时授权。"""
    constraints = [
        reason
        for reason in item.get("constraints", ())
        if not (super_group and reason.get("super_group_exempt"))
    ]
    task = item.get("feature_type") == "TASK"
    if task and qq_api:
        constraints.append({"code": "qq_api_task_speech"})
    if private is False:
        if group is None:
            constraints.append({"code": "group_unknown"})
        elif group["level"] < 0:
            constraints.append({"code": "group_blacklisted"})
        elif not task:
            if not group["status"]:
                constraints.append({"code": "group_sleeping"})
            if item.get("level", 0) > group["level"]:
                constraints.append(
                    {
                        "code": "group_level_low",
                        "required": item["level"],
                        "current": group["level"],
                    }
                )
    return constraints


class PluginPolicyService:
    @staticmethod
    def availability(
        profile,
        bot,
        group,
        *,
        bot_id,
        platform_scope,
        group_id=None,
        channel_id=None,
        is_superuser=False,
        task=False,
    ):
        """判断插件/被动技能在当前场景是否可用，超级用户只受未加载与账号禁用限制

        参数:
            profile: 插件或被动技能快照
            bot: 账号快照
            group: 旧群资料快照
            bot_id: 账号
            platform_scope: 平台范围
            group_id: 群号，私聊为空
            channel_id: 频道
            is_superuser: 是否为超级用户
            task: 是否为被动技能

        返回:
            str | None: 第一个不可用原因，可用时为 None
        """
        from zhenxun.services.bot_group_policy import bot_group_policy_service as scoped

        if not task and not is_superuser and getattr(profile, "limit_superuser", False):
            return "superuser_required"
        kind = "tasks" if task else "plugins"
        forced, local = scoped.scene_blocks(
            bot_id,
            platform_scope,
            group_id,
            channel_id,
            task=task,
        )
        reasons = block_reasons(
            profile.module,
            load_status=getattr(profile, "load_status", True),
            status=profile.status,
            block_type=getattr(profile, "block_type", None),
            private=not group_id,
            account=_module_set(bot, f"block_{kind}") if bot is not None else (),
            forced=forced,
            local=local,
            super_group=bool(group is not None and getattr(group, "is_super", False)),
        )
        if not task and is_superuser:
            reasons = [
                reason
                for reason in reasons
                if reason in {"not_loaded", "account_disabled"}
            ]
        return reasons[0] if reasons else None

    @staticmethod
    def global_disabled_rows() -> list[tuple[str, Any]]:
        """全局关闭的插件

        返回:
            list[tuple[str, Any]]: 模块名与插件信息

        异常:
            PluginPolicyNotReady: 插件策略尚未就绪
        """
        from zhenxun.services.cache.runtime_cache import PluginInfoMemoryCache
        from zhenxun.services.cache.runtime_sync import RuntimeCacheMutation
        from zhenxun.services.db_context.write import CacheUnavailable

        try:
            RuntimeCacheMutation.require_fresh(PluginInfoMemoryCache)
        except CacheUnavailable as error:
            raise PluginPolicyNotReady("插件策略尚未就绪") from error
        if not PluginInfoMemoryCache.is_loaded():
            raise PluginPolicyNotReady("插件策略尚未就绪")
        return [
            (module, row)
            for module, row in PluginInfoMemoryCache._by_module.items()
            if not row.status
            and getattr(row.block_type, "value", row.block_type)
            not in {"GROUP", "PRIVATE"}
        ]

    def owner_blocked(
        self, owner: str | None, *, super_group: bool = False, is_superuser=False
    ) -> bool:
        """检查所属插件的全局开关及上级插件的仅限超级用户设置

        超级群不受全部关闭影响，超级用户豁免规则同 availability。

        参数:
            owner: 插件 id 或模块
            super_group: 当前群是否为超级群
            is_superuser: 是否为超级用户

        返回:
            bool: 是否不可用

        异常:
            PluginPolicyNotReady: 插件策略尚未就绪
        """
        disabled = self.global_disabled_rows()
        if not owner or is_superuser:
            return False
        identity = _module_identity(owner)
        # 子插件的权限快照不含父插件设置，按 NoneBot 的父级标识补查。
        if ":" in owner or "." in identity:
            from zhenxun.services.cache.runtime_cache import PluginInfoMemoryCache

            parts = owner.split(":") if ":" in owner else identity.split(".")
            for name in parts[:-1]:
                parent = PluginInfoMemoryCache.peek_by_module(name)
                if parent and parent.limit_superuser:
                    return True
        for module, row in disabled:
            name = _module_identity(module)
            if identity != name and not identity.startswith(f"{name}."):
                continue
            block_type = getattr(row.block_type, "value", row.block_type)
            if super_group and block_type == "ALL":
                continue
            return True
        return False

    async def global_state(self, *, task=False, for_export=False):
        model = TaskInfo if task else PluginInfo
        rows = await model.all().order_by("module")
        if for_export:
            self._unique_rows(rows)
        return self._global_snapshot(rows, task=task)

    @staticmethod
    def _unique_rows(rows):
        """V1 文档只按模块标识索引，禁止有损覆盖同名行。"""
        indexed = {row.module: row for row in rows}
        if len(indexed) != len(rows):
            duplicates = Counter(row.module for row in rows)
            module = next(key for key, count in duplicates.items() if count > 1)
            raise PluginPolicyError(f"模块标识不唯一：{module}，请先处理同名记录")
        return indexed

    @staticmethod
    def _global_snapshot(rows, *, task):
        """从同一批记录计算全局修订和开关，写入时复用已加锁的行。"""
        values = {
            row.module: {
                "status": row.status,
                "block_type": getattr(row, "block_type", None),
                "default_status": row.default_status,
            }
            for row in rows
        }
        return {
            "revision": _revision(
                {
                    "values": values,
                    "versions": {str(row.id): row.policy_revision for row in rows},
                }
            ),
            "tasks" if task else "plugins": values,
            "switches": {
                key: plugin_block_type(value["status"], value["block_type"])
                != BlockType.ALL
                for key, value in values.items()
            },
        }

    @staticmethod
    def global_publication_pending(*, task=False) -> bool:
        """全局设置是否已写入但对应的运行态仍待核验。"""
        from zhenxun.services.cache.runtime_cache import (
            PluginInfoMemoryCache,
            TaskInfoMemoryCache,
        )

        cache = TaskInfoMemoryCache if task else PluginInfoMemoryCache
        return bool(cache._publication_failed)

    @staticmethod
    def _global_readonly(row, task: bool) -> str:
        """全局启停不可用的原因；新群默认不要求先加载代码。"""
        if not task:
            from zhenxun.services.plugin_host import plugin_host
            from zhenxun.services.startup_load import startup_load_planner

            path = row.module_path or row.module
            if plugin_host.is_parked(path):
                return "已停止加载，请先在已安装插件中恢复"
            if not startup_load_planner.plugin_available(path):
                return "插件尚未成功加载，请先检查加载状态"
        return "" if row.load_status else "未加载，暂不能切换全局状态"

    @classmethod
    def _selected_rows(cls, rows, modules, *, task, default):
        """检查整批模块身份，歧义或不可编辑时不写入任何一项。"""
        if not modules:
            raise PluginPolicyError("请选择要修改的功能")
        matches = [row for row in rows if row.module in modules]
        if {row.module for row in matches} != modules:
            raise PluginPolicyNotFound("所选功能已变化，请刷新后重试")
        if len(matches) != len(modules):
            raise PluginPolicyError("模块标识不唯一，无法批量修改")
        for row in matches:
            if not task and (
                row.plugin_type in {PluginType.HIDDEN, PluginType.PARENT}
                or (default and row.plugin_type not in _MANAGED_PLUGIN_TYPES)
            ):
                raise PluginPolicyError("所选插件不支持此操作")
            if not default and (reason := cls._global_readonly(row, task)):
                raise PluginPolicyError(f"{row.name}：{reason}")
        return matches

    async def set_global(
        self,
        module: str | frozenset[str] | None,
        enabled,
        *,
        block_type=None,
        expected_revision=None,
        task=False,
        default=False,
        set_range=False,
    ):
        """设置插件或被动任务的全局开关

        参数:
            module: 单个模块名、同类功能集合，或 None 表示全部
            enabled: 是否启用
            block_type: 禁用类型，为空时按 enabled 推导
            expected_revision: 期望的策略版本
            task: 是否为被动任务
            default: 是否只修改新群默认状态
            set_range: 单项明确改范围，普通批量开启保留已开启项的范围

        返回:
            dict: 全局策略状态
        """
        model = TaskInfo if task else PluginInfo
        async with runtime_mutation_coordinator.operation("plugin_policy_global"):
            async with policy_transaction() as connection:
                rows = (
                    await model.all()
                    .using_db(connection)
                    .select_for_update()
                    .order_by("id")
                )
                if expected_revision is not None or isinstance(module, frozenset):
                    current = self._global_snapshot(rows, task=task)
                    if expected_revision is not None:
                        self._check_revision(expected_revision, current["revision"])
                if isinstance(module, frozenset):
                    matches = self._selected_rows(
                        rows, module, task=task, default=default
                    )
                    if set_range:
                        if task or default or len(matches) != 1:
                            raise PluginPolicyError("仅支持单个插件明确修改范围")
                        row = matches[0]
                        if plugin_block_type(row.status, row.block_type) == block_type:
                            return current
                    elif default:
                        matches = [r for r in matches if r.default_status != enabled]
                    else:
                        switches = current["switches"]
                        matches = [r for r in matches if switches[r.module] != enabled]
                    if not matches:
                        return current
                else:
                    matches = [
                        row for row in rows if module is None or row.module == module
                    ]
                if not matches:
                    raise PluginPolicyNotFound("插件不存在")
                if isinstance(module, str) and len(matches) > 1:
                    raise PluginPolicyError("模块标识不唯一")
                values = {"default_status" if default else "status": enabled}
                if not task and not default:
                    values["block_type"] = (
                        block_type
                        if block_type is not None or enabled
                        else BlockType.ALL
                    )
                for row in matches:
                    await self.save_global_fields(row, values, connection)
        return await self.global_state(task=task)

    @staticmethod
    async def save_global_fields(row, values, connection):
        """在持锁事务中只写差异；范围变化才合并调度宿主与 AI 同步。"""
        fields = [key for key, value in values.items() if getattr(row, key) != value]
        if not fields:
            return
        for key in fields:
            setattr(row, key, values[key])
        row.policy_revision += 1
        await row.save(using_db=connection, update_fields=[*fields, "policy_revision"])
        if not {"status", "block_type"}.intersection(fields):
            return

        async def sync_host():
            from zhenxun.services.plugin_host import plugin_host

            plugin_host.schedule_sync_disabled()

        defer(("plugin_host", "sync_disabled"), sync_host)
        if isinstance(row, PluginInfo) and row.module == "ai_chat":

            async def sync_ai():
                try:
                    from zhenxun.builtin_plugins.ai_chat import sync_ai_runtime

                    await sync_ai_runtime()
                except Exception as error:
                    logger.warning(
                        f"同步内置 AI 运行时状态失败: {type(error).__name__}",
                        "plugin_policy",
                    )

            defer(("ai_runtime", "sync"), sync_ai)

    async def import_global(self, document, rows, connection, *, task=False):
        """复用整份导入已锁定的行；原样保留历史开关和场景组合。"""
        indexed = self._unique_rows(rows)
        state = self._global_snapshot(rows, task=task)
        self._check_revision(document.expected_revision, state["revision"])
        changes = document.tasks if task else document.plugins
        for module, item in changes.items():
            row = indexed.get(module)
            if row is None:
                raise PluginPolicyNotFound(f"功能不存在：{module}")
            fields = {"status": item.status, "default_status": item.default_status}
            if not task:
                fields["block_type"] = item.block_type
            await self.save_global_fields(row, fields, connection)

    async def catalog(self, *, display=False) -> dict[str, list[dict[str, Any]]]:
        if display:
            # 运行时按模块名索引，不能用来判断管理侧是否存在同名记录。
            plugins = await PluginInfo.all().order_by("id")
            tasks = await TaskInfo.all().order_by("id")
            catalog = self._catalog(plugins, tasks)
            self._describe_host(catalog, plugins, tasks)
            return catalog
        plugins = await PluginInfo.get_plugins(load_status=None, filter_parent=False)
        tasks = await TaskInfo.get_tasks(status=None, load_status=None)
        return self._catalog(plugins, tasks)

    def _describe_host(self, catalog, plugins, tasks):
        """仅页面目录读取宿主索引，不按同名猜测任务归属。"""
        from zhenxun.services.plugin_host import plugin_host

        owners = {}
        for path, duty in plugin_host.duties.items():
            for module in duty.get("tasks", ()):
                owners[module] = path if module not in owners else None
        by_path = {row.module_path: row for row in plugins}
        for kind, rows in (("plugins", plugins), ("tasks", tasks)):
            task = kind == "tasks"
            pending = self.global_publication_pending(task=task)
            by_module = {row.module: row for row in rows}
            counts = Counter(row.module for row in rows)
            catalog[kind] = list({i["module"]: i for i in catalog[kind]}.values())
            for item in catalog[kind]:
                row = by_module[item["module"]]
                item["ambiguous"] = counts[row.module] > 1
                item["readonly"] = self._global_readonly(row, task)
                item["publication_pending"] = pending
                item["default_status"] = row.default_status
                if not task:
                    item["is_builtin"] = (
                        row.module_path == f"zhenxun.builtin_plugins.{row.module}"
                    )
                    item["parked"] = plugin_host.is_parked(
                        row.module_path or row.module
                    )
                elif owner := by_path.get(owners.get(row.module)):
                    if self._global_readonly(owner, False):
                        item["unloaded_owner"] = owner.module

    async def global_catalog(self) -> dict[str, Any]:
        """全局工作台按种类一次读取目录、可编辑字段与对应修订。"""
        plugins = await PluginInfo.all().order_by("module")
        tasks = await TaskInfo.all().order_by("module")
        catalog = self._catalog(plugins, tasks)
        self._describe_host(catalog, plugins, tasks)
        revisions = {}
        pending = {}
        for kind, rows in (("plugins", plugins), ("tasks", tasks)):
            task = kind == "tasks"
            revisions[kind] = self._global_snapshot(rows, task=task)["revision"]
            pending[kind] = self.global_publication_pending(task=task)
            by_module = {row.module: row for row in rows}
            for item in catalog[kind]:
                module = item["module"]
                row = by_module[module]
                if task:
                    item.update(run_time=row.run_time, run_count=row.run_count)
                else:
                    block = plugin_block_type(row.status, row.block_type)
                    item.update(
                        block_type=block,
                        global_status=block != BlockType.ALL,
                    )
        return {**catalog, "revisions": revisions, "publication_pending": pending}

    @staticmethod
    def _catalog(plugins, tasks):
        by_path = {row.module_path: row for row in plugins}
        return {
            "plugins": [
                {
                    "module": plugin.module,
                    "name": plugin.name,
                    "feature_type": (
                        plugin.plugin_type.value if plugin.plugin_type else "NORMAL"
                    ),
                    "menu_type": plugin.menu_type or "",
                    "load_status": bool(plugin.load_status),
                    "global_status": bool(plugin.status),
                    "block_type": plugin.block_type,
                    "limit_superuser": plugin.limit_superuser,
                    "level": plugin.level or 0,
                    "constraints": _plugin_constraints(plugin, by_path),
                }
                for plugin in plugins
                if plugin.plugin_type in _MANAGED_PLUGIN_TYPES
            ],
            "tasks": [
                {
                    "module": task.module,
                    "name": task.name,
                    "feature_type": "TASK",
                    "menu_type": "",
                    "load_status": bool(task.load_status),
                    "global_status": bool(task.status),
                }
                for task in tasks
            ],
        }

    async def set_global_settings(
        self, module, *, default_status, block_type, expected_revision=None
    ):
        async with runtime_mutation_coordinator.operation("plugin_policy_settings"):
            async with policy_transaction():
                await self.set_global(
                    module,
                    block_type != "ALL",
                    block_type=block_type,
                    expected_revision=expected_revision,
                )
                await self.set_global(module, default_status, default=True)
        return await self.global_state()

    @staticmethod
    def _catalog_modules(catalog: dict[str, list[dict[str, Any]]]) -> CatalogModules:
        return (
            {item["module"] for item in catalog["plugins"]},
            {item["module"] for item in catalog["tasks"]},
        )

    @staticmethod
    async def check_module_changes(current, plugins, tasks, *, locks=None):
        """只核对管理请求实际改变的模块，允许保留既有同名设置。"""
        for kind, model, target in (
            ("plugins", PluginInfo, plugins),
            ("tasks", TaskInfo, tasks),
        ):
            changed = set(current[f"block_{kind}"]) ^ set(target)
            if locks is not None:
                changed |= set(current[f"forced_{kind}"]) ^ set(locks[kind])
            if changed:
                names = await model.filter(module__in=changed).values_list(
                    "module", flat=True
                )
                for name, count in Counter(names).items():
                    if count > 1:
                        raise PluginPolicyError(f"模块标识不唯一：{name}")

    @staticmethod
    def _validate_modules(
        catalog_modules: CatalogModules,
        block_plugins: Iterable[str],
        block_tasks: Iterable[str],
        *,
        preserve_plugins: Iterable[str] = (),
        preserve_tasks: Iterable[str] = (),
    ) -> tuple[list[str], list[str]]:
        plugins = _normalize_modules(block_plugins)
        tasks = _normalize_modules(block_tasks)
        catalog_plugins, catalog_tasks = catalog_modules
        invalid_plugins = sorted(set(plugins) - catalog_plugins - set(preserve_plugins))
        invalid_tasks = sorted(set(tasks) - catalog_tasks - set(preserve_tasks))
        if invalid_plugins or invalid_tasks:
            raise PluginPolicyError(
                "包含不可配置或未知的模块",
                details={
                    "plugins": invalid_plugins,
                    "tasks": invalid_tasks,
                },
            )
        return plugins, tasks

    async def _known_accounts(self) -> dict[str, dict[str, Any]]:
        accounts: dict[str, dict[str, Any]] = {}
        for record in await BotConsole.all():
            accounts[str(record.bot_id)] = {
                "bot_id": str(record.bot_id),
                "runtime_bot_id": str(record.bot_id),
                "nickname": str(record.bot_id),
                "platform": record.platform or "other",
                "connected": False,
            }
        try:
            for bot in nonebot.get_bots().values():
                storage_id = PlatformUtils.get_storage_bot_id(bot)
                self_info = getattr(bot, "self_info", None)
                accounts[storage_id] = {
                    "bot_id": storage_id,
                    "runtime_bot_id": str(bot.self_id),
                    "nickname": str(
                        getattr(self_info, "username", None) or bot.self_id
                    ),
                    "platform": PlatformUtils.get_platform(bot),
                    "connected": True,
                }
        except Exception:
            pass
        try:
            from zhenxun.adapters.qq_official.config import QQOfficialConfig

            config = nonebot.get_plugin_config(QQOfficialConfig)
            for item in config.qq_bots:
                storage_id = f"qq_api:{item.id}"
                accounts.setdefault(
                    storage_id,
                    {
                        "bot_id": storage_id,
                        "runtime_bot_id": str(item.id),
                        "nickname": str(item.id),
                        "platform": "qq_official",
                        "connected": False,
                    },
                )
        except Exception:
            pass
        return accounts

    async def _resolve_bot_id(
        self, bot_id: str, *, known: dict[str, dict[str, Any]] | None = None
    ) -> str:
        """Resolve legacy runtime IDs to the canonical persistence identity."""
        candidate = str(bot_id).strip()
        if known is None:
            known = await self._known_accounts()
        if candidate in known:
            return candidate
        matches = [
            key
            for key, identity in known.items()
            if identity.get("runtime_bot_id") == candidate
        ]
        if len(matches) == 1:
            return matches[0]
        if len(matches) > 1:
            raise PluginPolicyError(
                "机器人运行账号标识不唯一，请使用规范账号标识",
                details={"bot_id": candidate, "matches": sorted(matches)},
            )
        raise PluginPolicyNotFound("机器人账号不存在", details={"bot_id": candidate})

    async def _resolve_bot_ids(
        self, bot_ids: Iterable[str], known: dict[str, dict[str, Any]]
    ) -> list[str]:
        return sorted(
            {await self._resolve_bot_id(bot_id, known=known) for bot_id in bot_ids}
        )

    @staticmethod
    def _policy_payload(policy: PluginPolicy) -> dict[str, Any]:
        return {
            "id": policy.id,
            "name": policy.name,
            "description": policy.description or "",
            "block_plugins": _normalize_modules(policy.block_plugins),
            "block_tasks": _normalize_modules(policy.block_tasks),
            "revision_number": int(policy.revision),
            "created_at": policy.create_time.isoformat()
            if policy.create_time
            else None,
            "updated_at": policy.update_time.isoformat()
            if policy.update_time
            else None,
        }

    def _policy_view(
        self, policy: PluginPolicy, bot_ids: Iterable[str] = ()
    ) -> dict[str, Any]:
        payload = self._policy_payload(policy)
        payload["bound_bot_ids"] = sorted(set(bot_ids))
        return {**payload, "revision": _revision(payload)}

    async def list_policies(self) -> list[dict[str, Any]]:
        policies = await PluginPolicy.all().order_by("name")
        bindings = await BotPluginPolicyBinding.all()
        by_policy: dict[int, list[str]] = {}
        for binding in bindings:
            by_policy.setdefault(int(binding.policy_id), []).append(binding.bot_id)
        return [self._policy_view(p, by_policy.get(int(p.id), [])) for p in policies]

    async def _state_for_bot(
        self, bot_id: str
    ) -> tuple[BotConsole | None, BotPluginPolicyBinding | None, PluginPolicy | None]:
        bot = await BotConsole.get_or_none(bot_id=bot_id)
        binding = await BotPluginPolicyBinding.get_or_none(bot_id=bot_id)
        policy = None
        if binding is not None:
            policy = await PluginPolicy.get_or_none(id=binding.policy_id)
        return bot, binding, policy

    def _account_payload(
        self,
        bot_id: str,
        bot: BotConsole | None,
        binding: BotPluginPolicyBinding | None,
        policy: PluginPolicy | None,
    ) -> dict[str, Any]:
        block_plugins = _decode_modules(bot.block_plugins if bot else "")
        block_tasks = _decode_modules(bot.block_tasks if bot else "")
        payload = {
            "bot_id": bot_id,
            "revision_number": int(bot.policy_revision) if bot else 0,
            "mode": "linked" if binding and policy else "independent",
            "policy_id": int(policy.id) if policy else None,
            "policy_revision": int(policy.revision) if policy else None,
            "block_plugins": block_plugins,
            "block_tasks": block_tasks,
        }
        return {**payload, "revision": _revision(payload)}

    async def list_accounts(self) -> list[dict[str, Any]]:
        known = await self._known_accounts()
        bindings = {b.bot_id: b for b in await BotPluginPolicyBinding.all()}
        policies = {int(p.id): p for p in await PluginPolicy.all()}
        records = {str(b.bot_id): b for b in await BotConsole.all()}
        result = []
        for bot_id, identity in known.items():
            binding = bindings.get(bot_id)
            policy = policies.get(int(binding.policy_id)) if binding else None
            state = self._account_payload(bot_id, records.get(bot_id), binding, policy)
            result.append(
                {
                    **identity,
                    "mode": state["mode"],
                    "policy": (
                        {"id": int(policy.id), "name": policy.name} if policy else None
                    ),
                    "bot_enabled": record.status
                    if (record := records.get(bot_id))
                    else True,
                    "blocked_plugin_count": len(state["block_plugins"]),
                    "blocked_task_count": len(state["block_tasks"]),
                    "revision": state["revision"],
                }
            )
        return sorted(result, key=lambda item: (not item["connected"], item["bot_id"]))

    async def get_account(
        self,
        bot_id: str,
        *,
        known: dict[str, dict[str, Any]] | None = None,
        catalog: dict[str, list[dict[str, Any]]] | None = None,
    ) -> dict[str, Any]:
        """读取账号层插件设置与最终状态

        参数:
            bot_id: 账号
            known: 已读取的账号列表，为空时重新读取
            catalog: 已读取的功能目录，为空时重新读取

        返回:
            dict[str, Any]: 账号设置、共享策略与每个功能的最终状态
        """
        known = known if known is not None else await self._known_accounts()
        bot_id = await self._resolve_bot_id(bot_id, known=known)
        bot, binding, policy = await self._state_for_bot(bot_id)
        state = self._account_payload(bot_id, bot, binding, policy)
        bound = (
            await BotPluginPolicyBinding.filter(policy_id=policy.id).values_list(
                "bot_id", flat=True
            )
            if policy
            else ()
        )
        catalog = catalog if catalog is not None else await self.catalog()
        plugin_modules, task_modules = self._catalog_modules(catalog)
        bot_enabled = bool(bot.status) if bot else True
        qq_api = bot_id.startswith("qq_api:") or known[bot_id].get("platform") in {
            "qq_official",
            "qq_api",
        }
        effective = {
            kind: self.decisions(
                catalog[kind],
                private=None,
                account=state[f"block_{kind}"],
                bot_enabled=bot_enabled,
                qq_api=qq_api,
            )
            for kind in ("plugins", "tasks")
        }
        return {
            **known[bot_id],
            **state,
            "bot_enabled": bot_enabled,
            "qq_api": qq_api,
            "policy": self._policy_view(policy, bound) if policy else None,
            "missing_plugins": sorted(set(state["block_plugins"]) - plugin_modules),
            "missing_tasks": sorted(set(state["block_tasks"]) - task_modules),
            "effective": effective,
            "scope": "account",
            "editable_scope": {"bot_id": bot_id},
            "publication_pending": bool(BotMemoryCache._publication_failed),
        }

    @staticmethod
    def decisions(
        items: Iterable[dict[str, Any]],
        *,
        private: bool | None,
        account: Collection[str],
        local: Collection[str] = (),
        forced: Collection[str] = (),
        super_group: bool = False,
        bot_enabled: bool = True,
        group: dict | None = None,
        qq_api: bool = False,
    ) -> list[dict[str, Any]]:
        """计算目录中每个功能的通用开关与附加限制

        参数:
            items: catalog 中的插件或被动技能
            private: 私聊为 True，群聊为 False，账号层为 None
            account: 账号禁用的模块
            local: 群聊或私聊层禁用的模块
            forced: 超级管理员禁用的模块
            super_group: 当前群是否为超级群
            bot_enabled: 账号的全局开关是否开启
            group: 群鉴权资料，未知时不推测群等级或休眠状态
            qq_api: 是否为 QQ 官方平台

        返回:
            list[dict[str, Any]]: 每个模块的本层开关、最终状态与不可用原因
        """
        layer = account if private is None else local
        result = []
        for item in items:
            module = item["module"]
            reasons = block_reasons(
                module,
                load_status=item["load_status"],
                status=item["global_status"],
                block_type=item.get("block_type"),
                private=private,
                account=account,
                forced=forced,
                local=local,
                super_group=super_group,
                bot_enabled=bot_enabled,
            )
            result.append(
                {
                    "module": module,
                    "local_enabled": module not in layer,
                    "effective_enabled": not reasons,
                    "blocked_by": reasons,
                    "constraints": _scene_constraints(
                        item,
                        group=group,
                        private=private,
                        super_group=super_group,
                        qq_api=qq_api,
                    ),
                }
            )
        return result

    async def _materialize(
        self,
        connection: BaseDBAsyncClient,
        bot_id: str,
        block_plugins: Iterable[str],
        block_tasks: Iterable[str],
    ) -> None:
        blocked_plugins = _normalize_modules(block_plugins)
        blocked_tasks = _normalize_modules(block_tasks)
        defaults = {
            "policy_revision": F("policy_revision") + 1,
            "block_plugins": _encode_modules(blocked_plugins),
            "block_tasks": _encode_modules(blocked_tasks),
        }
        bot = await BotConsole.filter(bot_id=bot_id).using_db(connection).first()
        if bot is None:
            defaults["policy_revision"] = 1
            bot = BotConsole(bot_id=bot_id, **defaults)
            await super(BotConsole, bot).save(
                using_db=connection,
                force_create=True,
            )
        else:
            await BotConsole.filter(id=bot.id).using_db(connection).update(**defaults)

    async def _publish_accounts(self, bot_ids: Iterable[str]) -> None:
        from zhenxun.services.db_context.write import defer, require_publication

        for bot in await BotConsole.filter(bot_id__in=list(set(bot_ids))):

            async def publish(record=bot):
                require_publication(await BotMemoryCache.upsert_from_model(record))

            if not defer(("runtime", "BotMemoryCache", bot.bot_id), publish):
                await publish()

    @staticmethod
    def _check_revision(expected: str, actual: str) -> None:
        if expected != actual:
            raise PluginPolicyConflict(
                "配置已被其他操作修改，请重新加载",
                details={"current_revision": actual},
            )

    @_policy_transaction
    async def update_account(
        self,
        bot_id: str,
        *,
        expected_revision: str | None,
        block_plugins: Iterable[str],
        block_tasks: Iterable[str],
    ) -> dict[str, Any]:
        known = await self._known_accounts()
        catalog = await self.catalog()
        catalog_modules = self._catalog_modules(catalog)
        current = await self.get_account(bot_id, known=known, catalog=catalog)
        bot_id = current["bot_id"]
        if expected_revision:
            self._check_revision(expected_revision, current["revision"])
        clean_plugins, clean_tasks = self._validate_modules(
            catalog_modules,
            block_plugins,
            block_tasks,
            preserve_plugins=current["missing_plugins"],
            preserve_tasks=current["missing_tasks"],
        )
        await self.check_module_changes(current, clean_plugins, clean_tasks)
        connection = current_connection()
        await BotPluginPolicyBinding.filter(bot_id=bot_id).using_db(connection).delete()
        await self._materialize(
            connection,
            bot_id,
            clean_plugins,
            clean_tasks,
        )
        await self._publish_accounts([bot_id])
        return await self.get_account(bot_id, known=known, catalog=catalog)

    @_policy_transaction
    async def create_policy(
        self,
        *,
        name: str,
        description: str = "",
        source_bot_id: str | None = None,
        source_revision: str | None = None,
        block_plugins: Iterable[str] = (),
        block_tasks: Iterable[str] = (),
        bind_bot_ids: Iterable[str] = (),
        expected_revisions: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        name = name.strip()
        if not name:
            raise PluginPolicyError("策略名称不能为空")
        known = await self._known_accounts()
        catalog = await self.catalog()
        catalog_modules = self._catalog_modules(catalog)
        targets = await self._resolve_bot_ids(bind_bot_ids, known)
        if source_bot_id:
            source = await self.get_account(source_bot_id, known=known, catalog=catalog)
            if not source_revision:
                raise PluginPolicyConflict("缺少源账号修订号，请重新加载")
            self._check_revision(source_revision, source["revision"])
            block_plugins = source["block_plugins"]
            block_tasks = source["block_tasks"]
            preserve_plugins = source["missing_plugins"]
            preserve_tasks = source["missing_tasks"]
        else:
            preserve_plugins = ()
            preserve_tasks = ()
        clean_plugins, clean_tasks = self._validate_modules(
            catalog_modules,
            block_plugins,
            block_tasks,
            preserve_plugins=preserve_plugins,
            preserve_tasks=preserve_tasks,
        )
        for bot_id in targets:
            current = await self.get_account(bot_id, known=known, catalog=catalog)
            self._check_revision(
                (expected_revisions or {}).get(bot_id, ""),
                current["revision"],
            )
            await self.check_module_changes(current, clean_plugins, clean_tasks)
        existing_names = [p.name.casefold() for p in await PluginPolicy.all()]
        if name.casefold() in existing_names:
            raise PluginPolicyError("策略名称已存在")
        connection = current_connection()
        policy = await PluginPolicy.create(
            using_db=connection,
            name=name,
            description=description.strip(),
            block_plugins=clean_plugins,
            block_tasks=clean_tasks,
        )
        for bot_id in targets:
            await (
                BotPluginPolicyBinding.filter(bot_id=bot_id)
                .using_db(connection)
                .delete()
            )
            await BotPluginPolicyBinding.create(
                using_db=connection, bot_id=bot_id, policy_id=policy.id
            )
            await self._materialize(
                connection,
                bot_id,
                policy.block_plugins,
                policy.block_tasks,
            )
        await self._publish_accounts(targets)
        return self._policy_view(policy, targets)

    @_policy_transaction
    async def update_policy(
        self,
        policy_id: int,
        *,
        expected_revision: str,
        name: str,
        description: str,
        block_plugins: Iterable[str],
        block_tasks: Iterable[str],
    ) -> dict[str, Any]:
        policy = await PluginPolicy.get_or_none(id=policy_id)
        if policy is None:
            raise PluginPolicyNotFound("策略不存在")
        bot_ids = await BotPluginPolicyBinding.filter(policy_id=policy_id).values_list(
            "bot_id", flat=True
        )
        current = self._policy_view(policy, bot_ids)
        self._check_revision(expected_revision, current["revision"])
        clean_name = name.strip()
        if not clean_name:
            raise PluginPolicyError("策略名称不能为空")
        duplicate = await PluginPolicy.exclude(id=policy_id).all()
        if clean_name.casefold() in {p.name.casefold() for p in duplicate}:
            raise PluginPolicyError("策略名称已存在")
        catalog_modules = self._catalog_modules(await self.catalog())
        clean_plugins, clean_tasks = self._validate_modules(
            catalog_modules,
            block_plugins,
            block_tasks,
            preserve_plugins=policy.block_plugins,
            preserve_tasks=policy.block_tasks,
        )
        await self.check_module_changes(current, clean_plugins, clean_tasks)
        if (
            clean_name == current["name"]
            and description.strip() == current["description"]
            and clean_plugins == current["block_plugins"]
            and clean_tasks == current["block_tasks"]
        ):
            return current
        connection = current_connection()
        await (
            PluginPolicy.filter(id=policy_id)
            .using_db(connection)
            .update(
                name=clean_name,
                description=description.strip(),
                block_plugins=clean_plugins,
                block_tasks=clean_tasks,
                revision=F("revision") + 1,
                update_time=datetime.now(timezone.utc),
            )
        )
        for bot_id in bot_ids:
            await self._materialize(
                connection,
                bot_id,
                clean_plugins,
                clean_tasks,
            )
        await self._publish_accounts(bot_ids)
        policy = await PluginPolicy.get(id=policy_id)
        return self._policy_view(policy, bot_ids)

    @_policy_transaction
    async def delete_policy(self, policy_id: int, expected_revision: str) -> None:
        policy = await PluginPolicy.get_or_none(id=policy_id)
        if policy is None:
            raise PluginPolicyNotFound("策略不存在")
        bot_ids = await BotPluginPolicyBinding.filter(policy_id=policy_id).values_list(
            "bot_id", flat=True
        )
        self._check_revision(
            expected_revision, self._policy_view(policy, bot_ids)["revision"]
        )
        if bot_ids:
            raise PluginPolicyInUse(
                "策略仍被机器人账号使用", details={"bot_ids": sorted(bot_ids)}
            )
        await policy.delete()

    @_policy_transaction
    async def bind_accounts(
        self,
        *,
        policy_id: int,
        bot_ids: Iterable[str],
        expected_revisions: dict[str, str],
        expected_policy_revision: str | None = None,
    ) -> dict[str, Any]:
        known = await self._known_accounts()
        catalog = await self.catalog()
        targets = await self._resolve_bot_ids(bot_ids, known)
        policy = await PluginPolicy.get_or_none(id=policy_id)
        if policy is None:
            raise PluginPolicyNotFound("策略不存在")
        if expected_policy_revision is not None:
            bound = await BotPluginPolicyBinding.filter(
                policy_id=policy_id
            ).values_list("bot_id", flat=True)
            self._check_revision(
                expected_policy_revision, self._policy_view(policy, bound)["revision"]
            )
        changes: list[dict[str, Any]] = []
        for bot_id in targets:
            current = await self.get_account(bot_id, known=known, catalog=catalog)
            self._check_revision(
                expected_revisions.get(bot_id, ""), current["revision"]
            )
            await self.check_module_changes(
                current, policy.block_plugins, policy.block_tasks
            )
            changes.append(
                {
                    "bot_id": bot_id,
                    "previous_mode": current["mode"],
                    "previous_policy_id": current["policy_id"],
                    "plugins_added": sorted(
                        set(policy.block_plugins) - set(current["block_plugins"])
                    ),
                    "plugins_removed": sorted(
                        set(current["block_plugins"]) - set(policy.block_plugins)
                    ),
                    "tasks_added": sorted(
                        set(policy.block_tasks) - set(current["block_tasks"])
                    ),
                    "tasks_removed": sorted(
                        set(current["block_tasks"]) - set(policy.block_tasks)
                    ),
                }
            )
        connection = current_connection()
        for bot_id in targets:
            await (
                BotPluginPolicyBinding.filter(bot_id=bot_id)
                .using_db(connection)
                .delete()
            )
            await BotPluginPolicyBinding.create(
                using_db=connection, bot_id=bot_id, policy_id=policy.id
            )
            await self._materialize(
                connection,
                bot_id,
                policy.block_plugins,
                policy.block_tasks,
            )
        await self._publish_accounts(targets)
        return {
            "updated_bot_ids": targets,
            "policy_id": policy_id,
            "changes": changes,
        }

    @_policy_transaction
    async def delete_account(self, bot_id: str, expected_revision: str) -> str:
        """删除离线账号的插件策略、群聊与私聊设置和已知群记录

        参数:
            bot_id: 账号
            expected_revision: 页面读取到的账号修订

        返回:
            str: 被删除的账号
        """
        from zhenxun.models.bot_group_policy import (
            BotGroupMembership,
            BotGroupPluginPolicy,
        )
        from zhenxun.services.bot_group_policy import bot_group_policy_service
        from zhenxun.services.db_context.write import defer

        known = await self._known_accounts()
        current = await self.get_account(bot_id, known=known)
        bot_id = current["bot_id"]
        self._check_revision(expected_revision, current["revision"])
        if current["connected"]:
            raise PluginPolicyInUse("在线账号不能删除，请先断开连接")
        try:
            from zhenxun.adapters.qq_official.config import QQOfficialConfig

            configured = {
                f"qq_api:{item.id}"
                for item in nonebot.get_plugin_config(QQOfficialConfig).qq_bots
            }
        except Exception:
            configured = set()
        if bot_id in configured:
            raise PluginPolicyInUse(
                "该账号仍在 QQ 官方机器人配置中，请先在机器人接入中移除"
            )
        connection = current_connection()
        await bot_group_policy_service.clear_pause_receipts(bot_id, connection)
        for model in (
            BotPluginPolicyBinding,
            BotGroupPluginPolicy,
            BotGroupMembership,
            BotConsole,
        ):
            await model.filter(bot_id=bot_id).using_db(connection).delete()

        async def forget():
            bot_group_policy_service.forget_bot(bot_id)

        if not defer(("bot_group_policy", "forget", bot_id), forget):
            await forget()
        return bot_id

    @_policy_transaction
    async def copy_account(
        self,
        *,
        source_bot_id: str,
        source_revision: str,
        target_bot_ids: Iterable[str],
        expected_revisions: dict[str, str],
    ) -> dict[str, Any]:
        known = await self._known_accounts()
        catalog = await self.catalog()
        source = await self.get_account(source_bot_id, known=known, catalog=catalog)
        source_bot_id = source["bot_id"]
        targets = await self._resolve_bot_ids(target_bot_ids, known)
        targets = [bot_id for bot_id in targets if bot_id != source_bot_id]
        self._check_revision(source_revision, source["revision"])
        for bot_id in targets:
            current = await self.get_account(bot_id, known=known, catalog=catalog)
            self._check_revision(
                expected_revisions.get(bot_id, ""), current["revision"]
            )
            await self.check_module_changes(
                current, source["block_plugins"], source["block_tasks"]
            )
        connection = current_connection()
        for bot_id in targets:
            await (
                BotPluginPolicyBinding.filter(bot_id=bot_id)
                .using_db(connection)
                .delete()
            )
            await self._materialize(
                connection,
                bot_id,
                source["block_plugins"],
                source["block_tasks"],
            )
        await self._publish_accounts(targets)
        return {"source_bot_id": source_bot_id, "updated_bot_ids": targets}

    async def set_feature_enabled(
        self,
        bot_id: str | None,
        kind: FeatureKind,
        module: str,
        enabled: bool,
    ) -> str | None:
        """开关账号或全部账号的单个插件/被动技能

        参数:
            bot_id: 账号，为空时修改全部账号与共享策略
            kind: 插件或被动技能
            module: 模块名
            enabled: 是否启用

        返回:
            str | None: 账号因此解除的共享策略名称
        """
        module = module.strip()
        if not module:
            raise PluginPolicyError("模块名不能为空")
        catalog = await self.catalog()
        if module not in {item["module"] for item in catalog[kind]}:
            raise PluginPolicyError("模块不可配置", details={"module": module})
        if bot_id is not None:
            current = await self.get_account(bot_id, catalog=catalog)
            bot_id = current["bot_id"]
            plugins = set(current["block_plugins"])
            tasks = set(current["block_tasks"])
            target = plugins if kind == "plugins" else tasks
            target.discard(module) if enabled else target.add(module)
            await self.update_account(
                bot_id,
                expected_revision=None,
                block_plugins=plugins,
                block_tasks=tasks,
            )
            return current["policy"]["name"] if current["policy"] else None
        await self._mutate_all(kind, enabled=enabled, module=module)
        return None

    async def set_all_features_enabled(
        self,
        bot_id: str | None,
        kind: FeatureKind,
        enabled: bool,
    ) -> str | None:
        """开关账号或全部账号的全部插件/被动技能

        参数:
            bot_id: 账号，为空时修改全部账号与共享策略
            kind: 插件或被动技能
            enabled: 是否启用

        返回:
            str | None: 账号因此解除的共享策略名称
        """
        if bot_id is not None:
            catalog = await self.catalog()
            current = await self.get_account(bot_id, catalog=catalog)
            bot_id = current["bot_id"]
            catalog_plugins, catalog_tasks = self._catalog_modules(catalog)
            plugins = (
                set(current["missing_plugins"])
                if enabled
                else catalog_plugins | set(current["missing_plugins"])
            )
            tasks = (
                set(current["missing_tasks"])
                if enabled
                else catalog_tasks | set(current["missing_tasks"])
            )
            if kind == "plugins":
                tasks = set(current["block_tasks"])
            else:
                plugins = set(current["block_plugins"])
            await self.update_account(
                bot_id,
                expected_revision=None,
                block_plugins=plugins,
                block_tasks=tasks,
            )
            return current["policy"]["name"] if current["policy"] else None
        await self._mutate_all(kind, enabled=enabled, module=None)
        return None

    @_policy_transaction
    async def _mutate_all(
        self,
        kind: FeatureKind,
        *,
        enabled: bool,
        module: str | None,
    ) -> None:
        catalog_modules = self._catalog_modules(await self.catalog())
        catalog = catalog_modules[0 if kind == "plugins" else 1]

        def mutate(values: Iterable[str]) -> list[str]:
            result = set(_normalize_modules(values))
            if module is None:
                result = result - catalog if enabled else result | catalog
            elif enabled:
                result.discard(module)
            else:
                result.add(module)
            return sorted(result)

        policies = await PluginPolicy.all()
        bindings = await BotPluginPolicyBinding.all()
        bots = {str(bot.bot_id): bot for bot in await BotConsole.all()}
        policy_updates: dict[int, tuple[list[str], list[str]]] = {}
        for policy in policies:
            plugins = _normalize_modules(policy.block_plugins)
            tasks = _normalize_modules(policy.block_tasks)
            if kind == "plugins":
                plugins = mutate(plugins)
            else:
                tasks = mutate(tasks)
            policy_updates[int(policy.id)] = (plugins, tasks)
        binding_by_bot = {
            binding.bot_id: int(binding.policy_id) for binding in bindings
        }
        affected = set(bots) | set(binding_by_bot)
        connection = current_connection()
        for policy_id, (plugins, tasks) in policy_updates.items():
            await (
                PluginPolicy.filter(id=policy_id)
                .using_db(connection)
                .update(
                    block_plugins=plugins,
                    block_tasks=tasks,
                    revision=F("revision") + 1,
                    update_time=datetime.now(timezone.utc),
                )
            )
        for bot_id in affected:
            policy_id = binding_by_bot.get(bot_id)
            if policy_id is not None:
                plugins, tasks = policy_updates[policy_id]
            else:
                bot = bots[bot_id]
                plugins = _decode_modules(bot.block_plugins)
                tasks = _decode_modules(bot.block_tasks)
                if kind == "plugins":
                    plugins = mutate(plugins)
                else:
                    tasks = mutate(tasks)
            await self._materialize(connection, bot_id, plugins, tasks)
        await self._publish_accounts(affected)

    async def reconcile(self) -> dict[str, int]:
        changed: list[str] = []
        async with runtime_mutation_coordinator.operation("plugin_policy_reconcile"):
            bindings = await BotPluginPolicyBinding.all()
            policies = {int(p.id): p for p in await PluginPolicy.all()}
            async with policy_transaction() as connection:
                bots = {
                    str(bot.bot_id): bot
                    for bot in await BotConsole.all().using_db(connection)
                }
                binding_by_bot = {binding.bot_id: binding for binding in bindings}
                bot_ids = sorted(set(bots) | set(binding_by_bot))
                for bot_id in bot_ids:
                    bot = bots.get(bot_id)
                    binding = binding_by_bot.get(bot_id)
                    policy = policies.get(int(binding.policy_id)) if binding else None
                    block_plugins = (
                        _normalize_modules(policy.block_plugins)
                        if policy
                        else _decode_modules(bot.block_plugins if bot else "")
                    )
                    block_tasks = (
                        _normalize_modules(policy.block_tasks)
                        if policy
                        else _decode_modules(bot.block_tasks if bot else "")
                    )
                    expected_plugins = _encode_modules(block_plugins)
                    expected_tasks = _encode_modules(block_tasks)
                    if (
                        bot is None
                        or bot.block_plugins != expected_plugins
                        or bot.block_tasks != expected_tasks
                    ):
                        await self._materialize(
                            connection,
                            bot_id,
                            block_plugins,
                            block_tasks,
                        )
                        changed.append(bot_id)
            await self._publish_accounts(changed)
        if changed:
            logger.info(
                f"已修复 {len(changed)} 个账号的插件策略物化状态",
                "PluginPolicy",
            )
        return {"bindings": len(bindings), "repaired": len(changed)}


plugin_policy_service = PluginPolicyService()

__all__ = [
    "PluginPolicyConflict",
    "PluginPolicyError",
    "PluginPolicyInUse",
    "PluginPolicyNotFound",
    "PluginPolicyNotReady",
    "PluginPolicyService",
    "plugin_policy_service",
]
