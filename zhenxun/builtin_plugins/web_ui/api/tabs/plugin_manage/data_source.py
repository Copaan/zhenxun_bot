from collections import Counter
import re
from urllib.parse import quote

import nonebot
from tortoise.exceptions import DoesNotExist

from zhenxun.configs.config import Config
from zhenxun.models.plugin_info import PluginInfo as DbPluginInfo
from zhenxun.services.cache.runtime_cache import PluginInfoMemoryCache
from zhenxun.services.nonebot_store.storage import (
    load_manifest as load_nonebot_manifest,
)
from zhenxun.services.plugin_policy import (
    PluginPolicyError,
    _revision,
    plugin_block_type,
    plugin_policy_service,
    policy_transaction,
)
from zhenxun.services.plugin_store.plugin_store_receipts import StoreReceiptStore
from zhenxun.services.runtime_mutation import managed_mutation
from zhenxun.utils.enum import BlockType, PluginType

from ..system.configuration import (
    plugin_env_config,
    related_config_plugins,
    simple_config_groups,
)
from .model import (
    BatchUpdatePlugins,
    PluginDetail,
    PluginInfo,
    UpdatePlugin,
)


def _loaded_metadata(
    runtime_module: str, module: str, loaded
) -> tuple[str, str | None]:
    candidates = []
    exact = loaded.get(runtime_module)
    for plugin in (exact,) if exact is not None else loaded.values():
        plugin_module = str(getattr(plugin, "module_name", "") or "")
        score = 0
        if plugin_module == runtime_module:
            score = 3
        elif plugin_module == module or plugin_module.endswith(f".{module}"):
            score = 2
        elif runtime_module.startswith(f"{plugin_module}."):
            score = 1
        if score:
            candidates.append((score, plugin))
    if not candidates:
        return "", None
    metadata = getattr(max(candidates, key=lambda item: item[0])[1], "metadata", None)
    return (
        str(getattr(metadata, "usage", "") or ""),
        str(getattr(metadata, "homepage", "") or "") or None,
    )


def _loaded_commands(runtime_module: str, module: str, loaded=None) -> list[str]:
    """读取插件已注册的字面量指令，主指令在前，别名与快捷指令在后

    正则指令与带正则的快捷指令不列出；同一指令只保留一种指令前缀，
    允许不带前缀时取不带前缀的写法。

    参数:
        runtime_module: 插件的完整模块路径
        module: 插件模块名

    返回:
        list[str]: 指令，最多 100 个
    """
    from nonebot.rule import CommandRule, FullmatchRule, ShellCommandRule
    from nonebot_plugin_alconna.matcher import AlconnaMatcher

    def prefix(values) -> str:
        texts = [value for value in values or [""] if isinstance(value, str)]
        return "" if "" in texts or not texts else sorted(texts)[0]

    config = nonebot.get_driver().config
    start = prefix(config.command_start)
    separator = prefix(config.command_sep) or "."
    names = {runtime_module} if "." in runtime_module else {runtime_module, module}
    primary: list[str] = []
    extra: list[str] = []
    if loaded is None:
        plugins = nonebot.get_loaded_plugins()
    elif "." in runtime_module:
        plugin = loaded.get(runtime_module)
        plugins = (plugin,) if plugin is not None else ()
    else:
        plugins = loaded.values()
    for plugin in plugins:
        name = str(getattr(plugin, "module_name", ""))
        if name not in names and not (
            "." not in runtime_module and name.endswith(f".{module}")
        ):
            continue
        matchers = sorted(
            plugin.matcher,
            key=lambda item: (
                item.priority,
                getattr(getattr(item, "_source", None), "lineno", None) or 0,
            ),
        )
        for matcher in matchers:
            command = matcher.command() if issubclass(matcher, AlconnaMatcher) else None
            if command is not None:
                head = command.command
                if isinstance(head, str) and not head.startswith("re:"):
                    primary.append(prefix(command.prefixes) + head)
                try:
                    shortcuts = command.get_shortcuts()
                except Exception:
                    shortcuts = []
                for raw in shortcuts:
                    key = re.sub(r"^\[[^\]]*\]", "", str(raw)).split(" ", 1)[0]
                    if key and not re.search(r"[\\()\[\]{}|^$*+?]", key):
                        extra.append(key)
            for checker in matcher.rule.checkers:
                rule = checker.call
                if isinstance(rule, CommandRule | ShellCommandRule):
                    for index, cmd in enumerate(rule.cmds):
                        (extra if index else primary).append(
                            start + separator.join(cmd)
                        )
                elif isinstance(rule, FullmatchRule):
                    primary.extend(rule.msg)
    result = []
    for value in [*primary, *extra]:
        if (
            isinstance(value, str)
            and value.strip()
            and len(value) <= 1000
            and value not in result
            and not any(ord(c) < 32 for c in value)
        ):
            result.append(value)
    return result[:100]


def _detail_revision(plugin: DbPluginInfo) -> str:
    """同一条插件记录的权限、范围与基础设置共同参与并发校验。"""
    return _revision(
        {
            "id": plugin.id,
            "module": plugin.module,
            "policy_revision": plugin.policy_revision,
            "status": plugin.status,
            "block_type": plugin.block_type,
            "default_status": plugin.default_status,
            "level": plugin.level,
            "limit_superuser": plugin.limit_superuser,
            "cost_gold": plugin.cost_gold,
            "menu_type": plugin.menu_type,
            "ignore_statistics": plugin.ignore_statistics,
        }
    )


class ApiDataSource:
    @classmethod
    async def get_plugin_list(
        cls,
        plugin_type: list[PluginType] | None = None,
        menu_type: str | None = None,
        *,
        module: str | None = None,
    ) -> list[PluginInfo]:
        """获取插件列表

        参数:
            plugin_type: 插件类型.
            menu_type: 菜单类型.

        返回:
            list[PluginInfo]: 插件数据列表
        """
        plugin_list: list[PluginInfo] = []
        from zhenxun.services.plugin_host import plugin_host
        from zhenxun.services.startup_load import startup_load_planner

        rows = await DbPluginInfo.all().order_by("id")
        counts = Counter(row.module for row in rows)
        policy_revision = plugin_policy_service._global_snapshot(rows, task=False)[
            "revision"
        ]
        plugins = [
            row
            for row in rows
            if (not plugin_type or row.plugin_type in plugin_type)
            and (not menu_type or row.menu_type == menu_type)
            and (not module or row.module == module)
            and row.load_status
            and (
                startup_load_planner.plugin_available(row.module_path)
                or plugin_host.is_parked(row.module_path)
            )
        ]
        receipts = StoreReceiptStore.load()
        nonebot_plugins = {
            str(item.get("module_name") or ""): (store_key, item)
            for store_key, item in load_nonebot_manifest().get("plugins", {}).items()
            if isinstance(item, dict) and item.get("state") == "managed"
        }
        loaded = {p.module_name: p for p in nonebot.get_loaded_plugins()}
        for plugin in plugins:
            runtime_module = str(plugin.module_path or plugin.module)
            store_key = next(
                (
                    key
                    for key, receipt in receipts.items()
                    if not key.startswith("local_archive:")
                    and (
                        str(receipt.get("runtime_module") or "")
                        in {runtime_module, plugin.module}
                        or str(receipt.get("runtime_module") or "").endswith(
                            f".{plugin.module}"
                        )
                    )
                ),
                None,
            )
            is_builtin = (
                "builtin_plugins" in str(plugin.module_path or "")
                or plugin.plugin_type == PluginType.HIDDEN
            )
            nonebot_managed = next(
                (
                    value
                    for managed_module, value in nonebot_plugins.items()
                    if managed_module == runtime_module
                    or managed_module == plugin.module
                    or managed_module.endswith(f".{plugin.module}")
                ),
                None,
            )
            usage, homepage = _loaded_metadata(runtime_module, plugin.module, loaded)
            if store_key:
                management_source = "zhenxun_store"
                management_route = "/store?source=zhenxun"
            elif nonebot_managed:
                management_source = "nonebot_store"
                project_link = str(nonebot_managed[1].get("project_link") or "")
                management_route = (
                    f"/store?source=nonebot&search={quote(project_link)}"
                    if project_link
                    else "/store?source=nonebot"
                )
            elif is_builtin:
                management_source = "builtin"
                management_route = None
            else:
                management_source = "manual"
                management_route = None
            management_key = store_key or (
                nonebot_managed[0] if nonebot_managed else None
            )
            plugin_info = PluginInfo(
                id=plugin.id,
                policy_revision=policy_revision,
                detail_revision=_detail_revision(plugin) if module else None,
                ambiguous=counts[plugin.module] > 1,
                store_key=store_key,
                runtime_module=runtime_module,
                uninstall_supported=bool(store_key or nonebot_managed)
                and counts[plugin.module] == 1
                and not is_builtin,
                uninstall_reason=(
                    "同名模块无法确定卸载目标"
                    if counts[plugin.module] > 1
                    else "系统内置插件不可卸载"
                    if is_builtin
                    else None
                    if store_key or nonebot_managed
                    else "该插件不由插件商店管理，请手动维护插件文件"
                ),
                usage=usage,
                commands=_loaded_commands(runtime_module, plugin.module, loaded),
                homepage=homepage,
                management_source=management_source,
                management_route=management_route,
                management_key=management_key,
                module=plugin.module,
                plugin_name=plugin.name,
                default_status=plugin.default_status,
                limit_superuser=plugin.limit_superuser,
                cost_gold=plugin.cost_gold,
                ignore_statistics=bool(plugin.ignore_statistics),
                menu_type=plugin.menu_type,
                version=plugin.version or "0",
                level=plugin.level,
                status=plugin.status,
                author=plugin.author,
                block_type=plugin_block_type(plugin.status, plugin.block_type),
                is_builtin=is_builtin,
                allow_setting=plugin.plugin_type != PluginType.HIDDEN
                and counts[plugin.module] == 1,
                allow_switch=plugin.plugin_type != PluginType.HIDDEN
                and counts[plugin.module] == 1,
                parked=plugin_host.is_parked(runtime_module),
            )
            plugin_list.append(plugin_info)
        return plugin_list

    @classmethod
    @managed_mutation("plugin_configuration")
    async def update_plugin(cls, param: UpdatePlugin) -> DbPluginInfo:
        """更新插件设置

        参数:
            param: UpdatePlugin

        返回:
            DbPluginInfo: 插件数据
        """
        async with policy_transaction() as connection:
            query = DbPluginInfo.all().using_db(connection).select_for_update()
            if param.expected_revision:
                rows = await query.order_by("id")
                state = plugin_policy_service._global_snapshot(rows, task=False)
                plugin_policy_service._check_revision(
                    param.expected_revision, state["revision"]
                )
                matches = [row for row in rows if row.module == param.module]
            else:
                matches = await query.filter(module=param.module)
            if not matches:
                raise PluginPolicyError("插件不存在")
            if len(matches) != 1:
                raise PluginPolicyError("模块标识不唯一，请先处理同名记录")
            plugin = matches[0]
            if not plugin.load_status or plugin.plugin_type == PluginType.HIDDEN:
                raise PluginPolicyError("插件未加载或不允许编辑")
            if param.expected_detail_revision:
                plugin_policy_service._check_revision(
                    param.expected_detail_revision, _detail_revision(plugin)
                )
            fields = param.model_dump(
                exclude_unset=True,
                exclude={"module", "expected_revision", "expected_detail_revision"},
            )
            if fields.get("ignore_statistics") is None:
                fields.pop("ignore_statistics", None)
            if "block_type" in fields:
                if fields["block_type"] == plugin_block_type(
                    plugin.status, plugin.block_type
                ):
                    fields.pop("block_type")
                else:
                    fields["status"] = fields["block_type"] != BlockType.ALL
            await plugin_policy_service.save_global_fields(plugin, fields, connection)
            return plugin

    @classmethod
    async def batch_update_plugins(cls, params: BatchUpdatePlugins) -> dict:
        """批量更新插件数据

        参数:
            params: BatchUpdatePlugins

        返回:
            dict: 更新结果, 例如 {'success': True, 'updated_count': 5, 'errors': []}
        """
        plugins_to_update_other_fields = []
        other_update_fields = set()
        updated_count = 0
        errors = []
        modules = [item.module for item in params.updates]
        plugin_records = await DbPluginInfo.filter(module__in=modules)
        counts = Counter(row.module for row in plugin_records)
        plugin_map = {plugin.module: plugin for plugin in plugin_records}

        for item in params.updates:
            try:
                db_plugin = plugin_map.get(item.module)
                if db_plugin is None:
                    raise DoesNotExist(DbPluginInfo)
                if counts[item.module] > 1:
                    raise PluginPolicyError("模块标识不唯一，请先处理同名记录")
                plugin_changed_other = False
                plugin_changed_block = False

                if (
                    "block_type" in item.model_fields_set
                    and db_plugin.block_type != item.block_type
                ):
                    db_plugin.block_type = item.block_type
                    db_plugin.status = item.block_type != BlockType.ALL
                    plugin_changed_block = True

                if item.menu_type is not None and db_plugin.menu_type != item.menu_type:
                    db_plugin.menu_type = item.menu_type
                    other_update_fields.add("menu_type")
                    plugin_changed_other = True

                if (
                    item.default_status is not None
                    and db_plugin.default_status != item.default_status
                ):
                    from zhenxun.services.plugin_policy import plugin_policy_service

                    await plugin_policy_service.set_global(
                        item.module, item.default_status, default=True
                    )
                    updated_count += 1

                if plugin_changed_block:
                    try:
                        from zhenxun.services.plugin_policy import plugin_policy_service

                        await plugin_policy_service.set_global(
                            item.module,
                            db_plugin.status,
                            block_type=db_plugin.block_type,
                        )
                        updated_count += 1
                    except Exception as e_save:
                        errors.append(
                            {
                                "module": item.module,
                                "error": f"Save block_type failed: {e_save!s}",
                            }
                        )
                        plugin_changed_other = False

                if plugin_changed_other:
                    plugins_to_update_other_fields.append(db_plugin)

            except DoesNotExist:
                errors.append({"module": item.module, "error": "Plugin not found"})
            except Exception as e:
                errors.append({"module": item.module, "error": str(e)})

        bulk_updated_count = 0
        if plugins_to_update_other_fields and other_update_fields:
            try:
                await DbPluginInfo.bulk_update(
                    plugins_to_update_other_fields, list(other_update_fields)
                )
                bulk_updated_count = len(plugins_to_update_other_fields)
                for plugin in plugins_to_update_other_fields:
                    await plugin.refresh_from_db()
                    await PluginInfoMemoryCache.upsert_from_model(plugin)
            except Exception as e_bulk:
                errors.append(
                    {
                        "module": "batch_update_other",
                        "error": f"Bulk update failed: {e_bulk!s}",
                    }
                )

        return {
            "success": not errors,
            "updated_count": updated_count + bulk_updated_count,
            "errors": errors,
        }

    @classmethod
    async def rename_menu_type(cls, old_name: str, new_name: str) -> dict:
        """重命名菜单类型，并更新所有相关插件

        参数:
            old_name: 旧菜单类型名称
            new_name: 新菜单类型名称

        返回:
            dict: 更新结果, 例如 {'success': True, 'updated_count': 3}
        """
        if not old_name or not new_name:
            raise ValueError("旧名称和新名称都不能为空")
        if old_name == new_name:
            return {
                "success": True,
                "updated_count": 0,
                "info": "新旧名称相同，无需更新",
            }

        # 检查新名称是否已存在（理论上前端会校验，后端再保险一次）
        exists = await DbPluginInfo.filter(menu_type=new_name).exists()
        if exists:
            raise ValueError(f"新的菜单类型名称 '{new_name}' 已被其他插件使用")

        try:
            # 使用 filter().update() 进行批量更新
            updated_count = await DbPluginInfo.filter(menu_type=old_name).update(
                menu_type=new_name
            )
            if updated_count:
                await PluginInfoMemoryCache.refresh()
            return {"success": True, "updated_count": updated_count}
        except Exception as e:
            # 可以添加更详细的日志记录
            raise RuntimeError(f"数据库更新菜单类型失败: {e!s}")

    @classmethod
    def config_modules(cls, module: str) -> set[str]:
        """获取插件相关的配置组

        包括与插件同名的配置组，以及插件及其父子插件注册过的配置组

        参数:
            module: 插件模块名

        返回:
            set[str]: 配置组名
        """
        names = {module, *(item.name for item in related_config_plugins(module))}
        return {
            group
            for group in Config.keys()
            if group == module or names.intersection(Config[group].plugins)
        }

    @classmethod
    async def get_plugin_detail(cls, module: str) -> PluginDetail:
        """获取插件详情

        参数:
            module: 模块名

        异常:
            ValueError: 插件不存在

        返回:
            PluginDetail: 插件详情数据
        """
        summary = next(
            iter(await cls.get_plugin_list(plugin_type=None, module=module)),
            None,
        )
        if summary is None:
            raise ValueError("插件不存在")
        if summary.ambiguous:
            raise ValueError("模块标识不唯一，请先处理同名记录")
        simple = simple_config_groups(cls.config_modules(module))
        env_cfg = plugin_env_config(module)
        return PluginDetail(
            **summary.model_dump(),
            config_groups=simple["groups"],
            config_revision=simple["revision"],
            env_fields=env_cfg["fields"],
            env_revision=env_cfg["revision"],
            env_source_file=env_cfg["source_file"],
        )
