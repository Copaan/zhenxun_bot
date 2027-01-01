from enum import Enum
from typing import Any, get_args

from arclet.alconna.typing import KeyWordVar
import nonebot
from nonebot.adapters import Bot, Event
from nonebot.compat import PydanticUndefined, model_fields
from nonebot.exception import SkippedException
from nonebot.permission import SUPERUSER
from nonebot.plugin import PluginMetadata
from nonebot_plugin_alconna import (
    Alconna,
    Args,
    Arparma,
    Match,
    MultiVar,
    Option,
    Subcommand,
    on_alconna,
    store_true,
)
from nonebot_plugin_session import EventSession
from pydantic import BaseModel, ValidationError

from zhenxun import ui
from zhenxun.configs.config import Config
from zhenxun.configs.utils import PluginExtraData, RegisterConfig
from zhenxun.models.group_console import GroupConsole
from zhenxun.services import group_settings_service
from zhenxun.services.log import logger
from zhenxun.services.runtime_mutation import RuntimeMutationBusyError
from zhenxun.services.tags import tag_manager
from zhenxun.utils.enum import PluginType
from zhenxun.utils.message import MessageUtils
from zhenxun.utils.platform import PlatformUtils
from zhenxun.utils.pydantic_compat import model_dump, parse_as
from zhenxun.utils.secret_mask import is_secret_name, mask_secret, mask_text

__plugin_meta__ = PluginMetadata(
    name="插件配置管理",
    description="一个统一的命令，用于管理所有插件的分群配置",
    usage="""
### ⚙️ 插件配置管理 (pconf)
---
一个统一的命令，用于管理所有插件的分群或全局配置。

#### **📖 命令格式**
`pconf <子命令> [参数] [选项]`

#### **🎯 目标选项 (互斥)**
-   `-g, --group <群号...>`: 指定一个或多个群组ID **(SUPERUSER)**
-   `-t, --tag <标签名>`: 指定一个群组标签 **(SUPERUSER)**
-   `--all`: 对当前Bot所在的所有群组执行操作 **(SUPERUSER)**
-   `--global`: 操作全局配置 (config.yaml) **(SUPERUSER)**
-   **(无)**: 在群聊中操作时，默认目标为当前群。

#### **📋 子命令列表**
*   **`list` (或 `ls`)**: 查看列表
    *   `pconf list`: 查看所有支持分群配置的插件。
    *   `pconf list -p <插件名>`: 查看当前群的配置，私聊时为默认值，`-g` 可指定群。
    *   `pconf list -p <插件名> --all`: 查看所有群组对该插件的配置。
    *   `pconf list -p <插件名> --global`: 查看指定插件的全局可配置项。

*   **`get <配置项>`**: 获取配置值
    *   `pconf get <配置项> -p <插件名>`: 获取当前群的配置值。
    *   `pconf get <配置项> -p <插件名> -g <群号>`: 获取指定群的配置值。

*   **`set <key=value...>`**: 设置一个或多个配置值
    *   `pconf set key1=value1 key2=value2 -p <插件名>`

*   **`reset [配置项]`**: 重置配置为默认值
    *   `pconf reset -p <插件名>`: 重置当前群该插件的所有配置。
    *   `pconf reset <配置项> -p <插件名>`: 重置当前群该插件的指定配置项。
    """,
    extra=PluginExtraData(
        author="HibiKier",
        version="1.0",
        plugin_type=PluginType.SUPERUSER,
        superuser_guide={
            "配置与主题": [
                ("可配插件", "pconf list"),
                ("查看配置", "pconf list -p 〈插件名〉"),
                ("详细用法", "帮助 {plugin}"),
            ]
        },
        configs=[
            RegisterConfig(
                module="plugin_config_manager",
                key="SHOW_DEFAULT_CONFIG_IN_ALL",
                value=False,
                help="在使用 --all 查询时，是否显示配置为默认值的群组",
                default_value=False,
                type=bool,
            ),
        ],
    ).to_dict(),
)


pconf_cmd = on_alconna(
    Alconna(
        "pconf",
        Subcommand(
            "list",
            alias=["ls"],
            help_text="查看插件或配置项列表",
        ),
        Subcommand(
            "get",
            Args["key", str],
            help_text="获取配置值",
        ),
        Subcommand(
            "set",
            Args["settings", MultiVar(KeyWordVar(Any))],
            help_text="设置配置值",
        ),
        Subcommand(
            "reset",
            Args["key?", str],
            help_text="重置配置",
        ),
        Option("-p|--plugin", Args["plugin_name", str], help_text="指定插件名"),
        Option("-g|--group", Args["group_ids", MultiVar(str)], help_text="指定群组ID"),
        Option("-t|--tag", Args["tag_name", str], help_text="指定群组标签"),
        Option("--all", action=store_true, help_text="操作所有群组"),
        Option("--global", action=store_true, help_text="操作全局配置"),
    ),
    permission=SUPERUSER,
    priority=5,
    block=True,
)


async def get_plugin_config_model(plugin_name: str) -> type[BaseModel] | None:
    """通过插件名查找其注册的分群配置模型"""
    for p in nonebot.get_loaded_plugins():
        if p.name == plugin_name and p.metadata and p.metadata.extra:
            extra = PluginExtraData.from_extra(p.metadata.extra, p.name)
            if extra.group_config_model:
                return extra.group_config_model
    return None


def _plain(value: Any) -> Any:
    """把配置值转换为只含基础类型的内容，便于比较和展示

    参数:
        value: 配置值

    返回:
        Any: 基础类型、列表或字典
    """
    if isinstance(value, BaseModel):
        value = model_dump(value)
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, dict):
        return {str(_plain(k)): _plain(v) for k, v in value.items()}
    if isinstance(value, list | tuple | set | frozenset):
        return [_plain(v) for v in value]
    if value is None or isinstance(value, bool | int | float | str):
        return value
    return str(value)


def _mask(value: Any, secret: bool) -> Any:
    """隐藏配置值里的密钥，字典按各自的键名继续判断

    参数:
        value: `_plain` 处理后的配置值
        secret: 该值是否属于密钥配置

    返回:
        Any: 可以展示的配置值
    """
    if isinstance(value, dict):
        return {k: _mask(v, secret or is_secret_name(k)) for k, v in value.items()}
    if isinstance(value, list):
        return [_mask(v, secret) for v in value]
    if isinstance(value, str):
        return mask_secret(value) if secret else mask_text(value)
    return value


def _is_secret(plugin_name: str, key: str) -> bool:
    """判断插件的全局配置项是否为密钥配置

    参数:
        plugin_name: 插件模块名
        key: 配置名

    返回:
        bool: 是否需要隐藏配置值
    """
    group = Config.get(plugin_name)
    item = group.configs.get(key.upper()) if group else None
    return is_secret_name(key) or bool(item and item.ui and item.ui.secret)


def _text(value: Any, max_len: int = 400) -> str:
    """配置值的单行文字

    参数:
        value: `_plain` 处理后的配置值
        max_len: 最大长度

    返回:
        str: 展示文字
    """
    if isinstance(value, bool):
        text = "开" if value else "关"
    elif value is None or value == "":
        text = "没填"
    elif isinstance(value, dict):
        text = "，".join(f"{k}: {_text(v)}" for k, v in value.items()) or "空"
    elif isinstance(value, list):
        text = "、".join(_text(v) for v in value) or "空"
    else:
        text = str(value)
    return f"{text[:max_len]}……" if len(text) > max_len else text


def _config_item(
    key: str, value: Any, default: Any, type_: Any, help_text: str | None, secret: bool
) -> dict[str, Any]:
    """整理一项配置的展示内容

    参数:
        key: 配置名
        value: 当前值
        default: 默认值
        type_: 配置类型
        help_text: 说明
        secret: 是否为密钥配置

    返回:
        dict[str, Any]: 模板数据
    """
    value, default = _plain(value), _plain(default)
    changed = value != default
    value, default = _mask(value, secret), _mask(default, secret)
    if isinstance(value, bool):
        kind = "bool"
    elif isinstance(value, int | float):
        kind = "number"
    elif isinstance(value, dict | list):
        kind = "dict" if isinstance(value, dict) else "list"
        rows = list(value.items()) if isinstance(value, dict) else value
        value = [
            (row[0], _text(row[1])) if kind == "dict" else _text(row)
            for row in rows[:40]
        ]
        if len(rows) > 40:
            more = f"还有 {len(rows) - 40} 项"
            value.append(("……", more) if kind == "dict" else more)
    else:
        text = value or ""
        kind = "long" if len(text) > 40 or "\n" in text else "text"
        value = _text(text) if text else ""
    type_name = ""
    if type_ is not None:
        plain_type = isinstance(type_, type) and not get_args(type_)
        type_name = type_.__name__ if plain_type else str(type_).replace("typing.", "")
    return {
        "key": key,
        "kind": kind,
        "value": value,
        "help": help_text or "",
        "type": type_name,
        "default": _text(default, 80),
        "changed": changed,
    }


async def _render(page: str, plugin_name: str, data: dict[str, Any]) -> list[bytes]:
    """渲染插件配置页面

    参数:
        page: 页面名称
        plugin_name: 插件模块名
        data: 模板数据

    返回:
        list[bytes]: 页面图片
    """
    plugin = nonebot.get_plugin(plugin_name)
    name = plugin.metadata.name if plugin and plugin.metadata else plugin_name
    return await ui.render_pages(
        f"pages/builtin/{page}",
        data={"name": name, **data},
        is_page=True,
        clip_selector=".wrapper",
        clip_padding=0,
        disable_animations=True,
    )


async def _global_config_image(plugin_name: str) -> list[bytes] | None:
    """插件全局配置的图片

    参数:
        plugin_name: 插件模块名

    返回:
        list[bytes] | None: 图片，插件没有全局配置时为 None
    """
    group = Config.get(plugin_name)
    if not group or not group.configs:
        return None
    return await _render(
        "plugin_config",
        plugin_name,
        {
            "scope": f"全局设置 · {plugin_name}",
            "command": f"pconf set 名称=值 -p {plugin_name} --global",
            "items": [
                _config_item(
                    key,
                    item.default_value if item.value is None else item.value,
                    item.default_value,
                    item.type,
                    item.help,
                    _is_secret(plugin_name, key),
                )
                for key, item in group.configs.items()
            ],
        },
    )


def _field_default(field: Any) -> Any:
    """分群配置项的默认值，必填项没有默认值时为 None"""
    default = field.get_default()
    return None if default in (PydanticUndefined, ...) else default


async def _group_config_image(
    plugin_name: str, fields: list[Any], group_id: str | None
) -> list[bytes]:
    """插件在一个群里的配置图片

    参数:
        plugin_name: 插件模块名
        fields: 分群配置项
        group_id: 群号，为空时展示默认值

    返回:
        list[bytes]: 配置图片
    """
    settings: dict[str, Any] = {}
    scope = "默认设置"
    if group_id:
        settings = await group_settings_service.get_all_for_plugin(
            group_id, plugin_name
        )
        group = await GroupConsole.get_or_none(
            group_id=group_id, channel_id__isnull=True
        )
        scope = f"{group.group_name} {group_id}" if group else f"群 {group_id}"
    return await _render(
        "plugin_config",
        plugin_name,
        {
            "scope": f"{scope} · {plugin_name}",
            "command": f"pconf set 名称=值 -p {plugin_name} -g {group_id or '群号'}",
            "items": [
                _config_item(
                    field.name,
                    settings.get(field.name, default),
                    default,
                    field.annotation,
                    field.field_info.description,
                    is_secret_name(field.name),
                )
                for field in fields
                for default in (_field_default(field),)
            ],
        },
    )


async def _all_groups_image(
    plugin_name: str, fields: list[Any], groups: list[GroupConsole]
) -> list[bytes]:
    """各群改过的插件配置图片，SHOW_DEFAULT_CONFIG_IN_ALL 开启时也列出没改过的群

    参数:
        plugin_name: 插件模块名
        fields: 分群配置项
        groups: 群组列表

    返回:
        list[bytes]: 配置图片
    """
    show_default = Config.get_config(
        "plugin_config_manager", "SHOW_DEFAULT_CONFIG_IN_ALL", False
    )
    rows = []
    for group in groups:
        settings = await group_settings_service.get_all_for_plugin(
            group.group_id, plugin_name
        )
        values = []
        for field in fields:
            default = _field_default(field)
            value = _plain(settings.get(field.name, default))
            if value != _plain(default):
                shown = _mask(value, is_secret_name(field.name))
                values.append((field.name, _text(shown, 120)))
        if values or show_default:
            rows.append(
                {"id": group.group_id, "name": group.group_name, "values": values}
            )
    return await _render(
        "plugin_config_groups",
        plugin_name,
        {
            "command": f"pconf set 名称=值 -p {plugin_name} -g 群号",
            "changed": sum(bool(row["values"]) for row in rows),
            "groups": rows,
        },
    )


async def GetTargets(
    bot: Bot, event: Event, session: EventSession, arp: Arparma
) -> list[str]:
    """
    依赖注入，根据 -g, -t, --all 或当前会话解析目标群组ID列表，并进行权限检查。
    """
    is_superuser = await SUPERUSER(bot, event)

    if group_ids_match := arp.query[list[str]]("group.group_ids"):
        if not is_superuser:
            logger.warning(f"非超级用户 {session.id1} 尝试使用 -g 参数。")
            raise SkippedException("权限不足")
        return group_ids_match

    if tag_name_match := arp.query[str]("tag.tag_name"):
        if not is_superuser:
            logger.warning(f"非超级用户 {session.id1} 尝试使用 -t 参数。")
            raise SkippedException("权限不足")

        resolved_groups = await tag_manager.resolve_tag_to_group_ids(
            tag_name_match, bot=bot
        )
        if not resolved_groups:
            await pconf_cmd.finish(f"标签 '{tag_name_match}' 没有匹配到任何群组。")
        return resolved_groups

    if arp.find("all"):
        if not is_superuser:
            logger.warning(f"非超级用户 {session.id1} 尝试使用 --all 参数。")
            raise SkippedException("权限不足")
        from zhenxun.utils.platform import PlatformUtils

        all_groups, _ = await PlatformUtils.get_group_list(bot)
        return [g.group_id for g in all_groups]

    if gid := session.id3 or session.id2:
        return [gid]

    if not is_superuser:
        logger.warning(f"管理员 {session.id1} 尝试在私聊中操作分群配置。")
        raise SkippedException("权限不足")

    await pconf_cmd.finish(
        "超级用户在私聊中操作时，必须使用 -g <群号>、-t <标签名> 或 --all 指定目标群组"
    )


@pconf_cmd.assign("list")
async def handle_list(arp: Arparma, bot: Bot, event: Event, session: EventSession):
    """处理 list 子命令"""
    plugin_name_str = None
    is_superuser = await SUPERUSER(bot, event)
    if arp.find("plugin"):
        plugin_name_str = arp.query[str]("plugin.plugin_name")

    if plugin_name_str:
        if arp.find("global"):
            if not is_superuser:
                await MessageUtils.build_message(
                    "只有超级用户才能查看全局配置。"
                ).finish()
            image = await _global_config_image(plugin_name_str)
            if image is None:
                await MessageUtils.build_message(
                    f"插件 '{plugin_name_str}' 没有可配置的全局项。"
                ).finish()
            await MessageUtils.build_message(image).finish()

        model = await get_plugin_config_model(plugin_name_str)
        fields = model_fields(model) if model else []
        if not fields:
            await MessageUtils.build_message(
                f"插件 '{plugin_name_str}' 不支持分群配置。"
            ).finish()

        if arp.find("all"):
            if not is_superuser:
                await MessageUtils.build_message(
                    "只有超级用户才能查看所有群的配置。"
                ).finish()
            all_groups, _ = await PlatformUtils.get_group_list(bot)
            if not all_groups:
                await MessageUtils.build_message("机器人未加入任何群组。").finish()
            image = await _all_groups_image(plugin_name_str, fields, all_groups)
        else:
            group_id = session.id3 or session.id2
            if (group_ids := arp.query[list[str]]("group.group_ids")) and is_superuser:
                group_id = group_ids[0]
            image = await _group_config_image(plugin_name_str, fields, group_id)
        await MessageUtils.build_message(image).finish()

    else:
        configurable_plugins = []
        for p in nonebot.get_loaded_plugins():
            if p.metadata and p.metadata.extra:
                extra = PluginExtraData.from_extra(p.metadata.extra, p.name)
                if extra.group_config_model:
                    configurable_plugins.append(p.name)

        if not configurable_plugins:
            await MessageUtils.build_message("当前没有插件支持分群配置。").finish()

        await MessageUtils.build_message(
            "支持分群配置的插件列表:\n"
            + "\n".join(f"- {name}" for name in configurable_plugins)
        ).finish()


@pconf_cmd.assign("get")
async def handle_get(
    arp: Arparma,
    key: Match[str],
    bot: Bot,
    event: Event,
    session: EventSession,
):
    if not arp.find("plugin"):
        await pconf_cmd.finish("必须使用 -p <插件名> 指定要操作的插件。")
    plugin_name_str = arp.query[str]("plugin.plugin_name")
    if not plugin_name_str:
        await pconf_cmd.finish("插件名不能为空。")
    is_superuser = await SUPERUSER(bot, event)

    if arp.find("global"):
        if not is_superuser:
            await MessageUtils.build_message("只有超级用户才能获取全局配置。").finish()
        value = _mask(
            _plain(Config.get_config(plugin_name_str, key.result)),
            _is_secret(plugin_name_str, key.result),
        )
        await MessageUtils.build_message(
            f"全局配置项 '{key.result}' 的值为: {value}"
        ).finish()
    else:
        target_group_ids = await GetTargets(bot, event, session, arp)
        target_group_id = target_group_ids[0]
        value = await group_settings_service.get(
            target_group_id, plugin_name_str, key.result
        )
        value = _mask(_plain(value), is_secret_name(key.result))
        await MessageUtils.build_message(
            f"群组 {target_group_id} 的配置项 '{key.result}' 的值为: {value}"
        ).finish()


@pconf_cmd.assign("set")
async def handle_set(
    arp: Arparma,
    settings: Match[dict],
    bot: Bot,
    event: Event,
    session: EventSession,
):
    if not arp.find("plugin"):
        await pconf_cmd.finish("必须使用 -p <插件名> 指定要操作的插件。")
    plugin_name_str = arp.query[str]("plugin.plugin_name")
    if not plugin_name_str:
        await pconf_cmd.finish("插件名不能为空。")
    is_superuser = await SUPERUSER(bot, event)

    is_global = arp.find("global")

    if is_global:
        if not is_superuser:
            await MessageUtils.build_message("只有超级用户才能设置全局配置。").finish()
        config_group = Config.get(plugin_name_str)
        if not config_group or not config_group.configs:
            await MessageUtils.build_message(
                f"插件 '{plugin_name_str}' 没有可配置的全局项。"
            ).finish()

        changes = {}
        success_messages = []
        for key, value_str in settings.result.items():
            config_model = config_group.configs.get(key.upper())
            if not config_model:
                await MessageUtils.build_message(
                    f"❌ 全局配置项 '{key}' 不存在。"
                ).send()
                continue

            target_type = config_model.type
            if target_type is None:
                if config_model.default_value is not None:
                    target_type = type(config_model.default_value)
                elif config_model.value is not None:
                    target_type = type(config_model.value)

            converted_value: Any = value_str
            if target_type and value_str is not None:
                try:
                    converted_value = parse_as(target_type, value_str)
                except (ValidationError, TypeError, ValueError) as e:
                    type_name = getattr(target_type, "__name__", str(target_type))
                    await MessageUtils.build_message(
                        f"❌ 配置项 '{key}' 的值 '{value_str}' "
                        f"无法转换为期望的类型 '{type_name}': {e}"
                    ).send()
                    continue

            changes[key.upper()] = converted_value
            success_messages.append(f"  - 配置项 '{key}' 已设置为: `{converted_value}`")
        if changes:
            try:
                Config.update_configs(plugin_name_str, changes)
            except RuntimeMutationBusyError:
                await pconf_cmd.finish("配置暂不可写，请核对迁移任务后重试。")
            response_msg = (
                f"✅ 插件 '{plugin_name_str}' 的全局配置已更新:\n"
                + "\n".join(success_messages)
            )
            await MessageUtils.build_message(response_msg).finish()
    else:
        model = await get_plugin_config_model(plugin_name_str)
        if not model:
            await MessageUtils.build_message(
                f"插件 '{plugin_name_str}' 不支持分群配置。"
            ).finish()

        target_group_ids = await GetTargets(bot, event, session, arp)
        model_fields_map = {field.name: field for field in model_fields(model)}

        success_groups = []
        failed_groups = []
        update_details = []

        for group_id in target_group_ids:
            for key, value_str in settings.result.items():
                field = model_fields_map.get(key)
                if not field:
                    await MessageUtils.build_message(
                        f"配置项 '{key}' 在插件 '{plugin_name_str}' 中不存在。"
                    ).finish()

                try:
                    validated_value = (
                        parse_as(field.annotation, value_str)
                        if field.annotation is not None
                        else value_str
                    )
                    await group_settings_service.set_key_value(
                        group_id, plugin_name_str, key, validated_value
                    )
                    if group_id not in success_groups:
                        success_groups.append(group_id)

                    if (key, validated_value) not in update_details:
                        update_details.append((key, validated_value))
                except (ValidationError, TypeError, ValueError) as e:
                    failed_groups.append(
                        (group_id, f"配置项 '{key}' 值 '{value_str}' 类型错误: {e}")
                    )
                except Exception as e:
                    failed_groups.append((group_id, f"内部错误: {e}"))

        if len(target_group_ids) == 1:
            group_id = target_group_ids[0]
            if group_id in success_groups and group_id not in [
                g[0] for g in failed_groups
            ]:
                settings_summary = [
                    f"  - '{k}' 已设置为: `{v}`" for k, v in update_details
                ]
                msg = (
                    f"✅ 群组 {group_id} 插件 '{plugin_name_str}' 配置更新成功:\n"
                    + "\n".join(settings_summary)
                )
            else:
                errors = [f[1] for f in failed_groups if f[0] == group_id]
                msg = (
                    f"❌ 群组 {group_id} 插件 '{plugin_name_str}' 配置更新失败:\n"
                    + "\n".join(errors)
                )
        else:
            settings_count = len(settings.result)
            msg = (
                f"✅ 批量为 {len(success_groups)} 个群组设置了 "
                f"{settings_count} 个配置项。"
            )
            if failed_groups:
                failed_count = len({g[0] for g in failed_groups})
                msg += f"\n❌ 其中 {failed_count} 个群组部分或全部设置失败。"

        await MessageUtils.build_message(msg).finish()


@pconf_cmd.assign("reset")
async def handle_reset(
    arp: Arparma,
    key: Match[str],
    bot: Bot,
    event: Event,
    session: EventSession,
):
    if not arp.find("plugin"):
        await pconf_cmd.finish("必须使用 -p <插件名> 指定要操作的插件。")
    plugin_name_str = arp.query[str]("plugin.plugin_name")
    if not plugin_name_str:
        await pconf_cmd.finish("插件名不能为空。")
    is_superuser = await SUPERUSER(bot, event)

    if arp.find("global"):
        if not is_superuser:
            await MessageUtils.build_message("只有超级用户才能重置全局配置。").finish()
        await MessageUtils.build_message("全局配置重置功能暂未实现。").finish()
    else:
        target_group_ids = await GetTargets(bot, event, session, arp)
        key_str = key.result if key.available else None

        success_groups = []
        failed_groups = []

        for group_id in target_group_ids:
            try:
                if key_str:
                    await group_settings_service.reset_key(
                        group_id, plugin_name_str, key_str
                    )
                else:
                    await group_settings_service.reset_all_for_plugin(
                        group_id, plugin_name_str
                    )
                success_groups.append(group_id)
            except Exception as e:
                failed_groups.append((group_id, str(e)))

        action = f"配置项 '{key_str}'" if key_str else "所有配置"

        if len(target_group_ids) == 1:
            if success_groups:
                msg = (
                    f"✅ 群组 {target_group_ids[0]} 中插件 '{plugin_name_str}' "
                    f"的 {action} 已成功重置。"
                )
            else:
                msg = (
                    f"❌ 群组 {target_group_ids[0]} 中插件 '{plugin_name_str}' "
                    f"的 {action} 重置失败: {failed_groups[0][1]}"
                )
        else:
            msg = (
                f"✅ 批量操作完成: 成功为 {len(success_groups)} 个群组重置了 {action}。"
            )
            if failed_groups:
                failed_count = len({g[0] for g in failed_groups})
                msg += f"\n❌ 其中 {failed_count} 个群组操作失败。"
        await MessageUtils.build_message(msg).finish()
