from typing import Any

from nonebot.adapters import Bot

from zhenxun import ui
from zhenxun.configs.config import BotConfig
from zhenxun.models.group_console import GroupConsole
from zhenxun.models.plugin_info import PluginInfo
from zhenxun.models.task_info import TaskInfo
from zhenxun.utils.enum import PluginType
from zhenxun.utils.exception import GroupConsoleNotFound
from zhenxun.utils.platform import PlatformUtils

from .strategy import get_strategy

_MAX_GROUPS = 60


async def build_plugin() -> bytes:
    """构造插件状态图片"""
    plugin_list = await PluginInfo.get_plugins(
        load_status=None,
        filter_parent=False,
        plugin_type__not=PluginType.HIDDEN,
    )
    rows = [
        {
            "id": plugin.id,
            "name": plugin.name,
            "module": plugin.module,
            "type": plugin.menu_type,
            "on": plugin.status,
            "block": plugin.block_type.value if plugin.block_type else "",
            "loaded": plugin.load_status,
            "author": plugin.author,
            "version": plugin.version,
            "gold": plugin.cost_gold,
        }
        for plugin in plugin_list
    ]
    opened = sum(row["on"] for row in rows)
    return await ui.render_template(
        "pages/builtin/plugin_status",
        data={
            "counts": [
                ("全部", len(rows)),
                ("开启", opened),
                ("关闭", len(rows) - opened),
                ("加载失败", sum(not row["loaded"] for row in rows)),
            ],
            "rows": rows,
        },
    )


async def build_task(bot: Bot, group_id: str | None) -> bytes:
    """构造被动技能状态图片

    参数:
        bot: Bot
        group_id: 群组id，为空时不显示群组状态

    返回:
        bytes: 图片
    """
    from zhenxun.services.bot_group_policy import bot_group_policy_service

    task_list = await TaskInfo.get_tasks(load_status=None)
    group = None
    blocked: set[str] = set()
    if group_id:
        group = await GroupConsole.get_group_db(group_id=group_id)
        if not group:
            raise GroupConsoleNotFound()
        forced, local = bot_group_policy_service.scene_blocks(
            PlatformUtils.get_storage_bot_id(bot),
            PlatformUtils.get_platform_scope(bot),
            group_id,
            task=True,
        )
        blocked = {*forced, *local}
    rows = [
        {
            "id": task.id,
            "name": task.name,
            "module": task.module,
            "on": task.status,
            "group": task.module not in blocked,
            "time": task.run_time,
        }
        for task in task_list
    ]
    opened = sum(row["on"] for row in rows)
    counts = [("全部", len(rows)), ("全局开启", opened)]
    if group:
        counts.append(("本群开启", sum(row["on"] and row["group"] for row in rows)))
    return await ui.render_template(
        "pages/builtin/task_status",
        data={"counts": counts, "rows": rows, "grouped": bool(group)},
    )


async def _joined_groups(bot: Bot) -> list[GroupConsole]:
    """获取 Bot 当前加入且有记录的群组

    参数:
        bot: Bot

    返回:
        list[GroupConsole]: 群组列表
    """
    online_groups, _ = await PlatformUtils.get_group_list(bot)
    valid_keys = {(str(g.group_id), g.channel_id) for g in online_groups}
    return [
        g
        for g in await GroupConsole.all()
        if (str(g.group_id), g.channel_id) in valid_keys
    ]


async def _render_group_report(
    states: list[tuple[str, str, str, list[GroupConsole]]], **data: Any
) -> bytes:
    """渲染群组状态报告，占绝大多数的状态不逐个列出，其余最多列出 60 个群

    参数:
        states: 每种状态的类型、名称、说明和群组，类型为 open 的计入开启数
        **data: 标题、说明、状态用词与命令提示

    返回:
        bytes: 图片
    """
    total = sum(len(groups) for *_, groups in states)
    return await ui.render_template(
        "pages/builtin/group_status",
        data={
            **data,
            "total": total,
            "open": sum(len(groups) for kind, *_, groups in states if kind == "open"),
            "states": [
                {
                    "kind": kind,
                    "text": text,
                    "hint": hint,
                    "count": len(groups),
                    "rows": [
                        {"id": str(g.group_id), "name": g.group_name}
                        for g in groups[:_MAX_GROUPS]
                    ]
                    if len(groups) <= total * 0.9
                    else [],
                }
                for kind, text, hint, groups in states
            ],
        },
    )


async def render_global_status(name: str, is_task: bool, bot: Bot) -> bytes:
    """渲染功能或被动在各个群的状态报告

    参数:
        name: 功能或被动名称
        is_task: 是否为被动
        bot: Bot

    返回:
        bytes: 图片

    异常:
        ValueError: 未找到对应的功能或被动
    """
    strategy = get_strategy(is_task)
    kind = strategy.entity_type_name
    info = await strategy.get_entity(name)
    if not info:
        raise ValueError(f"未找到{kind}: {name}")

    groups: dict[str, list[GroupConsole]] = {
        "global": [],
        "locked": [],
        "local": [],
        "open": [],
    }
    for group in await _joined_groups(bot):
        locked, local = await strategy.check_block_status(
            str(group.group_id), info.module
        )
        if not info.status:
            state = "global"
        elif locked:
            state = "locked"
        else:
            state = "local" if local else "open"
        groups[state].append(group)

    suffix = "被动" if is_task else ""
    return await _render_group_report(
        [
            (
                "global",
                "全局关闭",
                "超级用户全局关的，要先全局开启",
                groups["global"],
            ),
            ("locked", "系统禁用", "超级用户锁定的，群里打不开", groups["locked"]),
            ("local", "群内关闭", "群里自己关的", groups["local"]),
            ("open", "开启", "可以正常使用", groups["open"]),
        ],
        title=f"{kind}状态报告",
        subject=f"{kind}「{info.name}」在各个群里的情况",
        words=("开着", "关着"),
        tip=(
            "只改一个群",
            [f"{act}{suffix} {info.name} -g 群号" for act in ("开启", "关闭")],
        ),
    )


async def render_group_active_status(bot: Bot) -> bytes:
    """渲染各个群的醒来、休息状态报告

    参数:
        bot: Bot

    返回:
        bytes: 图片
    """
    groups = await _joined_groups(bot)
    return await _render_group_report(
        [
            ("rest", "休息中", "叫醒之前不会回应", [g for g in groups if not g.status]),
            ("open", "工作中", "正常回应", [g for g in groups if g.status]),
        ],
        title="工作状态统计",
        subject=f"{BotConfig.self_nickname}在各个群里醒着还是睡着",
        words=("醒着", "在休息"),
        tip=(
            "在群里叫醒或哄睡",
            [f"@{BotConfig.self_nickname} {act}" for act in ("醒来", "休息吧")],
        ),
    )
