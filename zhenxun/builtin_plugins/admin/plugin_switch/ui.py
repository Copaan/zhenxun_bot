from typing import Any

from nonebot.adapters import Bot

from zhenxun import ui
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
        counts.append(("本群开启", sum(row["group"] for row in rows)))
    return await ui.render_template(
        "pages/builtin/task_status",
        data={"counts": counts, "rows": rows, "grouped": bool(group)},
    )


async def render_global_status(name: str, is_task: bool, bot: Bot) -> bytes:
    """渲染全局状态报表，含差异化过滤和双栏展示"""
    strategy = get_strategy(is_task)
    info = await strategy.get_entity(name)
    if not info:
        raise ValueError(f"未找到{strategy.entity_type_name}: {name}")

    module = info.module
    default_status = info.status

    online_groups, _ = await PlatformUtils.get_group_list(bot)
    valid_keys = {(str(g.group_id), g.channel_id) for g in online_groups}

    all_db_groups = await GroupConsole.all()
    target_groups = [
        g for g in all_db_groups if (str(g.group_id), g.channel_id) in valid_keys
    ]

    total_count = len(target_groups)
    status_data = []
    for group in target_groups:
        gid = str(group.group_id)
        is_su_blocked, is_norm_blocked = await strategy.check_block_status(gid, module)
        is_open = bool(default_status) and not is_su_blocked and not is_norm_blocked

        if not default_status:
            status_text, badge_color = "全局关闭", "error"
        elif is_su_blocked:
            status_text, badge_color = "系统禁用", "error"
        elif is_norm_blocked:
            status_text, badge_color = "群内关闭", "warning"
        else:
            status_text, badge_color = "开启", "success"

        status_data.append(
            {
                "id": str(group.group_id),
                "name": group.group_name,
                "status": is_open,
                "text": status_text,
                "color": badge_color,
            }
        )

    open_list = [item for item in status_data if item["status"]]
    close_list = [item for item in status_data if not item["status"]]
    open_count = len(open_list)
    open_rate = open_count / total_count if total_count > 0 else 0

    kind = strategy.entity_type_name
    notice = f"{total_count} 个群的状态全都一样，没有需要单独留意的群"
    if not default_status:
        notice = f"{kind}「{name}」已经全局关闭，所有群都用不了"
    elif not total_count:
        notice = "当前没有已加入的群组记录"

    display_list = []
    list_note = ""
    if total_count > 0 and default_status:
        if open_rate > 0.9:
            display_list = close_list
            list_note = f"其余 {open_count} 个群都已开启"
        elif open_rate < 0.1:
            display_list = open_list
            list_note = f"其余 {len(close_list)} 个群都已关闭"
        else:
            display_list = sorted(status_data, key=lambda x: not x["status"])

    return await _render_group_report(
        title=f"{kind}状态报告",
        counts=[
            ("总群数", total_count),
            ("已开启", open_count),
            ("已关闭", len(close_list)),
        ],
        rate=open_rate,
        rate_label=f"{kind}「{name}」的开启率",
        rows=display_list,
        list_title="与多数群不同的群" if list_note else "群组状态",
        list_note=list_note,
        notice="" if display_list else notice,
        closed=not default_status,
    )


async def render_group_active_status(bot: Bot) -> bytes:
    """渲染群组醒来/休眠状态报表"""
    online_groups, _ = await PlatformUtils.get_group_list(bot)
    valid_keys = {(str(g.group_id), g.channel_id) for g in online_groups}
    all_db_groups = await GroupConsole.all()
    target_groups = [
        g for g in all_db_groups if (str(g.group_id), g.channel_id) in valid_keys
    ]

    total_count = len(target_groups)
    status_data = [
        {
            "id": str(group.group_id),
            "name": group.group_name,
            "status": group.status,
            "text": "工作中" if group.status else "休息中",
            "color": "success" if group.status else "info",
        }
        for group in target_groups
    ]

    wake_list = [item for item in status_data if item["status"]]
    sleep_list = [item for item in status_data if not item["status"]]
    wake_rate = len(wake_list) / total_count if total_count > 0 else 0

    display_list, list_title, list_note = status_data, "群组状态", ""
    if wake_rate > 0.9:
        display_list, list_title = sleep_list, "休息中的群"
        list_note = f"其余 {len(wake_list)} 个群正常工作中"
    elif wake_rate < 0.1:
        display_list, list_title = wake_list, "工作中的群"
        list_note = f"其余 {len(sleep_list)} 个群休息中"

    notice = ""
    if not total_count:
        notice = "当前没有已加入的群组记录"
    elif not display_list:
        state = "工作中" if wake_rate > 0.5 else "休息中"
        notice = f"{total_count} 个群现在全都是{state}"

    return await _render_group_report(
        title="工作状态统计",
        counts=[
            ("管理群总数", total_count),
            ("工作中", len(wake_list)),
            ("休息中", len(sleep_list)),
        ],
        rate=wake_rate,
        rate_label="工作中的群占比",
        rows=display_list,
        list_title=list_title,
        list_note=list_note,
        notice=notice,
        closed=wake_rate < 0.5,
    )


async def _render_group_report(rows: list[dict[str, Any]], **data: Any) -> bytes:
    """渲染群组状态报告，群组过多时只列出前 60 个

    参数:
        rows: 需要列出的群组
        **data: 标题、数量、占比与提示等页面数据

    返回:
        bytes: 图片
    """
    data["rows"] = rows[:_MAX_GROUPS]
    data["more"] = max(len(rows) - _MAX_GROUPS, 0)
    return await ui.render_template("pages/builtin/group_status", data=data)
