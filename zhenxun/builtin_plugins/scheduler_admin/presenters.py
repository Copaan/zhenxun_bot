from datetime import datetime, timedelta
from typing import Any

import nonebot

from zhenxun import ui
from zhenxun.models.group_console import GroupConsole
from zhenxun.models.scheduled_job import ScheduledJob
from zhenxun.services import scheduler_manager
from zhenxun.services.hot_query_cache import get_member_names
from zhenxun.services.scheduler.registry import scheduler_registry
from zhenxun.services.scheduler.types import TargetType
from zhenxun.utils.pydantic_compat import model_json_schema
from zhenxun.utils.time_utils import TimeUtils

_WEEKDAY_NAMES = "一二三四五六日"
_WEEKDAYS = dict(
    zip(["mon", "tue", "wed", "thu", "fri", "sat", "sun"], _WEEKDAY_NAMES)
) | {str(i): name for i, name in enumerate(_WEEKDAY_NAMES)}
"""APScheduler 的星期写法 -> 中文，数字从 0（周一）开始"""
_TARGET_KINDS = {
    TargetType.GLOBAL.value: ("全局", "全局"),
    TargetType.ALL_GROUPS.value: ("全部", "所有群组"),
    TargetType.TAG.value: ("标签", "标签 {}"),
    TargetType.GROUP.value: ("群", "群 {}"),
    TargetType.USER.value: ("用户", "用户 {}"),
}
"""目标类型 -> (时刻表上的图标类别, 目标文字)"""


def _get_schedule_attr(schedule: ScheduledJob | dict, attr_name: str) -> Any:
    """兼容地从字典或对象获取属性"""
    if isinstance(schedule, dict):
        return schedule.get(attr_name)
    return getattr(schedule, attr_name, None)


def _weekday_text(value: str) -> str | None:
    """星期字段的中文写法

    参数:
        value: 逗号分隔的星期或星期范围

    返回:
        str | None: 中文写法，包含步长等写法时为 None
    """
    texts = []
    for part in value.lower().split(","):
        days = [_WEEKDAYS.get(day.strip()) for day in part.split("-")]
        if None in days or len(days) > 2:
            return None
        texts.append("至".join(f"周{day}" for day in days))
    return "每" + "、".join(texts)


def _format_cron(config: dict) -> str:
    """cron 触发器的中文描述

    参数:
        config: 触发器配置

    返回:
        str: 中文描述，无法简单描述时为“分 时 日 月 周”五段表达式
    """

    def field(name: str, default: str = "*") -> str:
        value = config.get(name)
        return default if value is None else str(value).strip()

    day, month, weekday = field("day"), field("month"), field("day_of_week")
    hour = field("hour", "*" if config.get("minute") is not None else "0")
    minute = field("minute", "0")
    raw = f"cron {minute} {hour} {day} {month} {weekday}"

    if (day, month, weekday) == ("*", "*", "*"):
        date = "每天"
    elif (day, month) == ("*", "*"):
        date = _weekday_text(weekday)
    elif weekday == "*" and day.isdigit() and (month == "*" or month.isdigit()):
        date = f"每月 {day} 日" if month == "*" else f"每年 {month} 月 {day} 日"
    else:
        date = None
    if date is None:
        return raw

    hours = hour.split(",")
    if minute.isdigit() and all(h.isdigit() for h in hours):
        clock = "、".join(f"{int(h):02d}:{int(minute):02d}" for h in hours)
        return f"{date} {clock}"
    if minute.isdigit() and hour == "*":
        clock = "每小时整点" if int(minute) == 0 else f"每小时的第 {minute} 分"
    elif minute == "0" and hour[:2] == "*/" and hour[2:].isdigit():
        clock = f"每 {hour[2:]} 小时"
    elif hour == "*" and minute == "*":
        clock = "每分钟"
    elif hour == "*" and minute[:2] == "*/" and minute[2:].isdigit():
        clock = f"每 {minute[2:]} 分钟"
    else:
        return raw
    return clock if date == "每天" else f"{date} {clock}"


def _format_trigger_info(schedule: ScheduledJob | dict) -> str:
    """格式化触发器信息为可读字符串（兼容字典和对象）"""
    trigger_type = _get_schedule_attr(schedule, "trigger_type")
    config = _get_schedule_attr(schedule, "trigger_config")

    if not isinstance(config, dict):
        return f"配置错误: {config}"

    if trigger_type == "cron":
        return _format_cron(config)
    elif trigger_type == "interval":
        units = {
            "weeks": "周",
            "days": "天",
            "hours": "小时",
            "minutes": "分钟",
            "seconds": "秒",
        }
        for unit, unit_name in units.items():
            if value := config.get(unit):
                return f"每 {value} {unit_name}"
        return "未知间隔"
    elif trigger_type == "date":
        run_date = str(config.get("run_date", ""))[:16].replace("T", " ")
        return f"{run_date} 只跑一次"
    else:
        return f"未知触发器类型: {trigger_type}"


def _format_operation_result_card(
    title: str, schedule_info: ScheduledJob, extra_info: list[str] | None = None
) -> str:
    """
    生成一个标准的操作结果信息卡片。

    参数:
        title: 卡片的标题 (例如 "✅ 成功暂停定时任务!")
        schedule_info: 相关的 ScheduledJob 对象
        extra_info: (可选) 额外的补充信息行
    """
    target_desc = format_target_info(
        schedule_info.target_type, schedule_info.target_identifier
    )

    info_lines = [
        title,
        f"✓ 任务 ID: {schedule_info.id}",
        f"🖋 插件: {schedule_info.plugin_name}",
        f"🎯 目标: {target_desc}",
        f"⏰ 时间: {_format_trigger_info(schedule_info)}",
    ]
    if extra_info:
        info_lines.extend(extra_info)

    return "\n".join(info_lines)


def format_pause_success(schedule_info: ScheduledJob) -> str:
    """格式化暂停成功的消息"""
    return _format_operation_result_card("✅ 成功暂停定时任务!", schedule_info)


def format_resume_success(schedule_info: ScheduledJob) -> str:
    """格式化恢复成功的消息"""
    return _format_operation_result_card("▶️ 成功恢复定时任务!", schedule_info)


def format_remove_success(schedule_info: ScheduledJob) -> str:
    """格式化删除成功的消息"""
    return _format_operation_result_card("❌ 成功删除定时任务!", schedule_info)


def format_trigger_success(schedule_info: ScheduledJob) -> str:
    """格式化手动触发成功的消息"""
    return _format_operation_result_card("🚀 成功手动触发定时任务!", schedule_info)


def format_update_success(schedule_info: ScheduledJob) -> str:
    """格式化更新成功的消息"""
    return _format_operation_result_card("🔄️ 成功更新定时任务配置!", schedule_info)


def _format_params(schedule_status: dict) -> str:
    """将任务参数格式化为人类可读的字符串"""
    if kwargs := schedule_status.get("job_kwargs"):
        return " | ".join(f"{k}: {v}" for k, v in kwargs.items())
    return "-"


def _wait_text(seconds: float) -> str:
    """距离下次运行的时长文字

    参数:
        seconds: 剩余秒数

    返回:
        str: 最多两级单位的时长
    """
    minutes = int(seconds // 60)
    if minutes < 1:
        return "马上就到"
    days, minutes = divmod(minutes, 1440)
    hours, minutes = divmod(minutes, 60)
    units = [(days, "天"), (hours, "小时"), (minutes, "分钟")]
    while not units[0][0]:
        units.pop(0)
    return " ".join(f"{value} {unit}" for value, unit in units[:2] if value) + "后"


def _day_text(day: datetime) -> str:
    """日期与星期的展示文字"""
    return f"{day.month} 月 {day.day} 日 周{_WEEKDAY_NAMES[day.weekday()]}"


async def _schedule_rows(statuses: list[dict]) -> list[dict[str, Any]]:
    """整理时刻表每一行的展示内容

    参数:
        statuses: 任务状态

    返回:
        list[dict[str, Any]]: 展示内容，next 为下次运行时间，没有时为 None
    """
    targets: dict[str, set[str]] = {}
    for s in statuses:
        targets.setdefault(s["target_type"], set()).add(s["target_identifier"])
    names = {
        TargetType.GROUP.value: dict(
            await GroupConsole.filter(
                group_id__in=targets.get(TargetType.GROUP.value, ())
            ).values_list("group_id", "group_name")
        ),
        TargetType.USER.value: await get_member_names(
            targets.get(TargetType.USER.value, ())
        ),
    }
    rows = []
    for s in statuses:
        target_type, target_id = s["target_type"], s["target_identifier"]
        kind, text = _TARGET_KINDS.get(target_type, ("全局", f"{target_type} {{}}"))
        name = names.get(target_type, {}).get(target_id)
        plugin = nonebot.get_plugin(s["plugin_name"])
        title = plugin.metadata.name if plugin and plugin.metadata else s["plugin_name"]
        args = [
            (key, str(value)[:80])
            for key, value in (s.get("job_kwargs") or {}).items()
            if value not in (None, "")
        ]
        if s.get("name"):
            args.insert(0, ("插件", title))
        next_run = s["next_run_time"]
        rows.append(
            {
                "id": s["id"],
                "name": s.get("name") or title,
                "rule": _format_trigger_info(s),
                "kind": kind,
                "target": name
                if name and name != target_id
                else text.format(target_id),
                "bot": s.get("bot_id") or "",
                "args": args,
                "status": s["is_enabled"],
                "next": datetime.strptime(next_run, "%Y-%m-%d %H:%M:%S")
                if next_run != "N/A" and s["is_enabled"] != "暂停"
                else None,
            }
        )
    return rows


async def format_schedule_list_as_image(
    schedules: list[ScheduledJob], title: str, current_page: int, total_items: int
) -> list[bytes] | str:
    """把任务列表画成按下次运行时间排列的时刻表

    参数:
        schedules: 当前页的任务
        title: 任务范围
        current_page: 页码
        total_items: 任务总数

    返回:
        list[bytes] | str: 时刻表图片，没有任务时为提示文字
    """
    page_size = 30

    if not schedules:
        return "这一页没有内容了哦~"

    statuses = await scheduler_manager.get_schedules_status_bulk(
        [s.id for s in schedules]
    )
    if not statuses:
        return "没有找到任何相关的定时任务。"

    now = TimeUtils.now().replace(tzinfo=None)
    rows = await _schedule_rows(statuses)
    coming = sorted((r for r in rows if r["next"]), key=lambda r: r["next"])
    days: dict[str, list[dict]] = {"today": [], "tomorrow": [], "later": []}
    for row in coming:
        gap = (row["next"].date() - now.date()).days
        row["time"] = row["next"].strftime("%H:%M")
        if gap > 1:
            row["day"] = _day_text(row["next"])
        days["today" if gap < 1 else "tomorrow" if gap == 1 else "later"].append(row)
    halted = [r for r in rows if r["status"] == "暂停"]
    groups = [
        ("today", "今天", _day_text(now), days["today"]),
        ("tomorrow", "明天", _day_text(now + timedelta(days=1)), days["tomorrow"]),
        ("later", "再往后", "后天起", days["later"]),
        (
            "halt",
            "没排班",
            "没有下一次运行时间",
            [r for r in rows if not r["next"] and r["status"] != "暂停"],
        ),
        ("halt", "停运", "恢复以后才会再跑", halted),
    ]
    return await ui.render_pages(
        "pages/builtin/schedule_list",
        data={
            "scope": title,
            "now": now.strftime("%H:%M"),
            "hand": [now.hour % 12 * 30 + now.minute / 2, now.minute * 6],
            "page": current_page,
            "pages": (total_items + page_size - 1) // page_size,
            "total": total_items,
            "next": {
                "time": coming[0]["time"],
                "name": coming[0]["name"],
                "left": _wait_text((coming[0]["next"] - now).total_seconds()),
            }
            if coming
            else None,
            "groups": [
                {"kind": kind, "title": name, "note": note, "jobs": jobs}
                for kind, name, note, jobs in groups
                if jobs
            ],
        },
        is_page=True,
        clip_selector=".wrapper",
        clip_padding=0,
        disable_animations=True,
    )


def format_target_info(target_type: str, target_identifier: str) -> str:
    """格式化目标信息以供显示"""
    if target_type == TargetType.GLOBAL.value:
        return "全局"
    elif target_type == TargetType.ALL_GROUPS.value:
        return "所有群组"
    elif target_type == TargetType.TAG.value:
        return f"标签: {target_identifier}"
    elif target_type == TargetType.GROUP.value:
        return f"群: {target_identifier}"
    elif target_type == TargetType.USER.value:
        return f"用户: {target_identifier}"
    else:
        return f"{target_type}: {target_identifier}"


def format_single_status_message(status: dict) -> str:
    """格式化单个任务状态为文本消息"""
    target_info = format_target_info(status["target_type"], status["target_identifier"])
    trigger_info = status.get("trigger_info_str", _format_trigger_info(status))
    info_lines = [
        f"📋 定时任务详细信息 (ID: {status['id']})",
        "--------------------",
        f"▫️ 插件: {status['plugin_name']}",
        f"▫️ Bot ID: {status.get('bot_id') or '默认'}",
        f"▫️ 目标: {target_info}",
        f"▫️ 状态: {status['is_enabled']}",
        f"▫️ 下次运行: {status['next_run_time']}",
        f"▫️ 触发规则: {trigger_info}",
        f"▫️ 任务参数: {_format_params(status)}",
    ]
    return "\n".join(info_lines)


async def format_plugins_list() -> str:
    """格式化可用插件列表为文本消息"""
    from pydantic import BaseModel

    registered_plugins = scheduler_manager.get_registered_plugins()
    if not registered_plugins:
        return "当前没有已注册的定时任务插件。"

    message_parts = ["📋 已注册的定时任务插件:"]
    for i, plugin_name in enumerate(registered_plugins, 1):
        task_meta = scheduler_registry.tasks[plugin_name]
        params_model = task_meta.get("model")

        param_info_str = "无参数"
        if (
            params_model
            and isinstance(params_model, type)
            and issubclass(params_model, BaseModel)
        ):
            schema = model_json_schema(params_model)
            properties = schema.get("properties", {})
            if properties:
                param_info_str = "参数: " + ", ".join(
                    f"{field_name}({prop.get('type', 'any')})"
                    for field_name, prop in properties.items()
                )
        elif params_model:
            param_info_str = "⚠️ 参数模型配置错误"

        message_parts.append(f"{i}. {plugin_name} - {param_info_str}")

    return "\n".join(message_parts)
