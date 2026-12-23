"""AI 主动任务：按 cron、间隔或指定时间运行的 AI 任务，复用定时任务服务持久化。
所有用户都可以通过对话创建，用量计入创建者"""

import asyncio
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any
import uuid

from apscheduler.triggers.cron import CronTrigger as APCronTrigger
from nonebot.adapters import Bot
from pydantic import BaseModel

from zhenxun.configs.config import Config
from zhenxun.models.ai_chat_group import AIChatGroup
from zhenxun.models.scheduled_job import ScheduledJob
from zhenxun.services.ai.core.exceptions import (
    ControlFlowExit,
    LLMException,
    RunInterrupted,
)
from zhenxun.services.ai.run.context import RunContext, ScheduledDeps
from zhenxun.services.ai.tools.core.decorators import tool
from zhenxun.services.ai.tools.core.toolkit import BaseToolkit
from zhenxun.services.ai.tools.models import (
    ResolvedToolPayload,
    ToolOptions,
    ToolResult,
)
from zhenxun.services.ai.utils.runtime import PermissionUtils
from zhenxun.services.platform_identity import native_id
from zhenxun.services.scheduler import ScheduleContext, Trigger, scheduler_manager
from zhenxun.services.scheduler.types import (
    BaseTrigger,
    ExecutionOptions,
    JobConfig,
    TaskOutcome,
)
from zhenxun.utils.platform import PlatformUtils
from zhenxun.utils.pydantic_compat import model_validate
from zhenxun.utils.time_utils import TimeUtils

from ._buffer import ChatBuffer
from ._data_source import (
    MODULE,
    PLUGIN_MODULE,
    SILENT,
    AIChatManager,
)
from ._reply import deliver

TASK_PLUGIN = "ai_chat"
"""主动任务在定时任务服务中的插件名"""
KINDS = {"cron": "cron 表达式", "interval": "间隔分钟", "date": "指定时间"}
MIN_INTERVAL = 600
"""两次执行的最小间隔秒数"""
WEEKDAYS = ("sun", "mon", "tue", "wed", "thu", "fri", "sat")
"""crontab 星期序号对应的 APScheduler 星期名称"""


class _TaskInputError(ValueError):
    """写入前发现的可修正任务参数错误。"""


class _TaskRejected(ValueError):
    """任务操作被明确拒绝，未提交变更。"""


class TaskParams(BaseModel):
    """主动任务参数，目标会话在创建时固定"""

    prompt: str
    creator: str
    platform: str | None = None
    target_subject: str | None = None
    group_id: str | None = None
    user_id: str | None = None
    source: str | None = None
    management_subject: str | None = None


async def _private_target(
    bot_id: str, platform: str, params: TaskParams
) -> tuple[str, str] | None:
    """核验私聊地址与记忆主体的对应关系，不为未知地址创建身份。"""
    from zhenxun.services.platform_identity import scoped_user_id

    user = native_id((params.user_id or "").strip(), platform)
    if not user or any(c.isspace() for c in user):
        return None
    if platform == "qq_client" and (
        not user.isascii() or not user.isdigit() or user.startswith("0")
    ):
        return None
    subject = scoped_user_id(user, platform)
    if platform == "qq_api":
        from zhenxun.adapters.qq_official.context import digest_identifier
        from zhenxun.adapters.qq_official.models import QQOfficialIdentity

        principals = await QQOfficialIdentity.filter(
            app_id=bot_id,
            scene="c2c",
            group_scope="",
            openid_digest=digest_identifier(user),
        ).values_list("principal_id", flat=True)
        if len(principals) != 1 or not principals[0]:
            return None
        subject = f"principal:{principals[0]}"
    if not subject or (params.target_subject and subject != params.target_subject):
        return None
    return user, subject


def build_trigger(kind: str, value: str) -> BaseTrigger:
    """按 Bot 时区解析主动任务的触发方式，限制两次执行至少间隔 10 分钟

    参数:
        kind: cron（“分 时 日 月 周”）、interval（间隔分钟）、date（YYYY-MM-DD HH:MM）
        value: 触发值

    返回:
        BaseTrigger: 触发器

    异常:
        ValueError: 触发方式无效
    """
    value = value.strip()
    if kind == "interval":
        if not value.isdigit() or int(value) * 60 < MIN_INTERVAL:
            raise ValueError(f"间隔至少 {MIN_INTERVAL // 60} 分钟。")
        return Trigger.interval(minutes=int(value))
    zone = TimeUtils.zone()
    if kind == "date":
        try:
            run_at = datetime.strptime(value, "%Y-%m-%d %H:%M").replace(tzinfo=zone)
        except ValueError as e:
            raise ValueError("时间格式应为 YYYY-MM-DD HH:MM。") from e
        if run_at <= TimeUtils.now():
            raise ValueError("执行时间必须晚于现在。")
        return Trigger.date(run_date=run_at, timezone=str(zone))
    if kind != "cron":
        raise ValueError("触发方式应为 cron、interval 或 date。")
    fields = value.split()
    if len(fields) != 5:
        raise ValueError("cron 表达式应为“分 时 日 月 周”五段。")
    minute, hour, day, month, day_of_week = fields
    try:
        day_of_week = _crontab_weekday(day_of_week)
        trigger = APCronTrigger(
            minute=minute,
            hour=hour,
            day=day,
            month=month,
            day_of_week=day_of_week,
            timezone=zone,
        )
    except ValueError as e:
        raise ValueError(f"cron 表达式无效：{e}") from e
    previous = trigger.get_next_fire_time(None, TimeUtils.now())
    for _ in range(200):
        if previous is None:
            break
        current = trigger.get_next_fire_time(previous, previous + timedelta(seconds=1))
        if current and (current - previous).total_seconds() < MIN_INTERVAL:
            raise ValueError(f"两次执行至少间隔 {MIN_INTERVAL // 60} 分钟。")
        previous = current
    return Trigger.cron(
        minute=minute,
        hour=hour,
        day=day,
        month=month,
        day_of_week=day_of_week,
        timezone=str(zone),
    )


def _weekday(token: str) -> int:
    """标准 crontab 的星期值：数字 0–7（0 与 7 为周日）或英文缩写"""
    if token.isdigit() and int(token) <= 7:
        return int(token)
    if token in WEEKDAYS:
        return WEEKDAYS.index(token)
    raise ValueError(f"星期 {token} 无效")


def _crontab_weekday(field: str) -> str:
    """把标准 crontab 的星期字段转为 APScheduler 的星期名称（APScheduler 的数字
    0 表示周一，crontab 的 0 表示周日）

    参数:
        field: 星期字段，支持 *、列表、范围与步长

    返回:
        str: 逗号分隔的星期名称，* 原样返回

    异常:
        ValueError: 字段无效
    """
    if field == "*":
        return field
    days: set[int] = set()
    for part in field.lower().split(","):
        base, _, step = part.partition("/")
        if step and not (step.isdigit() and int(step) > 0):
            raise ValueError(f"步长 {step} 无效")
        if base == "*":
            start, end = 0, 6
        elif "-" in base:
            start, end = (_weekday(t) for t in base.split("-", 1))
        else:
            start = _weekday(base)
            end = 6 if step else start
        if start > end:
            raise ValueError(f"星期范围 {base} 无效")
        days.update(d % 7 for d in range(start, end + 1, int(step or 1)))
    return ",".join(WEEKDAYS[d] for d in sorted(days))


def describe_trigger(job: ScheduledJob) -> str:
    """把任务触发方式描述为一句话

    参数:
        job: 定时任务

    返回:
        str: 描述
    """
    config = job.trigger_config if isinstance(job.trigger_config, dict) else {}
    if job.trigger_type == "interval":
        return f"每 {config.get('minutes', 0)} 分钟"
    if job.trigger_type == "date":
        return f"{str(config.get('run_date', ''))[:16].replace('T', ' ')} 执行一次"
    keys = ("minute", "hour", "day", "month", "day_of_week")
    return "cron " + " ".join(
        str(config[key]) if config.get(key) is not None else "*" for key in keys
    )


def _options() -> dict[str, Any]:
    """主动任务不重叠执行，到点后 60 秒内仍会执行，不补跑停机期间错过的触发。"""
    return {"concurrency_policy": "SKIP", "misfire_grace_time": 60, "retries": 0}


class AITasks:
    _create_lock = asyncio.Lock()
    """串行执行数量检查与创建，避免并发创建超出上限"""

    @classmethod
    def item(cls, job: ScheduledJob) -> dict[str, Any]:
        """任务的展示数据

        参数:
            job: 定时任务

        返回:
            dict[str, Any]: 展示数据
        """
        kwargs = job.job_kwargs if isinstance(job.job_kwargs, dict) else {}
        config = job.trigger_config if isinstance(job.trigger_config, dict) else {}
        if job.trigger_type == "interval":
            value = str(config.get("minutes", ""))
        elif job.trigger_type == "date":
            value = str(config.get("run_date", ""))[:16].replace("T", " ")
        else:
            keys = ("minute", "hour", "day", "month", "day_of_week")
            value = " ".join(str(config.get(key) or "*") for key in keys)
        return {
            "id": job.id,
            "name": job.name or "",
            "prompt": kwargs.get("prompt", ""),
            "creator": kwargs.get("creator", ""),
            "bot_id": job.bot_id,
            "group_id": kwargs.get("group_id"),
            "user_id": kwargs.get("user_id"),
            "kind": job.trigger_type,
            "value": value,
            "trigger": describe_trigger(job),
            "enabled": job.is_enabled,
            "last_run_at": job.last_run_at.isoformat() if job.last_run_at else None,
            "last_run_status": job.last_run_status,
            "finished": bool(
                job.is_one_off
                and job.last_run_status
                and job.last_run_status != "RUNNING"
            ),
            "source": kwargs.get("source", "legacy"),
            "last_run_reason": (job.execution_options or {}).get(
                "last_result_reason", ""
            ),
            "created_at": job.create_time.isoformat(),
        }

    @classmethod
    async def upgrade_options(cls) -> None:
        """按当前规则补齐旧任务的执行选项与触发时区，已启用的任务重新调度"""
        from zhenxun.services.scheduler.engine import APSchedulerAdapter

        zone = TimeUtils.zone()
        for job in await cls.all():
            options = job.execution_options
            options = options if isinstance(options, dict) else {}
            config = job.trigger_config
            config = dict(config) if isinstance(config, dict) else {}
            grace = _options()["misfire_grace_time"]
            changed = options.get("misfire_grace_time") != grace
            if changed:
                job.execution_options = {**options, **_options()}
            if job.trigger_type in {"cron", "date"} and not config.get("timezone"):
                config["timezone"] = str(zone)
                run_date = config.get("run_date")
                if isinstance(run_date, str):
                    try:
                        parsed = datetime.fromisoformat(run_date)
                    except ValueError:
                        parsed = None
                    if parsed and parsed.tzinfo is None:
                        config["run_date"] = parsed.replace(tzinfo=zone).isoformat()
                job.trigger_config = config
                changed = True
            if not changed:
                continue
            await job.save()
            if job.is_enabled:
                APSchedulerAdapter.add_or_reschedule_job(job)

    @classmethod
    async def all(cls) -> list[ScheduledJob]:
        """全部主动任务

        返回:
            list[ScheduledJob]: 主动任务
        """
        return await ScheduledJob.filter(plugin_name=TASK_PLUGIN).order_by("id")

    @classmethod
    async def visible(
        cls, context: RunContext, task_id: int | None = None
    ) -> list[ScheduledJob]:
        """先按本轮投递地址限制可见范围，再检查创建者和管理权限。"""
        caller = context.run.caller
        if not caller:
            return []
        privileged = await PermissionUtils.check_superuser(context)
        group_id = caller.group_id
        query = ScheduledJob.filter(plugin_name=TASK_PLUGIN)
        if task_id is not None:
            if not 0 < task_id <= 2**31 - 1:
                return []
            query = query.filter(id=task_id)
        if not group_id and caller.source in {"qq", "webui"} and privileged:
            return await query.order_by("id")
        bot = context.get_bot()
        if (
            not bot
            or str(bot.self_id) != caller.bot_id
            or PlatformUtils.get_platform_scope(bot) != caller.platform
        ):
            return []
        group = native_id(group_id, caller.platform, group=True, bot_id=caller.bot_id)
        if (group_id and group is None) or (not group_id and caller.source != "qq"):
            return []
        jobs = await query.filter(bot_id=caller.bot_id).order_by("id")
        admin = bool(group_id) and await PermissionUtils.check_admin_level(context, 1)
        result = []
        for job in jobs:
            kwargs = job.job_kwargs if isinstance(job.job_kwargs, dict) else {}
            platform = kwargs.get("platform")
            if not platform:
                # 只有带官方账号命名空间的旧目标可证明平台；其他旧计划保留在管理入口。
                target = str(
                    kwargs.get("group_id") or kwargs.get("target_subject") or ""
                )
                if target.startswith(f"qq_api:{caller.bot_id}:"):
                    platform = "qq_api"
            if platform != caller.platform or (
                group_id
                and native_id(
                    kwargs.get("group_id"),
                    caller.platform,
                    group=True,
                    bot_id=caller.bot_id,
                )
                != group
            ):
                continue
            if not privileged and kwargs.get("management_subject"):
                continue
            if (
                privileged
                or admin
                or (caller.user_id and kwargs.get("creator") == caller.user_id)
            ):
                result.append(job)
        return result

    @classmethod
    async def count_by(cls, creator: str) -> int:
        """用户创建的主动任务数

        参数:
            creator: 创建者

        返回:
            int: 任务数
        """
        return sum(
            1
            for job in await cls.all()
            if isinstance(job.job_kwargs, dict)
            and job.job_kwargs.get("creator") == creator
            and not (
                job.is_one_off
                and job.last_run_status
                and job.last_run_status != "RUNNING"
            )
        )

    @classmethod
    async def get(cls, task_id: int) -> ScheduledJob | None:
        """获取主动任务

        参数:
            task_id: 任务id

        返回:
            ScheduledJob | None: 主动任务
        """
        return await ScheduledJob.get_or_none(id=task_id, plugin_name=TASK_PLUGIN)

    @classmethod
    async def create(
        cls,
        bot_id: str,
        params: TaskParams,
        name: str,
        kind: str,
        value: str,
        user_limit: int = 0,
    ) -> ScheduledJob:
        """在锁内检查每人上限与总数上限后创建主动任务

        参数:
            bot_id: 执行任务的 Bot
            params: 任务参数（prompt、创建者、目标群或私聊对象）
            name: 任务名称
            kind: 触发方式
            value: 触发值
            user_limit: 创建者最多拥有的任务数，0 为不限

        返回:
            ScheduledJob: 主动任务

        异常:
            ValueError: 参数无效或已达数量上限
        """
        async with cls._create_lock:
            if user_limit and await cls.count_by(params.creator) >= user_limit:
                raise _TaskRejected(
                    f"每人最多创建 {user_limit} 个主动任务，请先取消不需要的。"
                )
            return await cls._create(bot_id, params, name, kind, value)

    @classmethod
    async def _create(
        cls,
        bot_id: str,
        params: TaskParams,
        name: str,
        kind: str,
        value: str,
    ) -> ScheduledJob:
        """创建主动任务

        参数:
            bot_id: 执行任务的 Bot
            params: 任务参数（prompt、创建者、目标群或私聊对象）
            name: 任务名称
            kind: 触发方式
            value: 触发值

        返回:
            ScheduledJob: 主动任务

        异常:
            ValueError: 参数无效或已达数量上限
        """
        if not params.prompt.strip():
            raise _TaskInputError("任务说明不能为空。")
        if bool(params.group_id) == bool(params.user_id):
            raise _TaskRejected("需要指定唯一的目标群或私聊对象。")
        if params.user_id and params.platform:
            private = await _private_target(bot_id, params.platform, params)
            if not private:
                raise _TaskRejected("无法核验目标私聊对象所属的 Bot 或平台。")
            params.user_id, params.target_subject = private
        if params.group_id and params.platform:
            target_group = native_id(
                params.group_id, params.platform, group=True, bot_id=bot_id
            )
            if not target_group:
                raise _TaskRejected("目标群不属于此 Bot 或平台。")
            params.group_id = (
                f"qq_api:{bot_id}:group:{target_group}"
                if params.platform == "qq_api"
                else target_group
            )
        limit = int(Config.get_config(MODULE, "TASK_LIMIT") or 20)
        if (
            sum(
                not (
                    job.is_one_off
                    and job.last_run_status
                    and job.last_run_status != "RUNNING"
                )
                for job in await cls.all()
            )
            >= limit
        ):
            raise _TaskRejected(f"主动任务已达上限 {limit} 个。")
        try:
            trigger = build_trigger(kind, value)
        except ValueError as exc:
            raise _TaskInputError(str(exc)) from exc
        job = await scheduler_manager.add_schedule(
            TASK_PLUGIN,
            "GLOBAL",
            uuid.uuid4().hex[:16],
            JobConfig(
                trigger=trigger,
                job_kwargs=params.model_dump(),
                bot_id=bot_id,
                name=name.strip()[:64] or params.prompt.strip()[:20],
                created_by=params.creator,
                required_permission=9,
                source="AI",
                is_one_off=kind == "date",
                execution_options=model_validate(ExecutionOptions, _options()),
            ),
        )
        if job is None:
            raise _TaskRejected("任务创建失败，未安排提醒或自动重试。")
        return job

    @classmethod
    async def update(
        cls, job: ScheduledJob, name: str, prompt: str, kind: str, value: str
    ) -> None:
        """修改主动任务的名称、说明与触发方式，目标会话不变

        参数:
            job: 主动任务
            name: 名称
            prompt: 任务说明
            kind: 触发方式
            value: 触发值

        异常:
            ValueError: 参数无效
        """
        if job.is_one_off and job.last_run_status and job.last_run_status != "RUNNING":
            raise ValueError("此一次性任务已结束，请创建新计划。")
        if not prompt.strip():
            raise ValueError("任务说明不能为空。")
        trigger = build_trigger(kind, value)
        config = trigger.model_dump(mode="json", exclude_none=True)
        config.pop("trigger_type", None)
        job.name = name.strip()[:64] or prompt.strip()[:20]
        job.trigger_type = kind
        job.trigger_config = config
        kwargs = job.job_kwargs if isinstance(job.job_kwargs, dict) else {}
        job.job_kwargs = {**kwargs, "prompt": prompt.strip()}
        job.is_one_off = kind == "date"
        options = job.execution_options
        job.execution_options = {
            **(options if isinstance(options, dict) else {}),
            **_options(),
        }
        await job.save()
        if job.is_enabled:
            from zhenxun.services.scheduler.engine import APSchedulerAdapter

            APSchedulerAdapter.add_or_reschedule_job(job)

    @classmethod
    async def remove(cls, task_id: int) -> bool:
        """删除主动任务

        参数:
            task_id: 任务id

        返回:
            bool: 是否删除
        """
        if await cls.get(task_id) is None:
            return False
        from zhenxun.services.ai.run.context import get_current_run_context
        from zhenxun.services.scheduler.registry import scheduler_registry

        current = get_current_run_context()
        if current and getattr(current.deps, "schedule_id", None) == task_id:
            raise _TaskRejected("正在执行的任务不能删除自身，请从任务页面停止后删除。")
        if not await scheduler_registry.stop_running(task_id):
            raise _TaskRejected("当前执行尚未确认停止，未删除计划。")
        count, _ = await scheduler_manager.target(id=task_id).remove()
        return count > 0

    @classmethod
    async def execute(cls, bot: Bot, task_id: int, name: str, params: TaskParams):
        """按创建者权限及额度运行一次，在会话锁内投递并结算。

        参数:
            bot: Bot
            task_id: 任务id
            name: 任务名称
            params: 任务参数
        """
        from zhenxun.services.ai.core.messages import LLMMessage, TextPart
        from zhenxun.services.platform_identity import scoped_group_id, scoped_user_id
        from zhenxun.services.scheduler.engine import _plugin_blocked

        from ._agent import USER_KEY, bind_source
        from ._runner import run_dsh, select_dsh_session
        from ._sessions import Conversations
        from ._stickers import split_sticker
        from ._turn import ChatTurn

        group_id, user_id = params.group_id, params.user_id
        setting = await AIChatGroup.get_setting(group_id) if group_id else None
        platform = PlatformUtils.get_platform_scope(bot)
        if params.platform is not None and params.platform != platform:
            return TaskOutcome(status="SKIPPED", reason="任务所属平台与执行账号不一致")
        management_check = None
        if params.source == "management":
            from zhenxun.builtin_plugins.web_ui.security import management_subject_valid

            def management_check():
                return management_subject_valid(params.management_subject)

            if not management_check():
                await scheduler_manager.pause_schedule(task_id)
                return TaskOutcome(
                    status="SKIPPED", reason="管理账号已更名或停用，请处理任务来源"
                )
        quota_scope = "webui" if management_check else platform
        quota_id = scoped_user_id(params.creator, quota_scope)
        chat_user = None
        if not group_id:
            private = await _private_target(str(bot.self_id), platform, params)
            if not private:
                return TaskOutcome(status="SKIPPED", reason="无法核验私聊任务目标")
            user_id, chat_user = private
        elif user_id:
            return TaskOutcome(status="SKIPPED", reason="任务目标不唯一")
        target = SimpleNamespace(group_id=group_id, user_id=user_id)
        scene = (
            f"{MODULE}:{bot.self_id}:{scoped_group_id(group_id, platform)}"
            if group_id
            else f"{MODULE}:{bot.self_id}:private:{chat_user}"
        )
        snapshot = await Conversations.snapshot(scene, create=False)
        resolved = await Conversations.resolve(scene, snapshot)
        if (
            not await AIChatManager.is_globally_enabled()
            or resolved["effective"]["disabled"]
            or await _plugin_blocked(PLUGIN_MODULE, bot, target)
        ):
            return TaskOutcome(status="SKIPPED")
        snapshot = await Conversations.snapshot(scene)
        resolved = await Conversations.resolve(scene, snapshot)
        persona = await Conversations.persona(snapshot, group_id, chat_user)
        agent = AIChatManager.get_agent(persona)
        prompt = (
            f"定时任务 #{task_id}「{name}」到了执行时间，任务内容：\n"
            f"{params.prompt}\n\n"
            "按任务内容生成要发到当前会话的消息，只输出要发送的内容；"
            f"这次不需要发言时只输出 {SILENT}。"
        )
        context = RunContext(
            deps=ScheduledDeps(
                bot=bot,
                group_id=group_id,
                user_id=params.creator,
                target_user_id=user_id,
                target_subject=chat_user,
                schedule_id=task_id,
                platform=platform,
            ),
            session_id=snapshot["session_id"],
        )
        bind_source(context, "task", management_check=management_check)
        context.state["_conversation"] = snapshot
        context.state["_scene_configuration"] = resolved
        accepted_runner = resolved["effective"]["runner"]
        if accepted_runner == "dsh":
            await select_dsh_session(context, persona)
        context.state[USER_KEY] = params.creator
        AIChatManager.prepare_input(context, params.prompt)
        turn = ChatTurn(
            context,
            agent,
            "task",
            persona,
            params.prompt,
            quota_id,
            usage_id=quota_id,
        )
        context.run.history_metadata.update(schedule_id=task_id, creator=quota_id)
        delivery = turn.delivery

        async def prepare_run():
            nonlocal setting, persona, agent
            await Conversations.check(snapshot)
            setting = await AIChatGroup.get_setting(group_id) if group_id else None
            state = await Conversations.resolve(scene, snapshot)
            context.state["_scene_configuration"] = state
            if state["effective"]["disabled"]:
                raise asyncio.CancelledError("目标会话已停用")
            if state["effective"]["runner"] != accepted_runner:
                raise asyncio.CancelledError("目标场景执行器已变化")
            persona = await Conversations.persona(snapshot, group_id, chat_user)
            agent = AIChatManager.get_agent(persona)
            turn.select_agent(agent, persona)
            AIChatManager.configuration(context, setting, persona, accepted_runner)
            context.run.current_model = context.state["_configuration"]["model"]
            message = LLMMessage.user([TextPart(text=prompt)])
            message.metadata = {"source": "task", "schedule_id": task_id}
            if group_id and not context.state.get("_dsh_binding", {}).get("native"):
                message.metadata["chat_input_anchor"] = (
                    ChatBuffer.anchor(bot.self_id, group_id, None) + 1
                )
                message = await AIChatManager.prepare_background(context, message)
            return agent, message

        async def before_run():
            await Conversations.check(snapshot)
            notice = await AIChatManager._check_quota(
                params.creator,
                PlatformUtils.get_platform(bot),
                scope=quota_scope,
                check_gold=False,
            )
            if notice:
                raise LLMException(notice)
            if not await AIChatManager.is_globally_enabled() or await _plugin_blocked(
                PLUGIN_MODULE, bot, target
            ):
                raise asyncio.CancelledError("目标会话已停用")

        async def finalize(result, error=None, turn=turn, delivery=delivery):
            turn.result = result
            try:
                reply = turn.resolve_reply(result, error)
                sticker_id = None
                if reply:
                    reply, sticker_id = split_sticker(reply)
                if reply:
                    await deliver(
                        bot,
                        group_id,
                        None if group_id else user_id,
                        reply,
                        voice_mode=setting.voice_reply if setting else None,
                        result=delivery,
                        context=context,
                    )
                else:
                    delivery.status = "skipped" if error is None else "failed"
                if sticker_id is not None:
                    await turn.reply_sticker(sticker_id)
            except BaseException as exc:
                await turn.settle(exc)
                raise
            await turn.settle(error)

        try:
            if accepted_runner == "dsh":

                async def prepare_dsh():
                    _, message = await prepare_run()
                    context.state["_dsh_input_metadata"] = message.metadata or {}
                    return message.content, persona

                await run_dsh(
                    context,
                    [TextPart(text=prompt)],
                    persona,
                    finalize=finalize,
                    before_run=before_run,
                    prepare_run=prepare_dsh,
                )
            else:
                await agent.run(
                    prompt,
                    context=context,
                    finalize=finalize,
                    before_run=before_run,
                    prepare_run=prepare_run,
                )
        except (Exception, asyncio.CancelledError, ControlFlowExit) as error:
            await turn.settle(error)
            return task_result(context, turn.report(error), error)
        return task_result(context, turn.report())


def task_result(context, report, error=None) -> TaskOutcome:
    """由运行终态和已确认投递收据结算单个 AI 任务目标。"""
    if (
        report["uncertain"]
        or report["operation_uncertain"]
        or context.run.outcome == "unknown"
    ):
        return TaskOutcome(status="UNKNOWN")
    if context.run.outcome == "timeout" or isinstance(error, asyncio.TimeoutError):
        return TaskOutcome(status="TIMEOUT")
    if context.run.outcome == "interrupted" or isinstance(error, RunInterrupted):
        return TaskOutcome(status="INTERRUPTED")
    if context.run.outcome == "cancelled" or isinstance(error, asyncio.CancelledError):
        return TaskOutcome(status="CANCELLED")
    if context.run.outcome == "exhausted":
        return TaskOutcome(status="EXHAUSTED")
    if (
        error
        or context.run.outcome == "failed"
        or report["reply_kind"] == "failure"
        or report["status"] in {"partial", "failed"}
    ):
        return TaskOutcome(status="FAILURE")
    if context.run.outcome not in {None, "completed"}:
        return TaskOutcome(status="UNKNOWN")
    if report["status"] == "sent" and report["effective_reply"]:
        return TaskOutcome(status="SUCCESS")
    return TaskOutcome(status="SKIPPED" if report["status"] == "skipped" else "UNKNOWN")


async def _run_task(bot: Bot, context: ScheduleContext, params: TaskParams):
    job = await AITasks.get(context.schedule_id)
    return await AITasks.execute(
        bot, context.schedule_id, job.name if job else "", params
    )


def register_task_job() -> None:
    """在定时任务服务中注册主动任务的执行函数"""
    if TASK_PLUGIN not in scheduler_manager.get_registered_plugins():
        scheduler_manager.register(
            TASK_PLUGIN,
            params_model=TaskParams,
            default_permission=9,
            recover_missed=False,
            retain_finished=True,
        )(_run_task)


class TaskToolkit(BaseToolkit):
    """主动任务工具：创建、查看、取消"""

    @staticmethod
    def _can_schedule(context: RunContext) -> bool:
        """只允许有明确会话地址的对话创建主动任务。"""
        caller = context.run.caller
        address = context.state.get("_chat_address")
        return bool(
            caller
            and caller.source == "qq"
            and caller.user_id
            and context.get_bot() is not None
            and not context.is_scheduled
            and not (address and address.scene in {"guild", "guild_dm"})
        )

    async def resolve(self, context: RunContext | None = None) -> ResolvedToolPayload:
        if context and context.is_scheduled and not context.get_group_id():
            return ResolvedToolPayload()
        payload = await super().resolve(context)
        if context and not self._can_schedule(context):
            payload.tools = [t for t in payload.tools if t.name != "schedule_task"]
        return payload

    @tool(
        name="schedule_task",
        description=(
            "创建一个主动任务，按时运行 prompt 并把结果发到当前会话。prompt 要自包含"
            "（写清楚要做什么、发什么），执行时使用目标场景当前对话。"
            "kind：cron（value 为"
            "“分 时 日 月 周”，如 0 8 * * *，执行间隔至少 10 分钟）、"
            "interval（value 为间隔分钟，至少 10）、"
            "date（value 为 YYYY-MM-DD HH:MM，执行一次）。"
        ),
    )
    async def schedule_task(
        self, context: RunContext, name: str, prompt: str, kind: str, value: str
    ) -> ToolResult:
        bot, group_id = context.get_bot(), context.get_group_id()
        creator = context.get_user_id()
        if bot is None or not creator or not self._can_schedule(context):
            return ToolResult(output="只能在 QQ 对话中创建主动任务。").as_error(False)
        limit = int(Config.get_config(MODULE, "TASK_USER_LIMIT") or 0)
        if await PermissionUtils.check_superuser(context):
            limit = 0
        address = context.state.get("_chat_address")
        private = (
            address
            if address and address.platform == "qq_api" and not group_id
            else None
        )
        params = TaskParams(
            prompt=prompt,
            creator=creator,
            platform=PlatformUtils.get_platform_scope(bot),
            group_id=group_id,
            user_id=None if group_id else private.native_user if private else creator,
            target_subject=private.user if private else None,
        )
        try:
            job = await AITasks.create(
                bot.self_id, params, name, kind, value, user_limit=limit
            )
        except _TaskInputError as e:
            return ToolResult(output=f"未创建：{e}").as_error()
        except _TaskRejected as e:
            return ToolResult(output=str(e)).as_error(False)
        return ToolResult(output=f"已创建主动任务 #{job.id}：{describe_trigger(job)}。")

    @tool(
        name="list_scheduled_tasks",
        rules=ToolOptions(metadata={"read_only": True}),
        description="列出当前用户可以管理的主动任务（群管理员可看到本群的任务）。",
    )
    async def list_scheduled_tasks(self, context: RunContext) -> ToolResult:
        jobs = await AITasks.visible(context)
        if not jobs:
            return ToolResult(output="当前没有你可管理的主动任务。")
        lines = []
        for job in jobs:
            item = AITasks.item(job)
            where = f"群 {item['group_id']}" if item["group_id"] else "私聊"
            state = "" if job.is_enabled else "（已暂停）"
            lines.append(
                f"#{job.id} {item['name']}{state}：{item['trigger']}，发到{where}；"
                f"{item['prompt'][:60]}"
            )
        return ToolResult(output="\n".join(lines))

    @tool(name="cancel_scheduled_task", description="按编号删除一个主动任务。")
    async def cancel_scheduled_task(
        self, context: RunContext, task_id: int
    ) -> ToolResult:
        if not await AITasks.visible(context, task_id):
            return ToolResult(
                output=f"未取消：主动任务 #{task_id} 不存在或你无权取消。"
            ).as_error(False)
        try:
            removed = await AITasks.remove(task_id)
        except _TaskRejected as e:
            return ToolResult(output=str(e)).as_error(False)
        if not removed:
            return ToolResult(output=f"未取消：没有主动任务 #{task_id}。").as_error(
                False
            )
        return ToolResult(output=f"已删除主动任务 #{task_id}。")
