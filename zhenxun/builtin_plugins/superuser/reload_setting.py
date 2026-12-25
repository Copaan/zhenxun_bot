from nonebot.permission import SUPERUSER
from nonebot.plugin import PluginMetadata
from nonebot.rule import to_me
from nonebot_plugin_alconna import Alconna, Arparma, on_alconna
from nonebot_plugin_apscheduler import scheduler
from nonebot_plugin_session import EventSession

from zhenxun.configs.config import Config
from zhenxun.configs.utils import (
    PluginExtraData,
    RegisterConfig,
    SimpleConfigValidationError,
)
from zhenxun.services.log import logger
from zhenxun.services.plugin_host import ApplyMode, RuntimeOperation
from zhenxun.services.runtime_config import reload_runtime_config
from zhenxun.utils.enum import PluginType
from zhenxun.utils.manager.priority_manager import PriorityLifecycle
from zhenxun.utils.message import MessageUtils

AUTO_RELOAD_JOB_ID = "zhenxun.reload_setting.auto_reload"
_auto_reload_last_enabled: bool | None = None

__plugin_meta__ = PluginMetadata(
    name="重载配置",
    description="重新加载config.yaml",
    usage="""
    重载配置
    """.strip(),
    extra=PluginExtraData(
        author="HibiKier",
        version="0.1",
        plugin_type=PluginType.SUPERUSER,
        superuser_guide={
            "系统维护": [
                ("重载配置", "重载配置"),
            ]
        },
        configs=[
            RegisterConfig(
                key="AUTO_RELOAD",
                value=False,
                help="自动重载配置文件",
                default_value=False,
                type=bool,
            ),
            RegisterConfig(
                key="AUTO_RELOAD_TIME",
                value=180,
                help="自动重载配置文件时长",
                default_value=180,
                type=int,
            ),
        ],
    ).to_dict(),
)

_matcher = on_alconna(
    Alconna(
        "重载配置",
    ),
    rule=to_me(),
    permission=SUPERUSER,
    priority=1,
    block=True,
)


def _get_auto_reload_interval() -> int:
    value = Config.get_config("reload_setting", "AUTO_RELOAD_TIME", 180)
    try:
        seconds = int(value)
    except (TypeError, ValueError):
        seconds = 0
    if seconds <= 0:
        logger.warning(
            f"AUTO_RELOAD_TIME 配置无效: {value!r}，已使用默认值 180 秒",
            "重载配置",
        )
        return 180
    return seconds


def _reschedule_auto_reload_job() -> None:
    """按 AUTO_RELOAD_TIME 设置自动重载配置任务的间隔"""
    seconds = _get_auto_reload_interval()
    if scheduler.get_job(AUTO_RELOAD_JOB_ID):
        scheduler.reschedule_job(
            AUTO_RELOAD_JOB_ID, trigger="interval", seconds=seconds
        )
    else:
        scheduler.add_job(
            _auto_reload_config,
            "interval",
            seconds=seconds,
            id=AUTO_RELOAD_JOB_ID,
            replace_existing=True,
        )
    logger.debug(f"自动重载配置任务间隔已设置为 {seconds} 秒", "重载配置")


async def _reload_runtime_config() -> RuntimeOperation:
    return await reload_runtime_config(
        _reschedule_auto_reload_job, submit_restart=False
    )


def _validation_error_message(error: Exception) -> str:
    if isinstance(error, SimpleConfigValidationError):
        location = ""
        if error.line is not None:
            location = f"第 {error.line} 行"
            if error.column is not None:
                location += f"、第 {error.column} 列"
        path = f"（{error.path}）" if error.path else ""
        suffix = f"，{location}" if location else ""
        return f"config.yaml 校验失败{path}{suffix}：{error}"
    return f"config.yaml 重载失败（{error.__class__.__name__}）。"


def _operation_message(operation: RuntimeOperation) -> str:
    changed = "、".join(operation.config_keys)
    changed_text = f"\n变更项：{changed}" if changed else "\n配置内容无语义变化。"
    if operation.mode in {ApplyMode.RESTART_PENDING, ApplyMode.RESTART_REQUESTED}:
        return f"配置已读取，但相关运行组件需要重启后生效。{changed_text}"
    if operation.mode is ApplyMode.HOT_RELOADED:
        return f"配置已热加载，相关插件已重新加载。{changed_text}"
    return f"配置已热加载。{changed_text}"


@PriorityLifecycle.on_startup(priority=1)
def _init_auto_reload_job() -> None:
    _reschedule_auto_reload_job()


async def _auto_reload_config() -> None:
    global _auto_reload_last_enabled
    enabled = bool(Config.get_config("reload_setting", "AUTO_RELOAD"))
    if not enabled and _auto_reload_last_enabled is False:
        return
    _auto_reload_last_enabled = enabled
    from zhenxun.services.scheduler.lifecycle import core_task_run

    async with core_task_run("configuration_auto_reload") as run:
        if not enabled:
            run.update(status="skipped", reason="config_disabled")
            return
        operation = await _reload_runtime_config()
        mode = getattr(operation.mode, "value", str(operation.mode))
        run.update(processed=len(operation.config_keys), apply_mode=mode)
        if mode == "failed":
            run["status"] = "failed"


@_matcher.handle()
async def _(session: EventSession, arparma: Arparma):
    try:
        operation = await _reload_runtime_config()
    except Exception as error:
        logger.warning("手动重载config.yaml失败", "重载配置", e=error)
        await MessageUtils.build_message(_validation_error_message(error)).send(
            reply_to=True
        )
        return
    logger.debug("自动重载配置文件", arparma.header_result, session=session)
    await MessageUtils.build_message(_operation_message(operation)).send(reply_to=True)
