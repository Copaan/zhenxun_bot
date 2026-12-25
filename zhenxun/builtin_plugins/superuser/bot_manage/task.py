from nonebot_plugin_alconna import AlconnaMatch, Match
from nonebot_plugin_uninfo import Uninfo

from zhenxun import ui
from zhenxun.builtin_plugins.superuser.bot_manage.command import (
    bot_manage,
    detach_notice,
)
from zhenxun.models.bot_console import BotConsole
from zhenxun.models.task_info import TaskInfo
from zhenxun.services.log import logger
from zhenxun.utils.message import MessageUtils


@bot_manage.assign("task.list")
async def bot_task(session: Uninfo, bot_id: Match[str] = AlconnaMatch("bot_id")):
    logger.info("获取全部 bot 的所有可用被动", "bot_manage.task", session=session)
    if bot_id.available:
        data_dict = {
            bot_id.result: await BotConsole.get_tasks(
                bot_id=bot_id.result, status=False
            )
        }
    else:
        data_dict = await BotConsole.get_tasks(status=False)
    db_task_list = await TaskInfo.get_tasks(load_status=None)
    images = []
    for account, blocked in data_dict.items():
        rows = [
            {
                "id": task.id,
                "name": task.name,
                "module": task.module,
                "on": task.module not in blocked,
                "group": True,
                "time": task.run_time,
            }
            for task in db_task_list
        ]
        opened = sum(row["on"] for row in rows)
        images.append(
            await ui.render_template(
                "pages/builtin/task_status",
                data={
                    "bot": account,
                    "counts": [
                        ("全部", len(rows)),
                        ("开启", opened),
                        ("关闭", len(rows) - opened),
                    ],
                    "rows": rows,
                },
            )
        )
    await MessageUtils.build_message(images or "没有可用的 Bot...").finish()


@bot_manage.assign("task.enable")
async def enable_task(
    session: Uninfo,
    task_name: Match[str] = AlconnaMatch("feature_name"),
    bot_id: Match[str] = AlconnaMatch("bot_id"),
):
    if task_name.available:
        task = await TaskInfo.get_task(name=task_name.result)
        if not task:
            await MessageUtils.build_message("未找到被动...").finish()
            return
        if bot_id.available:
            logger.info(
                f"开启 {bot_id.result} 被动的 {task_name.available}",
                "bot_manage.task.disable",
                session=session,
            )
            policy = await BotConsole.enable_task(bot_id.result, task.module)
            await MessageUtils.build_message(
                f"已开启 {bot_id.result} 被动的 {task_name.available}"
                + detach_notice({bot_id.result: policy})
            ).finish()
        else:
            logger.info(
                f"开启全部 bot 的被动: {task_name.available}",
                "bot_manage.task.disable",
                session=session,
            )
            await BotConsole.enable_task(None, task.module)
            await MessageUtils.build_message(
                f"已开启全部 bot 的被动: {task_name.available}"
            ).finish()
    elif bot_id.available:
        logger.info(
            f"开启 {bot_id.result} 全部被动",
            "bot_manage.task.disable",
            session=session,
        )
        policy = await BotConsole.enable_all(bot_id.result, "tasks")
        await MessageUtils.build_message(
            f"已开启 {bot_id.result} 全部被动" + detach_notice({bot_id.result: policy})
        ).finish()
    else:
        bot_id_list = await BotConsole.annotate().values_list("bot_id", flat=True)
        detached = {
            bot: await BotConsole.enable_all(bot, "tasks")
            for bot in map(str, bot_id_list)
        }
        logger.info(
            "开启全部 bot 全部被动",
            "bot_manage.task.disable",
            session=session,
        )
        await MessageUtils.build_message(
            "开启全部 bot 全部被动" + detach_notice(detached)
        ).finish()


@bot_manage.assign("task.disable")
async def disable_task(
    session: Uninfo,
    task_name: Match[str] = AlconnaMatch("feature_name"),
    bot_id: Match[str] = AlconnaMatch("bot_id"),
):
    if task_name.available:
        task = await TaskInfo.get_task(name=task_name.result)
        if not task:
            await MessageUtils.build_message("未找到被动...").finish()
            return
        if bot_id.available:
            logger.info(
                f"禁用 {bot_id.result} 被动的 {task_name.available}",
                "bot_manage.task.disable",
                session=session,
            )
            policy = await BotConsole.disable_task(bot_id.result, task.module)
            await MessageUtils.build_message(
                f"已禁用 {bot_id.result} 被动的 {task_name.available}"
                + detach_notice({bot_id.result: policy})
            ).finish()
        else:
            logger.info(
                f"禁用全部 bot 的被动: {task_name.available}",
                "bot_manage.task.disable",
                session=session,
            )
            await BotConsole.disable_task(None, task.module)
            await MessageUtils.build_message(
                f"已禁用全部 bot 的被动: {task_name.available}"
            ).finish()
    elif bot_id.available:
        logger.info(
            f"禁用 {bot_id.result} 全部被动",
            "bot_manage.task.disable",
            session=session,
        )
        policy = await BotConsole.disable_all(bot_id.result, "tasks")
        await MessageUtils.build_message(
            f"已禁用 {bot_id.result} 全部被动" + detach_notice({bot_id.result: policy})
        ).finish()
    else:
        bot_id_list = await BotConsole.annotate().values_list("bot_id", flat=True)
        detached = {
            bot: await BotConsole.disable_all(bot, "tasks")
            for bot in map(str, bot_id_list)
        }
        logger.info(
            "禁用全部 bot 全部被动",
            "bot_manage.task.disable",
            session=session,
        )
        await MessageUtils.build_message(
            "禁用全部 bot 全部被动" + detach_notice(detached)
        ).finish()
