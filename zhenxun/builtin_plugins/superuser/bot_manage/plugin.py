from nonebot_plugin_alconna import AlconnaMatch, Match
from nonebot_plugin_uninfo import Uninfo

from zhenxun import ui
from zhenxun.builtin_plugins.superuser.bot_manage.command import (
    bot_manage,
    detach_notice,
)
from zhenxun.models.bot_console import BotConsole
from zhenxun.models.plugin_info import PluginInfo
from zhenxun.services.log import logger
from zhenxun.utils.enum import PluginType
from zhenxun.utils.message import MessageUtils


@bot_manage.assign("plugin.list")
async def bot_plugin(session: Uninfo, bot_id: Match[str] = AlconnaMatch("bot_id")):
    logger.info("获取全部 bot 的所有可用插件", "bot_manage.plugin", session=session)
    if bot_id.available:
        data_dict = {
            bot_id.result: await BotConsole.get_plugins(
                bot_id=bot_id.result, status=False
            )
        }
    else:
        data_dict = await BotConsole.get_plugins(status=False)
    db_plugin_list = await PluginInfo.get_plugins(
        load_status=True,
        filter_parent=False,
        plugin_type__not=PluginType.HIDDEN,
    )
    images = []
    for account, blocked in data_dict.items():
        rows = [
            {
                "id": plugin.id,
                "name": plugin.name,
                "module": plugin.module,
                "type": plugin.menu_type,
                "on": plugin.module not in blocked,
                "block": plugin.block_type.value if plugin.block_type else "",
                "loaded": plugin.load_status,
                "author": plugin.author,
                "version": plugin.version,
                "gold": plugin.cost_gold,
            }
            for plugin in db_plugin_list
        ]
        opened = sum(row["on"] for row in rows)
        images.append(
            await ui.render_template(
                "pages/builtin/plugin_status",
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


@bot_manage.assign("plugin.enable")
async def enable_plugin(
    session: Uninfo,
    plugin_name: Match[str] = AlconnaMatch("plugin_name"),
    bot_id: Match[str] = AlconnaMatch("bot_id"),
):
    if plugin_name.available:
        plugin: PluginInfo | None = await PluginInfo.get_plugin(name=plugin_name.result)
        if not plugin:
            await MessageUtils.build_message("未找到该插件...").finish()
            return
        if bot_id.available:
            logger.info(
                f"开启 {bot_id.result} 的插件 {plugin_name.result}",
                "bot_manage.plugin.disable",
                session=session,
            )
            policy = await BotConsole.enable_plugin(bot_id.result, plugin.module)
            await MessageUtils.build_message(
                f"已开启 {bot_id.result} 的插件 {plugin_name.result}"
                + detach_notice({bot_id.result: policy})
            ).finish()
        else:
            logger.info(
                f"开启全部 bot 的插件: {plugin_name.result}",
                "bot_manage.plugin.disable",
                session=session,
            )
            await BotConsole.enable_plugin(None, plugin.module)
            await MessageUtils.build_message(
                f"已开启全部 bot 的插件: {plugin_name.result}"
            ).finish()
    elif bot_id.available:
        logger.info(
            f"开启 {bot_id.result} 全部插件",
            "bot_manage.plugin.disable",
            session=session,
        )
        policy = await BotConsole.enable_all(bot_id.result, "plugins")
        await MessageUtils.build_message(
            f"已开启 {bot_id.result} 全部插件" + detach_notice({bot_id.result: policy})
        ).finish()
    else:
        bot_id_list = await BotConsole.annotate().values_list("bot_id", flat=True)
        detached = {
            bot: await BotConsole.enable_all(bot, "plugins")
            for bot in map(str, bot_id_list)
        }
        logger.info(
            "开启全部 bot 全部插件",
            "bot_manage.plugin.disable",
            session=session,
        )
        await MessageUtils.build_message(
            "开启全部 bot 全部插件" + detach_notice(detached)
        ).finish()


@bot_manage.assign("plugin.disable")
async def disable_plugin(
    session: Uninfo,
    plugin_name: Match[str] = AlconnaMatch("plugin_name"),
    bot_id: Match[str] = AlconnaMatch("bot_id"),
):
    if plugin_name.available:
        plugin = await PluginInfo.get_plugin(name=plugin_name.result)
        if not plugin:
            await MessageUtils.build_message("未找到该插件...").finish()
            return
        if bot_id.available:
            logger.info(
                f"禁用 {bot_id.result} 的插件 {plugin_name.result}",
                "bot_manage.plugin.disable",
                session=session,
            )
            policy = await BotConsole.disable_plugin(bot_id.result, plugin.module)
            await MessageUtils.build_message(
                f"已禁用 {bot_id.result} 的插件 {plugin_name.result}"
                + detach_notice({bot_id.result: policy})
            ).finish()
        else:
            logger.info(
                f"禁用全部 bot 的插件: {plugin_name.result}",
                "bot_manage.plugin.disable",
                session=session,
            )
            await BotConsole.disable_plugin(None, plugin.module)
            await MessageUtils.build_message(
                f"已禁用全部 bot 的插件: {plugin_name.result}"
            ).finish()
    elif bot_id.available:
        logger.info(
            f"禁用 {bot_id.result} 全部插件",
            "bot_manage.plugin.disable",
            session=session,
        )
        policy = await BotConsole.disable_all(bot_id.result, "plugins")
        await MessageUtils.build_message(
            f"已禁用 {bot_id.result} 全部插件" + detach_notice({bot_id.result: policy})
        ).finish()
    else:
        bot_id_list = await BotConsole.annotate().values_list("bot_id", flat=True)
        detached = {
            bot: await BotConsole.disable_all(bot, "plugins")
            for bot in map(str, bot_id_list)
        }
        logger.info(
            "禁用全部 bot 全部插件",
            "bot_manage.plugin.disable",
            session=session,
        )
        await MessageUtils.build_message(
            "禁用全部 bot 全部插件" + detach_notice(detached)
        ).finish()
