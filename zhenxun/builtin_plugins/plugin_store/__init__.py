from nonebot.permission import SUPERUSER
from nonebot.plugin import PluginMetadata
from nonebot_plugin_alconna import (
    Alconna,
    AlconnaQuery,
    Args,
    Match,
    Option,
    Query,
    Subcommand,
    on_alconna,
    store_true,
)
from nonebot_plugin_session import EventSession

from zhenxun.configs.utils import PluginExtraData
from zhenxun.services.log import logger
from zhenxun.utils.enum import PluginType
from zhenxun.utils.message import MessageUtils
from zhenxun.utils.utils import is_number

from .data_source import StoreManager

__plugin_meta__ = PluginMetadata(
    name="插件商店",
    description="插件商店",
    usage="""
    插件商店        : 查看当前的插件商店
    添加插件 id或module或插件名称 ?[-s [git, ali]] ?[--build]: 添加插件
        使用-s时指定源，git为github，ali为阿里云
        使用--build时允许依赖从源码构建
        依赖有变化时，插件与依赖在重启后一并安装
    移除插件 id或module: 移除插件
    搜索插件 name或author: 搜索插件
    更新插件 id或module ?[-s [git, ali]] ?[--build]: 更新插件
    更新全部插件 ?[-s [git, ali]] ?[--build]: 更新全部插件

    示例：
        添加插件 pix
        添加插件 真寻日报 -s git
        添加插件 pix --build
    """.strip(),
    extra=PluginExtraData(
        author="HibiKier",
        version="0.2",
        plugin_type=PluginType.SUPERUSER,
        superuser_guide={
            "插件商店": [
                ("浏览商店", "插件商店"),
                ("查找插件", "搜索插件 〈关键词〉"),
                ("安装插件", "添加插件 〈插件名〉"),
                ("更新插件", "更新插件 〈编号〉"),
                ("批量更新", "更新全部插件"),
                ("卸载插件", "移除插件 〈编号〉"),
            ]
        },
    ).to_dict(),
)

_matcher = on_alconna(
    Alconna(
        "插件商店",
        Subcommand(
            "add",
            Args["plugin_id", str],
            Option("-s", Args["source", str]),
            Option("--build", action=store_true),
        ),
        Subcommand("remove", Args["plugin_id", str]),
        Subcommand("search", Args["plugin_name_or_author", str]),
        Subcommand(
            "update",
            Args["plugin_id", str],
            Option("-s", Args["source", str]),
            Option("--build", action=store_true),
        ),
        Subcommand(
            "update_all",
            Option("-s", Args["source", str]),
            Option("--build", action=store_true),
        ),
    ),
    permission=SUPERUSER,
    priority=1,
    block=True,
)

_matcher.shortcut(
    r"(添加|安装)插件",
    command="插件商店",
    arguments=["add", "{%0}"],
    prefix=True,
)

_matcher.shortcut(
    r"(移除|卸载)插件",
    command="插件商店",
    arguments=["remove", "{%0}"],
    prefix=True,
)

_matcher.shortcut(
    r"搜索插件",
    command="插件商店",
    arguments=["search", "{%0}"],
    prefix=True,
)

_matcher.shortcut(
    r"更新插件",
    command="插件商店",
    arguments=["update", "{%0}"],
    prefix=True,
)

_matcher.shortcut(
    r"更新全部插件",
    command="插件商店",
    arguments=["update_all"],
    prefix=True,
)


@_matcher.assign("$main")
async def _(session: EventSession):
    try:
        result = await StoreManager.get_plugins_info()
        logger.info("查看插件列表", "插件商店", session=session)
        for page in result:
            await MessageUtils.build_message(page).send()
    except Exception as e:
        logger.error(f"查看插件列表失败 e: {e}", "插件商店", session=session, e=e)
        await MessageUtils.build_message("获取插件列表失败...").send()


@_matcher.assign("add")
async def _(
    session: EventSession,
    plugin_id: str,
    source: Match[str],
    build: Query[bool] = AlconnaQuery("add.build.value", False),
):
    source_str = await _command_source(source)
    if is_number(plugin_id):
        await MessageUtils.build_message(f"正在添加插件 Id: {plugin_id}").send()
    else:
        await MessageUtils.build_message(
            f"正在添加插件 Module/名称: {plugin_id}"
        ).send()
    try:
        result = await StoreManager.add_plugin(
            plugin_id, source_str, confirm_source_build=build.result
        )
    except Exception as e:
        logger.error(f"添加插件 Id: {plugin_id}失败", "插件商店", session=session, e=e)
        await MessageUtils.build_message(
            f"添加插件 Id: {plugin_id} 失败 e: {e}"
        ).finish()
    logger.info(f"添加插件 Id: {plugin_id}", "插件商店", session=session)
    await MessageUtils.build_message(result).send()


@_matcher.assign("remove")
async def _(session: EventSession, plugin_id: str):
    try:
        result = await StoreManager.remove_plugin(plugin_id)
    except Exception as e:
        logger.error(f"移除插件 Id: {plugin_id}失败", "插件商店", session=session, e=e)
        await MessageUtils.build_message(
            f"移除插件 Id: {plugin_id} 失败 e: {e}"
        ).finish()
    logger.info(f"移除插件 Id: {plugin_id}", "插件商店", session=session)
    await MessageUtils.build_message(result).send()


@_matcher.assign("search")
async def _(session: EventSession, plugin_name_or_author: str):
    try:
        result = await StoreManager.search_plugin(plugin_name_or_author)
    except Exception as e:
        logger.error(
            f"搜索插件 name: {plugin_name_or_author}失败",
            "插件商店",
            session=session,
            e=e,
        )
        await MessageUtils.build_message(
            f"搜索插件 name: {plugin_name_or_author} 失败 e: {e}"
        ).finish()
    logger.info(f"搜索插件 name: {plugin_name_or_author}", "插件商店", session=session)
    for page in result if isinstance(result, list) else [result]:
        await MessageUtils.build_message(page).send()


@_matcher.assign("update")
async def _(
    session: EventSession,
    plugin_id: str,
    source: Match[str],
    build: Query[bool] = AlconnaQuery("update.build.value", False),
):
    source_str = await _command_source(source)
    try:
        if is_number(plugin_id):
            await MessageUtils.build_message(f"正在更新插件 Id: {plugin_id}").send()
        else:
            await MessageUtils.build_message(f"正在更新插件 Module: {plugin_id}").send()
        result = await StoreManager.update_plugin(
            plugin_id, source_str, confirm_source_build=build.result
        )
    except Exception as e:
        logger.error(f"更新插件 Id: {plugin_id}失败", "插件商店", session=session, e=e)
        await MessageUtils.build_message(
            f"更新插件 Id: {plugin_id} 失败 e: {e}"
        ).finish()
    logger.info(f"更新插件 Id: {plugin_id}", "插件商店", session=session)
    await MessageUtils.build_message(result).send()


@_matcher.assign("update_all")
async def _(
    session: EventSession,
    source: Match[str],
    build: Query[bool] = AlconnaQuery("update_all.build.value", False),
):
    source_str = await _command_source(source)
    try:
        await MessageUtils.build_message("正在更新全部插件").send()
        result = await StoreManager.update_all_plugin(
            source_str, confirm_source_build=build.result
        )
    except Exception as e:
        logger.error("更新全部插件失败", "插件商店", session=session, e=e)
        await MessageUtils.build_message(f"更新全部插件失败 e: {e}").finish()
    logger.info("更新全部插件", "插件商店", session=session)
    await MessageUtils.build_message(result).send()


async def _command_source(source: Match[str]) -> str | None:
    source_str = source.result if source.available else None
    if source_str is not None and source_str not in {"ali", "git"}:
        await MessageUtils.build_message(
            f"源类型错误: {source_str} 请使用 ali 或 git"
        ).finish()
    return source_str
