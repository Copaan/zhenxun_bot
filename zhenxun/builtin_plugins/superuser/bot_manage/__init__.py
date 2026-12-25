import nonebot
from nonebot.adapters import Bot
from nonebot.plugin import PluginMetadata

from zhenxun.configs.utils import PluginExtraData
from zhenxun.models.bot_console import BotConsole
from zhenxun.services.db_context import database_ready
from zhenxun.services.log import logger
from zhenxun.utils.enum import PluginType
from zhenxun.utils.platform import PlatformUtils

driver = nonebot.get_driver()

__plugin_meta__ = PluginMetadata(
    name="Bot管理",
    description="指定bot对象的功能/被动开关和状态",
    usage="""
    指令:
        bot被动状态                 : bot的被动技能状态
        bot开启/关闭被动[被动名称]    : 被动技能开关
        bot开启/关闭所有被动          : 所有被动技能开关
        bot插件列表: bot插件列表状态  : bot插件列表
        bot开启/关闭所有插件          : 所有插件开关
        bot开启/关闭插件[插件名称]    : 插件开关
        bot休眠                    : bot休眠，屏蔽所有消息
        bot醒来                    : bot醒来
    """.strip(),
    extra=PluginExtraData(
        author="",
        version="0.1",
        plugin_type=PluginType.SUPERUSER,
        superuser_guide={
            "账号与群组": [
                ("账号插件", "bot插件列表"),
                ("账号被动", "bot被动状态"),
                ("账号休眠", "bot休眠"),
                ("账号唤醒", "bot醒来"),
            ]
        },
    ).to_dict(),
)

from .bot_switch import *  # noqa: F403
from .plugin import *  # noqa: F403
from .task import *  # noqa: F403


@driver.on_bot_connect
async def init_bot_console(bot: Bot):
    """连接后确保当前账号的管理记录与缓存可用

    参数:
        bot: Bot
    """

    if not database_ready():
        logger.warning(
            "bot_console_database_not_ready: 跳过Bot管理初始化，数据库尚未就绪"
        )
        return

    storage_bot_id = PlatformUtils.get_storage_bot_id(bot)
    await BotConsole.ensure_account(storage_bot_id, PlatformUtils.get_platform(bot))
    logger.info(f"Bot {storage_bot_id} 管理记录与缓存已就绪")
