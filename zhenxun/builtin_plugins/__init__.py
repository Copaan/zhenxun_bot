import asyncio
from datetime import datetime
from pathlib import Path
import uuid

import nonebot
from nonebot.adapters import Bot
from nonebot.drivers import Driver
from tortoise import Tortoise
from tortoise.exceptions import OperationalError
import ujson as json

from zhenxun.models.bot_connect_log import BotConnectLog
from zhenxun.models.goods_info import GoodsInfo
from zhenxun.models.group_member_info import GroupInfoUser
from zhenxun.models.sign_user import SignUser
from zhenxun.models.user_console import UserConsole
from zhenxun.services.db_context import database_ready
from zhenxun.services.log import logger
from zhenxun.utils.decorator.shop import shop_register
from zhenxun.utils.manager.priority_manager import PriorityLifecycle
from zhenxun.utils.platform import PlatformUtils
from zhenxun.utils.time_utils import TimeUtils

driver: Driver = nonebot.get_driver()

_RECONNECT_MERGE_SECONDS = 120.0
_BOT_CONNECT_LOG_LOCKS: dict[str, asyncio.Lock] = {}


def _get_bot_connect_lock(storage_bot_id: str) -> asyncio.Lock:
    """获取指定 Bot 连接日志串行锁，防止断线重连并发交错"""
    lock = _BOT_CONNECT_LOG_LOCKS.get(storage_bot_id)
    if lock is None:
        lock = asyncio.Lock()
        _BOT_CONNECT_LOG_LOCKS[storage_bot_id] = lock
    return lock


def _elapsed_seconds(now: datetime, prev: datetime) -> float:
    """计算两个时间点相差秒数，自动对齐时区信息"""
    if now.tzinfo is not None and prev.tzinfo is None:
        prev = prev.replace(tzinfo=now.tzinfo)
    elif now.tzinfo is None and prev.tzinfo is not None:
        now = now.replace(tzinfo=prev.tzinfo)
    return (now - prev).total_seconds()


async def _record_bot_connect(bot: Bot) -> None:
    """记录 Bot 连接；120 秒内断线重连时合并并删除上次断开记录"""
    logger.debug(f"Bot: {bot.self_id} 建立连接...")
    if not database_ready():
        logger.warning("bot_connect_database_not_ready: 跳过连接记录，数据库尚未就绪")
        return
    storage_bot_id = PlatformUtils.get_storage_bot_id(bot)
    now = TimeUtils.now()
    async with _get_bot_connect_lock(storage_bot_id):
        last_log = (
            await BotConnectLog.filter(bot_id=storage_bot_id).order_by("-id").first()
        )
        if (
            last_log is not None
            and last_log.type == 0
            and 0
            <= _elapsed_seconds(now, last_log.connect_time)
            <= _RECONNECT_MERGE_SECONDS
        ):
            await last_log.delete()
            logger.debug(
                f"Bot: {bot.self_id} 在 {int(_RECONNECT_MERGE_SECONDS)}s 内重连，"
                "已合并短时断连记录"
            )
            return
        await BotConnectLog.create(
            bot_id=storage_bot_id,
            platform=bot.adapter,
            connect_time=now,
            type=1,
        )


async def _record_bot_disconnect(bot: Bot) -> None:
    """记录 Bot 断开连接"""
    logger.debug(f"Bot: {bot.self_id} 断开连接...")
    if not database_ready():
        logger.debug("bot_disconnect_database_not_ready: 跳过断连记录")
        return
    storage_bot_id = PlatformUtils.get_storage_bot_id(bot)
    now = TimeUtils.now()
    try:
        async with _get_bot_connect_lock(storage_bot_id):
            await BotConnectLog.create(
                bot_id=storage_bot_id,
                platform=bot.adapter,
                connect_time=now,
                type=0,
            )
    except Exception as e:
        logger.warning(f"记录bot: {bot.self_id} 断开连接失败", e=e)


@driver.on_bot_connect
async def _(bot: Bot):
    await _record_bot_connect(bot)


@driver.on_bot_disconnect
async def _(bot: Bot):
    await _record_bot_disconnect(bot)


SIGN_SQL = """
SELECT user_id, checkin_count, add_probability, specify_probability, impression
FROM (
    SELECT
        t1.user_id,
        t1.checkin_count,
        t1.add_probability,
        t1.specify_probability,
        t1.impression,
        ROW_NUMBER() OVER(PARTITION BY t1.user_id ORDER BY t1.impression DESC) AS rn
    FROM sign_group_users t1
    INNER JOIN (
        SELECT user_id, MAX(impression) AS max_impression
        FROM sign_group_users
        GROUP BY user_id
    ) t2 ON t2.user_id = t1.user_id AND t2.max_impression = t1.impression
) t
WHERE rn = 1
"""

BAG_SQL = """
select t1.user_id, t1.gold, t1.property
from bag_users t1
  join (
    select user_id, max(t2.gold) as max_gold
    from bag_users t2
    group by user_id
  ) t on t.user_id = t1.user_id and t.max_gold = t1.gold
"""


@PriorityLifecycle.on_startup(
    priority=10,
    stage="warmup",
    timeout=300,
    parallel_safe=True,
    failure_policy="degrade",
    component_id="warmup:resources",
)
async def _prepare_resources():
    from zhenxun.services.resource_install import (
        ResourceInstallError,
        resource_updates_disabled,
        validate_resource_files,
        validate_resources,
    )
    from zhenxun.services.startup import StartupCheckError

    try:
        if resource_updates_disabled():
            await asyncio.to_thread(validate_resource_files, Path("resources"))
        else:
            await asyncio.to_thread(
                validate_resources, Path("resources"), Path("resources.spec")
            )
    except ResourceInstallError as exc:
        code = str(exc).partition(":")[0]
        summary = exc.summary or {
            "resource_link_forbidden": "资源目录包含不支持的链接",
            "resource_special_file_forbidden": "资源目录包含特殊文件",
            "resource_entry_limit": "资源目录文件数量超限",
        }.get(code, "资源包校验失败")
        raise StartupCheckError(code, summary) from exc
    except OSError as exc:
        raise StartupCheckError(
            "resource_read_failed", "无法读取资源文件，请检查磁盘和访问权限"
        ) from exc


@PriorityLifecycle.on_startup(
    priority=10,
    stage="management",
    timeout=300,
    component_id="management:resource-update",
)
async def _start_resource_update():
    from zhenxun.services.update.update_service import start_resource_update

    start_resource_update()


@PriorityLifecycle.on_shutdown(priority=10, component_id="management:resource-update")
async def _stop_resource_update():
    from zhenxun.services.update.update_service import stop_resource_update

    await stop_resource_update()


@PriorityLifecycle.on_startup(
    priority=5,
    stage="runtime",
    timeout=300,
    failure_policy="fatal",
    component_id="runtime:legacy_data",
    depends_on=("management:database", "runtime:reconcile_tasks"),
)
async def _migrate_legacy_data():
    """签到与用户的数据迁移"""
    if goods_list := await GoodsInfo.filter(uuid__isnull=True).all():
        for goods in goods_list:
            goods.uuid = uuid.uuid1()  # type: ignore
        # 使用逐条保存替代 bulk_update，避免 SQLite 兼容性问题
        for goods in goods_list:
            await goods.save(update_fields=["uuid"])
    await shop_register.load_register()
    if (
        not await UserConsole.annotate().count()
        and not await SignUser.annotate().count()
    ):
        try:
            group_user = []
            try:
                group_user = await GroupInfoUser.filter(uid__isnull=False).all()
            except Exception as e:
                logger.warning("获取GroupInfoUser数据uid失败...", e=e)
            user2uid = {u.user_id: u.uid for u in group_user}
            db = Tortoise.get_connection("default")
            try:
                old_sign_list = await db.execute_query_dict(SIGN_SQL)
            except OperationalError as e:
                if "no such table" in str(e).lower() or "sign_group_users" in str(e):
                    # 旧签到表不存在，说明是全新环境或已完成过迁移，正常跳过
                    logger.debug("旧签到表 sign_group_users 不存在，跳过数据迁移")
                    old_sign_list = []
                else:
                    raise
            try:
                old_bag_list = await db.execute_query_dict(BAG_SQL)
            except OperationalError as e:
                if "no such table" in str(e).lower() or "bag_users" in str(e):
                    logger.debug("旧背包表 bag_users 不存在，跳过数据迁移")
                    old_bag_list = []
                else:
                    raise
            goods = {
                g["goods_name"]: g["uuid"]
                for g in await GoodsInfo.annotate().values("goods_name", "uuid")
            }
            create_list = []
            sign_id_list = []
            max_uid = max(user2uid.values()) + 1 if user2uid else 0
            for old_sign in old_sign_list:
                sign_id_list.append(old_sign["user_id"])
                if old_bag := [
                    b for b in old_bag_list if b["user_id"] == old_sign["user_id"]
                ]:
                    old_bag = old_bag[0]
                    property = json.loads(old_bag["property"])
                    props = {}
                    if property:
                        for name, num in property.items():
                            if name in goods:
                                props[goods[name]] = num
                    create_list.append(
                        UserConsole(
                            user_id=old_sign["user_id"],
                            platform="qq",
                            uid=user2uid.get(old_sign["user_id"]) or max_uid,
                            props=props,
                            gold=old_bag["gold"],
                        )
                    )
                    if not user2uid.get(old_sign["user_id"]):
                        max_uid += 1
                else:
                    create_list.append(
                        UserConsole(
                            user_id=old_sign["user_id"], platform="qq", uid=max_uid
                        )
                    )
                    max_uid += 1
            if create_list:
                logger.info("开始迁移用户数据...")
                await UserConsole.bulk_create(create_list, 10)
                logger.info("迁移用户数据完成!")
            create_list.clear()
            uc_dict = {u.user_id: u for u in await UserConsole.all()}
            for old_sign in old_sign_list:
                user_console = uc_dict.get(
                    old_sign["user_id"]
                ) or await UserConsole.get_user(old_sign["user_id"], "qq")
                create_list.append(
                    SignUser(
                        user_id=old_sign["user_id"],
                        user_console=user_console,
                        platform="qq",
                        sign_count=old_sign["checkin_count"],
                        impression=old_sign["impression"],
                        add_probability=old_sign["add_probability"],
                        specify_probability=old_sign["specify_probability"],
                    )
                )
            if create_list:
                logger.info("开始迁移签到数据...")
                await SignUser.bulk_create(create_list, 10)
                logger.info("迁移签到数据完成!")
        except OperationalError as e:
            logger.warning("数据迁移", e=e)
            raise
