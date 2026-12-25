import asyncio
import re
import time
from typing import Literal

from nonebot_plugin_session import EventSession

from zhenxun import ui
from zhenxun.models.ban_console import BanConsole
from zhenxun.models.group_console import GroupConsole
from zhenxun.services.avatar_service import avatar_service
from zhenxun.services.hot_query_cache import get_member_names
from zhenxun.services.log import logger
from zhenxun.services.platform_identity import scoped_group_id

ADMIN_BAN_LEVEL = 8
"""群管理的封禁等级，超级用户为 9999，系统自动封禁为 9"""
_ID_PATTERN = re.compile(r"[\w\-:.@]+", re.ASCII)
"""用户/群组 id 只能由字母、数字和 _-:.@ 组成"""


async def call_ban(user_id: str, reason: str | None = None, duration: int = 1):
    """调用ban

    参数:
        user_id: 用户id
    """
    await BanConsole.ban(user_id, None, 9, reason, duration * 60)
    logger.info("被讨厌了，已将用户加入黑名单...", "ban", session=user_id)


def _left_text(seconds: float) -> str:
    """封禁剩余时长的展示文字

    参数:
        seconds: 剩余秒数

    返回:
        str: 最多两级单位的时长
    """
    minutes = int(seconds // 60)
    if not minutes:
        return "不到 1 分钟"
    days, minutes = divmod(minutes, 1440)
    hours, minutes = divmod(minutes, 60)
    units = [(days, "天"), (hours, "小时"), (minutes, "分")]
    while not units[0][0]:
        units.pop(0)
    return " ".join(f"{value} {unit}" for value, unit in units[:2] if value)


async def _ban_avatar(user_id: str | None) -> str:
    """获取被封禁用户的头像地址，只有 QQ 号能直接取到头像

    参数:
        user_id: 用户id

    返回:
        str: 头像文件地址，取不到时为空
    """
    if not user_id or not user_id.isdigit():
        return ""
    avatar = await avatar_service.get_avatar_path("qq", user_id)
    return avatar.as_uri() if avatar else ""


async def _ban_records(bans: list[BanConsole]) -> list[dict]:
    """整理封禁记录的展示内容

    参数:
        bans: 未过期的封禁记录

    返回:
        list[dict]: 模板数据
    """
    names = await get_member_names({ban.user_id for ban in bans if ban.user_id})
    groups = {
        group_id: name
        for group_id, name in await GroupConsole.filter(
            group_id__in={ban.group_id for ban in bans if ban.group_id}
        ).values_list("group_id", "group_name")
        if name
    }
    avatars = await asyncio.gather(*(_ban_avatar(ban.user_id) for ban in bans))
    records = []
    for ban, avatar in zip(bans, avatars):
        target = ban.user_id or ban.group_id or ""
        name = (names if ban.user_id else groups).get(target) or target
        lines = [target if name != target else "没有名称记录"]
        if ban.user_id and ban.group_id:
            lines.append(groups.get(ban.group_id) or f"群 {ban.group_id}")
        role = {ADMIN_BAN_LEVEL: "群管理", 9999: "超级用户"}.get(ban.ban_level)
        lines.append(f"{role} {ban.operator}关的" if role else "系统自动关的")
        left = ban.ban_time + ban.duration - time.time()
        forever = ban.duration == -1
        records.append(
            {
                "id": ban.id,
                "name": name,
                "lines": lines,
                "reason": ban.ban_reason,
                "ratio": None if forever else min(max(left / ban.duration, 0), 1),
                "left": "" if forever else _left_text(max(left, 0)),
                "avatar": avatar,
            }
        )
    return records


class BanManage:
    @classmethod
    def valid_id(cls, value: str) -> bool:
        """判断输入的用户/群组 id 格式是否有效

        参数:
            value: 用户/群组 id

        返回:
            bool: 是否有效
        """
        return bool(_ID_PATTERN.fullmatch(value))

    @classmethod
    async def build_ban_image(
        cls,
        filter_type: Literal["group", "user"] | None,
        user_id: str | None = None,
        group_id: str | None = None,
    ) -> list[bytes] | None:
        """构造Ban列表图片

        参数:
            filter_type: 过滤类型
            user_id: 用户id
            group_id: 群组id

        返回:
            list[bytes] | None: Ban列表图片，按条件没有查到时为 None
        """
        query = BanConsole.all()
        if user_id:
            query = query.filter(user_id=user_id)
        elif group_id:
            query = query.filter(group_id=group_id)
        elif filter_type == "user":
            query = query.filter(group_id__isnull=True)
        elif filter_type == "group":
            query = query.filter(user_id__isnull=True)
        bans = []
        for ban in await query.order_by("id"):
            if ban.duration != -1 and ban.ban_time + ban.duration <= time.time():
                await ban.delete()
            else:
                bans.append(ban)
        if not bans and (user_id or group_id or filter_type):
            return None
        records = await _ban_records(bans)
        wings = [
            {
                "title": title,
                "icon": icon,
                "records": [
                    record
                    for ban, record in zip(bans, records)
                    if (bool(ban.user_id), bool(ban.group_id)) == scope
                ],
            }
            for title, icon, scope in (
                ("全局关押", "moon", (True, False)),
                ("只在群里关押", "ahoge", (True, True)),
                ("整个群", "chat", (False, True)),
            )
        ]
        return await ui.render_pages(
            "pages/builtin/ban_list",
            data={
                "total": len(bans),
                "forever": sum(ban.duration == -1 for ban in bans),
                "wings": [wing for wing in wings if wing["records"]],
            },
            is_page=True,
            clip_selector=".wrapper",
            clip_padding=0,
            disable_animations=True,
        )

    @classmethod
    async def is_ban(cls, user_id: str, group_id: str | None):
        """判断用户是否被ban

        参数:
            user_id: 用户id

        返回:
            bool: 是否被ban
        """
        return await BanConsole.is_ban(user_id, group_id)

    @classmethod
    async def unban(
        cls,
        user_id: str | None,
        group_id: str | None,
        session: EventSession,
        idx: int | None = None,
        is_superuser: bool = False,
    ) -> tuple[bool, str]:
        """unban目标用户

        群管理只能解除群管理设下的封禁，按 id 解除时只能解除该群的记录。
        群内解除用户时先找该群的记录，没有时超级用户可解除该用户的全局封禁；
        只有确实删除了未过期的记录才算成功。

        参数:
            user_id: 用户id
            group_id: 群组id
            session: Session
            idx: 指定id
            is_superuser: 是否为超级用户操作

        返回:
            tuple[bool, str]: 是否unban成功, 用户/群组id或提示
        """
        user_level = 9999 if is_superuser else ADMIN_BAN_LEVEL
        if idx:
            ban_data = await BanConsole.get_ban(id=idx)
            if not ban_data:
                return False, "该用户/群组不在黑名单中捏..."
            if not is_superuser and ban_data.group_id != scoped_group_id(group_id):
                return False, "只能解除本群的黑名单记录捏..."
            if ban_data.ban_level > user_level:
                return False, "unBan权限等级不足捏..."
            await ban_data.delete()
            return True, ban_data.user_id or ban_data.group_id or ""
        if not user_id and not group_id:
            return False, "请指定要解除封禁的用户或群组捏..."
        ban_data = await BanConsole.get_active(user_id, group_id)
        if ban_data is None and user_id and group_id:
            ban_data = await BanConsole.get_active(user_id, None)
            if ban_data and not is_superuser:
                return False, "该用户被全局封禁，只有超级用户能解除捏..."
        if ban_data is None:
            return False, "该用户/群组不在黑名单中捏..."
        if ban_data.ban_level > user_level:
            return False, "unBan权限等级不足捏..."
        await ban_data.delete()
        return True, user_id or group_id or ""

    @classmethod
    async def ban(
        cls,
        user_id: str | None,
        group_id: str | None,
        reason: str | None,
        duration: int,
        session: EventSession,
        is_superuser: bool,
    ):
        """ban掉目标用户

        参数:
            user_id: 用户id
            group_id: 群组id
            reason: 理由
            duration: 时长，秒
            session: Session
            is_superuser: 是否为超级用户操作
        """
        level = 9999 if is_superuser else ADMIN_BAN_LEVEL
        await BanConsole.ban(user_id, group_id, level, reason, duration, session.id1)
