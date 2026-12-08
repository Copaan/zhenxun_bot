from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from hashlib import sha256
import secrets
import time
from typing import Any, ClassVar
from uuid import uuid4

from nonebot import get_bot, get_bots, get_driver
from nonebot.adapters import Bot
from nonebot_plugin_alconna import UniMessage
from tortoise.expressions import F
from tortoise.transactions import in_transaction

from zhenxun.models.qq_link_authorization import QQLinkAuthorization
from zhenxun.models.qq_link_group import QQLinkGroup
from zhenxun.models.qq_link_member import QQLinkMember
from zhenxun.services.business_identity import (
    invalidate_identity,
    invalidate_linked_qq,
    official_bound_uin,
    sync_official_binding,
)
from zhenxun.services.log import logger
from zhenxun.utils.message import MessageUtils
from zhenxun.utils.platform import PlatformUtils
from zhenxun.utils.time_utils import TimeUtils

LOG_MODULE = "QQ关联"


class QQLinkError(ValueError):
    """关联操作无法执行，消息可直接回复给用户"""


def openid_digest(openid: str) -> str:
    """计算与业务身份映射一致的 openid 摘要

    参数:
        openid: 官方用户 openid

    返回:
        str: sha256 十六进制摘要
    """
    return sha256(openid.encode()).hexdigest()


class QQLinkManage:
    _write_lock: ClassVar[asyncio.Lock] = asyncio.Lock()

    @classmethod
    async def create_batch(
        cls,
        uin: str,
        source: str,
        groups: list[dict[str, str]],
        members: list[dict[str, Any]],
        summary: dict[str, Any] | None = None,
    ) -> QQLinkAuthorization:
        """保存一次扫码结果为待审批批次

        参数:
            uin: 扫码 QQ 号
            source: apply 管理员申请，login 超级用户登录
            groups: 群配对，含 app_id、group_openid、group_id
            members: 成员绑定，含 app_id、subject_digest、uin，
                可含 group_openid、evidence
            summary: 审批时展示的统计

        返回:
            QQLinkAuthorization: 待审批批次
        """
        async with in_transaction() as db:
            authorization = await QQLinkAuthorization.create(
                using_db=db,
                id=uuid4().hex,
                uin=uin,
                source=source,
                summary=summary or {},
            )
            await QQLinkGroup.bulk_create(
                [
                    QQLinkGroup(
                        authorization_id=authorization.id,
                        app_id=item["app_id"],
                        group_openid=item["group_openid"],
                        group_id=item["group_id"],
                    )
                    for item in {
                        (g["app_id"], g["group_openid"]): g for g in groups
                    }.values()
                ],
                using_db=db,
            )
            await QQLinkMember.bulk_create(
                [
                    QQLinkMember(
                        authorization_id=authorization.id,
                        app_id=item["app_id"],
                        subject_digest=item["subject_digest"],
                        uin=item["uin"],
                        group_openid=item.get("group_openid", ""),
                        evidence=item.get("evidence") or {},
                    )
                    for item in {
                        (m["app_id"], m["subject_digest"]): m for m in members
                    }.values()
                ],
                using_db=db,
            )
        return authorization

    @classmethod
    async def _conflict(cls, db, app_id: str, subject_digest: str, uin: str) -> bool:
        """生效绑定中是否已有同一官方用户绑定其他 QQ 号，或同一 QQ 号绑定其他官方用户

        参数:
            db: 事务连接
            app_id: 官方机器人 AppID
            subject_digest: openid 摘要
            uin: QQ 号

        返回:
            bool: 是否冲突
        """
        active = QQLinkMember.filter(
            app_id=app_id, authorization__status="active"
        ).using_db(db)
        return (
            await active.filter(subject_digest=subject_digest).exclude(uin=uin).exists()
            or await active.filter(uin=uin)
            .exclude(subject_digest=subject_digest)
            .exists()
        )

    @classmethod
    async def has_conflict(cls, app_id: str, subject_digest: str, uin: str) -> bool:
        """检查当前生效绑定中是否存在与该候选冲突的记录

        参数:
            app_id: 官方机器人 AppID
            subject_digest: openid 摘要
            uin: QQ 号

        返回:
            bool: 是否存在冲突
        """
        active = QQLinkMember.filter(app_id=app_id, authorization__status="active")
        return (
            await active.filter(subject_digest=subject_digest).exclude(uin=uin).exists()
            or await active.filter(uin=uin)
            .exclude(subject_digest=subject_digest)
            .exists()
        )

    @classmethod
    async def _sync(cls, db, pairs: set[tuple[str, str]], evidence: dict) -> list[str]:
        changed = []
        for app_id, digest in sorted(pairs):
            changed += await sync_official_binding(db, app_id, digest, evidence)
        return changed

    @classmethod
    async def _invalidate(cls, keys: list[str]):
        for key in keys:
            await invalidate_identity(key)
        await invalidate_linked_qq()

    @classmethod
    async def _lock_active_authorizations(cls, db) -> None:
        if db.capabilities.dialect == "sqlite":
            return
        await (
            QQLinkAuthorization.filter(status="active")
            .using_db(db)
            .order_by("id")
            .select_for_update()
        )

    @classmethod
    async def _locked(cls, db, authorization_id: str) -> QQLinkAuthorization:
        query = QQLinkAuthorization.filter(id=authorization_id).using_db(db)
        if db.capabilities.dialect == "sqlite":
            await query.update(status=F("status"))
        authorization = await query.select_for_update().get_or_none()
        if authorization is None:
            raise QQLinkError("批次不存在")
        if authorization.status != "pending":
            raise QQLinkError("该批次已处理")
        return authorization

    @classmethod
    async def approve(cls, authorization_id: str, operator: str) -> dict[str, int]:
        """同意批次，在一个事务内生效群配对与成员绑定，冲突的成员不绑定

        参数:
            authorization_id: 批次id
            operator: 审批人

        返回:
            dict[str, int]: groups 群配对数，members 绑定数，dropped 因冲突放弃数，
                changed 改写的身份映射数

        异常:
            QQLinkError: 批次不存在或已处理
        """
        async with cls._write_lock, in_transaction() as db:
            authorization = await cls._locked(db, authorization_id)
            await cls._lock_active_authorizations(db)
            members = (
                await QQLinkMember.filter(authorization_id=authorization_id)
                .using_db(db)
                .order_by("id")
            )
            dropped, seen_uin = [], set()
            for member in members:
                key = (member.app_id, member.uin)
                if key in seen_uin or await cls._conflict(
                    db, member.app_id, member.subject_digest, member.uin
                ):
                    dropped.append(member.id)
                else:
                    seen_uin.add(key)
            if dropped:
                await QQLinkMember.filter(id__in=dropped).using_db(db).delete()
            authorization.status = "active"
            authorization.operator = operator
            authorization.decided_at = TimeUtils.now()
            authorization.summary = {**authorization.summary, "dropped": len(dropped)}
            await authorization.save(
                using_db=db,
                update_fields=["status", "operator", "decided_at", "summary"],
            )
            kept = {
                (m.app_id, m.subject_digest) for m in members if m.id not in dropped
            }
            changed = await cls._sync(
                db, kept, {"authorization": authorization_id, "operator": operator}
            )
            groups = (
                await QQLinkGroup.filter(authorization_id=authorization_id)
                .using_db(db)
                .count()
            )
        await cls._invalidate(changed)
        logger.info(
            f"批次 {authorization_id} 由 {operator} 同意，绑定 {len(kept)} 人",
            LOG_MODULE,
        )
        return {
            "groups": groups,
            "members": len(kept),
            "dropped": len(dropped),
            "changed": len(changed),
        }

    @classmethod
    async def reject(cls, authorization_id: str, operator: str):
        """拒绝批次

        参数:
            authorization_id: 批次id
            operator: 审批人

        异常:
            QQLinkError: 批次不存在或已处理
        """
        async with in_transaction() as db:
            authorization = await cls._locked(db, authorization_id)
            authorization.status = "rejected"
            authorization.operator = operator
            authorization.decided_at = TimeUtils.now()
            await authorization.save(
                using_db=db, update_fields=["status", "operator", "decided_at"]
            )

    @classmethod
    async def revoke(cls, uin: str, operator: str) -> dict[str, int]:
        """撤销 QQ 号的全部授权，仍有其他生效授权支持的绑定与配对保留

        参数:
            uin: 扫码 QQ 号
            operator: 撤销人

        返回:
            dict[str, int]: revoked 撤销授权数，cancelled 取消待审批数，
                changed 改写的身份映射数
        """
        async with cls._write_lock, in_transaction() as db:
            query = QQLinkAuthorization.filter(
                uin=uin, status__in=["pending", "active"]
            ).using_db(db)
            if db.capabilities.dialect == "sqlite":
                await query.update(status=F("status"))
            authorizations = await query.order_by("id").select_for_update()
            active = [a.id for a in authorizations if a.status == "active"]
            pending = [a.id for a in authorizations if a.status == "pending"]
            now = TimeUtils.now()
            if pending:
                await (
                    QQLinkAuthorization.filter(id__in=pending)
                    .using_db(db)
                    .update(status="rejected", operator=operator, decided_at=now)
                )
            if active:
                await (
                    QQLinkAuthorization.filter(id__in=active)
                    .using_db(db)
                    .update(status="revoked", operator=operator, revoked_at=now)
                )
            pairs = set(
                await QQLinkMember.filter(authorization_id__in=active)
                .using_db(db)
                .values_list("app_id", "subject_digest")
            )
            changed = await cls._sync(
                db, pairs, {"revoked_uin": uin, "operator": operator}
            )
        await cls._invalidate(changed)
        logger.info(f"{operator} 撤销了 {uin} 的 {len(active)} 个授权", LOG_MODULE)
        return {
            "revoked": len(active),
            "cancelled": len(pending),
            "changed": len(changed),
        }

    @classmethod
    async def unbind(cls, uin: str, operator: str) -> int:
        """删除 QQ 号在所有授权中的成员绑定

        参数:
            uin: QQ 号
            operator: 操作人

        返回:
            int: 删除的绑定数
        """
        async with cls._write_lock, in_transaction() as db:
            query = QQLinkMember.filter(uin=uin).using_db(db)
            if db.capabilities.dialect == "sqlite":
                await query.update(uin=F("uin"))
            rows = await query.order_by("id").select_for_update()
            if not rows:
                return 0
            await QQLinkMember.filter(id__in=[r.id for r in rows]).using_db(db).delete()
            changed = await cls._sync(
                db,
                {(r.app_id, r.subject_digest) for r in rows},
                {"unbind_uin": uin, "operator": operator},
            )
        await cls._invalidate(changed)
        logger.info(f"{operator} 解除了 {uin} 的绑定", LOG_MODULE)
        return len(rows)

    @classmethod
    async def bind_member(
        cls,
        authorization_id: str,
        app_id: str,
        subject_digest: str,
        uin: str,
        group_openid: str = "",
        evidence: dict[str, Any] | None = None,
    ) -> bool:
        """在生效授权下追加成员绑定，冲突或授权已失效时不绑定

        参数:
            authorization_id: 生效授权id
            app_id: 官方机器人 AppID
            subject_digest: openid 摘要
            uin: QQ 号
            group_openid: 匹配所在官方群
            evidence: 匹配依据

        返回:
            bool: 是否绑定
        """
        async with cls._write_lock, in_transaction() as db:
            query = QQLinkAuthorization.filter(
                id=authorization_id, status="active"
            ).using_db(db)
            if db.capabilities.dialect == "sqlite":
                await query.update(status=F("status"))
            if await query.select_for_update().get_or_none() is None:
                return False
            await cls._lock_active_authorizations(db)
            if await cls._conflict(db, app_id, subject_digest, uin):
                return False
            _, created = await QQLinkMember.get_or_create(
                using_db=db,
                authorization_id=authorization_id,
                app_id=app_id,
                subject_digest=subject_digest,
                defaults={
                    "uin": uin,
                    "group_openid": group_openid,
                    "evidence": evidence or {},
                },
            )
            changed = await cls._sync(
                db,
                {(app_id, subject_digest)},
                {"authorization": authorization_id, "trigger": "auto"},
            )
        await cls._invalidate(changed)
        return created

    @classmethod
    async def paired_group(cls, app_id: str, group_openid: str) -> str | None:
        """查询官方群在生效授权中配对的 QQ 群号

        参数:
            app_id: 官方机器人 AppID
            group_openid: 官方群 openid

        返回:
            str | None: QQ 群号，未配对或配对不一致时为 None
        """
        groups = {
            str(group_id)
            for group_id in await QQLinkGroup.filter(
                app_id=app_id,
                group_openid=group_openid,
                authorization__status="active",
            ).values_list("group_id", flat=True)
        }
        return next(iter(groups)) if len(groups) == 1 else None

    @classmethod
    async def find_pending(cls, prefix: str) -> QQLinkAuthorization:
        """按批次号前缀查找待审批批次

        参数:
            prefix: 批次号或其前缀，至少 8 位

        返回:
            QQLinkAuthorization: 批次

        异常:
            QQLinkError: 不存在或前缀不唯一
        """
        prefix = prefix.strip().lower()
        if len(prefix) < 8:
            raise QQLinkError("没有找到该编号的申请，申请可能已过期")
        rows = await QQLinkAuthorization.filter(
            id__startswith=prefix, status="pending"
        ).limit(2)
        if not rows:
            raise QQLinkError("没有找到该编号的申请或待审批批次")
        if len(rows) > 1:
            raise QQLinkError("批次号不唯一，请输入更长的批次号")
        return rows[0]

    @classmethod
    async def pending(cls) -> list[QQLinkAuthorization]:
        """待审批批次

        返回:
            list[QQLinkAuthorization]: 按时间排序的批次
        """
        return await QQLinkAuthorization.filter(status="pending").order_by("created_at")

    @classmethod
    async def pairings(cls, app_id: str, group_openid: str) -> list[dict[str, str]]:
        """官方群在生效授权中的配对及授权人

        参数:
            app_id: 官方机器人 AppID
            group_openid: 官方群 openid

        返回:
            list[dict[str, str]]: authorization_id、uin、group_id
        """
        return [
            {
                "authorization_id": str(row["authorization_id"]),
                "uin": str(row["authorization__uin"]),
                "group_id": str(row["group_id"]),
            }
            for row in await QQLinkGroup.filter(
                app_id=app_id,
                group_openid=group_openid,
                authorization__status="active",
            ).values("authorization_id", "authorization__uin", "group_id")
        ]

    @classmethod
    async def active_group_openids(cls) -> set[tuple[str, str]]:
        """生效授权中已配对的官方群

        返回:
            set[tuple[str, str]]: (AppID, 群 openid)
        """
        return {
            (str(app_id), str(group_openid))
            for app_id, group_openid in await QQLinkGroup.filter(
                authorization__status="active"
            ).values_list("app_id", "group_openid")
        }

    @classmethod
    async def bound_uin(cls, app_id: str, subject_digest: str) -> str | None:
        """官方用户当前绑定的 QQ 号

        参数:
            app_id: 官方机器人 AppID
            subject_digest: openid 摘要

        返回:
            str | None: QQ 号
        """
        return await official_bound_uin(None, app_id, subject_digest)


@dataclass(slots=True)
class LinkRequest:
    id: str
    bot_id: str
    scope: str
    """qq_client 或 qq_api"""
    user_id: str
    """申请人 QQ 号或 openid"""
    nickname: str
    group_ids: list[str]
    context: object | None = None
    """官方事件上下文，回复时使用"""
    group_id: str | None = None
    """在群内发起时回复到该群"""
    created_at: float = field(default_factory=time.monotonic)


class Requests:
    """等待超级用户首次审批的扫码申请，只保存在内存中"""

    TTL = 30 * 60
    MAX_ITEMS = 500
    COOLDOWN = 60.0
    _items: ClassVar[dict[str, LinkRequest]] = {}
    _last_submit: ClassVar[dict[tuple[str, str], float]] = {}

    @classmethod
    def _prune(cls):
        now_ts = time.monotonic()
        expired = now_ts - cls.TTL
        for key in [k for k, v in cls._items.items() if v.created_at < expired]:
            cls._items.pop(key, None)
        cooldown_cutoff = now_ts - cls.COOLDOWN
        for actor in [k for k, ts in cls._last_submit.items() if ts < cooldown_cutoff]:
            cls._last_submit.pop(actor, None)

    @classmethod
    def add(cls, request: LinkRequest, *, check_cooldown: bool = True) -> LinkRequest:
        """登记申请，同一申请人只保留最新一次

        参数:
            request: 申请，id 留空时自动生成四位编号
            check_cooldown: 是否检查同一申请人的提交冷却

        返回:
            LinkRequest: 申请

        异常:
            QQLinkError: 申请过于频繁
        """
        cls._prune()
        actor = (request.scope, request.user_id)
        now_ts = time.monotonic()
        if check_cooldown and (last := cls._last_submit.get(actor)):
            if now_ts - last < cls.COOLDOWN:
                raise QQLinkError("申请过于频繁，请稍后再试")
        for key, item in list(cls._items.items()):
            if (item.scope, item.user_id) == actor:
                cls._items.pop(key)
        while len(cls._items) >= cls.MAX_ITEMS:
            oldest = min(cls._items, key=lambda k: cls._items[k].created_at)
            cls._items.pop(oldest, None)
        while not request.id or request.id in cls._items:
            request.id = f"{secrets.randbelow(9000) + 1000}"
        cls._items[request.id] = request
        if check_cooldown:
            cls._last_submit[actor] = now_ts
        return request

    @classmethod
    def pop(cls, request_id: str) -> LinkRequest | None:
        cls._prune()
        return cls._items.pop(request_id, None)

    @classmethod
    def all(cls) -> list[LinkRequest]:
        cls._prune()
        return list(cls._items.values())


def _scope(bot: Bot) -> str:
    return PlatformUtils.get_platform_scope(bot)


def _official_superusers(bot: Bot) -> list[str]:
    return [
        item
        for item in PlatformUtils.get_superusers(bot)
        if item and not item.isdecimal() and ":" not in item
    ]


def onebot_superusers() -> list[str]:
    from zhenxun.configs.config import BotConfig

    values = [*BotConfig.get_superuser("qq"), *get_driver().config.superusers]
    return list(dict.fromkeys(str(v).strip() for v in values if str(v).isdecimal()))


def notify_channel() -> str:
    """当前通知超级用户的渠道

    返回:
        str: onebot、official，或为空表示功能不可用
    """
    bots = list(get_bots().values())
    if onebot_superusers() and any(_scope(b) == "qq_client" for b in bots):
        return "onebot"
    if any(_scope(b) == "qq_api" and _official_superusers(b) for b in bots):
        return "official"
    return ""


async def _friends(bot: Bot) -> set[str]:
    try:
        return {str(f.get("user_id")) for f in await bot.get_friend_list()}
    except Exception as e:
        logger.warning(f"获取 Bot {bot.self_id} 好友列表失败", LOG_MODULE, e=e)
        return set()


async def notify_superusers(message: UniMessage | str) -> bool:
    """通知超级用户：有 OneBot 时由能联系到的 OneBot 发给 QQ 号超级用户，
    否则由官方机器人主动私聊配置的 openid 超级用户

    参数:
        message: 消息

    返回:
        bool: 是否至少送达一人
    """
    if isinstance(message, str):
        message = MessageUtils.build_message(message)
    bots = list(get_bots().values())
    channel = notify_channel()
    sent = False
    if channel == "onebot":
        onebots = [b for b in bots if _scope(b) == "qq_client"]
        friends = {b.self_id: await _friends(b) for b in onebots}
        for user_id in onebot_superusers():
            reachable = [b for b in onebots if user_id in friends[b.self_id]]
            for bot in reachable or onebots[:1]:
                try:
                    await PlatformUtils.send_message(bot, user_id, None, message)
                    sent = True
                    break
                except Exception as e:
                    logger.warning(f"通知超级用户 {user_id} 失败", LOG_MODULE, e=e)
    elif channel == "official":
        from zhenxun.adapters.qq_official.bot import send_official_message

        notified = set()
        for bot in (b for b in bots if _scope(b) == "qq_api"):
            for openid in _official_superusers(bot):
                if openid in notified:
                    continue
                try:
                    await send_official_message(
                        bot,  # type: ignore[arg-type]
                        message,
                        None,
                        None,
                        openid,
                        use_current=False,
                    )
                    notified.add(openid)
                    sent = True
                except Exception as e:
                    logger.warning("官方机器人通知超级用户失败", LOG_MODULE, e=e)
    return sent


async def reply_request(request: LinkRequest, message: UniMessage | str) -> bool:
    """通过收到申请的 Bot 回复申请人，群内发起的回复到群

    参数:
        request: 申请
        message: 消息

    返回:
        bool: 是否发送成功
    """
    if isinstance(message, str):
        message = MessageUtils.build_message(message)
    try:
        bot = get_bot(request.bot_id)
        if request.scope == "qq_api":
            from zhenxun.adapters.qq_official.bot import send_official_message

            await send_official_message(
                bot,  # type: ignore[arg-type]
                message,
                request.group_id,
                request.context,
                None if request.group_id else request.user_id,
                use_current=False,
            )
        else:
            await PlatformUtils.send_message(
                bot, request.user_id, request.group_id, message
            )
        return True
    except Exception as e:
        logger.warning(f"回复申请人 {request.id} 失败", LOG_MODULE, e=e)
        return False
