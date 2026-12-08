"""扫码建批次、官方用户与 QQ 群成员匹配及新成员自动绑定"""

from __future__ import annotations

import asyncio
from bisect import bisect_left, bisect_right
from dataclasses import dataclass, field
from datetime import timedelta
from io import BytesIO
import time
from typing import Any

import httpx
from nonebot import get_bots
from nonebot_plugin_alconna import UniMessage
from PIL import Image
from tortoise.functions import Max

from zhenxun.configs.config import Config
from zhenxun.models.chat_history import ChatHistory
from zhenxun.services.log import logger
from zhenxun.utils.platform import PlatformUtils
from zhenxun.utils.time_utils import TimeUtils

from ._data_source import (
    LOG_MODULE,
    LinkRequest,
    QQLinkManage,
    notify_superusers,
    onebot_superusers,
    openid_digest,
    reply_request,
)
from ._web_qun import (
    QunClient,
    QunCredential,
    QunError,
    QunLogin,
    QunLoginExpired,
    QunMember,
    QunPermissionDenied,
)

AVATAR_CANDIDATES = 5
AVATAR_LIMIT = 100
AVATAR_CONCURRENCY = 8
AVATAR_SAME = 6
AVATAR_OTHER = 14
REFRESH_INTERVAL = 30
SETTLE_DELAY = 3.0


def _config(key: str, default: Any) -> Any:
    value = Config.get_config("qq_link", key)
    return default if value is None else value


class Logins:
    """扫码登录凭证，只保存在内存中，重启或注销后失效"""

    _items: dict[str, QunCredential] = {}  # noqa: RUF012
    _staged: dict[str, QunCredential] = {}  # noqa: RUF012

    @classmethod
    def set(cls, credential: QunCredential):
        cls._items[credential.uin] = credential

    @classmethod
    def stage(cls, batch_id: str, credential: QunCredential):
        """暂存待审批批次的扫码凭证，审批通过后再激活自动绑定"""
        cls._staged[batch_id] = credential

    @classmethod
    def activate(cls, batch_id: str) -> bool:
        """将已审批通过批次的扫码凭证转为生效登录"""
        credential = cls._staged.pop(batch_id, None)
        if credential is None:
            return False
        cls._items[credential.uin] = credential
        return True

    @classmethod
    def discard_batch(cls, batch_id: str) -> bool:
        """丢弃被拒绝批次暂存的扫码凭证"""
        return cls._staged.pop(batch_id, None) is not None

    @classmethod
    def get(cls, uin: str) -> QunCredential | None:
        return cls._items.get(uin)

    @classmethod
    def remove(cls, uin: str) -> bool:
        removed = cls._items.pop(uin, None) is not None
        for batch_id in [k for k, v in cls._staged.items() if v.uin == uin]:
            cls._staged.pop(batch_id, None)
            removed = True
        return removed

    @classmethod
    def all(cls) -> list[QunCredential]:
        return list(cls._items.values())


class Sightings:
    """官方群内成员最近一次发言时间，内存记录与聊天记录合并使用"""

    _recent: dict[tuple[str, str], dict[str, float]] = {}  # noqa: RUF012

    @classmethod
    def observe(cls, app_id: str, group_openid: str, openid: str, at: float):
        group = cls._recent.setdefault((app_id, group_openid), {})
        group[openid] = max(at, group.get(openid, 0))
        if len(group) > 5000:
            for key in sorted(group, key=group.__getitem__)[:1000]:
                group.pop(key)

    @classmethod
    async def load(cls, app_id: str, days: int) -> dict[str, dict[str, float]]:
        """官方机器人各群成员的最近发言时间

        参数:
            app_id: 官方机器人 AppID
            days: 读取聊天记录的天数

        返回:
            dict[str, dict[str, float]]: 群 openid -> openid -> 时间戳
        """
        result: dict[str, dict[str, float]] = {}
        rows = (
            await ChatHistory.filter(
                bot_id=f"qq_api:{app_id}",
                group_id__isnull=False,
                is_bot=False,
                create_time__gte=TimeUtils.now() - timedelta(days=days),
            )
            .annotate(last=Max("create_time"))
            .group_by("group_id", "user_id")
            .values("group_id", "user_id", "last")
        )
        field = ChatHistory._meta.fields_map["create_time"]
        for row in rows:
            gid = str(row["group_id"])
            uid = str(row["user_id"])
            if (gid.isdecimal() and len(gid) != 32) or (
                uid.isdecimal() and len(uid) != 32
            ):
                continue
            last = field.to_python_value(row["last"])
            group = result.setdefault(gid, {})
            group[uid] = last.timestamp()
        for (app, group_openid), members in cls._recent.items():
            if app != app_id:
                continue
            group = result.setdefault(group_openid, {})
            for openid, at in members.items():
                group[openid] = max(at, group.get(openid, 0))
        return result


def _timeline(members: list[QunMember]) -> tuple[list[int], list[QunMember]]:
    """有发言时间的成员按发言时间排序

    参数:
        members: 群成员

    返回:
        tuple[list[int], list[QunMember]]: 发言时间与对应成员
    """
    ordered = sorted(
        (m for m in members if m.last_speak_time), key=lambda m: m.last_speak_time
    )
    return [m.last_speak_time for m in ordered], ordered


def _near(
    timeline: tuple[list[int], list[QunMember]], at: float, window: float
) -> set[str]:
    """发言时间在窗口内的成员

    参数:
        timeline: _timeline 的结果
        at: 官方事件时间
        window: 允许的秒数差

    返回:
        set[str]: QQ 号
    """
    times, members = timeline
    lo = bisect_left(times, at - window)
    hi = bisect_right(times, at + window)
    return {m.uin for m in members[lo:hi]}


@dataclass(slots=True)
class MatchResult:
    pairs: dict[str, str] = field(default_factory=dict)
    """群 openid -> 群号"""
    members: dict[str, tuple[str, str]] = field(default_factory=dict)
    """openid -> (QQ 号, 群 openid)"""
    ambiguous: dict[str, tuple[set[str], str]] = field(default_factory=dict)
    """openid -> (候选 QQ 号, 群 openid)"""
    unmatched: int = 0


def match(
    official: dict[str, dict[str, float]],
    groups: dict[str, list[QunMember]],
    window: float,
) -> MatchResult:
    """按发言时间配对官方群与 QQ 群，再按跨群交集确定成员

    参数:
        official: 群 openid -> openid -> 最近发言时间
        groups: 群号 -> 成员
        window: 发言时间允许的秒数差

    返回:
        MatchResult: 配对、确定的成员、待定成员与无信号人数
    """
    ordered = {gc: _timeline(members) for gc, members in groups.items()}
    rosters = {gc: {m.uin for m in members} for gc, members in groups.items()}
    candidates: dict[tuple[str, str], dict[str, set[str]]] = {}
    scores: dict[str, list[tuple[int, str]]] = {}
    for group_openid, speakers in official.items():
        for gc, timeline in ordered.items():
            near = {o: _near(timeline, at, window) for o, at in speakers.items()}
            candidates[(group_openid, gc)] = near
            score = sum(len(uins) == 1 for uins in near.values())
            if score:
                scores.setdefault(group_openid, []).append((score, gc))
    claims: dict[str, list[tuple[int, str]]] = {}
    for group_openid, ranked in scores.items():
        ranked.sort(reverse=True)
        if len(ranked) == 1 or ranked[0][0] > ranked[1][0]:
            claims.setdefault(ranked[0][1], []).append((ranked[0][0], group_openid))
    result = MatchResult()
    for gc, claimants in claims.items():
        claimants.sort(reverse=True)
        if len(claimants) == 1 or claimants[0][0] > claimants[1][0]:
            result.pairs[claimants[0][1]] = gc
    seen: dict[str, list[tuple[set[str], str]]] = {}
    for group_openid, gc in result.pairs.items():
        for openid, uins in candidates[(group_openid, gc)].items():
            seen.setdefault(openid, []).append((uins, group_openid))
    owners: dict[str, list[str]] = {}
    for openid, entries in seen.items():
        paired = [gc for g, gc in result.pairs.items() if openid in official[g]]
        allowed = set.intersection(*(rosters[gc] for gc in paired))
        hits = [uins & allowed for uins, _ in entries if uins]
        where = next((g for uins, g in entries if uins), entries[0][1])
        if not hits:
            result.unmatched += 1
            continue
        common = set.intersection(*hits)
        if len(common) == 1:
            uin = next(iter(common))
            result.members[openid] = (uin, where)
            owners.setdefault(uin, []).append(openid)
        elif common:
            result.ambiguous[openid] = (common, where)
        else:
            result.unmatched += 1
    for uin, openids in owners.items():
        if len(openids) > 1:
            for openid in openids:
                result.ambiguous[openid] = ({uin}, result.members.pop(openid)[1])
    return result


def _decode_dhash(raw: bytes) -> int | None:
    try:
        image = Image.open(BytesIO(raw)).convert("L").resize((9, 8))
    except Exception:
        return None
    pixels = image.tobytes()
    value = 0
    for row in range(8):
        for col in range(8):
            value = value << 1 | (pixels[row * 9 + col] > pixels[row * 9 + col + 1])
    return value


async def _dhash(client: httpx.AsyncClient, url: str) -> int | None:
    try:
        response = await client.get(url, follow_redirects=True)
        if response.status_code != 200 or not response.content:
            return None
        return await asyncio.to_thread(_decode_dhash, response.content)
    except Exception:
        return None


async def verify_avatar(
    app_id: str,
    openid: str,
    uins: list[str],
    client: httpx.AsyncClient | None = None,
    semaphore: asyncio.Semaphore | None = None,
) -> tuple[str, int] | None:
    """用头像相似度核验官方用户与候选 QQ 号，仅唯一明显相近时返回命中结果

    参数:
        app_id: 官方机器人 AppID
        openid: 官方成员 openid
        uins: 候选 QQ 号列表
        client: 可复用的 HTTP 客户端
        semaphore: 并发限制信号量

    返回:
        tuple[str, int] | None: (命中的 QQ 号, 汉明距离) 或 None
    """
    if not uins or len(uins) > AVATAR_CANDIDATES:
        return None

    async def _run(http: httpx.AsyncClient) -> tuple[str, int] | None:
        async def fetch(url: str) -> int | None:
            if semaphore is None:
                return await _dhash(http, url)
            async with semaphore:
                return await _dhash(http, url)

        mine, *theirs = await asyncio.gather(
            fetch(f"https://q.qlogo.cn/qqapp/{app_id}/{openid}/100"),
            *(fetch(f"https://q1.qlogo.cn/g?b=qq&nk={u}&s=100") for u in uins),
        )
        if mine is None:
            return None
        if len(uins) > 1 and any(value is None for value in theirs):
            return None
        distances = sorted(
            ((mine ^ value).bit_count(), uin)
            for uin, value in zip(uins, theirs)
            if value is not None
        )
        if (
            distances
            and distances[0][0] <= AVATAR_SAME
            and (len(distances) == 1 or distances[1][0] >= AVATAR_OTHER)
        ):
            return distances[0][1], distances[0][0]
        return None

    if client is not None:
        return await _run(client)
    async with httpx.AsyncClient(timeout=5) as http:
        return await _run(http)


async def break_ties(app_id: str, result: MatchResult):
    """用头像相似度核验单候选匹配并从少量候选中确定成员，未通过核验的移入待定

    参数:
        app_id: 官方机器人 AppID
        result: 匹配结果，核验通过的保留或移入 members，未通过的移入 ambiguous
    """
    singles = list(result.members.items())
    pending = [
        (openid, sorted(uins), where)
        for openid, (uins, where) in result.ambiguous.items()
        if 1 < len(uins) <= AVATAR_CANDIDATES
    ][:AVATAR_LIMIT]
    if not singles and not pending:
        return
    semaphore = asyncio.Semaphore(AVATAR_CONCURRENCY)
    async with httpx.AsyncClient(timeout=5) as client:
        if singles:
            verified = await asyncio.gather(
                *(
                    verify_avatar(app_id, openid, [uin], client, semaphore)
                    for openid, (uin, _) in singles
                )
            )
            for (openid, (uin, where)), matched in zip(singles, verified):
                if matched is None:
                    result.members.pop(openid, None)
                    result.ambiguous[openid] = ({uin}, where)
        if not pending:
            return
        taken = {uin for uin, _ in result.members.values()}
        resolved = await asyncio.gather(
            *(
                verify_avatar(app_id, openid, uins, client, semaphore)
                for openid, uins, _ in pending
            )
        )
        for (openid, _, where), matched in zip(pending, resolved):
            if matched is None:
                continue
            uin, _ = matched
            if uin in taken:
                continue
            result.members[openid] = (uin, where)
            result.ambiguous.pop(openid, None)
            taken.add(uin)


async def _admin_members(
    client: QunClient, group_ids: list[str] | None
) -> tuple[dict[str, list[QunMember]], list[str]]:
    groups = await client.groups()
    wanted = set(group_ids or [])
    members, skipped = {}, []
    for group in groups:
        if wanted and group.group_id not in wanted:
            continue
        if group.role > 1:
            skipped.append(group.group_id)
            continue
        try:
            members[group.group_id] = await client.members(group.group_id)
        except QunPermissionDenied:
            skipped.append(group.group_id)
    skipped += sorted(wanted - {g.group_id for g in groups})
    return members, skipped


async def build_batch(
    credential: QunCredential,
    app_ids: list[str],
    source: str,
    group_ids: list[str] | None = None,
) -> tuple[str, dict[str, Any]]:
    """读取扫码账号管理的群成员，与官方机器人见过的成员匹配，生成待审批批次

    参数:
        credential: 扫码凭证
        app_ids: 在线的官方机器人 AppID
        source: apply 或 login
        group_ids: 只处理这些群，为空时处理全部管理的群

    返回:
        tuple[str, dict[str, Any]]: 批次id 与摘要
    """
    client = QunClient(credential)
    groups, skipped = await _admin_members(client, group_ids)
    window = float(_config("MATCH_WINDOW", 3))
    days = int(_config("HISTORY_DAYS", 30))
    pairs, members, summary_groups = [], [], []
    ambiguous = unmatched = conflicts = 0
    for app_id in app_ids:
        result = match(await Sightings.load(app_id, days), groups, window)
        await break_ties(app_id, result)
        for group_openid, gc in result.pairs.items():
            current = {
                p["group_id"] for p in await QQLinkManage.pairings(app_id, group_openid)
            }
            if current - {gc}:
                conflicts += 1
                continue
            pairs.append(
                {"app_id": app_id, "group_openid": group_openid, "group_id": gc}
            )
            summary_groups.append(
                {
                    "group_id": gc,
                    "matched": sum(
                        w == group_openid for _, w in result.members.values()
                    ),
                }
            )
        valid = {p["group_openid"] for p in pairs if p["app_id"] == app_id}
        for openid, (uin, where) in result.members.items():
            if where in valid:
                members.append(
                    {
                        "app_id": app_id,
                        "subject_digest": openid_digest(openid),
                        "uin": uin,
                        "group_openid": where,
                        "evidence": {"signal": "speak_time", "window": window},
                    }
                )
        ambiguous += len(result.ambiguous)
        unmatched += result.unmatched
    summary = {
        "groups": summary_groups,
        "skipped_groups": skipped,
        "members": len(members),
        "ambiguous": ambiguous,
        "unmatched": unmatched,
        "conflicts": conflicts,
        "scanned_groups": len(groups),
    }
    authorization = await QQLinkManage.create_batch(
        credential.uin, source, pairs, members, summary
    )
    return authorization.id, summary


def batch_text(batch_id: str, uin: str, summary: dict[str, Any]) -> str:
    """待审批批次的通知文本

    参数:
        batch_id: 批次id
        uin: 扫码 QQ 号
        summary: 批次摘要

    返回:
        str: 文本
    """
    lines = [f"QQ关联待审批批次 {batch_id[:8]}", f"扫码账号：{uin}"]
    if auto_target := summary.get("auto_member"):
        lines.append(
            f"自动匹配候选：群 {auto_target['group_id']} -> QQ {auto_target['uin']}"
        )
    else:
        lines += [
            f"群 {g['group_id']}：匹配 {g['matched']} 人" for g in summary["groups"]
        ]
        if not summary["groups"]:
            lines.append("没有能与官方机器人所在群配对的群")
    if summary["skipped_groups"]:
        lines.append(f"无管理权限或不在群内：{'、'.join(summary['skipped_groups'])}")
    lines.append(
        f"自动匹配 {summary['members']} 人，待定 {summary['ambiguous']} 人，"
        f"无匹配信号 {summary['unmatched']} 人，"
        f"与现有配对冲突 {summary['conflicts']} 个群"
    )
    lines.append(
        f"发送“qq关联 同意 {batch_id[:8]}”生效，“qq关联 拒绝 {batch_id[:8]}”放弃"
    )
    return "\n".join(lines)


_tasks: set[asyncio.Task] = set()


async def _is_scan_superuser(uin: str) -> bool:
    if uin in onebot_superusers():
        return True
    from zhenxun.models.qq_link_member import QQLinkMember

    official_digests = {
        openid_digest(raw.split(":", 1)[1].strip())
        for raw in PlatformUtils.get_superusers()
        if ":" in raw and raw.split(":", 1)[0].strip().lower() in {"qq", "qq_api"}
    }
    if not official_digests:
        return False
    return await QQLinkMember.filter(
        uin=uin,
        subject_digest__in=official_digests,
        authorization__status="active",
    ).exists()


def official_apps() -> list[str]:
    """在线的 QQ 官方机器人

    返回:
        list[str]: AppID
    """
    return [
        str(bot.self_id)
        for bot in get_bots().values()
        if PlatformUtils.get_platform_scope(bot) == "qq_api"
    ]


async def start_scan(
    request: LinkRequest,
    source: str,
    expect_uin: str | None = None,
    superuser_only: bool = False,
) -> bool:
    """发送登录二维码并在后台等待扫码，扫码成功后生成待审批批次

    参数:
        request: 二维码与结果的接收方
        source: apply 或 login
        expect_uin: 扫码账号须为该 QQ 号
        superuser_only: 扫码账号须为超级用户

    返回:
        bool: 二维码是否发出
    """
    login = QunLogin()
    try:
        image = await login.create()
    except QunError as e:
        logger.warning("获取登录二维码失败", LOG_MODULE, e=e)
        return False
    message = UniMessage.image(raw=image) + "请在 2 分钟内用手机 QQ 扫码并确认登录"
    if not await reply_request(request, message):
        await login.close()
        return False

    async def finish():
        try:
            credential = await login.wait()
            if credential is None:
                await reply_request(request, "二维码已过期或被取消")
                return
            if expect_uin and credential.uin != expect_uin:
                await reply_request(request, "扫码账号与申请人不一致，已放弃")
                return
            if superuser_only and not await _is_scan_superuser(credential.uin):
                await reply_request(request, "扫码账号不是超级用户，已放弃")
                return
            if not (apps := official_apps()):
                await reply_request(request, "当前没有在线的 QQ 官方机器人，已放弃")
                return
            batch_id, summary = await build_batch(
                credential, apps, source, request.group_ids or None
            )
            Logins.stage(batch_id, credential)
            await reply_request(request, "扫码成功，结果已提交超级用户审核")
            await notify_superusers(batch_text(batch_id, credential.uin, summary))
        except QunError as e:
            await reply_request(request, f"读取群信息失败：{e}")
        except Exception as e:
            logger.error("处理扫码结果失败", LOG_MODULE, e=e)
            await reply_request(request, "处理扫码结果失败")

    task = asyncio.create_task(finish())
    _tasks.add(task)
    task.add_done_callback(_tasks.discard)
    return True


@dataclass(slots=True)
class _Watch:
    authorization_id: str
    uin: str
    group_id: str
    waiting: dict[str, tuple[str, str, float]] = field(default_factory=dict)
    """openid -> (AppID, 群 openid, 发言时间)"""
    task: asyncio.Task | None = None


class AutoBinder:
    """已配对群中尚未绑定的成员发言后，用扫码凭证查询群成员并按发言时间绑定"""

    _watches: dict[str, _Watch] = {}  # noqa: RUF012
    _refreshed: dict[str, float] = {}  # noqa: RUF012
    _paired: set[tuple[str, str]] | None = None
    _settled: dict[tuple[str, str], float] = {}  # noqa: RUF012
    """已绑定或已提交审批的成员，期间不再查询"""

    @classmethod
    def reset(cls):
        """配对变化后重新读取已配对的群"""
        cls._paired = None
        cls._settled.clear()

    @classmethod
    async def observe(cls, app_id: str, group_openid: str, openid: str, at: float):
        """记录官方群发言，需要时安排自动绑定

        参数:
            app_id: 官方机器人 AppID
            group_openid: 官方群 openid
            openid: 成员 openid
            at: 发言时间戳
        """
        Sightings.observe(app_id, group_openid, openid, at)
        if not _config("AUTO_BIND", True) or not Logins.all():
            return
        if cls._paired is None:
            cls._paired = await QQLinkManage.active_group_openids()
        if (app_id, group_openid) not in cls._paired:
            return
        now_ts = time.monotonic()
        if len(cls._settled) > 2000:
            cls._settled = {k: v for k, v in cls._settled.items() if v > now_ts}
        if cls._settled.get((app_id, openid), 0) > now_ts:
            return
        if await QQLinkManage.bound_uin(app_id, openid_digest(openid)):
            cls._settled[(app_id, openid)] = now_ts + 600
            return
        agreed_group = await QQLinkManage.paired_group(app_id, group_openid)
        if agreed_group is None:
            return
        pairing = next(
            (
                p
                for p in await QQLinkManage.pairings(app_id, group_openid)
                if p["group_id"] == agreed_group and Logins.get(p["uin"])
            ),
            None,
        )
        if pairing is None:
            return
        old = cls._watches.get(pairing["group_id"])
        watch = old
        if watch is None or (watch.authorization_id, watch.uin) != (
            pairing["authorization_id"],
            pairing["uin"],
        ):
            watch = cls._watches[pairing["group_id"]] = _Watch(
                pairing["authorization_id"], pairing["uin"], pairing["group_id"]
            )
            if old:
                watch.waiting, old.waiting = old.waiting, {}
        watch.waiting[openid] = (app_id, group_openid, at)
        if watch.task is None or watch.task.done():
            watch.task = asyncio.create_task(cls._run(watch))

    @classmethod
    async def _run(cls, watch: _Watch):
        while watch.waiting:
            try:
                await cls._refresh(watch)
            except Exception as e:
                logger.error(f"群 {watch.group_id} 自动绑定失败", LOG_MODULE, e=e)

    @classmethod
    async def _refresh(cls, watch: _Watch):
        delay = max(
            SETTLE_DELAY,
            REFRESH_INTERVAL
            - (time.monotonic() - cls._refreshed.get(watch.group_id, 0)),
        )
        await asyncio.sleep(delay)
        credential = Logins.get(watch.uin)
        waiting, watch.waiting = watch.waiting, {}
        if credential is None or not waiting:
            return
        cls._refreshed[watch.group_id] = time.monotonic()
        try:
            members = await QunClient(credential).members(watch.group_id)
        except QunLoginExpired:
            Logins.remove(watch.uin)
            await notify_superusers(
                f"QQ关联：{watch.uin} 的扫码登录已失效，"
                f"群 {watch.group_id} 的自动绑定已暂停，重新扫码后恢复"
            )
            return
        except QunError as e:
            logger.warning(f"自动绑定查询群 {watch.group_id} 成员失败", LOG_MODULE, e=e)
            return
        timeline = _timeline(members)
        window = float(_config("MATCH_WINDOW", 3))
        candidates: list[tuple[str, str, str, list[str]]] = []
        for openid, (app_id, group_openid, at) in waiting.items():
            uins = sorted(_near(timeline, at, window))
            if not uins or len(uins) > AVATAR_CANDIDATES:
                cls._settled[(app_id, openid)] = time.monotonic() + 600
                continue
            candidates.append((openid, app_id, group_openid, uins))
        if not candidates:
            return
        semaphore = asyncio.Semaphore(AVATAR_CONCURRENCY)
        async with httpx.AsyncClient(timeout=5) as client:
            for openid, app_id, group_openid, uins in candidates:
                matched = await verify_avatar(app_id, openid, uins, client, semaphore)
                if matched is None:
                    cls._settled[(app_id, openid)] = time.monotonic() + 600
                    continue
                uin, distance = matched
                await cls._bind(
                    watch, app_id, group_openid, openid, uin, avatar_distance=distance
                )

    @classmethod
    async def _bind(
        cls,
        watch: _Watch,
        app_id: str,
        group_openid: str,
        openid: str,
        uin: str,
        *,
        avatar_distance: int,
    ):
        cls._settled[(app_id, openid)] = time.monotonic() + 3600
        digest = openid_digest(openid)
        evidence = {
            "signal": "speak_time+avatar",
            "trigger": "auto",
            "avatar_distance": avatar_distance,
        }
        if _config("AUTO_BIND_APPROVAL", True):
            if await QQLinkManage.has_conflict(app_id, digest, uin):
                return
            member = {
                "app_id": app_id,
                "subject_digest": digest,
                "uin": uin,
                "group_openid": group_openid,
                "evidence": evidence,
            }
            summary = {
                "groups": [],
                "auto_member": {"group_id": watch.group_id, "uin": uin},
                "skipped_groups": [],
                "members": 1,
                "ambiguous": 0,
                "unmatched": 0,
                "conflicts": 0,
            }
            batch = await QQLinkManage.create_batch(
                watch.uin, "auto", [], [member], summary
            )
            await notify_superusers(
                UniMessage(batch_text(batch.id, watch.uin, summary))
            )
        elif await QQLinkManage.bind_member(
            watch.authorization_id, app_id, digest, uin, group_openid, evidence
        ):
            logger.info(f"群 {watch.group_id} 新成员自动绑定到 {uin}", LOG_MODULE)
