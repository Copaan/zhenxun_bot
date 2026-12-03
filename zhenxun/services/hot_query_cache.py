from __future__ import annotations

import asyncio
from collections.abc import Iterable
from contextlib import nullcontext
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime
from functools import wraps
from typing import Any, Literal, TypeVar

from tortoise.exceptions import DBConnectionError, OperationalError
from tortoise.expressions import Q
from tortoise.functions import Count

from zhenxun.services.cache.bounded_ttl import BoundedTTLCache
from zhenxun.services.cache.keyed import KeyedLocks
from zhenxun.services.db_context import with_db_timeout
from zhenxun.services.db_context.write import (
    CacheUnavailable,
    in_write_transaction,
    on_publication_failed,
)
from zhenxun.services.message_load import is_db_unhealthy

_revision = 0
_READ_LOCKS = KeyedLocks()
_DB_LOCKS = KeyedLocks()


@dataclass
class _ReadAttempt:
    owner: object
    revision: int
    failed: bool = False


_attempt: ContextVar[_ReadAttempt | None] = ContextVar("hot_cache_read", default=None)
_diagnostics = {"query_failures": 0, "discarded_fills": 0}


def guarded_read(function):
    @wraps(function)
    async def wrapped(*args, **kwargs):
        current = _attempt.get()
        task = asyncio.current_task()
        if current is not None and current.owner is task:
            return await function(*args, **kwargs)
        # Normalize only for coordination, not for the actual query arguments.
        key = (function.__name__, repr(args), repr(sorted(kwargs.items())))
        async with nullcontext() if in_write_transaction() else _READ_LOCKS.hold(key):
            token = _attempt.set(_ReadAttempt(task, _revision))
            try:
                return await function(*args, **kwargs)
            finally:
                _attempt.reset(token)

    return wrapped


K = TypeVar("K")
V = TypeVar("V")


class HotCache(BoundedTTLCache[K, V]):
    _publication_failed = False

    async def get(self, key, default=None):
        if in_write_transaction():
            return default
        if self._publication_failed:
            await self.clear()
        value = await super().get(key)
        return default if value is None else value

    async def clear(self):
        result = await super().clear()
        self._publication_failed = False
        return result

    async def set(self, key, value):
        if in_write_transaction() or self._publication_failed:
            return
        attempt = _attempt.get()

        def valid():
            ok = not self._publication_failed and (
                attempt is None
                or (not attempt.failed and attempt.revision == _revision)
            )
            if not ok:
                _diagnostics["discarded_fills"] += 1
            return ok

        return await super().set(key, value, valid_if=valid)


def hot_query_snapshot():
    return {
        **_diagnostics,
        "coalesced_waits": _READ_LOCKS.waits,
        "lock_entries": len(_READ_LOCKS._entries) + len(_DB_LOCKS._entries),
    }


@dataclass(frozen=True, slots=True)
class GroupMemberSnapshot:
    id: int
    user_id: str
    user_name: str
    group_id: str
    user_join_time: datetime | None
    uid: int | None
    platform: str | None


def _member_cache_sizeof(members: tuple[GroupMemberSnapshot, ...]) -> int:
    size = 0
    for member in members:
        size += 96
        size += len(member.user_id) + len(member.user_name) + len(member.group_id)
        size += len(member.platform or "")
    return size


_GROUP_MEMBER_CACHE = HotCache[str, tuple[GroupMemberSnapshot, ...]](
    "hot_group_info_users",
    ttl_seconds=45,
    max_items=512,
    max_total_bytes=32 * 1024 * 1024,
    sizeof=_member_cache_sizeof,
)
_GROUP_USER_IDS_CACHE = HotCache[str, tuple[str, ...]](
    "hot_group_info_user_ids",
    ttl_seconds=45,
    max_items=2048,
)
_GROUP_MEMBER_BY_ID_CACHE = HotCache[str, tuple[GroupMemberSnapshot | None]](
    "hot_group_info_user_by_id",
    ttl_seconds=45,
    max_items=50000,
)
_USER_GROUP_CACHE = HotCache[str, tuple[str, ...]](
    "hot_group_info_user_groups",
    ttl_seconds=45,
    max_items=4096,
)
_USER_NAME_CACHE = HotCache[str, str](
    "hot_group_info_user_names",
    ttl_seconds=45,
    max_items=20000,
)
_CHAT_RANK_CACHE = HotCache[str, tuple[tuple[str, int], ...]](
    "hot_chat_history_rank",
    ttl_seconds=20,
    max_items=512,
)
_CHAT_FIRST_MSG_CACHE = HotCache[str, tuple[datetime | None]](
    "hot_chat_history_first_msg",
    ttl_seconds=300,
    max_items=2048,
)
_STATISTICS_COUNT_CACHE = HotCache[str, tuple[tuple[str, int], ...]](
    "hot_statistics_plugin_counts",
    ttl_seconds=20,
    max_items=512,
)
_STATISTICS_TREND_CACHE = HotCache[str, tuple[int, ...]](
    "hot_statistics_trend",
    ttl_seconds=20,
    max_items=256,
)

_GROUP_MEMBER_LOCKS: dict[str, asyncio.Lock] = {}
_GROUP_USER_IDS_LOCKS: dict[str, asyncio.Lock] = {}
_USER_GROUP_LOCKS: dict[str, asyncio.Lock] = {}
_CHAT_RANK_LOCKS: dict[str, asyncio.Lock] = {}
_CHAT_FIRST_MSG_LOCKS: dict[str, asyncio.Lock] = {}
_STATISTICS_LOCKS: dict[str, asyncio.Lock] = {}
_MAX_LOCK_POOL_SIZE = 4096
_MEMBER_DB_TIMEOUT = 2.0
_AGGREGATE_DB_TIMEOUT = 3.0


async def _read_authoritative(
    coro,
    *,
    timeout: float,
    operation: str,
):
    try:
        return await with_db_timeout(
            coro,
            timeout=timeout,
            operation=operation,
            source="hot_query_cache",
        )
    except (
        TimeoutError,
        asyncio.TimeoutError,
        DBConnectionError,
        OperationalError,
    ) as error:
        attempt = _attempt.get()
        if attempt is not None:
            attempt.failed = True
        _diagnostics["query_failures"] += 1
        raise CacheUnavailable(f"query_unavailable:{operation}") from error


def _get_lock(pool, key):
    if in_write_transaction():
        return nullcontext()
    return _DB_LOCKS.hold((id(pool), key))


def _normalize_id(value: object) -> str:
    return str(value or "")


def _normalize_ids(values: Iterable[object] | None) -> tuple[str, ...] | None:
    if values is None:
        return None
    return tuple(dict.fromkeys(v for value in values if (v := _normalize_id(value))))


@guarded_read
async def get_group_members(
    group_id: str | int | None,
) -> tuple[GroupMemberSnapshot, ...]:
    """Return lightweight group-member snapshots with a short runtime TTL."""
    group_key = _normalize_id(group_id)
    if not group_key:
        return ()

    cached = await _GROUP_MEMBER_CACHE.get(group_key)
    if cached is not None:
        return cached

    lock = _get_lock(_GROUP_MEMBER_LOCKS, group_key)
    async with lock:
        cached = await _GROUP_MEMBER_CACHE.get(group_key)
        if cached is not None:
            return cached

        from zhenxun.models.group_member_info import GroupInfoUser

        if is_db_unhealthy():
            raise CacheUnavailable("hot_query_database_unavailable")
        rows = await _read_authoritative(
            GroupInfoUser.filter(group_id=group_key).values_list(
                "id",
                "user_id",
                "user_name",
                "user_join_time",
                "uid",
                "platform",
            ),
            timeout=_MEMBER_DB_TIMEOUT,
            operation="hot_query_cache.get_group_members",
        )
        members = tuple(
            GroupMemberSnapshot(
                id=int(row[0] or 0),
                user_id=str(row[1] or ""),
                user_name=str(row[2] or ""),
                group_id=group_key,
                user_join_time=row[3],
                uid=int(row[4]) if row[4] is not None else None,
                platform=str(row[5]) if row[5] else None,
            )
            for row in rows
            if row[1]
        )
        for member in members:
            if member.user_name:
                await _DISPLAY_NAME_CACHE.set(
                    (group_key, member.user_id), member.user_name
                )
        await _GROUP_MEMBER_CACHE.set(group_key, members)
        await _GROUP_USER_IDS_CACHE.set(
            group_key, tuple(member.user_id for member in members)
        )
        return members


@guarded_read
async def get_group_member_map(
    group_id: str | int | None,
    user_ids: Iterable[object] | None = None,
) -> dict[str, GroupMemberSnapshot]:
    group_key = _normalize_id(group_id)
    if not group_key:
        return {}
    wanted = _normalize_ids(user_ids)
    if wanted is not None and not wanted:
        return {}
    if wanted is None:
        members = await get_group_members(group_key)
        return {member.user_id: member for member in members}

    cached_members = await _GROUP_MEMBER_CACHE.get(group_key)
    if cached_members is not None:
        wanted_set = set(wanted)
        return {
            member.user_id: member
            for member in cached_members
            if member.user_id in wanted_set
        }

    result: dict[str, GroupMemberSnapshot] = {}
    missing: list[str] = []
    for user_id in wanted:
        cache_key = f"{group_key}:{user_id}"
        cached = await _GROUP_MEMBER_BY_ID_CACHE.get(cache_key)
        if cached is None:
            missing.append(user_id)
        else:
            member = cached[0]
            if member is not None:
                result[user_id] = member

    if missing:
        from zhenxun.models.group_member_info import GroupInfoUser

        if is_db_unhealthy():
            raise CacheUnavailable("hot_query_database_unavailable")
        rows = await _read_authoritative(
            GroupInfoUser.filter(group_id=group_key, user_id__in=missing).values_list(
                "id",
                "user_id",
                "user_name",
                "user_join_time",
                "uid",
                "platform",
            ),
            timeout=_MEMBER_DB_TIMEOUT,
            operation="hot_query_cache.get_group_member_map",
        )
        found: set[str] = set()
        for row in rows:
            if not row[1]:
                continue
            member = GroupMemberSnapshot(
                id=int(row[0] or 0),
                user_id=str(row[1] or ""),
                user_name=str(row[2] or ""),
                group_id=group_key,
                user_join_time=row[3],
                uid=int(row[4]) if row[4] is not None else None,
                platform=str(row[5]) if row[5] else None,
            )
            if member.user_name:
                await _DISPLAY_NAME_CACHE.set(
                    (group_key, member.user_id), member.user_name
                )
            result[member.user_id] = member
            found.add(member.user_id)
            await _GROUP_MEMBER_BY_ID_CACHE.set(
                f"{group_key}:{member.user_id}", (member,)
            )
        for user_id in missing:
            if user_id not in found:
                await _GROUP_MEMBER_BY_ID_CACHE.set(f"{group_key}:{user_id}", (None,))
    return result


@guarded_read
async def get_group_member(
    group_id: str | int | None,
    user_id: str | int | None,
) -> GroupMemberSnapshot | None:
    user_key = _normalize_id(user_id)
    if not user_key:
        return None
    return (await get_group_member_map(group_id, [user_key])).get(user_key)


@guarded_read
async def get_group_user_ids(group_id: str | int | None) -> set[str]:
    group_key = _normalize_id(group_id)
    if not group_key:
        return set()
    cached = await _GROUP_USER_IDS_CACHE.get(group_key)
    if cached is not None:
        return set(cached)

    cached_members = await _GROUP_MEMBER_CACHE.get(group_key)
    if cached_members is not None:
        user_ids = tuple(member.user_id for member in cached_members)
        await _GROUP_USER_IDS_CACHE.set(group_key, user_ids)
        return set(user_ids)

    lock = _get_lock(_GROUP_USER_IDS_LOCKS, group_key)
    async with lock:
        cached = await _GROUP_USER_IDS_CACHE.get(group_key)
        if cached is not None:
            return set(cached)

        from zhenxun.models.group_member_info import GroupInfoUser

        if is_db_unhealthy():
            raise CacheUnavailable("hot_query_database_unavailable")
        rows = await _read_authoritative(
            GroupInfoUser.filter(group_id=group_key).values_list("user_id", flat=True),
            timeout=_MEMBER_DB_TIMEOUT,
            operation="hot_query_cache.get_group_user_ids",
        )
        user_ids = tuple(str(user_id) for user_id in rows if user_id)
        await _GROUP_USER_IDS_CACHE.set(group_key, user_ids)
        return set(user_ids)


@guarded_read
async def get_user_group_ids(user_id: str | int | None) -> list[str]:
    user_key = _normalize_id(user_id)
    if not user_key:
        return []

    cached = await _USER_GROUP_CACHE.get(user_key)
    if cached is not None:
        return list(cached)

    lock = _get_lock(_USER_GROUP_LOCKS, user_key)
    async with lock:
        cached = await _USER_GROUP_CACHE.get(user_key)
        if cached is not None:
            return list(cached)

        from zhenxun.models.group_member_info import GroupInfoUser

        if is_db_unhealthy():
            raise CacheUnavailable("hot_query_database_unavailable")
        rows = await _read_authoritative(
            GroupInfoUser.filter(user_id=user_key).values_list("group_id", flat=True),
            timeout=_MEMBER_DB_TIMEOUT,
            operation="hot_query_cache.get_user_group_ids",
        )
        group_ids = tuple(str(group_id) for group_id in rows if group_id)
        await _USER_GROUP_CACHE.set(user_key, group_ids)
        return list(group_ids)


@guarded_read
async def _load_member_names(
    user_ids: Iterable[object],
    group_id: str | int | None = None,
) -> dict[str, str]:
    user_keys = _normalize_ids(user_ids) or ()
    if not user_keys:
        return {}
    if group_id:
        members = await get_group_member_map(group_id, user_keys)
        return {user_id: members[user_id].user_name for user_id in members}

    result: dict[str, str] = {}
    missing: list[str] = []
    for user_id in user_keys:
        cached = await _USER_NAME_CACHE.get(user_id)
        if cached is None:
            missing.append(user_id)
        else:
            result[user_id] = cached

    if missing:
        from zhenxun.models.group_member_info import GroupInfoUser

        if is_db_unhealthy():
            raise CacheUnavailable("hot_query_database_unavailable")
        rows = await _read_authoritative(
            GroupInfoUser.filter(user_id__in=missing).values_list(
                "user_id", "user_name"
            ),
            timeout=_MEMBER_DB_TIMEOUT,
            operation="hot_query_cache.get_member_names",
        )
        for user_id, user_name in rows:
            user_key = str(user_id)
            if user_key not in result:
                result[user_key] = str(user_name or "")
        for user_id in missing:
            await _USER_NAME_CACHE.set(user_id, result.get(user_id, ""))
            if result.get(user_id):
                await _DISPLAY_NAME_CACHE.set(("", user_id), result[user_id])
    return result


# Display-only strings; never store roles, identity mappings or complete sessions.
_DISPLAY_NAME_CACHE = HotCache[tuple[str, str], str](
    "hot_display_names", ttl_seconds=90, max_items=20000
)


@guarded_read
async def get_member_names(
    user_ids: Iterable[object],
    group_id: str | int | None = None,
) -> dict[str, str]:
    keys = _normalize_ids(user_ids) or ()
    scope = _normalize_id(group_id)
    try:
        names = await _load_member_names(keys, group_id)
    except CacheUnavailable:
        return {key: await _DISPLAY_NAME_CACHE.get((scope, key)) or key for key in keys}
    return {key: names.get(key) or key for key in keys}


@guarded_read
async def get_member_name(
    user_id: str | int | None,
    group_id: str | int | None = None,
) -> str | None:
    user_key = _normalize_id(user_id)
    if not user_key:
        return None
    return (await get_member_names([user_key], group_id)).get(user_key) or None


async def invalidate_group_members(
    group_id: str | int | None = None,
    user_ids: Iterable[object] | None = None,
) -> None:
    global _revision
    _revision += 1
    await _DISPLAY_NAME_CACHE.clear()

    if group_id is None:
        await _GROUP_MEMBER_CACHE.clear()
        await _GROUP_USER_IDS_CACHE.clear()
        await _GROUP_MEMBER_BY_ID_CACHE.clear()
        return
    group_key = _normalize_id(group_id)
    await _GROUP_MEMBER_CACHE.delete(group_key)
    await _GROUP_USER_IDS_CACHE.delete(group_key)
    normalized_ids = _normalize_ids(user_ids)
    if normalized_ids is None:
        await _GROUP_MEMBER_BY_ID_CACHE.clear()
        return
    for user_id in normalized_ids:
        await _GROUP_MEMBER_BY_ID_CACHE.delete(f"{group_key}:{user_id}")


@on_publication_failed
def _mark_members_stale(key: tuple | None) -> None:
    global _revision
    if not key or key[:2] != ("bulk", "group_info_users"):
        return
    _revision += 1
    _DISPLAY_NAME_CACHE._publication_failed = True
    for cache in (
        _GROUP_MEMBER_CACHE,
        _GROUP_USER_IDS_CACHE,
        _GROUP_MEMBER_BY_ID_CACHE,
        _USER_NAME_CACHE,
        _USER_GROUP_CACHE,
    ):
        cache._publication_failed = True


async def invalidate_member_names(user_ids: Iterable[object] | None = None) -> None:
    global _revision
    _revision += 1
    await _DISPLAY_NAME_CACHE.clear()

    if user_ids is None:
        await _USER_NAME_CACHE.clear()
        await _USER_GROUP_CACHE.clear()
        return
    for user_id in _normalize_ids(user_ids) or ():
        await _USER_NAME_CACHE.delete(user_id)
        await _USER_GROUP_CACHE.delete(user_id)


def _datetime_key(value: datetime | None) -> str:
    return value.isoformat(" ", timespec="seconds") if value else ""


def _date_scope_key(date_scope: tuple[datetime, datetime] | None) -> str:
    if not date_scope:
        return ""
    end_bucket = int(date_scope[1].timestamp() // 20)
    return f"{int(date_scope[0].timestamp() // 20)}..bucket:{end_bucket}"


async def invalidate_chat_history() -> None:
    """清除依赖现存聊天明细的排行与首条时间。"""
    global _revision
    _revision += 1
    await _CHAT_RANK_CACHE.clear()
    await _CHAT_FIRST_MSG_CACHE.clear()


@guarded_read
async def get_chat_history_rank_cached(
    model: Any,
    gid: str | None,
    limit: int = 10,
    order: str = "DESC",
    date_scope: tuple[datetime, datetime] | None = None,
    *,
    bot_id: str | None = None,
) -> list[tuple[str, int]]:
    key = f"{bot_id or '*'}:{gid or '*'}:{limit}:{order}:{_date_scope_key(date_scope)}"
    cached = await _CHAT_RANK_CACHE.get(key)
    if cached is not None:
        return list(cached)

    lock = _get_lock(_CHAT_RANK_LOCKS, key)
    async with lock:
        cached = await _CHAT_RANK_CACHE.get(key)
        if cached is not None:
            return list(cached)

        if is_db_unhealthy():
            raise CacheUnavailable("hot_query_database_unavailable")
        order_prefix = "-" if order == "DESC" else ""
        query: Any = model.filter(is_bot=False)
        if bot_id:
            query = query.filter(bot_id=bot_id)
        if gid:
            query = query.filter(group_id=gid)
        if date_scope:
            filter_scope = (
                date_scope[0].isoformat(" "),
                date_scope[1].isoformat(" "),
            )
            query = query.filter(create_time__range=filter_scope)
        rows = await _read_authoritative(
            query.annotate(count=Count("user_id"))
            .order_by(f"{order_prefix}count")
            .group_by("user_id")
            .limit(limit)
            .values_list("user_id", "count"),
            timeout=_AGGREGATE_DB_TIMEOUT,
            operation="hot_query_cache.get_chat_history_rank",
        )
        result = tuple((str(user_id), int(count)) for user_id, count in rows)
        await _CHAT_RANK_CACHE.set(key, result)
        return list(result)


@guarded_read
async def get_chat_history_first_msg_datetime_cached(
    model: Any,
    group_id: str | None,
    *,
    bot_id: str | None = None,
) -> datetime | None:
    key = f"{bot_id or '*'}:{group_id or '*'}"
    cached = await _CHAT_FIRST_MSG_CACHE.get(key)
    if cached is not None:
        return cached[0]

    lock = _get_lock(_CHAT_FIRST_MSG_LOCKS, key)
    async with lock:
        cached = await _CHAT_FIRST_MSG_CACHE.get(key)
        if cached is not None:
            return cached[0]

        if is_db_unhealthy():
            raise CacheUnavailable("hot_query_database_unavailable")
        query: Any = model.filter(is_bot=False)
        if bot_id:
            query = query.filter(bot_id=bot_id)
        if group_id:
            query = query.filter(group_id=group_id)
        message = await _read_authoritative(
            query.order_by("create_time").only("create_time").first(),
            timeout=_AGGREGATE_DB_TIMEOUT,
            operation="hot_query_cache.get_chat_history_first_msg",
        )
        result = getattr(message, "create_time", None) if message else None
        await _CHAT_FIRST_MSG_CACHE.set(key, (result,))
        return result


def _statistics_query(
    scope: Literal["global", "user", "group"],
    plugin_name: str | None,
    user_id: str | None,
    group_id: str | None,
) -> Any:
    """按统计范围构建调用记录查询

    参数:
        scope: 统计范围
        plugin_name: 插件模块名
        user_id: 用户id
        group_id: 群组id

    返回:
        Any: Statistics 查询
    """
    from zhenxun.models.statistics import Statistics

    query: Any = Statistics.all()
    if scope == "user":
        query = query.filter(user_id=user_id)
        if group_id:
            query = query.filter(group_id=group_id)
    elif scope == "group":
        query = query.filter(group_id=group_id)
    if plugin_name:
        query = query.filter(plugin_name=plugin_name)
    return query


@guarded_read
async def get_statistics_plugin_counts_cached(
    scope: Literal["global", "user", "group"],
    *,
    plugin_name: str | None,
    start_time: datetime | None,
    user_id: str | None = None,
    group_id: str | None = None,
) -> list[tuple[str, int]]:
    key = (
        f"{scope}:{plugin_name or ''}:{_datetime_key(start_time)}:"
        f"{user_id or ''}:{group_id or ''}"
    )
    cached = await _STATISTICS_COUNT_CACHE.get(key)
    if cached is not None:
        return list(cached)

    lock = _get_lock(_STATISTICS_LOCKS, key)
    async with lock:
        cached = await _STATISTICS_COUNT_CACHE.get(key)
        if cached is not None:
            return list(cached)

        if is_db_unhealthy():
            raise CacheUnavailable("hot_query_database_unavailable")
        query = _statistics_query(scope, plugin_name, user_id, group_id)
        if start_time:
            query = query.filter(create_time__gte=start_time)
        rows = await _read_authoritative(
            query.annotate(count=Count("id"))
            .group_by("plugin_name")
            .values_list("plugin_name", "count"),
            timeout=_AGGREGATE_DB_TIMEOUT,
            operation="hot_query_cache.get_statistics_plugin_counts",
        )
        result = tuple((str(plugin), int(count)) for plugin, count in rows)
        await _STATISTICS_COUNT_CACHE.set(key, result)
        return list(result)


@guarded_read
async def get_statistics_trend_cached(
    scope: Literal["global", "user", "group"],
    *,
    plugin_name: str | None,
    edges: list[datetime],
    user_id: str | None = None,
    group_id: str | None = None,
) -> list[int]:
    """按时间分段统计调用次数

    参数:
        scope: 统计范围
        plugin_name: 插件模块名
        edges: 分段边界，n 个边界得到 n-1 段
        user_id: 用户id
        group_id: 群组id

    返回:
        list[int]: 每段的调用次数
    """
    key = (
        f"{scope}:{plugin_name or ''}:{_datetime_key(edges[0])}:"
        f"{_datetime_key(edges[-1])}:{len(edges)}:{user_id or ''}:{group_id or ''}"
    )
    cached = await _STATISTICS_TREND_CACHE.get(key)
    if cached is not None:
        return list(cached)

    lock = _get_lock(_STATISTICS_LOCKS, f"trend:{key}")
    async with lock:
        cached = await _STATISTICS_TREND_CACHE.get(key)
        if cached is not None:
            return list(cached)

        if is_db_unhealthy():
            raise CacheUnavailable("hot_query_database_unavailable")
        names = [f"b{index}" for index in range(len(edges) - 1)]
        buckets = {
            name: Count(
                "id",
                _filter=Q(create_time__gte=start, create_time__lt=end),
            )
            for name, start, end in zip(names, edges, edges[1:])
        }
        rows = await _read_authoritative(
            _statistics_query(scope, plugin_name, user_id, group_id)
            .filter(create_time__gte=edges[0], create_time__lt=edges[-1])
            .annotate(**buckets)
            .values(*names),
            timeout=_AGGREGATE_DB_TIMEOUT,
            operation="hot_query_cache.get_statistics_trend",
        )
        row = rows[0] if rows else {}
        result = tuple(int(row.get(name) or 0) for name in names)
        await _STATISTICS_TREND_CACHE.set(key, result)
        return list(result)
