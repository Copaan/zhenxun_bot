from __future__ import annotations

import asyncio
from collections.abc import Coroutine
import contextlib
from dataclasses import dataclass, field
from itertools import count
from typing import TYPE_CHECKING, Any, TypeVar
from weakref import WeakKeyDictionary

import anyio
from nonebot.adapters import Bot, Event
from nonebot.matcher import Matcher
from nonebot_plugin_alconna import UniMsg
from nonebot_plugin_uninfo import Uninfo

from zhenxun.services.cache.cache_containers import CacheDict
from zhenxun.services.cache.runtime_sync import RuntimeCacheMutation
from zhenxun.services.log import logger
from zhenxun.services.platform_identity import is_isolated_scope
from zhenxun.utils.platform import PlatformUtils
from zhenxun.utils.utils import EntityIDs, get_entity_ids

from .config import LOGGER_COMMAND

AUTH_EVENT_CACHE_TTL = 5

STATE_EVENT_CONTEXT = "_zx_event_context"
STATE_PERMISSION_CONTEXT = "_zx_permission_context"
STATE_ENTITY = "_zx_entity"
STATE_EVENT_CACHE = "_zx_event_cache"
STATE_PLAIN_TEXT = "_zx_plain_text"
STATE_ROUTE_MODULES = "_zx_route_modules"
STATE_IS_SUPERUSER = "_zx_is_superuser"
STATE_PERMISSION_SIDE_EFFECTS = "_zx_permission_side_effects"
STATE_OFFICIAL_CONTEXT = "_zx_official_context"
EVENT_CACHE_PERMISSION_SIDE_EFFECTS = "permission_side_effects"

EVENT_CACHE = (
    CacheDict("AUTH_EVENT_CACHE", expire=AUTH_EVENT_CACHE_TTL)
    if AUTH_EVENT_CACHE_TTL > 0
    else None
)

if TYPE_CHECKING:
    from zhenxun.builtin_plugins.hooks.auth_side_effect import SideEffectCommit


@dataclass
class EventContext:
    bot_id: str
    platform: str
    platform_scope: str
    event_type: str
    message_id: str | int | None
    entity: EntityIDs
    adapter_bot_id: str | None = None
    plain_text: str = ""
    route_modules: set[str] = field(default_factory=set)
    route_modules_loaded: bool = False
    is_superuser: bool = False
    event_cache: dict[str, Any] | None = None
    official_context: object | None = None
    principal_id: str | None = None
    storage_bot_id: str | None = None
    storage_user_id: str | None = None
    storage_group_id: str | None = None

    @property
    def user_id(self) -> str:
        return self.entity.user_id

    @property
    def group_id(self) -> str | None:
        return self.entity.group_id

    @property
    def channel_id(self) -> str | None:
        return self.entity.channel_id

    @property
    def limit_entity(self) -> EntityIDs:
        if self.platform_scope == "qq_client":
            return self.entity
        channel_id = self.entity.channel_id
        return EntityIDs(
            user_id=self.storage_user_id or self.entity.user_id,
            group_id=self.storage_group_id,
            channel_id=f"{self.platform_scope}:channel:{channel_id}"
            if channel_id
            else None,
        )


@dataclass
class PermissionSideEffectCache:
    revision: int = field(default_factory=lambda: RuntimeCacheMutation.revision)
    auth_results: dict[str, tuple[bool, str | None]] = field(default_factory=dict)
    module_locks: dict[str, asyncio.Lock] = field(default_factory=dict)
    commits: dict[str, "SideEffectCommit"] = field(default_factory=dict)
    settled: set[str] = field(default_factory=set)
    issued: list["SideEffectCommit"] = field(default_factory=list)

    def lock_for(self, module: str) -> asyncio.Lock:
        lock = self.module_locks.get(module)
        if lock is None:
            lock = asyncio.Lock()
            self.module_locks[module] = lock
        return lock


@dataclass
class PermissionContext:
    event: EventContext
    module: str
    plugin: Any = None
    user: Any = None
    group: Any = None
    bot_data: Any = None

    @property
    def entity(self) -> EntityIDs:
        return self.event.entity

    @property
    def user_id(self) -> str:
        return self.event.user_id

    @property
    def group_id(self) -> str | None:
        return self.event.group_id

    @property
    def channel_id(self) -> str | None:
        return self.event.channel_id

    @property
    def plain_text(self) -> str:
        return self.event.plain_text

    @property
    def is_superuser(self) -> bool:
        return self.event.is_superuser


def resolve_actor_user_id(event: Event, fallback_user_id: str | None) -> str:
    """优先使用事件发起者 ID，避免 notice 场景 session.user 指向 bot 自身。"""
    event_user_id = getattr(event, "user_id", None)
    if event_user_id is None:
        return fallback_user_id or ""
    resolved = str(event_user_id)
    return resolved or fallback_user_id or ""


def resolve_event_group_id(event: Event, fallback_group_id: str | None) -> str | None:
    """读取事件群标识，忽略空群号并在缺失时使用会话群标识。"""
    event_group_id = getattr(event, "group_id", None)
    for value in (event_group_id, fallback_group_id):
        if value is not None and str(value).strip() not in {"", "0"}:
            return str(value)
    return None


def resolve_event_channel_id(
    event: Event, fallback_channel_id: str | None
) -> str | None:
    """频道场景回退到事件上的 channel_id。"""
    event_channel_id = getattr(event, "channel_id", None)
    if event_channel_id is None:
        return fallback_channel_id
    resolved = str(event_channel_id)
    return resolved or fallback_channel_id


def resolve_entity_ids(event: Event, session: Uninfo) -> EntityIDs:
    entity = get_entity_ids(session)
    entity.user_id = resolve_actor_user_id(event, entity.user_id)
    entity.group_id = resolve_event_group_id(event, entity.group_id)
    entity.channel_id = resolve_event_channel_id(event, entity.channel_id)
    return entity


def extract_plain_text(message: UniMsg | None, event: Event) -> str:
    if message is not None:
        with contextlib.suppress(Exception):
            return message.extract_plain_text()
    with contextlib.suppress(Exception):
        plain = event.get_plaintext()
        if plain:
            return plain.strip()
    return ""


def _event_message_id(event: Event) -> str | int | None:
    msg_id = getattr(event, "message_id", None)
    if msg_id is None:
        msg_id = getattr(event, "id", None)
    return msg_id


_FALLBACK_TOKEN_ATTR = "_zx_auth_event_token"
_fallback_tokens: "WeakKeyDictionary[Event, str]" = WeakKeyDictionary()
_fallback_counter = count(1)


def _event_fallback_token(event: Event) -> str:
    """没有 message_id 时的稳定事件标识。

    不能用 id(event)：CPython 的 id 是内存地址，对象回收后会复用，配合 5 秒
    TTL 的 EVENT_CACHE，两个不同事件可能撞进同一条权限缓存。这里发单调 token，
    优先挂在事件对象上，其次挂弱引用表，都不行才退回 id()。
    """
    token = getattr(event, _FALLBACK_TOKEN_ATTR, None)
    if isinstance(token, str):
        return token
    token = _fallback_tokens.get(event)
    if token is not None:
        return token
    token = f"anon{next(_fallback_counter)}"
    with contextlib.suppress(Exception):
        object.__setattr__(event, _FALLBACK_TOKEN_ATTR, token)
        if getattr(event, _FALLBACK_TOKEN_ATTR, None) == token:
            return token
    with contextlib.suppress(TypeError):
        _fallback_tokens[event] = token
        return token
    return f"addr{id(event)}"


def event_cache_key(
    event: Event,
    *,
    bot_id: str,
    platform: str,
    platform_scope: str | None = None,
    entity: EntityIDs,
) -> str:
    msg_id = _event_message_id(event)
    if msg_id is None:
        msg_id = _event_fallback_token(event)
    group_id = entity.group_id or ""
    channel_id = entity.channel_id or ""
    scope = platform_scope or platform
    return (
        f"{scope}:{platform}:{bot_id}:{entity.user_id}:"
        f"{group_id}:{channel_id}:{msg_id}"
    )


def get_event_cache(
    event: Event,
    *,
    bot_id: str,
    platform: str,
    platform_scope: str | None = None,
    entity: EntityIDs,
) -> dict[str, Any] | None:
    if not EVENT_CACHE:
        return None
    key = event_cache_key(
        event,
        bot_id=bot_id,
        platform=platform,
        platform_scope=platform_scope,
        entity=entity,
    )
    try:
        return EVENT_CACHE[key]
    except KeyError:
        cache: dict[str, Any] = {}
        EVENT_CACHE[key] = cache
        return cache


def _sync_context_state(state: dict[str, Any], context: EventContext) -> None:
    state[STATE_EVENT_CONTEXT] = context
    state[STATE_ENTITY] = context.entity
    state[STATE_EVENT_CACHE] = context.event_cache
    state[STATE_PLAIN_TEXT] = context.plain_text
    state[STATE_ROUTE_MODULES] = context.route_modules
    state[STATE_IS_SUPERUSER] = context.is_superuser
    if context.official_context is not None:
        state[STATE_OFFICIAL_CONTEXT] = context.official_context
    get_permission_side_effect_cache(state=state, event_cache=context.event_cache)


def get_permission_side_effect_cache(
    *,
    state: dict[str, Any] | None = None,
    event_cache: dict[str, Any] | None = None,
) -> PermissionSideEffectCache:
    side_effects = None
    if state is not None:
        side_effects = state.get(STATE_PERMISSION_SIDE_EFFECTS)
    if (
        not isinstance(side_effects, PermissionSideEffectCache)
        and event_cache is not None
    ):
        side_effects = event_cache.get(EVENT_CACHE_PERMISSION_SIDE_EFFECTS)
    if not isinstance(side_effects, PermissionSideEffectCache):
        side_effects = PermissionSideEffectCache()
    if state is not None:
        state[STATE_PERMISSION_SIDE_EFFECTS] = side_effects
    if event_cache is not None:
        event_cache[EVENT_CACHE_PERMISSION_SIDE_EFFECTS] = side_effects
    return side_effects


T = TypeVar("T")


async def run_permission_write(write: Coroutine[Any, Any, T]) -> T:
    """只等待已经受理的权限写入；直接取消时也先收回结果，不遗留后台写任务。"""
    with anyio.CancelScope(shield=True):
        task = asyncio.create_task(write)
        cancelled = None
        while not task.done():
            try:
                await asyncio.wait({task})
            except asyncio.CancelledError as exc:
                cancelled = exc
        if cancelled is not None:
            raise cancelled from task.exception()
        return task.result()


async def finish_matcher_reservations(
    matcher: Matcher, state: dict[str, Any], exception: Exception | None
) -> None:
    """共享预留有一个成功即应收费，最后一个响应器完成前保留并发锁。"""
    cache = state.get(STATE_PERMISSION_SIDE_EFFECTS)
    if cache is None and (context := get_event_context(state)):
        cache = (context.event_cache or {}).get(EVENT_CACHE_PERMISSION_SIDE_EFFECTS)
    if not cache or not cache.commits or not matcher.plugin:
        return
    module = matcher.plugin.name
    commit = cache.commits.get(module)
    if commit is None or id(matcher) not in commit.participants:
        return
    # 等待结算锁时也可能被取消，事件退出栈必须能看到已完成的业务。
    commit.business_succeeded |= exception is None
    async with cache.lock_for(module):
        if (
            cache.commits.get(module) is not commit
            or id(matcher) not in commit.participants
        ):
            return
        commit.participants.remove(id(matcher))
        if commit.participants:
            return
        try:
            await commit.finish(
                commit=commit.business_succeeded, reason="matcher_exception"
            )
        except Exception as exc:
            # 保留未确认的预留给事件退出栈，不中断后处理和传播阻断。
            logger.warning(f"权限预留收尾失败: {module}", LOGGER_COMMAND, e=exc)
        finally:
            if commit.committed:
                cache.settled.add(module)
            cache.commits.pop(module, None)


def get_event_context(state: dict[str, Any] | None) -> EventContext | None:
    if state is None:
        return None
    context = state.get(STATE_EVENT_CONTEXT)
    return context if isinstance(context, EventContext) else None


def get_or_create_event_context(
    bot: Bot,
    event: Event,
    session: Uninfo,
    state: dict[str, Any],
    *,
    message: UniMsg | None = None,
) -> EventContext:
    context = get_event_context(state)
    if context is not None:
        _sync_context_state(state, context)
        return context

    entity = state.get(STATE_ENTITY)
    if not isinstance(entity, EntityIDs):
        entity = resolve_entity_ids(event, session)

    platform = PlatformUtils.get_platform(session)
    platform_scope = PlatformUtils.get_platform_scope(session)
    bot_id = str(bot.self_id)
    official_context = getattr(event, "_zhenxun_official_context", None)
    principal_id = getattr(official_context, "principal_id", None)
    storage_bot_id = getattr(official_context, "storage_bot_id", None)
    storage_user_id = getattr(official_context, "storage_user_id", None)
    storage_group_id = getattr(official_context, "storage_group_id", None)
    if official_context is None and is_isolated_scope(platform_scope):
        storage_bot_id = PlatformUtils.storage_bot_id(platform_scope, bot_id)
        storage_user_id = f"{platform_scope}:{entity.user_id}"
        if entity.group_id:
            storage_group_id = f"{platform_scope}:group:{entity.group_id}"
    event_cache = state.get(STATE_EVENT_CACHE)
    if not isinstance(event_cache, dict):
        event_cache = get_event_cache(
            event,
            bot_id=storage_bot_id or bot_id,
            platform=platform,
            platform_scope=platform_scope,
            entity=entity,
        )

    text = state.get(STATE_PLAIN_TEXT)
    if not isinstance(text, str):
        cached_text = event_cache.get("plain_text") if event_cache is not None else None
        text = (
            cached_text
            if isinstance(cached_text, str)
            else extract_plain_text(message, event)
        )
    if event_cache is not None:
        event_cache["plain_text"] = text

    route_modules_loaded = STATE_ROUTE_MODULES in state
    route_modules = state.get(STATE_ROUTE_MODULES)
    if not isinstance(route_modules, set):
        cached_routes = (
            event_cache.get("route_modules") if event_cache is not None else None
        )
        route_modules = cached_routes if isinstance(cached_routes, set) else set()
        route_modules_loaded = isinstance(cached_routes, set)

    is_superuser = state.get(STATE_IS_SUPERUSER)
    if not isinstance(is_superuser, bool):
        is_superuser = PlatformUtils.is_superuser(bot, entity.user_id)

    context = EventContext(
        bot_id=storage_bot_id or bot_id,
        adapter_bot_id=bot_id,
        platform=platform,
        platform_scope=platform_scope,
        event_type=event.get_type(),
        message_id=_event_message_id(event),
        entity=entity,
        plain_text=text,
        route_modules=route_modules,
        route_modules_loaded=route_modules_loaded,
        is_superuser=is_superuser,
        event_cache=event_cache,
        official_context=official_context,
        principal_id=str(principal_id) if principal_id else None,
        storage_bot_id=storage_bot_id,
        storage_user_id=storage_user_id,
        storage_group_id=storage_group_id,
    )
    _sync_context_state(state, context)
    return context


def set_route_modules(
    state: dict[str, Any] | None,
    context: EventContext,
    route_modules: set[str],
) -> None:
    context.route_modules = route_modules
    context.route_modules_loaded = True
    if context.event_cache is not None:
        context.event_cache["route_modules"] = route_modules
    if state is not None:
        _sync_context_state(state, context)


def store_permission_context(
    state: dict[str, Any] | None, context: PermissionContext
) -> None:
    if state is not None:
        state[STATE_PERMISSION_CONTEXT] = context
