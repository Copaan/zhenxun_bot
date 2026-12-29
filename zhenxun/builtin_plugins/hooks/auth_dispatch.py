import asyncio
from collections.abc import Callable
from contextlib import AsyncExitStack, suppress
import importlib
import re
import sys
import time
from typing import Any

import anyio
from exceptiongroup import catch
from nonebot import get_loaded_plugins
from nonebot.adapters import Bot, Event
from nonebot.consts import CMD_ARG_KEY, CMD_KEY, PREFIX_KEY, RAW_CMD_KEY
from nonebot.exception import NoLogException, StopPropagation
from nonebot.log import logger as nb_logger
from nonebot.matcher import Matcher, matchers
import nonebot.message as nb_message
from nonebot.rule import TrieRule
from nonebot.utils import escape_tag

from zhenxun.adapters.qq_official.context import with_official_event_context
from zhenxun.configs.utils import PluginExtraData
from zhenxun.services.log import logger

from .auth.config import LOGGER_COMMAND
from .auth.context import (
    STATE_PLAIN_TEXT,
    get_event_context,
    get_permission_side_effect_cache,
    resolve_event_channel_id,
    resolve_event_group_id,
    set_route_modules,
)
from .auth.fast_eval import (
    fast_apply_event_postprocessors,
    fast_apply_event_preprocessors,
    fast_check_and_run_matcher,
)
from .auth_activation import (
    ActivationContext,
    HandlerActivationIndex,
    adapter_contract_matches,
    matcher_supported_adapters,
    text_match_candidates,
)

_HANDLER_ACTIVATION_INDEX = HandlerActivationIndex()
_active_matchers = 0
# 同时处理的普通消息上限，限制积压时每轮事件循环的工作量
EVENT_ADMISSION_LIMIT = 24
# 普通消息占用名额的最长秒数，超时后让出，等待 I/O 的处理不阻塞后续消息
EVENT_ADMISSION_SECONDS = 1.0
# 只在命令未完成且一批普通消息在短时间内连续进入时让出一个调度周期。
_BURST_WINDOW = 0.05
_IO_TICK = time.get_clock_info("monotonic").resolution + 0.001

_ROUTE_INDEX_LOCK = asyncio.Lock()
_ROUTE_INDEX_READY = False
_ROUTE_COMMAND_MAP: dict[str, set[str]] = {}
_ROUTE_PREFIX_MAP: dict[str, set[str]] = {}

_LEADING_PLACEHOLDER_PATTERN = re.compile(r"^(?:\s*(?:\[[^\]]*]|\<[^>]*>))+\s*")
_original_handle_events: dict[Any, Any] = {}
_ORIG_CHECK_AND_RUN_MATCHER = nb_message.check_and_run_matcher
_ORIG_APPLY_EVENT_PREPROCESSORS = nb_message._apply_event_preprocessors
_ORIG_APPLY_EVENT_POSTPROCESSORS = nb_message._apply_event_postprocessors


def _normalize_command(command: str) -> str:
    text = _LEADING_PLACEHOLDER_PATTERN.sub("", command.strip())
    cut_points = [idx for idx in (text.find("["), text.find("<")) if idx >= 0]
    if cut_points:
        text = text[: min(cut_points)]
    text = re.sub(r"\s+", " ", text).strip()
    return re.sub(r"(?:\s+[?*]+|[?*]+)$", "", text).strip()


def _split_command_variants(command: str) -> tuple[str, ...]:
    text = command.strip()
    if not text:
        return ()
    if text.startswith("/"):
        return (text,)
    if "/" in text and " " not in text:
        parts = tuple(part.strip() for part in text.split("/") if part.strip())
        if parts:
            return parts
    return (text,)


def _is_ambiguous_route_command(command: str) -> bool:
    text = command.strip()
    if not text:
        return True
    if any(token in text for token in ("?", "*", "|", "(", ")", "^", "$", "re:")):
        return True
    return "xx" in text.lower()


def _extract_commands(extra: PluginExtraData) -> tuple[set[str], bool]:
    commands = {c.command for c in extra.commands if c.command}
    commands.update(extra.aliases or set())
    normalized_commands: set[str] = set()
    has_ambiguous = False
    for command in commands:
        normalized = _normalize_command(command)
        if not normalized:
            continue
        for variant in _split_command_variants(normalized):
            if _is_ambiguous_route_command(variant):
                has_ambiguous = True
                continue
            normalized_commands.add(variant)
    return normalized_commands, has_ambiguous


async def ensure_route_index():
    """根据插件元数据中的命令建立 命令 -> 插件 的路由索引"""
    global _ROUTE_INDEX_READY
    if _ROUTE_INDEX_READY:
        return
    async with _ROUTE_INDEX_LOCK:
        if _ROUTE_INDEX_READY:
            return
        _ROUTE_COMMAND_MAP.clear()
        _ROUTE_PREFIX_MAP.clear()
        for plugin in get_loaded_plugins():
            if not plugin.metadata:
                continue
            extra_data = PluginExtraData.from_extra(plugin.metadata.extra, plugin.name)
            command_set, has_ambiguous = _extract_commands(extra_data)
            if not command_set or has_ambiguous:
                continue
            for normalized in command_set:
                _ROUTE_COMMAND_MAP.setdefault(normalized, set()).add(plugin.name)
                _ROUTE_PREFIX_MAP.setdefault(normalized[0], set()).add(normalized)
        _ROUTE_INDEX_READY = True


def _match_route_modules(text: str) -> set[str]:
    text = text.strip()
    if not text:
        return set()
    matched_modules: set[str] = set()
    for command in _ROUTE_PREFIX_MAP.get(text[0], ()):
        if text == command or (
            text.startswith(command) and text[len(command)].isspace()
        ):
            matched_modules.update(_ROUTE_COMMAND_MAP.get(command, ()))
    return matched_modules


async def get_route_context(text: str, event_cache: dict | None) -> set[str]:
    """获取文本命中的插件模块

    参数:
        text: 消息纯文本
        event_cache: 事件级缓存

    返回:
        set[str]: 命中的插件模块
    """
    if not text:
        return set()
    if event_cache is not None and "route_modules" in event_cache:
        return event_cache["route_modules"]
    await ensure_route_index()
    matched = set()
    for candidate in text_match_candidates(text):
        matched.update(_match_route_modules(candidate))
    if event_cache is not None:
        event_cache["route_modules"] = matched
    return matched


def _normalize_dispatch_text(text: str) -> str:
    return _LEADING_PLACEHOLDER_PATTERN.sub("", text.strip()).strip()


def _event_plain_text(event: Event) -> str:
    with suppress(Exception):
        # OneBot v11 的 raw_message 保留昵称前缀，保证“真寻日报”等命令能被匹配
        raw = getattr(event, "raw_message", None)
        if isinstance(raw, str) and raw:
            return _normalize_dispatch_text(raw)
        return _normalize_dispatch_text(event.get_plaintext() or "")
    return ""


def _state_plain_text(state: dict) -> str:
    context = get_event_context(state)
    if context is not None:
        return context.plain_text.strip()
    text = state.get(STATE_PLAIN_TEXT)
    return text.strip() if isinstance(text, str) else ""


def _trie_prefix(state: dict) -> dict:
    prefix = state.get(PREFIX_KEY)
    return prefix if isinstance(prefix, dict) else {}


def _trie_command_text(state: dict) -> str:
    command = _trie_prefix(state).get(CMD_KEY)
    if isinstance(command, tuple):
        return _normalize_dispatch_text(" ".join(str(item) for item in command))
    return _normalize_dispatch_text(command) if isinstance(command, str) else ""


def _trie_raw_command(state: dict) -> str:
    raw_command = _trie_prefix(state).get(RAW_CMD_KEY)
    return _normalize_dispatch_text(raw_command) if isinstance(raw_command, str) else ""


def _trie_command_arg_text(state: dict) -> str:
    message = _trie_prefix(state).get(CMD_ARG_KEY)
    if message is None:
        return ""
    with suppress(Exception):
        extractor = getattr(message, "extract_plain_text", None)
        if callable(extractor):
            return _normalize_dispatch_text(str(extractor() or ""))
    return _normalize_dispatch_text(str(message))


def _event_raw_message_text(event: Event) -> str:
    with suppress(Exception):
        message = getattr(event, "message", None)
        if message is not None:
            return str(message)
    return ""


def _event_text_candidates(
    event: Event, state: dict, plain_text: str, raw_text: str
) -> tuple[str, ...]:
    candidates: list[str] = []

    def add(text: object) -> None:
        if not isinstance(text, str):
            return
        normalized = _normalize_dispatch_text(text)
        if normalized and normalized not in candidates:
            candidates.append(normalized)

    add(_trie_command_text(state))
    trie_raw = _trie_raw_command(state)
    add(trie_raw)
    trie_arg = _trie_command_arg_text(state)
    if trie_raw and trie_arg:
        add(f"{trie_raw} {trie_arg}")
    add(plain_text)
    with suppress(Exception):
        getter = getattr(event, "get_plaintext", None)
        if callable(getter):
            add(getter())
    add(raw_text)
    return tuple(candidates)


def _event_to_me(event: Event) -> bool:
    with suppress(Exception):
        getter = getattr(event, "is_tome", None)
        if callable(getter):
            return bool(getter())
    return bool(getattr(event, "to_me", False))


async def _prepare_dispatch_state(
    bot: Bot, event: Event, state: dict
) -> ActivationContext:
    """写入事件纯文本与命中的插件模块，并生成 matcher 预筛上下文

    参数:
        bot: Bot
        event: Event
        state: 事件 state

    返回:
        ActivationContext: matcher 预筛上下文
    """
    await ensure_route_index()
    get_permission_side_effect_cache(state=state)
    plain_text = _state_plain_text(state)
    if not plain_text:
        plain_text = _event_plain_text(event)
        if plain_text:
            state[STATE_PLAIN_TEXT] = plain_text
    raw_text = _event_raw_message_text(event)
    texts = _event_text_candidates(event, state, plain_text, raw_text)
    route_modules: set[str] = set()
    for text in texts:
        route_modules.update(_match_route_modules(text))
    if (context := get_event_context(state)) is not None:
        set_route_modules(state, context, route_modules)
    else:
        state["_zx_route_modules"] = route_modules
    return ActivationContext(
        event_type=event.get_type(),
        event=event,
        plain_text=texts[0] if texts else plain_text,
        raw_text="\n".join(texts) if texts else raw_text,
        to_me=_event_to_me(event),
        adapter=bot.adapter,
    )


def _trim_leading_text(message: Any) -> None:
    if not message:
        return
    segment = message[0]
    if getattr(segment, "type", None) != "text":
        return
    data = getattr(segment, "data", None)
    if not isinstance(data, dict):
        return
    data["text"] = str(data.get("text", "")).lstrip("\xa0").lstrip()
    if not data["text"]:
        del message[0]


def _is_self_mention_segment(segment: Any, bot: Bot) -> bool:
    if getattr(segment, "type", None) not in {"mention_user", "group_mention_user"}:
        return False
    data = getattr(segment, "data", None)
    if not isinstance(data, dict):
        return False
    if data.get("is_you") or data.get("is_bot"):
        return True
    user_id = data.get("user_id")
    return user_id is not None and str(user_id) == str(bot.self_id)


def _normalize_qq_self_at_message(bot: Bot, event: Event) -> None:
    """去掉 QQ 官方 @ 事件开头指向 bot 自身的提及段，使命令头能被正常匹配

    参数:
        bot: Bot
        event: Event
    """
    if event.__class__.__name__ not in {
        "AtMessageCreateEvent",
        "GroupAtMessageCreateEvent",
    }:
        return
    with suppress(Exception):
        if str(bot.adapter.get_name()).lower() != "qq":
            return
        message = event.get_message()
        if not message or not _is_self_mention_segment(message[0], bot):
            return
        message.pop(0)
        setattr(event, "to_me", True)
        _trim_leading_text(message)
        if not message:
            segment = importlib.import_module("nonebot.adapters.qq.message")
            message.append(segment.MessageSegment.text(""))


def has_active_dispatch() -> bool:
    """是否有 matcher 正在执行

    返回:
        bool: 是否有正在执行的 matcher
    """
    return _active_matchers > 0


class _DispatchPolicyGate:
    """事件级纯内存插件策略预筛，用于在进入 matcher 规则前静默跳过已关闭插件"""

    __slots__ = (
        "bot_id",
        "bot_snapshot",
        "channel_id",
        "failed_plugins",
        "group_id",
        "group_snapshot",
        "is_superuser",
        "platform_scope",
        "plugin_profiles",
        "policy_service",
        "startup_planner",
        "super_group",
    )

    def __init__(
        self,
        *,
        bot_id: str,
        platform_scope: str,
        group_id: str | None,
        channel_id: str | None,
        is_superuser: bool,
        bot_snapshot: Any,
        group_snapshot: Any,
        plugin_profiles: dict[str, Any],
        policy_service: Any,
        startup_planner: Any,
    ) -> None:
        self.bot_id = bot_id
        self.platform_scope = platform_scope
        self.group_id = group_id
        self.channel_id = channel_id
        self.is_superuser = is_superuser
        self.bot_snapshot = bot_snapshot
        self.group_snapshot = group_snapshot
        self.super_group = bool(group_snapshot and group_snapshot.is_super)
        self.plugin_profiles = plugin_profiles
        self.policy_service = policy_service
        self.startup_planner = startup_planner
        self.failed_plugins = startup_planner.failed_plugins

    def is_blocked(self, matcher: type[Matcher]) -> bool:
        """判断 matcher 所属插件在当前事件场景是否已关闭或未准入

        参数:
            matcher: 候选响应器类

        返回:
            bool: 为 True 时静默跳过，不执行 rule、不触发 cancel 日志
        """
        plugin_id = matcher.plugin_id
        if plugin_id and self.failed_plugins:
            owner = (
                self.startup_planner.owner_for_module(matcher.module_name or "")
                or plugin_id.split(":", 1)[0]
            )
            if owner in self.failed_plugins:
                return True
        try:
            if plugin_id and self.policy_service.owner_blocked(
                plugin_id,
                super_group=self.super_group,
                is_superuser=self.is_superuser,
            ):
                return True
        except Exception:
            return False
        if matcher.temp:
            return False
        module = matcher.plugin_name or ""
        if not module:
            return False
        profile = self.plugin_profiles.get(module)
        if profile is None:
            return False
        from zhenxun.utils.enum import PluginType

        if getattr(profile, "plugin_type", None) == PluginType.HIDDEN:
            return False
        try:
            reason = self.policy_service.availability(
                profile,
                self.bot_snapshot,
                self.group_snapshot,
                bot_id=self.bot_id,
                platform_scope=self.platform_scope,
                group_id=self.group_id,
                channel_id=self.channel_id,
                is_superuser=self.is_superuser,
            )
        except Exception:
            return False
        return bool(reason)


def _build_dispatch_policy_gate(bot: Bot, event: Event) -> _DispatchPolicyGate | None:
    """基于运行态内存缓存构建当前事件的插件策略预筛器，缓存未就绪时返回 None"""
    from zhenxun.services.bot_group_policy import bot_group_policy_service
    from zhenxun.services.cache.runtime_cache import (
        BotMemoryCache,
        GroupMemoryCache,
        PluginInfoMemoryCache,
    )
    from zhenxun.services.cache.runtime_sync import RuntimeCacheMutation
    from zhenxun.services.db_context.write import CacheUnavailable
    from zhenxun.services.platform_identity import is_namespaced_scope
    from zhenxun.services.plugin_policy import plugin_policy_service
    from zhenxun.services.startup_load import startup_load_planner
    from zhenxun.utils.platform import PlatformUtils

    if not PluginInfoMemoryCache.is_loaded() or not bot_group_policy_service.loaded:
        return None
    try:
        RuntimeCacheMutation.require_fresh(PluginInfoMemoryCache)
    except CacheUnavailable:
        return None

    platform_scope = PlatformUtils.get_platform_scope(bot)
    official_context = getattr(event, "_zhenxun_official_context", None)
    bot_id = getattr(
        official_context, "storage_bot_id", None
    ) or PlatformUtils.get_storage_bot_id(bot)
    group_id = resolve_event_group_id(
        event,
        getattr(event, "group_openid", None) or getattr(event, "guild_id", None),
    )
    channel_id = resolve_event_channel_id(event, None)
    try:
        bot_group_policy_service.scene_blocks(
            bot_id, platform_scope, group_id, channel_id, task=False
        )
    except CacheUnavailable:
        return None
    except Exception:
        return None

    user_id = getattr(event, "user_id", None)
    if user_id is None:
        with suppress(Exception):
            user_id = event.get_user_id()
    is_superuser = (
        PlatformUtils.is_superuser(bot, str(user_id))
        if user_id is not None and str(user_id)
        else False
    )
    bot_snapshot = (
        BotMemoryCache._by_id.get(bot_id) if BotMemoryCache.is_loaded() else None
    )
    group_snapshot = None
    if group_id and GroupMemoryCache.is_loaded():
        if is_namespaced_scope(platform_scope):
            storage_group_id = (
                getattr(official_context, "storage_group_id", None)
                or f"{platform_scope}:group:{group_id}"
            )
            group_snapshot = GroupMemoryCache.get_if_ready(storage_group_id)
        else:
            group_snapshot = GroupMemoryCache.get_if_ready(group_id, channel_id)
    return _DispatchPolicyGate(
        bot_id=bot_id,
        platform_scope=platform_scope,
        group_id=group_id,
        channel_id=channel_id,
        is_superuser=is_superuser,
        bot_snapshot=bot_snapshot,
        group_snapshot=group_snapshot,
        plugin_profiles=PluginInfoMemoryCache._by_module,
        policy_service=plugin_policy_service,
        startup_planner=startup_load_planner,
    )


def _select_matchers(
    priority: int,
    priority_matchers: list[type[Matcher]],
    context: ActivationContext,
    bot: Bot,
    indexed: bool,
    policy_gate: _DispatchPolicyGate | None = None,
) -> list[type[Matcher]]:
    selected = None
    if indexed:
        try:
            selected = _HANDLER_ACTIVATION_INDEX.select_priority(
                priority, priority_matchers, context
            )
        except Exception as exc:
            logger.warning(
                "matcher 预筛失败，当前优先级按适配器筛选", LOGGER_COMMAND, e=exc
            )
    if selected is None:
        selected = [
            matcher
            for matcher in priority_matchers
            if adapter_contract_matches(
                matcher_supported_adapters(matcher), bot.adapter
            )
        ]
    if policy_gate is not None and selected:
        selected = [
            matcher for matcher in selected if not policy_gate.is_blocked(matcher)
        ]
    return selected


async def _dispatch_priority(
    selected: list[type[Matcher]],
    bot: Bot,
    event: Event,
    state: dict,
    stack: AsyncExitStack,
    dependency_cache: dict,
    on_stop,
) -> None:
    """并发执行同一优先级选中的 matcher

    参数:
        selected: 选中的 matcher
        bot: Bot
        event: Event
        state: 事件 state
        stack: 事件 AsyncExitStack
        dependency_cache: 依赖缓存
        on_stop: 阻断事件传播时的回调
    """

    async def run(matcher: type[Matcher]) -> None:
        global _active_matchers
        descriptor = _HANDLER_ACTIVATION_INDEX.descriptor_for(matcher)
        matcher_state = state.copy()
        matcher_state["_zx_passive_matcher"] = (
            descriptor is not None
            and not descriptor.temp
            and not descriptor.command_like
        )
        _active_matchers += 1
        try:
            # 异常在子任务内处理，避免一个 matcher 失败取消同级 matcher
            with catch(
                {
                    StopPropagation: on_stop,
                    Exception: nb_message._handle_exception(
                        "Error when checking Matcher."
                    ),
                }
            ):
                runner = (
                    fast_check_and_run_matcher
                    if nb_message.check_and_run_matcher is _ORIG_CHECK_AND_RUN_MATCHER
                    else nb_message.check_and_run_matcher
                )
                await runner(
                    matcher, bot, event, matcher_state, stack, dependency_cache
                )
        finally:
            _active_matchers -= 1

    async with anyio.create_task_group() as tg:
        for matcher in selected:
            tg.start_soon(run, matcher)


async def _release_pending_side_effects(state: dict) -> None:
    """事件结束时结算仍有响应器未正常退出的预留

    取消或前置检查拒绝时不会执行后处理，已成功的同插件响应器仍需计费。

    参数:
        state: 事件 state
    """
    with anyio.CancelScope(shield=True):
        cancelled = None
        cache = get_permission_side_effect_cache(state=state)
        for commit in cache.issued:
            if not commit.has_pending:
                continue
            try:
                shared = cache.commits.get(commit.module) is commit
                await commit.finish(
                    commit=shared and commit.business_succeeded, reason="event_finished"
                )
                if commit.committed:
                    cache.settled.add(commit.module)
            except asyncio.CancelledError as exc:
                # Task.cancel() 不受 AnyIO 作用域保护，剩余预留仍需逐项收尾。
                cancelled = exc
            except Exception as exc:
                logger.warning(
                    f"事件结束时结算权限预留失败: {commit.module}",
                    LOGGER_COMMAND,
                    e=exc,
                )
        if cancelled is not None:
            raise cancelled


class _EventAdmission:
    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.gate = asyncio.Semaphore(EVENT_ADMISSION_LIMIT)
        self.commands = 0
        self.batch = 0
        self.started = 0.0
        self.ready = asyncio.Event()
        self.ready.set()

    async def yield_to_io(self) -> None:
        """混合突发时共用一次短暂让行，避免连续就绪的任务饿死数据库工作线程。"""
        if self.ready.is_set() and self.commands:
            now = time.perf_counter()
            if not self.batch or now - self.started >= _BURST_WINDOW:
                self.started = now
                self.batch = 0
            self.batch += 1
            if self.batch >= EVENT_ADMISSION_LIMIT:
                self.batch = 0
                self.ready.clear()
                self.loop.call_later(_IO_TICK, self.ready.set)
        if not self.ready.is_set():
            await self.ready.wait()


_event_admission: _EventAdmission | None = None


async def _admit_event(event: Event) -> Callable[[], None]:
    """普通消息占用处理名额，命令消息与非消息事件不占用

    名额在处理结束或占用满 EVENT_ADMISSION_SECONDS 秒时释放。

    参数:
        event: Event

    返回:
        Callable[[], None]: 释放名额，可重复调用
    """
    global _event_admission
    if event.get_type() != "message":
        return lambda: None
    command = bool(await get_route_context(_event_plain_text(event), None))
    loop = asyncio.get_running_loop()
    if _event_admission is None or _event_admission.loop is not loop:
        _event_admission = _EventAdmission(loop)
    admission = _event_admission
    released = False
    timer = None

    def release() -> None:
        nonlocal released
        if not released:
            released = True
            if command:
                admission.commands -= 1
            else:
                admission.gate.release()
                if timer is not None:
                    timer.cancel()

    if command:
        admission.commands += 1
    else:
        await admission.gate.acquire()
        try:
            await admission.yield_to_io()
        except asyncio.CancelledError:
            release()
            raise
        timer = loop.call_later(EVENT_ADMISSION_SECONDS, release)
    return release


@with_official_event_context
async def handle_event(bot: Bot, event: Event) -> None:
    """处理事件并登记为在途事件，关闭时等待其结束

    参数:
        bot: Bot
        event: Event
    """
    from zhenxun.services.startup import startup_coordinator

    with startup_coordinator.event_scope():
        await _handle_event(bot, event)


async def _handle_event(bot: Bot, event: Event) -> None:
    """处理事件：普通消息限时占用处理名额，按命令文本预筛 matcher，再按优先级并发执行

    参数:
        bot: Bot
        event: Event
    """
    from zhenxun.utils.platform import PlatformUtils
    from zhenxun.utils.time_utils import TimeUtils

    from .auth_hook import connection_epochs

    received_at = TimeUtils.now()
    scope = PlatformUtils.get_platform_scope(bot)
    epoch = connection_epochs.ensure(bot, scope)
    connection_epochs.observe_message(bot, event, received_at)
    _normalize_qq_self_at_message(bot, event)
    show_log = True
    log_msg = f"<m>{escape_tag(bot.type)} {escape_tag(bot.self_id)}</m> | "
    try:
        log_msg += event.get_log_string()
    except NoLogException:
        show_log = False
    if show_log:
        nb_logger.opt(colors=True).success(log_msg)

    state: dict[Any, Any] = {
        "_zx_received_at": received_at,
        "_zx_connection_epoch": (scope, epoch.connection_id if epoch else None),
    }
    dependency_cache = {}
    release = await _admit_event(event)
    async with AsyncExitStack() as stack:
        stack.callback(release)
        pre_runner = (
            fast_apply_event_preprocessors
            if nb_message._apply_event_preprocessors is _ORIG_APPLY_EVENT_PREPROCESSORS
            else nb_message._apply_event_preprocessors
        )
        if not await pre_runner(
            bot=bot,
            event=event,
            state=state,
            stack=stack,
            dependency_cache=dependency_cache,
        ):
            return
        try:
            TrieRule.get_value(bot, event, state)
        except Exception as e:
            nb_logger.opt(colors=True, exception=e).warning(
                "Error while parsing command for event"
            )
        context = await _prepare_dispatch_state(bot, event, state)
        policy_gate = _build_dispatch_policy_gate(bot, event)
        stack.push_async_callback(_release_pending_side_effects, state)
        indexed = True
        try:
            _HANDLER_ACTIVATION_INDEX.ensure_fresh(matchers)
        except Exception as exc:
            indexed = False
            logger.warning(
                "matcher 预筛索引构建失败，按适配器筛选", LOGGER_COMMAND, e=exc
            )

        break_flag = False

        def _handle_stop_propagation(_exc_group) -> None:
            nonlocal break_flag
            break_flag = True
            nb_logger.debug("Stop event propagation")

        priorities = (
            _HANDLER_ACTIVATION_INDEX.priorities
            if indexed
            else tuple(sorted(matchers.keys()))
        )
        for priority in priorities:
            if break_flag:
                break
            if show_log:
                nb_logger.debug(f"Checking for matchers in priority {priority}...")
            if not (priority_matchers := matchers.get(priority)):
                continue
            with catch(
                {
                    StopPropagation: _handle_stop_propagation,
                    Exception: nb_message._handle_exception(
                        "<r><bg #f8bbd0>Error when checking Matcher."
                        "</bg #f8bbd0></r>"
                    ),
                }
            ):
                selected = _select_matchers(
                    priority, priority_matchers, context, bot, indexed, policy_gate
                )
                if selected:
                    await _dispatch_priority(
                        selected,
                        bot,
                        event,
                        state,
                        stack,
                        dependency_cache,
                        _handle_stop_propagation,
                    )

        if show_log:
            nb_logger.debug("Checking for matchers completed")

        post_runner = (
            fast_apply_event_postprocessors
            if nb_message._apply_event_postprocessors
            is _ORIG_APPLY_EVENT_POSTPROCESSORS
            else nb_message._apply_event_postprocessors
        )
        await post_runner(bot, event, state, stack, dependency_cache)


async def install_dispatch() -> None:
    """建立路由索引并接管 NoneBot 事件分发"""
    await ensure_route_index()
    if _original_handle_events:
        return
    original = nb_message.handle_event
    # 适配器以 `from nonebot.message import handle_event` 引用分发入口
    for module in list(sys.modules.values()):
        namespace = getattr(module, "__dict__", None)
        if isinstance(namespace, dict) and namespace.get("handle_event") is original:
            _original_handle_events[module] = original
            setattr(module, "handle_event", handle_event)


def uninstall_dispatch() -> None:
    """恢复 NoneBot 原生事件分发"""
    for module, original in _original_handle_events.items():
        setattr(module, "handle_event", original)
    _original_handle_events.clear()
