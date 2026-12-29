from __future__ import annotations

from collections.abc import Callable
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager, suppress
from datetime import datetime
from functools import partial
import sys
from typing import Any, cast

import anyio
from exceptiongroup import catch

if sys.version_info < (3, 11):
    from exceptiongroup import BaseExceptionGroup
from nonebot.adapters import Bot, Event
from nonebot.compat import ModelField, PydanticUndefined
from nonebot.dependencies import Dependent, Param
from nonebot.dependencies.utils import check_field_type
from nonebot.exception import (
    IgnoredException,
    SkippedException,
    StopPropagation,
)
from nonebot.internal.params import (
    ArgParam,
    BotParam,
    DefaultParam,
    DependencyCache,
    DependParam,
    EventParam,
    ExceptionParam,
    MatcherParam,
    StateParam,
)
from nonebot.log import logger as nb_logger
from nonebot.matcher import Matcher
import nonebot.message as nb_message
from nonebot.rule import (
    CommandRule,
    EndswithRule,
    FullmatchRule,
    IsTypeRule,
    KeywordsRule,
    RegexRule,
    StartswithRule,
    ToMeRule,
)
from nonebot.utils import (
    escape_tag,
    flatten_exception_group,
    is_async_gen_callable,
    is_coroutine_callable,
    is_gen_callable,
    run_coro_with_catch,
    run_coro_with_shield,
    run_sync,
    run_sync_ctx_manager,
)

from .context import finish_matcher_reservations

# NoneBot 内置纯内存参数类型，可在当前协程直接完成检查与取值
_SYNC_PARAM_TYPES = (
    BotParam,
    EventParam,
    StateParam,
    MatcherParam,
    ArgParam,
    ExceptionParam,
    DefaultParam,
)

# 返回 False 时无副作用的内置规则，多规则组合时优先短路
_PURE_SHORT_CIRCUIT_RULES = (
    ToMeRule,
    IsTypeRule,
    FullmatchRule,
    StartswithRule,
    EndswithRule,
    KeywordsRule,
    CommandRule,
    RegexRule,
)

_BASE_CHECK_PERM_FUNC = Matcher.check_perm.__func__
_BASE_CHECK_RULE_FUNC = Matcher.check_rule.__func__


def _make_ignored_handler(
    msg: str,
) -> Callable[[BaseExceptionGroup[IgnoredException]], None]:
    """构建 IgnoredException 异常组日志回调，取消日志统一记为 DEBUG 避免刷屏"""

    def _handle(_exc_group: BaseExceptionGroup[IgnoredException]) -> None:
        nb_logger.opt(colors=True).debug(msg)

    return _handle


def _make_exception_handler(
    msg: str,
) -> Callable[[BaseExceptionGroup[Exception]], None]:
    """构建 Exception 异常组日志回调，兼容上游内部钩子调整"""
    factory = getattr(nb_message, "_handle_exception", None)
    if callable(factory):
        return cast(Callable[[BaseExceptionGroup[Exception]], None], factory(msg))

    def _handle(exc_group: BaseExceptionGroup[Exception]) -> None:
        for exc in flatten_exception_group(exc_group):
            nb_logger.opt(colors=True, exception=exc).error(msg)

    return _handle


def _fast_check_field(field: ModelField, value: Any, validate: bool) -> Any:
    """校验字段类型并返回目标参数值

    参数:
        field: 参数模型字段
        value: 待校验参数值
        validate: 是否返回校验转换后的值

    返回:
        Any: 注入给目标函数的参数值
    """
    if not validate:
        ann = field.annotation
        if ann is Any or (type(ann) is type and isinstance(value, ann)):
            return value
    validated = check_field_type(field, value)
    return validated if validate else value


def _check_sync_param(param: Param, kwargs: dict[str, Any]) -> None:
    """同步执行内置纯内存参数的前置类型检查"""
    ptype = type(param)
    if ptype is BotParam:
        checker = param.checker  # type: ignore[attr-defined]
        if checker is not None:
            bot = kwargs["bot"]
            ann = checker.annotation
            if not (type(ann) is type and isinstance(bot, ann)):
                check_field_type(checker, bot)
    elif ptype is EventParam:
        checker = param.checker  # type: ignore[attr-defined]
        if checker is not None:
            event = kwargs["event"]
            ann = checker.annotation
            if not (type(ann) is type and isinstance(event, ann)):
                check_field_type(checker, event)
    elif ptype is MatcherParam:
        checker = param.checker  # type: ignore[attr-defined]
        if checker is not None:
            matcher = kwargs["matcher"]
            ann = checker.annotation
            if not (type(ann) is type and isinstance(matcher, ann)):
                check_field_type(checker, matcher)


def _solve_sync_param(param: Param, kwargs: dict[str, Any]) -> Any:
    """同步读取内置纯内存参数的值"""
    ptype = type(param)
    if ptype is EventParam:
        return kwargs["event"]
    if ptype is BotParam:
        return kwargs["bot"]
    if ptype is StateParam:
        return kwargs["state"]
    if ptype is MatcherParam:
        return kwargs["matcher"]
    if ptype is DefaultParam:
        return PydanticUndefined
    if ptype is ExceptionParam:
        return kwargs.get("exception")
    if ptype is ArgParam:
        matcher = kwargs["matcher"]
        arg_type = param.type  # type: ignore[attr-defined]
        if arg_type == "message":
            return param._solve_message(matcher)  # type: ignore[attr-defined]
        if arg_type == "str":
            return param._solve_str(matcher)  # type: ignore[attr-defined]
        if arg_type == "plaintext":
            return param._solve_plaintext(matcher)  # type: ignore[attr-defined]
        if arg_type == "prompt":
            return param._solve_prompt(matcher)  # type: ignore[attr-defined]
        raise ValueError(f"Unknown Arg type: {arg_type}")
    raise TypeError(f"Unsupported sync param: {ptype}")


async def _fast_check_dependent(dep: Dependent[Any], kwargs: dict[str, Any]) -> None:
    """执行依赖前置检查，纯内存参数同步完成，多异步参数保持并发"""
    if dep.parameterless:
        async_checks: list[Param] = []
        for param in dep.parameterless:
            if type(param) in _SYNC_PARAM_TYPES:
                _check_sync_param(param, kwargs)
            else:
                async_checks.append(param)
        if len(async_checks) == 1:
            param = async_checks[0]
            if type(param) is DependParam:
                await _fast_check_dependent(param.dependent, kwargs)
            else:
                await param._check(**kwargs)
        elif len(async_checks) > 1:
            async with anyio.create_task_group() as tg:
                for param in async_checks:
                    if type(param) is DependParam:
                        tg.start_soon(_fast_check_dependent, param.dependent, kwargs)
                    else:
                        tg.start_soon(partial(param._check, **kwargs))

    if dep.params:
        async_params: list[Param] = []
        for field in dep.params:
            param = cast(Param, field.field_info)
            if type(param) in _SYNC_PARAM_TYPES:
                _check_sync_param(param, kwargs)
            else:
                async_params.append(param)
        if len(async_params) == 1:
            param = async_params[0]
            if type(param) is DependParam:
                await _fast_check_dependent(param.dependent, kwargs)
            else:
                await param._check(**kwargs)
        elif len(async_params) > 1:
            async with anyio.create_task_group() as tg:
                for param in async_params:
                    if type(param) is DependParam:
                        tg.start_soon(_fast_check_dependent, param.dependent, kwargs)
                    else:
                        tg.start_soon(partial(param._check, **kwargs))


async def _fast_solve_depend_param(param: DependParam, kwargs: dict[str, Any]) -> Any:
    """递归求解子依赖并复用事件级依赖缓存与上下文栈"""
    use_cache: bool = param.use_cache
    dependency_cache = kwargs.get("dependency_cache")
    if dependency_cache is None:
        dependency_cache = {}
    stack: AsyncExitStack | None = kwargs.get("stack")

    sub_dependent = param.dependent
    call = cast(Callable[..., Any], sub_dependent.call)

    exc: BaseExceptionGroup[SkippedException] | None = None

    def _handle_skipped(exc_group: BaseExceptionGroup[SkippedException]) -> None:
        nonlocal exc
        exc = exc_group

    sub_kwargs = dict(kwargs)
    sub_kwargs["dependency_cache"] = dependency_cache

    with catch({SkippedException: _handle_skipped}):
        sub_values = await _fast_solve_dependent(sub_dependent, sub_kwargs)

    if exc is not None:
        raise exc

    if use_cache and call in dependency_cache:
        return await dependency_cache[call].wait()

    if is_gen_callable(call) or is_async_gen_callable(call):
        assert isinstance(
            stack, AsyncExitStack
        ), "Generator dependency should be called in context"
        if is_gen_callable(call):
            cm = run_sync_ctx_manager(contextmanager(call)(**sub_values))
        else:
            cm = asynccontextmanager(call)(**sub_values)
        target = stack.enter_async_context(cm)
    elif is_coroutine_callable(call):
        target = call(**sub_values)
    else:
        target = run_sync(call)(**sub_values)

    dependency_cache[call] = cache = DependencyCache()
    try:
        result = await target
    except Exception as e:
        cache.set_exception(e)
        raise
    except BaseException as e:
        cache.set_exception(e)
        dependency_cache.pop(call, None)
        raise
    else:
        cache.set_result(result)
        return result


async def _fast_solve_field(field: ModelField, kwargs: dict[str, Any]) -> Any:
    """求解单个异步或自定义依赖参数字段"""
    param = cast(Param, field.field_info)
    if isinstance(param, DependParam):
        value = await _fast_solve_depend_param(param, kwargs)
    else:
        value = await param._solve(**kwargs)
    if value is PydanticUndefined:
        value = field.get_default()
    return _fast_check_field(field, value, param.validate)


async def _fast_solve_dependent(
    dep: Dependent[Any], kwargs: dict[str, Any]
) -> dict[str, Any]:
    """求解依赖函数的所有参数值，纯内存与单异步参数避免创建 TaskGroup"""
    for param in dep.parameterless:
        if type(param) in _SYNC_PARAM_TYPES:
            _solve_sync_param(param, kwargs)
        elif isinstance(param, DependParam):
            await _fast_solve_depend_param(param, kwargs)
        else:
            await param._solve(**kwargs)

    result: dict[str, Any] = {}
    if not dep.params:
        return result

    async_fields: list[ModelField] = []
    for field in dep.params:
        param = cast(Param, field.field_info)
        if type(param) in _SYNC_PARAM_TYPES:
            value = _solve_sync_param(param, kwargs)
            if value is PydanticUndefined:
                value = field.get_default()
            result[field.name] = _fast_check_field(field, value, param.validate)
        else:
            async_fields.append(field)

    if len(async_fields) == 1:
        field = async_fields[0]
        result[field.name] = await run_coro_with_shield(
            _fast_solve_field(field, kwargs)
        )
    elif len(async_fields) > 1:

        async def _solve_one(f: ModelField) -> None:
            result[f.name] = await _fast_solve_field(f, kwargs)

        async with anyio.create_task_group() as tg:
            for field in async_fields:
                tg.start_soon(run_coro_with_shield, _solve_one(field))

    return result


async def fast_eval_dependent(dep: Dependent[Any], **kwargs: Any) -> Any:
    """执行单个 Dependent 调用，保持与 NoneBot 依赖注入一致的跳过与同步语义

    参数:
        dep: NoneBot Dependent 容器
        **kwargs: 注入上下文参数

    返回:
        Any: 目标可调用对象返回值
    """
    exception: BaseExceptionGroup[SkippedException] | None = None

    def _handle_skipped(exc_group: BaseExceptionGroup[SkippedException]) -> None:
        nonlocal exception
        exception = exc_group
        excs = list(flatten_exception_group(exc_group))
        nb_logger.trace(f"{dep} skipped due to {excs}")

    with catch({SkippedException: _handle_skipped}):
        await _fast_check_dependent(dep, kwargs)
        values = await _fast_solve_dependent(dep, kwargs)
        if is_coroutine_callable(dep.call):
            return await cast(Callable[..., Any], dep.call)(**values)
        return await run_sync(cast(Callable[..., Any], dep.call))(**values)

    raise exception  # type: ignore[misc]


async def fast_eval_permission(
    perm: Any,
    bot: Bot,
    event: Event,
    stack: AsyncExitStack | None = None,
    dependency_cache: dict[Any, Any] | None = None,
) -> bool:
    """评估 Matcher 权限，单检查器直接求值，多检查器并发 OR 求值

    参数:
        perm: Matcher.permission 对象
        bot: Bot
        event: Event
        stack: 异步上下文栈
        dependency_cache: 依赖缓存

    返回:
        bool: 是否满足权限
    """
    checkers = perm.checkers
    if not checkers:
        return True

    if len(checkers) == 1:
        checker = next(iter(checkers))
        passed = False
        with catch({SkippedException: lambda _eg: None}):
            passed = bool(
                await fast_eval_dependent(
                    checker,
                    bot=bot,
                    event=event,
                    stack=stack,
                    dependency_cache=dependency_cache,
                )
            )
        return passed

    result = False

    async def _run_checker(checker: Dependent[bool]) -> None:
        nonlocal result
        is_passed = await run_coro_with_catch(
            fast_eval_dependent(
                checker,
                bot=bot,
                event=event,
                stack=stack,
                dependency_cache=dependency_cache,
            ),
            (SkippedException,),
            False,
        )
        result |= bool(is_passed)

    async with anyio.create_task_group() as tg:
        for checker in checkers:
            tg.start_soon(_run_checker, checker)

    return result


async def fast_eval_rule(
    rule: Any,
    bot: Bot,
    event: Event,
    state: dict[Any, Any],
    stack: AsyncExitStack | None = None,
    dependency_cache: dict[Any, Any] | None = None,
) -> bool:
    """评估 Matcher 规则，单检查器直接求值，多检查器先短路无副作用内置规则

    参数:
        rule: Matcher.rule 对象
        bot: Bot
        event: Event
        state: 事件状态字典
        stack: 异步上下文栈
        dependency_cache: 依赖缓存

    返回:
        bool: 是否命中规则
    """
    checkers = rule.checkers
    if not checkers:
        return True

    if len(checkers) == 1:
        checker = next(iter(checkers))
        passed = False
        with catch({SkippedException: lambda _eg: None}):
            passed = bool(
                await fast_eval_dependent(
                    checker,
                    bot=bot,
                    event=event,
                    state=state,
                    stack=stack,
                    dependency_cache=dependency_cache,
                )
            )
        return passed

    pure_checkers: list[Dependent[bool]] = []
    other_checkers: list[Dependent[bool]] = []
    for checker in checkers:
        if isinstance(checker.call, _PURE_SHORT_CIRCUIT_RULES):
            pure_checkers.append(checker)
        else:
            other_checkers.append(checker)

    for checker in pure_checkers:
        passed = False
        with catch({SkippedException: lambda _eg: None}):
            passed = bool(
                await fast_eval_dependent(
                    checker,
                    bot=bot,
                    event=event,
                    state=state,
                    stack=stack,
                    dependency_cache=dependency_cache,
                )
            )
        if not passed:
            return False

    if not other_checkers:
        return True

    if len(other_checkers) == 1:
        passed = False
        with catch({SkippedException: lambda _eg: None}):
            passed = bool(
                await fast_eval_dependent(
                    other_checkers[0],
                    bot=bot,
                    event=event,
                    state=state,
                    stack=stack,
                    dependency_cache=dependency_cache,
                )
            )
        return passed

    result = True

    def _handle_skipped(_exc_group: BaseExceptionGroup[SkippedException]) -> None:
        nonlocal result
        result = False

    async def _run_checker(checker: Dependent[bool]) -> None:
        nonlocal result
        is_passed = await fast_eval_dependent(
            checker,
            bot=bot,
            event=event,
            state=state,
            stack=stack,
            dependency_cache=dependency_cache,
        )
        result &= bool(is_passed)

    with catch({SkippedException: _handle_skipped}):
        async with anyio.create_task_group() as tg:
            for checker in other_checkers:
                tg.start_soon(_run_checker, checker)

    return result


async def fast_apply_event_preprocessors(
    bot: Bot,
    event: Event,
    state: dict[Any, Any],
    stack: AsyncExitStack | None = None,
    dependency_cache: dict[Any, Any] | None = None,
    show_log: bool = True,
) -> bool:
    """运行所有事件预处理钩子

    参数:
        bot: Bot
        event: Event
        state: 事件状态
        stack: 异步上下文栈
        dependency_cache: 依赖缓存
        show_log: 是否输出调试日志

    返回:
        bool: 是否继续处理事件
    """
    procs = nb_message._event_preprocessors
    if not procs:
        return True
    if show_log:
        nb_logger.debug("Running PreProcessors...")

    with catch(
        {
            IgnoredException: _make_ignored_handler(
                f"Event {escape_tag(event.get_event_name())} is <b>ignored</b>"
            ),
            Exception: _make_exception_handler(
                "<r><bg #f8bbd0>Error when running EventPreProcessors. "
                "Event ignored!</bg #f8bbd0></r>"
            ),
        }
    ):
        if len(procs) == 1:
            proc = next(iter(procs))
            await run_coro_with_catch(
                fast_eval_dependent(
                    proc,
                    bot=bot,
                    event=event,
                    state=state,
                    stack=stack,
                    dependency_cache=dependency_cache,
                ),
                (SkippedException,),
            )
        else:
            async with anyio.create_task_group() as tg:
                for proc in procs:
                    tg.start_soon(
                        run_coro_with_catch,
                        fast_eval_dependent(
                            proc,
                            bot=bot,
                            event=event,
                            state=state,
                            stack=stack,
                            dependency_cache=dependency_cache,
                        ),
                        (SkippedException,),
                    )
        return True
    return False


async def fast_apply_event_postprocessors(
    bot: Bot,
    event: Event,
    state: dict[Any, Any],
    stack: AsyncExitStack | None = None,
    dependency_cache: dict[Any, Any] | None = None,
    show_log: bool = True,
) -> None:
    """运行所有事件后处理钩子

    参数:
        bot: Bot
        event: Event
        state: 事件状态
        stack: 异步上下文栈
        dependency_cache: 依赖缓存
        show_log: 是否输出调试日志
    """
    procs = nb_message._event_postprocessors
    if not procs:
        return
    if show_log:
        nb_logger.debug("Running PostProcessors...")
    with catch(
        {
            Exception: _make_exception_handler(
                "<r><bg #f8bbd0>Error when running EventPostProcessors</bg #f8bbd0></r>"
            )
        }
    ):
        if len(procs) == 1:
            proc = next(iter(procs))
            await run_coro_with_catch(
                fast_eval_dependent(
                    proc,
                    bot=bot,
                    event=event,
                    state=state,
                    stack=stack,
                    dependency_cache=dependency_cache,
                ),
                (SkippedException,),
            )
        else:
            async with anyio.create_task_group() as tg:
                for proc in procs:
                    tg.start_soon(
                        run_coro_with_catch,
                        fast_eval_dependent(
                            proc,
                            bot=bot,
                            event=event,
                            state=state,
                            stack=stack,
                            dependency_cache=dependency_cache,
                        ),
                        (SkippedException,),
                    )


async def fast_apply_run_preprocessors(
    bot: Bot,
    event: Event,
    state: dict[Any, Any],
    matcher: Matcher,
    stack: AsyncExitStack | None = None,
    dependency_cache: dict[Any, Any] | None = None,
) -> bool:
    """运行所有事件响应器运行前处理钩子

    参数:
        bot: Bot
        event: Event
        state: 事件状态
        matcher: Matcher 实例
        stack: 异步上下文栈
        dependency_cache: 依赖缓存

    返回:
        bool: 是否继续执行该响应器
    """
    procs = nb_message._run_preprocessors
    if not procs:
        return True

    with (
        matcher.ensure_context(bot, event),
        catch(
            {
                IgnoredException: _make_ignored_handler(
                    f"{matcher} running is <b>cancelled</b>"
                ),
                Exception: _make_exception_handler(
                    "<r><bg #f8bbd0>Error when running RunPreProcessors. "
                    "Running cancelled!</bg #f8bbd0></r>"
                ),
            }
        ),
    ):
        if len(procs) == 1:
            proc = next(iter(procs))
            await run_coro_with_catch(
                fast_eval_dependent(
                    proc,
                    matcher=matcher,
                    bot=bot,
                    event=event,
                    state=state,
                    stack=stack,
                    dependency_cache=dependency_cache,
                ),
                (SkippedException,),
            )
        else:
            async with anyio.create_task_group() as tg:
                for proc in procs:
                    tg.start_soon(
                        run_coro_with_catch,
                        fast_eval_dependent(
                            proc,
                            matcher=matcher,
                            bot=bot,
                            event=event,
                            state=state,
                            stack=stack,
                            dependency_cache=dependency_cache,
                        ),
                        (SkippedException,),
                    )
        return True
    return False


async def fast_apply_run_postprocessors(
    bot: Bot,
    event: Event,
    matcher: Matcher,
    exception: Exception | None = None,
    stack: AsyncExitStack | None = None,
    dependency_cache: dict[Any, Any] | None = None,
) -> None:
    """运行所有事件响应器运行后处理钩子

    参数:
        bot: Bot
        event: Event
        matcher: Matcher 实例
        exception: 响应器运行期间抛出的异常
        stack: 异步上下文栈
        dependency_cache: 依赖缓存
    """
    procs = nb_message._run_postprocessors
    if not procs:
        return

    with (
        matcher.ensure_context(bot, event),
        catch(
            {
                Exception: _make_exception_handler(
                    "<r><bg #f8bbd0>Error when running RunPostProcessors"
                    "</bg #f8bbd0></r>"
                )
            }
        ),
    ):
        if len(procs) == 1:
            proc = next(iter(procs))
            await run_coro_with_catch(
                fast_eval_dependent(
                    proc,
                    matcher=matcher,
                    exception=exception,
                    bot=bot,
                    event=event,
                    state=matcher.state,
                    stack=stack,
                    dependency_cache=dependency_cache,
                ),
                (SkippedException,),
            )
        else:
            async with anyio.create_task_group() as tg:
                for proc in procs:
                    tg.start_soon(
                        run_coro_with_catch,
                        fast_eval_dependent(
                            proc,
                            matcher=matcher,
                            exception=exception,
                            bot=bot,
                            event=event,
                            state=matcher.state,
                            stack=stack,
                            dependency_cache=dependency_cache,
                        ),
                        (SkippedException,),
                    )


async def fast_check_and_run_matcher(
    matcher_cls: type[Matcher],
    bot: Bot,
    event: Event,
    state: dict[Any, Any],
    stack: AsyncExitStack | None = None,
    dependency_cache: dict[Any, Any] | None = None,
) -> None:
    """检查并运行事件响应器，权限、规则与前后置钩子走快路径求值

    参数:
        matcher_cls: 事件响应器类
        bot: Bot
        event: Event
        state: 事件状态
        stack: 异步上下文栈
        dependency_cache: 依赖缓存
    """
    if matcher_cls.expire_time and datetime.now() > matcher_cls.expire_time:
        with suppress(Exception):
            matcher_cls.destroy()
        return

    event_type = event.get_type()

    try:
        if matcher_cls.check_perm.__func__ is _BASE_CHECK_PERM_FUNC:
            perm_ok = event_type == (
                matcher_cls.type or event_type
            ) and await fast_eval_permission(
                matcher_cls.permission, bot, event, stack, dependency_cache
            )
        else:
            perm_ok = await matcher_cls.check_perm(bot, event, stack, dependency_cache)
        if not perm_ok:
            nb_logger.trace(f"Permission conditions not met for {matcher_cls}")
            return
    except Exception as e:
        nb_logger.opt(colors=True, exception=e).error(
            "<r><bg #f8bbd0>Permission check failed for "
            f"{matcher_cls}.</bg #f8bbd0></r>"
        )
        return

    try:
        if matcher_cls.check_rule.__func__ is _BASE_CHECK_RULE_FUNC:
            rule_ok = event_type == (
                matcher_cls.type or event_type
            ) and await fast_eval_rule(
                matcher_cls.rule, bot, event, state, stack, dependency_cache
            )
        else:
            rule_ok = await matcher_cls.check_rule(
                bot, event, state, stack, dependency_cache
            )
        if not rule_ok:
            nb_logger.trace(f"Rule conditions not met for {matcher_cls}")
            return
    except Exception as e:
        nb_logger.opt(colors=True, exception=e).error(
            f"<r><bg #f8bbd0>Rule check failed for {matcher_cls}.</bg #f8bbd0></r>"
        )
        return

    nb_logger.debug(f"Event will be handled by {matcher_cls}")
    if matcher_cls.temp:
        with suppress(Exception):
            matcher_cls.destroy()

    matcher = matcher_cls()
    if not await fast_apply_run_preprocessors(
        bot=bot,
        event=event,
        state=state,
        matcher=matcher,
        stack=stack,
        dependency_cache=dependency_cache,
    ):
        return

    # 预扣登记期间收到的取消应在进入业务前生效。
    await anyio.lowlevel.checkpoint_if_cancelled()
    exception = None
    nb_logger.debug(f"Running {matcher}")
    try:
        await matcher.run(bot, event, state, stack, dependency_cache)
    except Exception as e:
        nb_logger.opt(colors=True, exception=e).error(
            f"<r><bg #f8bbd0>Running {matcher} failed.</bg #f8bbd0></r>"
        )
        exception = e

    # 先按业务结果结算，不能让其他后处理器的失败或取消改变本次扣费。
    await finish_matcher_reservations(matcher, state, exception)
    await anyio.lowlevel.checkpoint_if_cancelled()
    await fast_apply_run_postprocessors(
        bot=bot,
        event=event,
        matcher=matcher,
        exception=exception,
        stack=stack,
        dependency_cache=dependency_cache,
    )

    if matcher.block:
        raise StopPropagation
