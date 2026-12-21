import asyncio
import time
from typing import Any

from nonebot import on_message, on_notice
from nonebot.adapters import Bot, Event
from nonebot.plugin import PluginMetadata
from nonebot.typing import T_State
from nonebot_plugin_alconna import Reply, UniMessage, UniMsg
from nonebot_plugin_alconna.uniseg import SerializeFailed
from nonebot_plugin_apscheduler import scheduler

from zhenxun.configs.config import Config
from zhenxun.configs.utils import Command, PluginExtraData
from zhenxun.models.ai_agent_call import AIAgentCall
from zhenxun.models.ai_agent_run import AIAgentRun
from zhenxun.models.ai_knowledge_base import AIKnowledgeBase
from zhenxun.models.ai_token_usage import AITokenUsage
from zhenxun.services.ai.context.memory.storage import HISTORY_RETAIN
from zhenxun.services.ai.run.commands import LEGACY, classify_input
from zhenxun.services.ai.run.context import NoneBotDeps
from zhenxun.services.ai.run.dsh import DshRuntime
from zhenxun.services.ai.utils.runtime import ChatAddress, ContextUtils
from zhenxun.services.business_identity import official_linked_qq
from zhenxun.services.log import logger
from zhenxun.utils.manager.priority_manager import PriorityLifecycle
from zhenxun.utils.message import MessageUtils

from ._buffer import (
    AtWaiter,
    ChatBuffer,
    ChatLine,
    sender_name,
    source_message_id,
    summarize,
)
from ._data_source import MODULE, AIChatManager, is_blank, strip_slash
from ._memory import Memory
from ._proactive import PROACTIVE_KEY, Proactive
from ._reply import quote_reply, reply_to_event
from ._steal import Steal
from ._tasks import AITasks, register_task_job
from .config import CONFIGS

MESSAGE_KEY = "ai_chat_message"
"""规则补上引用后的消息在 state 中的键"""

__plugin_meta__ = PluginMetadata(
    name="AI 聊天",
    description="和 Bot 用自然语言聊天",
    usage="""
    @Bot、回复 Bot、私聊、以 / 或唤醒词开头即可聊天
    群聊全群共用当前对话，Bot 可结合近期群消息回复，也支持主动插话与长期记忆
    常用指令:
        /new [名称] - 保留旧历史，开启新对话
        /reset - 清空当前短期对话，保留长期记忆（也可发“重置对话”）
        /ls · /switch <编号> - 查看与切换历史对话
        /stop - 停止当前正在生成的回复（也可发“停止对话”）
        /sid - 查看当前会话、模型与配置状态
        /ai help - 查看完整命令列表（分组：会话 / 设置 / 记忆 / 任务）
    """.strip(),
    extra=PluginExtraData(
        author="Copaan",
        version="0.1",
        menu_type="AI",
        commands=[Command(command="停止对话"), Command(command="重置对话")],
        configs=CONFIGS,
    ).to_dict(),
)


async def _with_reply(bot: Bot, event: Event, message: UniMessage) -> UniMessage:
    """适配器把引用从消息中移到 event.reply 时（如 OneBot V11），把引用补回消息开头

    参数:
        bot: Bot
        event: 事件
        message: 消息

    返回:
        UniMessage: 带引用的消息副本，没有引用时为原消息
    """
    from nonebot.adapters.qq.event import GroupMessageCreateEvent

    if getattr(event, "reply", None) is not None and not message.has(Reply):
        try:
            message = await UniMessage(message).attach_reply(event, bot)
        except SerializeFailed:
            pass
    if isinstance(event, GroupMessageCreateEvent) and message.has(Reply):
        address = ChatAddress.resolve(bot, event)
        target = (
            ChatBuffer.reply_id(bot.self_id, address.group, event, message)
            if address and address.group
            else None
        )
        # msg_idx 不能作为工具可读取的消息 ID 暴露。
        return UniMessage(
            [
                *([Reply(target)] if target else []),
                *(s for s in message if not isinstance(s, Reply)),
            ]
        )
    return message


async def _private_blocked(bot: Bot, user_id: str) -> bool:
    """检查私聊场景下 AI 聊天插件是否被全局、账号或私聊策略禁用"""
    from types import SimpleNamespace

    from zhenxun.services.scheduler.engine import _plugin_blocked

    from ._data_source import PLUGIN_MODULE

    return bool(
        await _plugin_blocked(PLUGIN_MODULE, bot, SimpleNamespace(user_id=user_id))
    )


async def expects_direct_message(bot: Bot, event: Event, message: UniMessage) -> bool:
    """供模糊词条判断定向唤醒，不消费补问、不登记消息或触发插话。"""
    if not await AIChatManager.is_globally_enabled():
        return False
    if not ChatAddress.resolve(bot, event):
        return False
    chat, command = classify_input(bot, event, message)
    if not chat and not command:
        return False
    deps = NoneBotDeps(bot=bot, event=event)
    group = ContextUtils.extract_group_id(deps)
    user = ContextUtils.extract_user_id(deps) or ""
    if group:
        if await AIChatManager.blocked(bot, group, user, event=event):
            return False
        if AtWaiter.pending(bot.self_id, group, user):
            return True
    elif await _private_blocked(bot, user):
        return False
    return command is not None or await AIChatManager.should_reply(
        event, message, group, bot
    )


async def _rule(bot: Bot, event: Event, message: UniMsg, state: T_State) -> bool:
    if not await AIChatManager.is_globally_enabled():
        return False
    if not message or not (address := ChatAddress.resolve(bot, event)):
        return False
    if not classify_input(bot, event, message)[0]:
        return False
    deps = NoneBotDeps(bot=bot, event=event)
    group_id = ContextUtils.extract_group_id(deps)
    user_id = ContextUtils.extract_user_id(deps) or ""
    if group_id:
        if await AIChatManager.blocked(bot, group_id, user_id, event=event):
            return False
    elif await _private_blocked(bot, user_id):
        return False
    qq = None
    if address.platform == "qq_api" and address.native_user:
        qq = await official_linked_qq(address.bot_id, address.native_user)
        object.__setattr__(event, "_zx_linked_qq", qq)
    message = state[MESSAGE_KEY] = await _with_reply(bot, event, message)
    line = None
    recorded = False
    if group_id:
        line = ChatLine(
            source_message_id(event),
            user_id,
            sender_name(event, user_id),
            summarize(message),
            time.time(),
            reply_to=ChatBuffer.reply_id(bot.self_id, group_id, event, message),
            message_index=ChatBuffer.message_index(event),
            native_user=address.native_user,
            qq=qq,
        )
        recorded = ChatBuffer.record(bot.self_id, group_id, line)
        state["ai_chat_anchor"] = line.sequence
        Proactive.wake(bot, group_id)
        await Steal.observe(bot, group_id, user_id, message)
        if AtWaiter.feed(bot.self_id, group_id, user_id, message, line.message_id):
            return False
    if await AIChatManager.should_reply(event, message, group_id, bot):
        if group_id and line:
            Proactive.answered(bot, group_id)
            if event.is_tome() and is_blank(strip_slash(message)):
                AtWaiter.expect(bot.self_id, group_id, line.user_id, line.message_id)
        return True
    if not group_id or not line or not recorded:
        return False
    if Proactive.observe(bot, group_id, line):
        return False
    if (hint := await Proactive.decide(bot, group_id, line)) is not None:
        state[PROACTIVE_KEY] = hint
        return True
    return False


async def _group_recall(event: Event, state: T_State) -> bool:
    from nonebot.adapters.onebot.v11 import GroupRecallNoticeEvent
    from nonebot.adapters.qq.event import DirectMessageDeleteEvent, MessageDeleteEvent

    if isinstance(event, GroupRecallNoticeEvent):
        address = str(event.group_id), str(event.message_id)
    elif isinstance(event, MessageDeleteEvent) and not isinstance(
        event, DirectMessageDeleteEvent
    ):
        address = event.message.channel_id, event.message.id
    else:
        return False
    state["ai_chat_recall"] = address
    return True


@on_notice(rule=_group_recall, priority=1, block=False).handle()
async def _withdraw(bot: Bot, state: T_State):
    """按撤回通知作废已有的内存记录，不依赖当前插件开关缓存。"""
    group, message_id = state["ai_chat_recall"]
    from zhenxun.utils.platform import PlatformUtils

    if PlatformUtils.get_platform_scope(bot) == "qq_api":
        group = f"qq_api:{bot.self_id}:channel:{group}"
    ChatBuffer.withdraw(bot.self_id, group, message_id)
    if claim := Proactive.active(bot, group):
        if row := claim.watching.get(message_id):
            row.withdrawn = True


_chat_matcher = on_message(rule=_rule, priority=999, block=False)


async def _control_rule(
    bot: Bot, event: Event, message: UniMsg, state: T_State
) -> bool:
    if not await AIChatManager.is_globally_enabled():
        return False
    _, value = classify_input(bot, event, message)
    if value is None:
        return False
    deps = NoneBotDeps(bot=bot, event=event)
    group_id = ContextUtils.extract_group_id(deps)
    user_id = ContextUtils.extract_user_id(deps) or ""
    if group_id:
        if await AIChatManager.blocked(bot, group_id, user_id, event=event):
            return False
    elif await _private_blocked(bot, user_id):
        return False
    state["ai_control_command"] = value
    head = message.extract_plain_text().strip().split(maxsplit=1)[0]
    state["ai_control_quiet"] = head.removeprefix("/") not in LEGACY
    return True


_control_matcher = on_message(rule=_control_rule, priority=98, block=True)


@_control_matcher.handle()
async def _control(bot: Bot, event: Event, state: T_State):
    from ._commands import CommandDenied, execute

    address = ChatAddress.resolve(bot, event)
    if not address:
        return
    group_id = address.group
    try:
        result = await execute(bot, event, state["ai_control_command"])
    except CommandDenied as error:
        if state.get("ai_control_quiet") and group_id and not event.is_tome():
            await _control_matcher.finish()
        result = str(error)
    except ValueError as error:
        result = str(error)
    except asyncio.CancelledError:
        raise
    except Exception as error:
        logger.warning(f"AI 控制命令未完成: {type(error).__name__}", "ai_chat")
        result = "操作未完成；没有发送给模型。请刷新状态后重试，详细原因见管理日志。"
    if address.platform == "qq_api":
        await reply_to_event(bot, event, UniMessage.text(result), expected=address)
        return
    await MessageUtils.build_message(UniMessage.text(result)).finish(
        reply_to=quote_reply(group_id)
    )


@Bot.on_called_api
async def _record_bot_send(
    bot: Bot, exception: Exception | None, api: str, data: dict[str, Any], result: Any
):
    if exception is not None or not AIChatManager.globally_enabled():
        return
    if api == "post_group_messages" and (openid := data.get("group_openid")):
        group_id = f"qq_api:{bot.self_id}:group:{openid}"
        data = {"group_id": group_id, "message": data.get("content") or ""}
    elif api not in ("send_msg", "send_group_msg"):
        return
    group_id = data.get("group_id")
    if group_id and await AIChatManager.blocked(bot, str(group_id), None):
        return
    ChatBuffer.record_bot_send(bot.self_id, data, result)


@_chat_matcher.handle()
async def _(bot: Bot, event: Event, message: UniMsg, state: T_State):
    await AIChatManager.chat(
        bot,
        event,
        state.get(MESSAGE_KEY, message),
        proactive=state.get(PROACTIVE_KEY),
        input_anchor=state.get("ai_chat_anchor"),
    )


register_task_job()
if Memory.cursors not in HISTORY_RETAIN:
    HISTORY_RETAIN.append(Memory.cursors)


_runtime_lock = asyncio.Lock()


async def _start_ai_runtime_locked(*, context: Any = None) -> None:
    """在持有运行锁的情况下启动内置 AI 运行时与后台同步组件"""
    from zhenxun.services.ai.run.dsh_connection import DshConnection
    from zhenxun.services.ai.run.dsh_sdk import SdkClient
    from zhenxun.services.ai.run.session import session_manager

    from . import _kb_sources

    SdkClient.start_lifecycle()
    await session_manager.start()
    DshConnection.start(context=context)
    await _kb_sources.start()


async def start_ai_runtime(*, context: Any = None) -> None:
    """启动内置 AI 运行时与后台同步组件（可重复调用）"""
    async with _runtime_lock:
        await _start_ai_runtime_locked(context=context)


async def _stop_ai_runtime_locked(*, shutdown: bool = False) -> None:
    """在持有运行锁的情况下停止内置 AI 全部运行中对话、后台任务与 DSH/SDK 宿主"""
    from zhenxun.services.ai.run.dsh_connection import DshConnection
    from zhenxun.services.ai.run.dsh_sdk import SdkClient
    from zhenxun.services.ai.run.session import session_manager
    from zhenxun.services.lifecycle.deadline import remaining_timeout

    from . import _kb_sources

    SdkClient.begin_shutdown()
    try:
        if shutdown:
            drain_budget = max(0.01, min(6.0, remaining_timeout(12.0) - 4.0))
            await asyncio.wait_for(session_manager.shutdown(), drain_budget)
        else:
            ids = [
                run_id
                for run_id, (ctx, _) in list(session_manager.runs.items())
                if ctx.run.source in {"qq", "interject", "task", "webui"}
                and not ctx.run.parent_run_id
            ]
            if ids:
                await asyncio.gather(
                    *(session_manager.stop(run_id) for run_id in ids),
                    return_exceptions=True,
                )
    except asyncio.TimeoutError:
        logger.warning("AI 运行排空超时，继续执行资源收尾。", MODULE)
    finally:
        for wait in list(AtWaiter._futures.values()):
            if not wait.future.done():
                wait.future.cancel()
        AtWaiter._futures.clear()
        # 阶段 1：停止知识同步、记忆整理与残留 DSH/SDK 轮次（需回调与宿主仍在线）
        phase1 = await asyncio.gather(
            _kb_sources.stop(),
            Memory.stop(shutdown=shutdown),
            DshRuntime.close(),
            return_exceptions=True,
        )
        for component, result in zip(("知识库同步", "记忆", "DSH 转发"), phase1):
            if isinstance(result, BaseException):
                logger.warning(
                    f"{component}停止待核验：{type(result).__name__}", MODULE
                )
        # 阶段 2：所有轮次 detach 完毕后再关闭回调服务并排空空闲 SDK 宿主
        phase2 = await asyncio.gather(
            DshConnection.close(),
            SdkClient.shutdown(),
            return_exceptions=True,
        )
        for component, result in zip(("DSH 回调", "SDK 宿主"), phase2):
            if isinstance(result, BaseException):
                logger.warning(
                    f"{component}停止待核验：{type(result).__name__}", MODULE
                )


async def stop_ai_runtime(*, shutdown: bool = False) -> None:
    """停止内置 AI 全部运行中对话、后台任务与 DSH/SDK 宿主

    参数:
        shutdown: True 表示进程关闭收尾，False 表示运行时全局开关停用
    """
    async with _runtime_lock:
        await _stop_ai_runtime_locked(shutdown=shutdown)


async def sync_ai_runtime(enabled: bool | None = None) -> None:
    """响应内置 AI 全局总开关变更，按最新状态同步启停运行时"""
    async with _runtime_lock:
        target = (
            await AIChatManager.is_globally_enabled()
            if enabled is None
            else bool(enabled)
        )
        if target:
            await _start_ai_runtime_locked()
        else:
            await _stop_ai_runtime_locked(shutdown=False)


@PriorityLifecycle.on_startup(
    priority=89,
    stage="runtime",
    component_id="runtime:ai_chat_runs",
    depends_on=("management:database", "runtime:plugin_policy_reconcile"),
    failure_policy="degrade",
    pass_context=True,
)
async def _start_ai_runs(context):
    from tortoise.exceptions import IntegrityError

    from zhenxun.services.ai.run.dsh import DSH_PATH
    from zhenxun.services.ai.run.dsh_session import DshBindings

    from ._runner import agent_runner, dsh_settings

    try:
        await DshBindings.import_legacy(
            DSH_PATH,
            dsh_settings().transport if agent_runner() == "dsh" else None,
        )
    except (OSError, ValueError, IntegrityError) as error:
        logger.warning(f"DSH 旧版会话映射未导入：{error}", MODULE)
    from ._sessions import ConversationConflict, Conversations

    try:
        if moved := await Conversations.import_legacy_agents():
            logger.info(f"旧版个人 Agent 对话已并入共享 Agent：{moved} 个", MODULE)
    except ConversationConflict as error:
        logger.warning(f"旧版个人 Agent 对话未并入：{error}", MODULE)
    if await AIChatManager.is_globally_enabled():
        await start_ai_runtime(context=context)
    else:
        logger.info("内置 AI 全局开关处于关闭状态，跳过启动 AI 运行时。", MODULE)


@PriorityLifecycle.on_startup(
    priority=90,
    stage="warmup",
    timeout=60,
    component_id="warmup:ai_chat_persona_upgrade",
    depends_on=("runtime:ai_chat_runs",),
    failure_policy="degrade",
)
async def _():
    Proactive.upgrade_config()
    await AITasks.upgrade_options()
    await AIChatManager.upgrade_personas()
    if not await AIChatManager.is_globally_enabled():
        return
    if Config.get_config(MODULE, "MEMORY_MODE", "off") != "off" or (
        await AIKnowledgeBase.exists()
    ):
        import jieba

        await asyncio.to_thread(jieba.initialize)


@PriorityLifecycle.on_shutdown(
    priority=60, timeout=15, component_id="runtime:ai_chat_runs"
)
async def _():
    await stop_ai_runtime(shutdown=True)


@scheduler.scheduled_job("cron", hour=4, minute=50, id="ai_chat_token_cleanup")
async def _():
    from zhenxun.services.scheduler.lifecycle import core_task_run

    async with core_task_run("ai_usage_cleanup") as run:
        run["failed"] = 0
        for name, cleanup in (
            ("token_usage", AITokenUsage.cleanup),
            ("agent_calls", AIAgentCall.cleanup),
            ("agent_runs", AIAgentRun.cleanup),
            ("memory_archived", Memory.decay),
        ):
            try:
                count = await cleanup()
                run[name] = count
                run["processed"] += count
            except Exception as error:
                run["failed"] += 1
                logger.error(f"AI 定时清理失败: {name}", MODULE, e=error)


@scheduler.scheduled_job(
    "interval", seconds=600, id="ai_chat_memory_retry", max_instances=1
)
async def _memory_tick():
    """补处理空闲尾段和需要重试的记忆区段。"""
    if not await AIChatManager.is_globally_enabled():
        return
    await Memory.tick()


@scheduler.scheduled_job(
    "interval", minutes=1, id="ai_knowledge_sync", max_instances=1, coalesce=True
)
async def _knowledge_tick():
    """在资料预算内唤起到期来源。"""
    if not await AIChatManager.is_globally_enabled():
        return
    from ._kb_sources import tick

    await tick()
