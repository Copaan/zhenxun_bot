import asyncio
import time
from typing import Any

from nonebot import on_message, on_notice
from nonebot.adapters import Bot, Event
from nonebot.plugin import PluginMetadata
from nonebot.typing import T_State
from nonebot_plugin_alconna import Alconna, Reply, UniMessage, UniMsg, on_alconna
from nonebot_plugin_alconna.uniseg import SerializeFailed
from nonebot_plugin_apscheduler import scheduler

from zhenxun.configs.config import Config
from zhenxun.configs.utils import Command, PluginExtraData
from zhenxun.models.ai_agent_call import AIAgentCall
from zhenxun.models.ai_agent_run import AIAgentRun
from zhenxun.models.ai_knowledge_base import AIKnowledgeBase
from zhenxun.models.ai_token_usage import AITokenUsage
from zhenxun.services.ai.context.memory.storage import HISTORY_RETAIN
from zhenxun.services.ai.run.context import NoneBotDeps
from zhenxun.services.ai.run.dsh import DshRuntime
from zhenxun.services.ai.utils.runtime import ChatAddress, ContextUtils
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
    @Bot、回复 Bot 的消息、私聊、以 / 或唤醒词开头即可聊天
    群聊中全群共用当前选中的对话，Bot 能看到上次发言之后群里的新消息
    只 @ Bot 不说话时，Bot 会等你 15 秒内的下一条消息一起回复
    群聊中可按概率或由监听模型判断后主动插话，也能自动收集群里的表情包
    开启长期记忆后会把聊天整理成记忆，之后聊到相关内容时想起来
    指令:
        停止对话 / /停止对话: 中止自己发起的对话
        重置对话 / /重置对话: 清空当前群或私聊的对话记忆（群聊限群管理员）
        /ai help: 查看会话、模型、人设、记忆、计划和 DSH 控制命令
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


async def expects_direct_message(bot: Bot, event: Event, message: UniMessage) -> bool:
    """供模糊词条判断定向唤醒，不消费补问、不登记消息或触发插话。"""
    from ._commands import command_text

    if not ChatAddress.resolve(bot, event):
        return False
    deps = NoneBotDeps(bot=bot, event=event)
    group = ContextUtils.extract_group_id(deps)
    user = ContextUtils.extract_user_id(deps) or ""
    if group:
        if await AIChatManager.blocked(bot, group, user, event=event):
            return False
        if AtWaiter.pending(bot.self_id, group, user):
            return True
    else:
        from types import SimpleNamespace

        from zhenxun.services.scheduler.engine import _plugin_blocked

        from ._data_source import PLUGIN_MODULE

        if await _plugin_blocked(PLUGIN_MODULE, bot, SimpleNamespace(user_id=user)):
            return False
    return command_text(
        message.extract_plain_text()
    ) is not None or await AIChatManager.should_reply(event, message, group, bot)


async def _rule(bot: Bot, event: Event, message: UniMsg, state: T_State) -> bool:
    if not message or not (address := ChatAddress.resolve(bot, event)):
        return False
    from ._commands import command_text

    if command_text(message.extract_plain_text()) is not None:
        return False
    message = state[MESSAGE_KEY] = await _with_reply(bot, event, message)
    deps = NoneBotDeps(bot=bot, event=event)
    group_id = ContextUtils.extract_group_id(deps)
    line = None
    if group_id:
        user_id = ContextUtils.extract_user_id(deps) or ""
        if await AIChatManager.blocked(bot, group_id, user_id, event=event):
            return False
        line = ChatLine(
            source_message_id(event),
            user_id,
            sender_name(event, user_id),
            summarize(message),
            time.time(),
            reply_to=ChatBuffer.reply_id(bot.self_id, group_id, event, message),
            message_index=ChatBuffer.message_index(event),
            native_user=address.native_user,
        )
        ChatBuffer.record(bot.self_id, group_id, line)
        if line.reply_to and (claim := Proactive.active(bot, group_id)):
            Proactive.note_reply(claim, line)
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
    if not group_id or not line or not line.text:
        return False
    Proactive.observe(bot, group_id, line)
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
    group, message_id = state["ai_chat_recall"]
    from zhenxun.utils.platform import PlatformUtils

    if PlatformUtils.get_platform_scope(bot) == "qq_api":
        group = f"qq_api:{bot.self_id}:channel:{group}"
    ChatBuffer.withdraw(bot.self_id, group, message_id)
    if claim := Proactive.active(bot, group):
        if row := claim.watching.get(message_id):
            row.withdrawn = True
        for rows in claim.quotes.values():
            for row in rows:
                if row.message_id == message_id:
                    row.withdrawn = True


_chat_matcher = on_message(rule=_rule, priority=999, block=False)


async def _control_rule(message: UniMsg, state: T_State) -> bool:
    from ._commands import command_text

    value = command_text(message.extract_plain_text())
    if value is None:
        return False
    state["ai_control_command"] = value
    state["ai_control_quiet"] = True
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


_stop_matcher = on_alconna(
    Alconna("停止对话"), aliases={"/停止对话"}, priority=5, block=True
)
_reset_matcher = on_alconna(
    Alconna("重置对话"), aliases={"/重置对话"}, priority=5, block=True
)


@Bot.on_called_api
async def _record_bot_send(
    bot: Bot, exception: Exception | None, api: str, data: dict[str, Any], result: Any
):
    if exception is not None:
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


@_stop_matcher.handle()
async def _(bot: Bot, event: Event):
    await _control(bot, event, {"ai_control_command": "stop"})


@_reset_matcher.handle()
async def _(bot: Bot, event: Event):
    await _control(bot, event, {"ai_control_command": "reset"})


register_task_job()
if Memory.cursors not in HISTORY_RETAIN:
    HISTORY_RETAIN.append(Memory.cursors)


@PriorityLifecycle.on_startup(
    priority=89,
    stage="runtime",
    component_id="runtime:ai_chat_runs",
    depends_on=("management:database",),
    failure_policy="degrade",
)
async def _start_ai_runs():
    from zhenxun.services.ai.run.dsh_sdk import SdkClient
    from zhenxun.services.ai.run.session import session_manager

    SdkClient.start_lifecycle()
    await session_manager.start()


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
    if Config.get_config(MODULE, "MEMORY_MODE", "off") != "off" or (
        await AIKnowledgeBase.exists()
    ):
        import jieba

        await asyncio.to_thread(jieba.initialize)


@PriorityLifecycle.on_shutdown(
    priority=60, timeout=15, component_id="runtime:ai_chat_runs"
)
async def _():
    from zhenxun.services.ai.run.dsh_sdk import SdkClient
    from zhenxun.services.ai.run.session import session_manager
    from zhenxun.services.lifecycle.deadline import remaining_timeout

    SdkClient.closing = True
    try:
        await asyncio.wait_for(
            session_manager.shutdown(), max(0.01, min(10, remaining_timeout(15) - 3))
        )
    finally:
        results = await asyncio.gather(
            Memory.stop(shutdown=True),
            DshRuntime.close(),
            SdkClient.shutdown(),
            return_exceptions=True,
        )
        for component, result in zip(("记忆", "DSH 转发", "SDK 宿主"), results):
            if isinstance(result, BaseException):
                logger.warning(
                    f"{component}停止待核验：{type(result).__name__}", MODULE
                )


@PriorityLifecycle.on_startup(
    priority=91,
    stage="warmup",
    component_id="warmup:ai_knowledge_sources",
    depends_on=("management:database",),
    failure_policy="degrade",
)
async def _start_knowledge_sources():
    from . import _kb_sources

    await _kb_sources.start()


@PriorityLifecycle.on_shutdown(
    priority=59, timeout=15, component_id="warmup:ai_knowledge_sources"
)
async def _stop_knowledge_sources():
    from . import _kb_sources

    await _kb_sources.stop()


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
    await Memory.tick()


@scheduler.scheduled_job(
    "interval", minutes=1, id="ai_knowledge_sync", max_instances=1, coalesce=True
)
async def _knowledge_tick():
    """在资料预算内唤起到期来源。"""
    from ._kb_sources import tick

    await tick()
