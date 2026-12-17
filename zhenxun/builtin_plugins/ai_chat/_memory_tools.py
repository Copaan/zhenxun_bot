"""长期记忆的对话工具：自动召回或按需召回、记下与忘掉"""

import re

from zhenxun.models.ai_memory import AIMemory
from zhenxun.services.ai.core.templates import wrap_untrusted
from zhenxun.services.ai.run.context import RunContext
from zhenxun.services.ai.tools.core.decorators import tool
from zhenxun.services.ai.tools.core.toolkit import BaseToolkit
from zhenxun.services.ai.tools.models import (
    ResolvedToolPayload,
    ToolOptions,
    ToolResult,
)
from zhenxun.utils.platform import PlatformUtils

from . import _impression
from ._memory import Memory, context_scope, format_memories, memory_mode, scope_filter

INJECT_HEADER = "可能相关的长期记忆，无关时忽略，与当前对话矛盾时以当前对话为准：\n"
"""自动召回结果的说明"""
FORGET_ROLES = {"admin", "owner"}
"""群聊中可以让 AI 忘掉群记忆的群角色"""
RECALL_PROMPT = (
    "聊到过去的事、别人的喜好或你们的约定时，先用 `recall_memory` 回忆，"
    "回忆不到再说不记得，不要凭印象编。"
)
"""按需召回时追加的说明"""


async def can_forget(context: RunContext) -> bool:
    """按当前可信授权判断能否管理本群记忆

    参数:
        context: 运行上下文

    返回:
        bool: 是否可以
    """
    from ._agent import source_policy

    if not source_policy(context)["privileged"]:
        return False
    from zhenxun.services.ai.utils.runtime import PermissionUtils

    return await PermissionUtils.check_admin_level(context, 1)


class MemoryToolkit(BaseToolkit):
    """AI 聊天的长期记忆工具：自动召回或按需召回、记下与忘掉"""

    async def resolve(self, context: RunContext | None = None) -> ResolvedToolPayload:
        mode = memory_mode()
        scope = context_scope(context)
        if context is None or mode == "off" or scope is None:
            return ResolvedToolPayload()
        payload = await super().resolve(context)
        if scope[0] and not await can_forget(context):
            payload.tools = [t for t in payload.tools if t.name != "forget"]
        speaker = (
            _impression.context_speaker(context)
            if _impression.impression_enabled()
            else None
        )
        caller = getattr(context.run, "caller", None) if context else None
        if speaker is None or (caller is not None and caller.source != "qq"):
            payload.tools = [t for t in payload.tools if t.name != "forget_impression"]
        if speaker is not None and context and context.prepare_chat_reminders:
            from zhenxun.services.log import logger

            try:
                content = await _impression.get(scope, speaker)
            except Exception as error:
                logger.warning(f"本轮印象读取不可用: {type(error).__name__}")
                content = None
            if content:
                payload.reminders.append(_impression.reminder(content))
        if mode == "inject" and context and context.prepare_chat_reminders:
            from zhenxun.services.log import logger

            text = context.state.get("_retrieval_query", "") if context else ""
            if text:
                try:
                    hits = await Memory.recall(
                        scope,
                        text,
                        reinforce=False,
                        people=context.state.get("_retrieval_people", ()),
                    )
                except Exception as error:
                    logger.warning(f"本轮记忆召回不可用: {type(error).__name__}")
                    hits = []
                if hits:
                    context.state.setdefault("_recalled_memories", []).extend(
                        m.id for m, _ in hits
                    )
                    payload.reminders.append(
                        INJECT_HEADER
                        + wrap_untrusted(format_memories(hits), "memories")
                    )
        scene = "群" if scope[0] else "用户"
        payload.instruction_builders.append(
            lambda names: self._instructions(names, scene, mode == "inject")
        )
        return payload

    @staticmethod
    def _instructions(names: frozenset[str], scene: str, auto: bool) -> list[str]:
        """只说明本轮实际提供的记忆操作。"""
        lines = []
        if "recall_memory" in names:
            lines.append(
                "优先参考本轮附带的长期记忆；缺少相关资料时再用 recall_memory，"
                "不要重复查询或编造。"
                if auto
                else RECALL_PROMPT
            )
        if "memorize" in names:
            lines.append("明确要求记住或有长期价值的信息，可以用 `memorize` 记录。")
        if "forget" in names:
            lines.append("记忆有误或对方要求忘掉时，用 `forget` 删除。")
        if "forget_impression" in names:
            lines.append("对方要求忘掉你对他的印象时，用 `forget_impression` 删除。")
        return (
            [f"## 长期记忆\n本{scene}的可用记忆操作：\n" + "\n".join(lines)]
            if lines
            else []
        )

    @tool(
        name="recall_memory",
        rules=ToolOptions(metadata={"read_only": True}),
        description="回忆和当前群或用户有关的长期记忆，query 写要回忆的人、事或话题。",
    )
    async def recall_memory(self, context: RunContext, query: str) -> ToolResult:
        scope = context_scope(context)
        if scope is None:
            return ToolResult(output="当前不在会话中。").as_error(False)
        hits = await Memory.recall(
            scope, query, reinforce=False, people=re.findall(r"\d{5,}", query)
        )
        context.state.setdefault("_recalled_memories", []).extend(m.id for m, _ in hits)
        if not hits:
            return ToolResult(output="没有相关的记忆。")
        return ToolResult(output=wrap_untrusted(format_memories(hits), "memories"))

    @tool(
        name="memorize",
        description=(
            "记录一条长期记忆。content 最多 500 字，"
            "用第一人称写清人物（名字加用户ID）与具体日期，"
            "importance 为 0~1 的重要度。"
        ),
    )
    async def memorize(
        self,
        context: RunContext,
        content: str,
        importance: float = 0.6,
        pinned: bool = False,
    ) -> ToolResult:
        scope = context_scope(context)
        if scope is None:
            return ToolResult(output="当前不在会话中。").as_error(False)
        content = content.strip()
        if not content:
            return ToolResult(output="记忆内容不能为空。").as_error()
        if len(content) > 500:
            return ToolResult(
                output="记忆内容最多 500 字，请压缩或拆分后再记录。"
            ).as_error()
        from zhenxun.services.platform_identity import scoped_user_id

        from ._agent import source_policy

        if not source_policy(context)["privileged"]:
            return ToolResult(output="自动插话不能写入长期记忆。").as_error(False)
        if pinned and scope[0] and not await can_forget(context):
            return ToolResult(
                output="只有群管理员可以固定群记忆；普通记忆无需固定。"
            ).as_error(False)
        author = scoped_user_id(
            context.get_user_id(), PlatformUtils.get_platform_scope(context.get_bot())
        )
        memory, created = await Memory.add(
            scope,
            content,
            importance=importance,
            source="tool",
            author_id=author,
            pinned=pinned,
        )

        if not created:
            return ToolResult(
                output=f"已有完全相同的记忆 #{memory.id}，未覆盖其他内容。"
            )
        related = await Memory.recall(scope, content, top_k=3, reinforce=False)
        older = [(m, score) for m, score in related if m.id != memory.id]
        detail = ""
        if older:
            summary = format_memories(older)
            if context.call.current_tool:
                summary = wrap_untrusted(summary, "memories")
            detail = "相关旧记忆仍保留：" + summary
        return ToolResult(output=f"已记下 #{memory.id}。{detail}")

    @tool(
        name="forget",
        description="忘掉一条有误或别人要求忘掉的长期记忆，memory_id 为记忆编号。",
    )
    async def forget(self, context: RunContext, memory_id: int) -> ToolResult:
        scope = context_scope(context)
        if scope is None:
            return ToolResult(output="当前不在会话中。").as_error(False)
        if scope[0] and not await can_forget(context):
            return ToolResult(
                output="群记忆只有群管理员或超级用户可以让我忘掉。"
            ).as_error(False)
        memory = await AIMemory.get_or_none(
            id=memory_id, archived=False, **scope_filter(scope)
        )
        if memory is None:
            return ToolResult(output="没有这条记忆。").as_error()
        await Memory.update(memory, archived=True)
        return ToolResult(output=f"已忘掉 #{memory.id}。")

    @tool(
        name="forget_impression",
        description="删除你对当前发言者本人的印象，只在对方自己要求忘掉对他的印象时使用。",
    )
    async def forget_impression(self, context: RunContext) -> ToolResult:
        scope = context_scope(context)
        speaker = _impression.context_speaker(context)
        caller = getattr(context.run, "caller", None)
        if (
            scope is None
            or speaker is None
            or (caller is not None and caller.source != "qq")
            or not _impression.impression_enabled()
        ):
            return ToolResult(output="当前没有可删除的印象。").as_error(False)
        if await _impression.forget(scope, speaker):
            return ToolResult(output="已忘掉对你的印象。")
        return ToolResult(output="我对你还没有印象。")
