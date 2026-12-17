from zhenxun.services.ai.core.exceptions import ToolFatalError
from zhenxun.services.ai.run.context import RunContext
from zhenxun.services.ai.run.hitl import HITLController
from zhenxun.services.ai.tools.core.decorators import tool
from zhenxun.services.ai.tools.core.toolkit import BaseToolkit
from zhenxun.services.ai.tools.models import (
    ResolvedToolPayload,
    ToolOptions,
    ToolResult,
)


class HITLToolkit(BaseToolkit):
    """
    Human-in-the-Loop (HITL) 工具箱。
    提供大模型主动挂起执行流并向用户提问求助的能力。
    """

    default_prefix = ""

    default_instructions = (
        "## 向用户确认\n"
        "缺少关键信息、意图不明确或同一操作反复失败时，用 `ask_user_for_help` "
        "向当前用户提问，拿到回答后继续；能自己判断的不要问。"
    )

    async def resolve(self, context: RunContext | None = None) -> ResolvedToolPayload:
        """智能环境感知：如果处于无真实用户交互的后台环境(如定时任务)，自动隐身以节省Token"""
        if context is None or context.get_event() is None:
            return ResolvedToolPayload()
        return await super().resolve(context)

    @tool(
        name="ask_user_for_help",
        rules=ToolOptions(metadata={"replay": "call"}),
        description="向当前对话的用户提一个问题并等待回答，用于补全关键信息或确认操作意图。",
    )
    async def ask_user_for_help(
        self,
        question: str,
        context: RunContext,
    ) -> ToolResult:
        answered = False
        try:
            user_reply = await HITLController(context).ask_text(
                f"🤖 [AI 提问]\n{question}\n\n(请在 60 秒内回复，或回复'取消')",
                timeout=60.0,
            )
            if not user_reply.strip():
                raise ToolFatalError("未收到有效回答。")
            answered = True
        except ToolFatalError as error:
            return ToolResult(
                output=f"{error.message} 未获得有效确认，"
                "停止相关操作，不要代替用户决定。",
            ).as_error(False)
        except Exception:
            return ToolResult(
                output="提问或接收回答失败，未获得有效确认，停止相关操作。"
            ).as_error(False, uncertain=True)
        finally:
            if not answered:
                context.run.operations["confirmation_failed"] = True

        return ToolResult(output=f"用户提供的回复是: {user_reply}")
