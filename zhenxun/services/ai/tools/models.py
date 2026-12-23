"""
工具系统域类型定义
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from zhenxun.services.ai.core.messages import TextPart, ToolCallPart, UsageInfo


class ToolResult(BaseModel):
    """结构化的工具执行结果模型"""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    output: Any = Field(...)
    """大模型实际看到的执行结果，可以是字符串、字典等序列化对象。"""
    usage: UsageInfo | None = Field(default=None)
    """子智能体或复杂工具消耗的 Token 统计，将向主流程冒泡累加。"""
    is_error: bool = Field(default=False)
    """是否发生了业务级别的错误"""
    is_retryable: bool = Field(default=True)
    """标记该错误是否允许大模型进行自愈反思重试"""
    uncertain: bool = False
    """外部操作可能已经执行，不能按普通失败重放。"""
    reused: bool = False
    """返回本轮已经完成的操作结果，没有再次执行。"""
    outcome: Literal["partial", "skipped", "cancelled"] | None = None
    """补充执行状态，不改变模型侧的错误与重试语义。"""

    @property
    def status(self) -> str:
        """统一工具事件和审计记录的显示状态。"""
        if self.outcome == "skipped":
            return "skipped"
        if self.uncertain:
            return "unknown"
        if self.reused and not self.is_error:
            return "reused"
        if self.outcome:
            return self.outcome
        return "failed" if self.is_error else "completed"

    def error_text(self, text: str) -> str:
        """两个执行器共用简短的错误前缀，不重复追加。"""
        label = {
            "unknown": "结果未确认",
            "skipped": "未执行",
            "partial": "部分成功",
            "cancelled": "已取消",
        }.get(self.status, "未完成")
        if text.startswith(f"{label}："):
            return text
        return f"{label}：{text}" if text.strip() else label

    @classmethod
    def cancelled(cls, uncertain: bool) -> "ToolResult":
        """取消写操作不代表外部操作已撤销。"""
        return cls(
            output="工具调用已取消，外部操作结果待核查。"
            if uncertain
            else "工具调用已取消。",
            outcome="cancelled",
        ).as_error(False, uncertain=uncertain)

    def add_notice(self, notice: str) -> None:
        """附加工具状态提示，保留图文片段和结构化字段。"""
        if isinstance(self.output, list):
            self.output = [*self.output, TextPart(text=notice)]
        elif isinstance(self.output, dict):
            previous = self.output.get("_tool_notice", "")
            self.output = {
                **self.output,
                "_tool_notice": f"{previous} {notice}".strip(),
            }
        else:
            self.output = f"{self.output}\n{notice}"

    def as_error(
        self, is_retryable: bool = True, *, uncertain: bool = False
    ) -> "ToolResult":
        """标记失败；外部操作结果未确认时不得重试。"""
        self.is_error = True
        self.is_retryable = is_retryable and not uncertain
        self.uncertain = uncertain
        return self


class ToolOptions(BaseModel):
    """工具的配置选项"""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    capabilities: list[Any] = Field(default_factory=list)
    """当前工具专属的生命周期拦截器 (Capabilities) 列表。"""
    metadata: dict[str, Any] = Field(default_factory=dict)
    """额外扩展元数据字典，可供其他系统或自定义中间件读取。"""

    def merge(self, other: "ToolOptions | None") -> "ToolOptions":
        """合并另一个配置：拦截器按顺序追加，元数据由 other 覆盖

        参数:
            other: 另一个配置

        返回:
            ToolOptions: 合并后的新配置
        """
        if not other:
            return self
        return ToolOptions(
            capabilities=self.capabilities + other.capabilities,
            metadata={**self.metadata, **other.metadata},
        )


class ToolkitConfig(BaseModel):
    """工具箱配置"""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    prefix: str | None = Field(default=None)
    """工具名称前缀"""
    shared_options: ToolOptions | None = Field(default=None)
    """所有子工具默认继承的配置项"""


class ValidatedToolCall(BaseModel):
    """工具调用验证结果载体"""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    call: ToolCallPart = Field(...)
    """原始工具调用部件"""
    tool: Any | None = Field(default=None)
    """匹配到的目标工具实例"""
    args_valid: bool = Field(default=False)
    """参数是否成功通过校验"""
    validated_args: dict[str, Any] | None = Field(default=None)
    """通过验证并反序列化后的参数字典"""
    validation_error: BaseException | None = Field(default=None)
    """验证失败时的异常信息"""


ToolReminder = str | Callable[[int | None], str | None]
"""已准备好的工具数据，或按执行端剩余字节数生成完整数据的函数。"""


@dataclass
class ResolvedToolPayload:
    """解析后的工具上下文包"""

    tools: list[Any] = field(default_factory=list)
    injected_prompts: list[str] = field(default_factory=list)
    """不随运行变化的说明，进入系统提示词"""
    reminders: list[str] = field(default_factory=list)
    """随运行变化的提示（如检索结果），只贴在本轮用户消息末尾"""
    instruction_builders: list[Callable[[frozenset[str]], list[str]]] = field(
        default_factory=list
    )
    """根据最终可用工具生成操作说明，不持久化回调。"""
    injection_sources: list[dict[str, Any]] = field(default_factory=list)
    """来源、长度与生命周期摘要，不包含注入正文。"""
    tool_reminders: dict[str, Callable[[], Awaitable[ToolReminder | None]]] = field(
        default_factory=dict
    )
    rendered_reminders: dict[str, str] = field(default_factory=dict)
    """本地运行已放入请求的工具资料，以工具身份为键。"""

    def merge(self, other: "ResolvedToolPayload") -> "ResolvedToolPayload":
        """将另一个解析载荷合并到当前载荷中"""
        self.tools.extend(other.tools)
        self.injected_prompts.extend(other.injected_prompts)
        self.reminders.extend(other.reminders)
        self.tool_reminders.update(other.tool_reminders)
        self.instruction_builders.extend(other.instruction_builders)
        self.injection_sources.extend(other.injection_sources)
        return self


__all__ = [
    "ResolvedToolPayload",
    "ToolOptions",
    "ToolResult",
    "ToolkitConfig",
    "ValidatedToolCall",
]
