"""在当前 DSH 运行内解析真寻工具、复核权限并结算重复回调。"""

import asyncio
import hashlib
import json
import re
import secrets

from zhenxun.services.ai.capabilities.base import CombinedCapability
from zhenxun.services.ai.capabilities.builtin import default_capabilities
from zhenxun.services.ai.core.messages import ImagePart, TextPart, ToolCallPart
from zhenxun.services.ai.run.context import set_run_context
from zhenxun.services.ai.tools.engine.executor import ToolExecutor
from zhenxun.services.ai.tools.models import ToolReminder
from zhenxun.services.ai.utils.runtime import PermissionUtils

AGENT_TOOLS_KEY = "_agent_tools"
"""Agent 能力记录本轮敏感工具名的状态键"""
REST_API_MODULE = "zhenxun.services.ai.tools.providers.builtin.rest_api"
"""REST API 工具所在模块"""
IMAGE_LIMIT = 8 * 1024 * 1024
"""单次工具结果中图片的总大小上限"""
RESULT_LIMIT = 16 * 1024 * 1024
"""一轮内桥接工具结果的总大小上限"""
TEXT_LIMIT = 16000
"""单个桥接文本块的字符上限"""
EXECUTOR_TOOL_NAMES = {"run_code", "ask_user_question"}
"""执行端保留或自带的工具名，同名工具不桥接"""


def _tool_text(value) -> str:
    """保留结构和普通编码文本，先清理工具结果中的 CQ 媒体再限制长度。"""
    from zhenxun.builtin_plugins.ai_chat._buffer import media_summary

    def clean(item):
        if isinstance(item, str):
            return media_summary(item)
        if isinstance(item, dict):
            return {key: clean(part) for key, part in item.items()}
        if isinstance(item, list | tuple):
            return [clean(part) for part in item]
        return item

    if isinstance(value, TextPart):
        value = value.text
    if isinstance(value, str):
        text = media_summary(value)
    elif isinstance(value, dict | list | int | float | bool):
        text = json.dumps(clean(value), ensure_ascii=False)
    else:
        return "不支持该附件类型。"
    return ToolExecutor.limit_output(text, TEXT_LIMIT, strict=True)


def schema_digest(parameters: dict) -> str:
    """计算参数定义的稳定指纹，不记录调用参数。"""

    def normalize(value):
        if isinstance(value, dict):
            return {k: normalize(v) for k, v in value.items()}
        if isinstance(value, list):
            return [normalize(v) for v in value]
        if isinstance(value, float) and value.is_integer():
            return int(value)
        return value

    return hashlib.sha256(
        json.dumps(
            normalize(parameters), sort_keys=True, separators=(",", ":")
        ).encode()
    ).hexdigest()


class ChatToolBridge:
    """保存在根运行内的定义快照、执行权限及调用收据。"""

    def __init__(self, agent, context):
        self.agent = agent
        self.context = context
        self.capability = CombinedCapability(
            [*default_capabilities(), *context.capabilities, *agent.capabilities]
        )
        self.lock = asyncio.Lock()
        self.receipts = {}
        self.original_names = {}
        self.identities: dict[str, str] = {}
        self.definitions = []
        self.builders = []
        self.confirmed = None
        self.hint_budget = 8192
        self.reminders = []
        self.tool_data: dict[str, ToolReminder] = {}
        self.reply_actions = {}
        self.result_bytes = 0
        self._toolset = None

    def allowed(self, tool) -> bool:
        """判断工具能否桥接到 DSH

        聊天 Agent 自身的工具除子代理外全部桥接；Agent 能力提供的敏感工具只在
        agent 模式下桥接 MCP 与已配置地址的 REST API，沙箱和向用户确认由 DSH
        自带工具承担。

        参数:
            tool: 已解析的工具

        返回:
            bool: 是否桥接
        """
        if (
            getattr(tool, "execution_side", None) != "client"
            or (tool.metadata or {}).get("delegates")
            or tool.name in EXECUTOR_TOOL_NAMES
        ):
            return False
        if tool.name not in self.context.state.get(AGENT_TOOLS_KEY, ()):
            return True
        if self.context.state["_dsh_binding"]["mode"] != "agent":
            return False
        if tool.identity.startswith("mcp:"):
            return True
        target = tool.get_signature_target()
        return target.__module__ == REST_API_MODULE and bool(
            getattr(getattr(target, "__self__", None), "base_url", None)
        )

    async def prepare(self) -> None:
        """解析本轮可桥接的工具，记录工具身份、定义与说明

        后续调用只能使用这里记录的工具身份，权限复核只会收窄范围。
        """
        resolved, payload = await self.agent.resolve_run_tools(
            self.context,
            self.capability,
            include=self.allowed,
            defer_tool_reminders=True,
        )
        self._toolset = resolved
        native = self.context.state["_dsh_binding"].get("native")
        aliases = {"send_message": "zx_send_message"} if native else {}
        tools = [t for t in resolved if t.name not in aliases.values()]

        def exposed(name: str) -> str:
            """返回当前执行端工具清单使用的名称。"""
            return aliases.get(name, name)

        self.original_names = {exposed(t.name): t.name for t in tools}
        self.identities = {exposed(t.name): t.identity for t in tools}
        self.reply_actions = {
            exposed(t.name): t.metadata["reply_action"]
            for t in tools
            if (t.metadata or {}).get("reply_action")
        }
        self.definitions = [
            (await t.get_definition(self.context)).model_dump(
                include={"name", "description", "parameters"}
            )
            for t in tools
        ]
        for definition in self.definitions:
            definition["name"] = exposed(definition["name"])
        if self.context.prepare_chat_reminders:
            for identity, build in payload.tool_reminders.items():
                if identity in self.identities.values() and (text := await build()):
                    self.tool_data[identity] = text
        self.builders = payload.instruction_builders
        binding = self.context.state["_dsh_binding"]
        if not (binding.get("native") and binding.get("inherited")):
            self.reminders = list(dict.fromkeys(payload.reminders))
        self.context.state["_injections"] = {
            "system": {
                "count": 0,
                "characters": 0,
                "temporary": True,
            },
            "reminders": {
                "count": len(self.reminders),
                "characters": sum(map(len, self.reminders)),
                "temporary": True,
            },
            "tools": sorted(self.identities),
            "sources": [
                s
                for s in payload.injection_sources
                if s.get("source") != "filtered_tool_instructions"
            ],
        }

    def confirm(self, schemas: dict, native_search: bool) -> str:
        """按守卫确认的桥接定义生成本轮说明，不将同名原生工具当作真寻工具。"""
        expected = {d["name"]: d["parameters"] for d in self.definitions}
        if any(
            name not in expected
            or schema_digest(params) != schema_digest(expected[name])
            for name, params in schemas.items()
        ):
            raise PermissionError
        names = frozenset(schemas)
        configured = self.context.state.get("_dsh_search_source", "off")
        if native_search and configured != "native":
            raise PermissionError
        receipt = (names, native_search)
        if self.confirmed is not None and self.confirmed != receipt:
            raise PermissionError
        originals = frozenset(self.original_names[n] for n in names).difference(
            self.context.state.get("_disabled_tools", ())
        )
        self.context.state["_available_tool_names"] = set(originals)
        hints = [hint for build in self.builders for hint in build(originals)]
        if "zx_send_message" in names:
            hints = [re.sub(r"\bsend_message\b", "zx_send_message", h) for h in hints]
        source = (
            "native"
            if native_search
            else "api"
            if configured == "api" and "web_search" in originals
            else "off"
        )
        self.confirmed = receipt
        info = self.context.run.operations.setdefault("dsh", {})
        info.update(
            bridge_registered={n: self.identities[n] for n in sorted(names)},
            bridge_schemas={n: schema_digest(schemas[n]) for n in sorted(names)},
            search_source=source,
        )
        # 只附完整提示，不截断工具名或参数说明。
        lines = []
        size = 0
        for hint in dict.fromkeys(hints):
            cost = len(hint.encode()) + bool(lines)
            if size + cost <= self.hint_budget:
                size += cost
                lines.append(hint)
        text = "\n".join(lines)
        self.context.state["_injections"]["system"].update(
            count=int(bool(text)), characters=len(text)
        )
        return text

    def permits(self, name: str, identity: str) -> bool:
        """核验最终清单中的桥接工具身份。"""
        return (
            self.confirmed is not None
            and name in self.confirmed[0]
            and self.identities.get(name) == identity
        )

    def confirmed_data(self, instructions: str) -> list[str]:
        """返回可放入本轮用户输入的已确认工具数据。"""
        remaining = self.hint_budget - len(instructions.encode())
        data = []
        for name, identity in sorted(
            self.identities.items(), key=lambda item: item[0] != "send_sticker"
        ):
            if not self.permits(name, identity) or self.original_names[name] in (
                self.context.state.get("_disabled_tools", ())
            ):
                continue
            reminder = self.tool_data.get(identity)
            text = reminder(remaining) if callable(reminder) else reminder
            if text:
                cost = len(text.encode())
                if cost <= remaining:
                    data.append(text)
                    remaining -= cost
        return data

    async def call(self, turn, call_id: str, name: str, arguments: dict) -> dict:
        """复核本轮授权后执行一次桥接工具调用，同一调用编号只执行一次

        参数:
            turn: 本轮 DSH 执行
            call_id: DSH 的工具调用编号
            name: 工具名
            arguments: 工具参数

        返回:
            dict: blocks 为文字或图片结果，error 表示工具是否失败
        """
        context = self.context
        async with self.lock:
            PermissionUtils.ensure_current(context)
            binding = turn.binding
            if (
                turn.revoked
                or self.confirmed is None
                or name not in self.confirmed[0]
                or (binding.get("inflight") or {}).get("run_id") != context.run.run_id
                or await context.state["_dsh_authorization_check"]() != binding["mode"]
            ):
                raise PermissionError
            with set_run_context(context):
                tools = self._toolset
                if tools is None:
                    context.state["_tool_recheck"] = True
                    try:
                        tools, _ = await self.agent.resolve_run_tools(
                            context, self.capability, include=self.allowed
                        )
                    finally:
                        context.state.pop("_tool_recheck", None)
                        context.state["_available_tool_names"] = {
                            self.original_names[n] for n in self.confirmed[0]
                        }.difference(context.state.get("_disabled_tools", ()))
                original = self.original_names.get(name, name)
                tool = tools.get(original)
                if turn.revoked or not tool or tool.identity != self.identities[name]:
                    raise PermissionError
                digest = hashlib.sha256(
                    json.dumps([name, arguments], sort_keys=True).encode()
                ).digest()
                if saved := self.receipts.get(call_id):
                    if saved[0] != digest:
                        raise PermissionError
                    return saved[1]
                if len(self.receipts) >= 128:
                    raise PermissionError
                self.receipts[call_id] = (
                    digest,
                    {
                        "error": True,
                        "uncertain": True,
                        "blocks": [
                            {"type": "text", "text": "执行结果待核验，不能重试。"}
                        ],
                    },
                )
                executor = ToolExecutor()
                call = ToolCallPart(id=call_id, tool_name=original, args=arguments)
                checked = await executor.validate_tool_call(call, tools, context)
                tool_context = context.clone_for_tool_call(call_id, original)
                tool_context.capabilities = self.capability.capabilities
                _, result = await executor.execute_tool_call(
                    checked, tool_context, context.run.event_bus
                )
                out = (
                    result.output
                    if isinstance(result.output, list)
                    else [result.output]
                )
                blocks = []
                image_bytes = 0
                failed = result.is_error
                for item in out:
                    if isinstance(item, ImagePart):
                        from .dsh import content_blocks
                        from .dsh_desktop import DshUnavailable

                        try:
                            image = (await content_blocks([item], transport="desktop"))[
                                0
                            ]
                        except DshUnavailable as exc:
                            failed = True
                            blocks.append({"type": "text", "text": str(exc)})
                            continue
                        if image.get("type") != "image":
                            blocks.append(image)
                            continue
                        image_bytes += len(image["data"])
                        if image_bytes > IMAGE_LIMIT:
                            blocks.append(
                                {"type": "text", "text": "图片结果过大，未返回图片。"}
                            )
                            continue
                        blocks.append(image)
                    else:
                        blocks.append({"type": "text", "text": _tool_text(item)})
                response = {"blocks": blocks, "error": failed}
                size = sum(
                    len(b.get("data", "")) + len(b.get("text", "").encode())
                    for b in blocks
                )
                if self.result_bytes + size > RESULT_LIMIT:
                    response = {
                        "blocks": [
                            {
                                "type": "text",
                                "text": "工具结果过大，不要重复执行。",
                            }
                        ],
                        "error": True,
                    }
                else:
                    self.result_bytes += size
                if result.reused:
                    response["reused"] = True
                if result.uncertain or any(
                    row.get("uncertain")
                    for row in context.run.operations.get("deliveries", {}).values()
                ):
                    response["uncertain"] = True
                context.state.setdefault(
                    "_available_tool_names", set()
                ).difference_update(context.state.get("_disabled_tools", ()))
                self.receipts[call_id] = digest, response
                return response


def bridge_lease(turn) -> dict | None:
    """生成本轮工具回调的凭据与工具定义，只交给执行器，不进入提示词

    参数:
        turn: 本轮 DSH 执行

    返回:
        dict | None: 回调凭据，本轮没有工具桥接时为空
    """
    bridge = turn.context.state.get("_dsh_chat_tools")
    if not bridge:
        return None
    from .dsh_connection import DshConnection

    return {
        "port": DshConnection.port(),
        "sessionId": turn.binding["remote_id"],
        "requestId": turn.request_id,
        "runId": turn.context.run.run_id,
        "token": turn.token,
        "definitions": bridge.definitions,
        "searchMode": bridge.context.state.get("_dsh_search_source", "off"),
        "replyProtocol": 1,
        "replyActions": bridge.reply_actions,
    }


def owned_bridge(token: str, payload):
    """取得本轮本机会话对应的桥接，过期或归属不符时拒绝。"""
    from .dsh import DshRuntime

    turn = DshRuntime._turns.get(payload.runId)
    if (
        not turn
        or turn.revoked
        or not secrets.compare_digest(turn.token, token)
        or turn.request_id != payload.requestId
        or turn.binding["remote_id"] != payload.sessionId
    ):
        raise PermissionError
    bridge = turn.context.state.get("_dsh_chat_tools")
    if not bridge:
        raise PermissionError
    return turn, bridge


async def invoke_bridge(token: str, payload) -> dict:
    """核对执行器的本轮凭据后执行桥接工具调用

    参数:
        token: 执行器携带的本轮凭据
        payload: 工具调用请求，含会话、运行、请求与调用编号、工具名和参数

    返回:
        dict: 工具结果

    异常:
        PermissionError: 凭据、运行或会话不匹配，或本轮已撤销
    """
    turn, bridge = owned_bridge(token, payload)
    if bridge.reply_actions and getattr(payload, "replyProtocol", None) != 1:
        raise PermissionError("DSH 发送协议已变化，请重新加载真寻工具集。")
    task = asyncio.current_task()
    turn.bridge_tasks.add(task)
    try:
        return await bridge.call(turn, payload.callId, payload.name, payload.arguments)
    finally:
        turn.bridge_tasks.discard(task)
