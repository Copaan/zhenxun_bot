"""在当前 DSH 运行内解析真寻工具、复核权限并结算重复回调。"""

import asyncio
from collections.abc import Iterable
import hashlib
import json
import re
import secrets

from zhenxun.services.ai.capabilities.base import CombinedCapability
from zhenxun.services.ai.capabilities.builtin import default_capabilities
from zhenxun.services.ai.core.messages import ImagePart, TextPart, ToolCallPart
from zhenxun.services.ai.run.context import set_run_context
from zhenxun.services.ai.tools.engine.executor import ToolExecutor
from zhenxun.services.ai.tools.models import ToolReminder, ToolResult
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
HINT_LIMIT = 8192
"""本轮工具说明和召回资料共享的字节上限"""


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
        self.hint_budget = HINT_LIMIT
        self.instruction_bytes = 0
        self._data_key = None
        self._data: list[str] = []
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

        tools.sort(key=lambda t: exposed(t.name))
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
            if native and definition.get("description"):
                definition["description"] = self._alias(definition["description"])
        if self.context.prepare_chat_reminders:
            for identity, build in payload.tool_reminders.items():
                if identity in self.identities.values() and (text := await build()):
                    self.tool_data[identity] = text
        self.builders = payload.instruction_builders
        preview = self._instructions(
            payload.injected_prompts,
            self.context.state.get("_dsh_search_source") == "native",
        )
        self.instruction_bytes = len(preview.encode())
        self.context.state["_available_tool_names"] = set()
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
            "tools": [],
            "sources": [
                s
                for s in payload.injection_sources
                if s.get("source") != "filtered_tool_instructions"
            ],
        }

    def _alias(self, text: str) -> str:
        """只转换独立的函数名，中文紧邻函数名也能正确识别。"""
        if self.original_names.get("zx_send_message") == "send_message":
            return re.sub(r"\bsend_message\b", "zx_send_message", text, flags=re.ASCII)
        return text

    def _instructions(self, hints: Iterable[str], native_search: bool) -> str:
        """只保留完整的静态说明，原生搜索不授予本地工具调用权。"""
        lines = []
        if native_search:
            from zhenxun.services.ai.tools.providers.builtin.web import (
                dsh_native_guidance,
            )

            names = self.context.state.get("_available_tool_names", ())
            hints = [dsh_native_guidance("web_fetch" in names), *hints]
        size = 0
        for hint in dict.fromkeys(map(self._alias, hints)):
            cost = len(hint.encode()) + bool(lines)
            if size + cost <= self.hint_budget:
                size += cost
                lines.append(hint)
        return "\n".join(lines)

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
        if native_search and (configured != "native" or "web_search" in names):
            raise PermissionError
        receipt = (names, native_search)
        if self.confirmed is not None and self.confirmed != receipt:
            raise PermissionError
        originals = frozenset(self.original_names[n] for n in names).difference(
            self.context.state.get("_disabled_tools", ())
        )
        self.context.state["_available_tool_names"] = set(originals)
        hints = (hint for build in self.builders for hint in build(originals))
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
        text = self._instructions(hints, native_search)
        injections = self.context.state["_injections"]
        injections["tools"] = sorted(
            n for n in names if self.original_names[n] in originals
        )
        injections["system"].update(count=int(bool(text)), characters=len(text))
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
        if self.confirmed is None:
            return []
        disabled = frozenset(self.context.state.get("_disabled_tools", ()))
        key = (remaining, disabled)
        # 同轮重传沿用已展示的正文及其随机隔离标签，不跨运行复用。
        if self._data_key == key:
            return list(self._data)
        data = []
        for name, identity in sorted(
            self.identities.items(), key=lambda item: item[0] != "send_sticker"
        ):
            if (
                not self.permits(name, identity)
                or self.original_names[name] in disabled
            ):
                continue
            reminder = self.tool_data.get(identity)
            text = reminder(remaining) if callable(reminder) else reminder
            if text:
                cost = len(text.encode())
                if cost <= remaining:
                    data.append(text)
                    remaining -= cost
        self._data_key, self._data = key, data
        self.context.state["_injections"]["reminders"].update(
            count=len(self.reminders) + len(data),
            characters=sum(map(len, self.reminders)) + sum(map(len, data)),
        )
        return list(data)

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
                from .dsh import DshRuntime

                attempt_id = DshRuntime.tool_start(context, call_id, original, "")
                executor = ToolExecutor()
                call = ToolCallPart(id=call_id, tool_name=original, args=arguments)
                checked = await executor.validate_tool_call(call, tools, context)
                tool_context = context.clone_for_tool_call(call_id, original)
                tool_context.capabilities = self.capability.capabilities
                async with executor.tool_call_scope(
                    checked, tool_context, context.run.event_bus, attempt_id=attempt_id
                ) as result:
                    response = await self._response(result)
                    context.state.setdefault(
                        "_available_tool_names", set()
                    ).difference_update(context.state.get("_disabled_tools", ()))
                    self.receipts[call_id] = digest, response
                    return response

    async def _response(self, result: ToolResult) -> dict:
        """转换桥接结果，将实际受限或遗漏的附件反映到最终事件。"""
        out = result.output if isinstance(result.output, list) else [result.output]
        blocks = []
        image_bytes = 0
        failed = result.is_error
        omitted = []
        for item in out:
            if isinstance(item, ImagePart):
                from .dsh import content_blocks
                from .dsh_desktop import DshUnavailable

                try:
                    image = (await content_blocks([item], transport="desktop"))[0]
                except DshUnavailable as exc:
                    failed = True
                    blocks.append({"type": "text", "text": str(exc)})
                    continue
                if image.get("type") != "image":
                    omitted.append(image["text"])
                    blocks.append(image)
                    continue
                image_bytes += len(image["data"])
                if image_bytes > IMAGE_LIMIT:
                    omitted.append("图片结果过大，未返回图片。")
                    blocks.append(
                        {"type": "text", "text": "图片结果过大，未返回图片。"}
                    )
                    continue
                blocks.append(image)
            else:
                blocks.append({"type": "text", "text": _tool_text(item)})
        if result.is_error and isinstance(result.output, str | list):
            for block in blocks:
                if block["type"] == "text":
                    block["text"] = result.error_text(block["text"])
                    break
        response = {
            "blocks": blocks,
            "error": failed or bool(omitted and len(omitted) == len(blocks)),
        }
        size = sum(
            len(b.get("data", "")) + len(b.get("text", "").encode()) for b in blocks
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
        if response["error"] and not result.is_error:
            result.as_error(False)
            result.outcome = None
            result.output = "\n".join(
                b["text"] for b in response["blocks"] if b["type"] == "text"
            )
        elif omitted and not result.is_error:
            result.outcome = "partial"
            result.add_notice("；".join(dict.fromkeys(omitted)))
        if result.status not in {"completed", "failed"}:
            response["status"] = result.status
        if result.reused:
            response["reused"] = True
        if result.uncertain or any(
            row.get("uncertain")
            for row in self.context.run.operations.get("deliveries", {}).values()
        ):
            response["uncertain"] = True
        return response


def bridge_lease(turn, *, retry_only: bool = False) -> dict | None:
    """生成本轮回调凭据，只交给执行器，不进入提示词

    参数:
        turn: 本轮 DSH 执行
        retry_only: SDK 纯文本续答只允许请求重试，不注册工具或搜索

    返回:
        dict | None: 回调凭据，无需回调时为空
    """
    bridge = turn.context.state.get("_dsh_chat_tools")
    if not bridge and not retry_only:
        return None
    from .dsh_connection import DshConnection

    lease = {
        "port": DshConnection.port(),
        "sessionId": turn.binding["remote_id"],
        "requestId": turn.request_id,
        "runId": turn.context.run.run_id,
        "token": turn.token,
    }
    if retry_only:
        return {**lease, "retryOnly": True}
    return {
        **lease,
        "native": bool(turn.binding.get("native")),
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
