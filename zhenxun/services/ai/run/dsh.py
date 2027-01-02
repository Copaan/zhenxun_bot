"""DSH 桌面会话归属、运行授权与收据结算；不启动或终止桌面进程。"""

import asyncio
import base64
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
import hashlib
from io import BytesIO
import json
from pathlib import Path
import re
import secrets
import time
from typing import Any, ClassVar, Literal
from urllib.parse import urlsplit
from urllib.request import url2pathname
import uuid

from pydantic import BaseModel, Field, model_validator
import yaml

from zhenxun.configs.path_config import DATA_PATH
from zhenxun.services.ai.core.exceptions import LLMException, RunInterrupted
from zhenxun.services.ai.core.messages import (
    AudioPart,
    ImagePart,
    TextPart,
    UsageInfo,
    VideoPart,
)
from zhenxun.services.ai.llm.health import credential_hint
from zhenxun.services.ai.run.dsh_desktop import (
    LEGACY_EXECUTOR,
    DesktopClient,
    DshUnavailable,
    controller_series,
    desktop_version_issue,
    discover_desktop,
)
from zhenxun.services.ai.run.dsh_session import (
    BOOT_ID,
    CHAT_PRESET,
    PERMISSION_PRESETS,
    BindingConflict,
    DshBindings,
)
from zhenxun.services.ai.utils.runtime import PermissionUtils
from zhenxun.services.log import logger
from zhenxun.utils.atomic_json import (
    AtomicJsonRecordError,
    mutate_json_locked,
    write_json_locked,
)

LOG_NAME = "dsh"
DSH_PATH = DATA_PATH / "ai" / "dsh"
INTEGRATION = Path(__file__).with_name("dsh_guard.mjs")
Approver = Callable[[str, str], Awaitable[bool]]
Asker = Callable[[str], Awaitable[str]]


NEW_KEYS = (
    "desktop_url",
    "desktop_install",
    "home",
    "sdk_bin",
    "sdk_home",
    "sdk_provider",
    "sdk_model",
)
"""新格式 DSH 设置才有的字段"""


def _upstream_hint(message: str) -> str | None:
    """上游错误可能回显凭证、消息或工具参数，只提取明确的原因类别。"""
    if hint := credential_hint(message):
        return hint
    for pattern, hint in (
        (r"insufficient[_ -](?:balance|quota)|余额不足|额度不足", "insufficient_quota"),
        (r"rate[_ -]limit|too many requests|请求过于频繁", "rate_limit"),
        (r"model[_ -]not[_ -]found|模型不存在", "model_not_found"),
    ):
        if re.search(pattern, message, re.I):
            return hint
    return None


def _upstream_request_id(error: dict, message: str, rpc_id: str) -> str | None:
    """只读取带明确标记的上游请求编号，不将任意字符串作为追踪信息。"""
    headers = error.get("headers")
    candidates = [error.get("requestId"), error.get("request_id")]
    if isinstance(headers, dict):
        candidates.extend(
            v
            for k, v in headers.items()
            if str(k).lower() in {"request-id", "x-request-id"}
        )
    match = re.search(
        r"""\brequest[ _-]?id["']?\s*[:=]\s*["']?([\w-]+)(?=$|[\s"',)}\]])""",
        message,
        re.I,
    )
    if match:
        candidates.append(match[1])
    for value in candidates:
        if not isinstance(value, str) or len(value) > 96 or value == rpc_id:
            continue
        if re.search(r"sk[-_]|bearer|token|secret", value, re.I):
            continue
        if re.fullmatch(
            r"req[-_][a-zA-Z0-9_-]{4,88}|[0-9a-fA-F-]{16,64}|[0-9]{14}[a-zA-Z0-9]{1,82}",
            value,
        ):
            return value
    return None


class DshSettings(BaseModel):
    """显式选择桌面或 SDK，DSH 不可用时不改用本地模型。"""

    transport: Literal["desktop", "sdk"] = "desktop"
    desktop_url: str = ""
    desktop_install: str = ""
    home: str = ""
    sdk_bin: str = "dsh"
    sdk_home: str = ""
    sdk_provider: str = ""
    sdk_new_on_switch: bool = False
    sdk_model: str = ""
    sdk_thinking: str = ""
    permission: Literal["sandbox", "full"] = "sandbox"
    auto_restart: bool = True
    migration_required: bool = Field(default=False, exclude=True)

    @model_validator(mode="before")
    @classmethod
    def legacy(cls, value):
        if isinstance(value, dict):
            value = dict(value)
            if value.get("transport") == "sdk":
                for old, new in (
                    ("bin", "sdk_bin"),
                    ("api_provider", "sdk_provider"),
                    ("model", "sdk_model"),
                    ("reasoning_effort", "sdk_thinking"),
                ):
                    if old in value and new not in value:
                        value[new] = value[old]
            # 新格式字段都为空或默认值的旧配置才需要迁移，留下的旧键不影响新配置。
            value["migration_required"] = (
                value.get("transport", "desktop") == "desktop"
                and not any(
                    value.get(key) not in (None, "", cls.model_fields[key].default)
                    for key in NEW_KEYS
                )
                and any(
                    value.get(key)
                    for key in ("bin", "api_provider", "base_url", "provider", "model")
                )
            )
        return value


@dataclass
class _Turn:
    context: Any
    binding: dict
    client: DesktopClient
    approve: Approver
    ask: Asker
    token: str = field(default_factory=lambda: secrets.token_urlsafe(32))
    request_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    proof: dict = field(default_factory=dict)
    usage: UsageInfo = field(default_factory=UsageInfo)
    seen: set[int] = field(default_factory=set)
    settlements: dict[tuple, tuple[str, str]] = field(default_factory=dict)
    metered: set[tuple] = field(default_factory=set)
    request_time: int | None = None
    responses: dict[str, str] = field(default_factory=dict)
    remote_turn: int | None = None
    compactions: dict[str, str] = field(default_factory=dict)
    summary_seq: tuple[str, int, dict] | None = None
    prune_seq: tuple[int, int] | None = None
    admitted: bool = False
    retries_used: int = 0
    terminal_received: bool = False
    text_only: bool = False
    has_actions: bool = False
    stop_confirmation: str = "not_requested"
    revoked: bool = False
    pending: set = field(default_factory=set)
    bridge_tasks: set = field(default_factory=set)
    event_ids: set[str] = field(default_factory=set)
    calls: dict[str, dict] = field(default_factory=dict)
    calls_saved: bool = False
    checked_at: float = 0.0

    dirty: dict = field(default_factory=dict)
    cold_revision: int | None = None

    def check_cold_inbox(self, projection, preset) -> None:
        """核对未加载会话的持久收件箱，提交前的只读快照须仍是同一修订。"""
        values = projection.get("values") if isinstance(projection, dict) else None
        inbox = values.get("inbox") if isinstance(values, dict) else None
        if (
            not isinstance(inbox, dict)
            or projection.get("kind") != "sequenced"
            or not isinstance(preset, str)
            or values.get("agentPreset") != preset
            or inbox.get("next-turn") != []
            or inbox.get("next-step") != []
        ):
            raise DshUnavailable("桌面端原会话仍有待处理输入或状态无法核验，暂未提交。")
        revision = projection.get("asOfSeq")
        if (
            type(revision) is not int
            or revision < 0
            or (self.cold_revision is not None and revision != self.cold_revision)
        ):
            raise DshUnavailable("桌面原会话在连接时已变化，未提交输入。")
        self.cold_revision = revision

    def note_pressure(self, pressure):
        """记录会话起始时官方计量投影的快照，不用于签发额度或授权。"""
        if isinstance(pressure, dict):
            values = {
                key: pressure[key]
                for key in ("pressureTokens", "projectedTokens", "contextWindow")
                if type(pressure.get(key)) is int and 0 <= pressure[key] < 2**32
            }
            if values:
                self.context.run.operations.setdefault("dsh", {})["pressure"] = values

    def note_compaction(self, event, kind, data, seq):
        """按轮次暂存原生压缩的无正文证据，认领后才发布。"""
        pending = self.summary_seq
        self.summary_seq = None
        prune = self.prune_seq
        self.prune_seq = None
        op = event.get("surfaceOp")
        replacement = isinstance(op, dict) and all(
            type(op.get(k)) is int for k in ("startSeq", "endSeq")
        )
        if self.admitted and kind == "compaction/prune":
            span = data.get("shadowedRange")
            if (
                isinstance(span, dict)
                and type(span.get("start")) is int
                and type(span.get("end")) is int
                and (0 <= span["start"] < seq and span.get("end") == span["start"])
            ):
                self.prune_seq = seq, span["start"]
        if (
            prune
            and kind == "tool/result"
            and seq == prune[0] + 1
            and replacement
            and (
                event.get("surfaceOp")
                == {"op": "replace", "startSeq": prune[1], "endSeq": prune[1]}
            )
        ):
            info = self.context.run.operations.setdefault("dsh", {})
            info["pruned_results"] = info.get("pruned_results", 0) + 1
        if pending and pending[1] + 1 == seq and kind == "user/message":
            if replacement and op == pending[2]:
                self.compactions[pending[0]] = "replaced"
        ident = data.get("compactionId")
        if (
            type(self.remote_turn) is int
            and (
                (type(data.get("turn")) is int and data["turn"] == self.remote_turn)
                or (kind == "compaction/summary" and "turn" not in data)
            )
            and isinstance(ident, str)
            and 0 < len(ident) <= 128
        ):
            if kind == "compaction/start" and len(self.compactions) < 16:
                self.compactions.setdefault(ident, "started")
            elif ident in self.compactions:
                if (
                    kind == "compaction/summary"
                    and self.compactions[ident] == "started"
                ):
                    span = data.get("shadowedRange")
                    if (
                        isinstance(span, dict)
                        and all(type(span.get(k)) is int for k in ("start", "end"))
                        and 0 <= span["start"] <= span["end"] < seq
                    ):
                        self.summary_seq = (
                            ident,
                            seq,
                            {
                                "op": "replace",
                                "startSeq": span["start"],
                                "endSeq": span["end"],
                            },
                        )
                elif kind == "compaction/end" and self.compactions[ident] in {
                    "started",
                    "replaced",
                }:
                    if "error" in data:
                        self.compactions[ident] = (
                            "not_smaller"
                            if str(data["error"]).startswith("summary is not smaller")
                            else "failed"
                        )
                    else:
                        self.compactions[ident] = (
                            "reduced"
                            if self.compactions[ident] == "replaced"
                            else "unconfirmed"
                        )
        if (
            self.admitted
            and self.compactions
            and kind in {"user/message", "compaction/start", "compaction/end"}
        ):
            states = list(self.compactions.values())
            self.context.run.operations.setdefault("dsh", {})["compaction"] = {
                "attempts": len(states),
                "last": states[-1],
                "reduced": states.count("reduced"),
            }

    def stage(self, **changes):
        """记下随后一次写入时保存的绑定字段，供同步解析流程使用

        参数:
            **changes: 绑定视图字段
        """
        self.binding.update(changes)
        self.dirty.update(changes)

    async def update_binding(self, **changes):
        """连同暂存字段一起按修订号写入绑定

        参数:
            **changes: 绑定视图字段
        """
        changes = {**self.dirty, **changes}
        if changes:
            await DshBindings.save(self.binding, **changes)
        self.dirty.clear()

    async def mark_submission(
        self,
        phase: Literal["not_submitted", "unknown", "accepted"],
        *,
        sdk_route: str | None = None,
    ):
        """在发送边界持久化本轮提交状态，通信中断时不覆盖旧收据。"""
        flight = self.binding.get("inflight") or {}
        if flight.get("run_id") != self.context.run.run_id:
            raise DshUnavailable("运行归属已变化，未提交输入。")
        diagnostics = self.context.run.operations.setdefault("dsh", {})
        changes: dict[str, Any] = {"inflight": {**flight, "submission": phase}}
        if phase == "accepted":
            changes.update(
                delivery_note=None, delivery_issue=None, delivery_receipt=None
            )
            if flight.get("input_id"):
                changes["accepted_input"] = flight["input_id"]
            if sdk_route is not None:
                # 接入已有会话也会记录线路，只有 SDK 确认接收后才有提交凭据。
                changes.update(
                    created=True, sdk_route=sdk_route, sdk_route_submitted=True
                )
                if self.binding.get("sdk_isolated"):
                    changes.update(sdk_scope=self.context.run.run_id, sdk_isolated=None)
        if self.binding.get("pending_recovery"):
            diagnostics["recovery_submission"] = phase
            if phase == "accepted":
                changes["pending_recovery"] = None
        await self.update_binding(**changes)
        diagnostics["submission"] = phase

    @property
    def lease_path(self) -> Path:
        """本轮守卫授权文件的路径"""
        return DSH_PATH / "leases" / (self.binding["remote_id"] + ".json")

    def write_lease(self, **extra: Any) -> None:
        """写入供桌面守卫校验的本轮授权，有效期为整轮时限

        参数:
            **extra: 附加字段
        """
        from .dsh_connection import DshConnection
        from .dsh_tools import bridge_lease

        port = DshConnection.port()
        self.lease_path.parent.mkdir(parents=True, exist_ok=True)
        write_json_locked(
            self.lease_path,
            {
                "sessionId": self.binding["remote_id"],
                "runId": self.context.run.run_id,
                "requestId": self.request_id,
                "token": self.token,
                "bridge": bridge_lease(self),
                "expires": time.time() + (self.context.run.timeout or 900),
                "authorize": f"http://127.0.0.1:{port}/zhenxun/api/ai/dsh/authorize",
                **extra,
            },
        )

    def inflight(self) -> dict:
        """提交前写入会话映射的本轮在途记录

        返回:
            dict: 在途记录
        """
        return {
            "boot": BOOT_ID,
            "run_id": self.context.run.run_id,
            "request_id": self.request_id,
            "submission": "not_submitted",
            "input_id": self.context.state.get("_dsh_input_id"),
        }

    def can_continue(self) -> bool:
        """只在托管聊天的单条答复已确认结束、未调用工具且无在途交互时允许续答。"""
        flight = self.binding.get("inflight") or {}
        bridge = self.context.state.get("_dsh_chat_tools")
        return (
            self.binding.get("mode") == "chat"
            and not self.binding.get("native")
            and bool(self.binding.get("created"))
            and not self.binding.get("quarantined")
            and not self.text_only
            and self.admitted
            and self.terminal_received
            and self.revoked
            and bool(self.proof)
            and len(self.responses) == 1
            and not self.has_actions
            and not self.calls
            and "model_error" not in self.context.run.operations.get("dsh", {})
            and not self.pending
            and not self.event_ids
            and not self.bridge_tasks
            and not (bridge and bridge.receipts)
            and not self.context.run.operations.get("dsh", {}).get("asked")
            and flight.get("boot") == BOOT_ID
            and flight.get("run_id") == self.context.run.run_id
            and flight.get("request_id") == self.request_id
            and flight.get("submission") == "accepted"
        )

    def note_model_error(self, error: dict) -> None:
        """仅记录本轮终止事件的安全诊断，不保存上游正文、请求头或本地 RPC 编号。"""
        diagnostics: dict[str, Any] = {}
        info = self.context.run.operations.setdefault("dsh", {})
        info["model_error"] = diagnostics
        code = error.get("code")
        if code in (
            "AUTH",
            "STREAM_CLOSED",
            "EMPTY_RESPONSE",
            "SERVER",
            "TIMEOUT",
            "RATE_LIMIT",
            "TRANSPORT",
            "CONTEXT_WINDOW_EXCEEDED",
            "INVALID_REQUEST",
            "PERMISSION_DENIED",
            "MODEL_NOT_FOUND",
        ):
            diagnostics["code"] = code
        status = error.get("status") or error.get("statusCode")
        if isinstance(status, str) and re.fullmatch("[1-5][0-9]{2}", status):
            status = int(status)
        if type(status) is int and 100 <= status <= 599:
            diagnostics["status"] = status

        tools = self.context.run.operations.get("dsh_tools") or {}
        if tools or self.calls:
            diagnostics["stage"] = (
                "after_tools"
                if any(t.get("settled") for t in tools.values())
                else "tool_started"
            )
        elif self.text_only or any(
            k == "assistant/message" for k, _ in self.settlements
        ):
            diagnostics["stage"] = "follow_up"
        elif self.retries_used or info.get("retry"):
            diagnostics["stage"] = "retry"
        elif self.request_time is not None or self.settlements:
            diagnostics["stage"] = "initial"

        message = str(error.get("message") or "")[:1024]
        hint = _upstream_hint(message)
        if hint:
            diagnostics["hint"] = hint
        request_id = _upstream_request_id(error, message, self.request_id)
        if request_id:
            diagnostics["request_id"] = request_id
        if code == "CONTEXT_WINDOW_EXCEEDED":
            for key, pattern in (
                (
                    "window",
                    r"context (?:window|length)(?: is| of|:)?\s*([0-9,]+)",
                ),
                (
                    "input",
                    r"([0-9,]+)\s*(?:input tokens|"
                    r"(?:tokens )?in (?:the|your) messages)",
                ),
                (
                    "output",
                    r"([0-9,]+)\s*(?:output tokens|"
                    r"(?:tokens )?(?:for|in) the completion)",
                ),
            ):
                value = error.get(key)
                if type(value) is not int:
                    match = re.search(pattern, message, re.I)
                    value = (
                        int(match[1].replace(",", ""))
                        if match and match[1].replace(",", "").isdigit()
                        else None
                    )
                if type(value) is int and 0 <= value < 2**32:
                    diagnostics[key] = value
            # 中转服务的实际窗口可能小于原生模型目录，沿用时以本次拒绝为准。
            window = diagnostics.get("window")
            model = self.binding.get("model")
            if model and window and info.get("model") == model:
                limits = {"model": model, "window": window}
                output = diagnostics.get("output")
                if output and output < window:
                    limits["output"] = output
                self.stage(context_limits=limits)

    def finish(self, outcome: str) -> tuple[str, UsageInfo, str]:
        """按远端报告的结束原因给出本轮结果，远端明确报告未完成时按失败处理

        参数:
            outcome: 远端报告的结束原因

        返回:
            tuple[str, UsageInfo, str]: 最终文本、用量与结束原因
        """
        if outcome == "error":
            error = self.context.run.operations.get("dsh", {}).get("model_error") or {}
            if error.get("code") == "CONTEXT_WINDOW_EXCEEDED":
                last = (
                    self.context.run.operations["dsh"].get("compaction", {}).get("last")
                )
                result = {
                    "failed": "原生整理失败，",
                    "not_smaller": "原生整理未减少内容，",
                    "reduced": "原生整理后仍超限，",
                }.get(last, "")
                raise DshUnavailable(
                    f"DSH 模型上下文已满，{result}已保留会话，本轮未重发。"
                    "请换用更大窗口的模型、整理上下文或手动新建会话。"
                )
            status = error.get("status")
            reason = (
                "模型服务鉴权失败"
                if status == 401 or error.get("code") == "AUTH"
                else "模型请求失败"
            )
            if status:
                reason += f"（HTTP {status}）"
            if self.retries_used:
                reason += f"，本轮已重试模型请求 {self.retries_used} 次"
            if error.get("stage") in {"after_tools", "tool_started"}:
                if self.retries_used:
                    raise DshUnavailable(f"DSH {reason}，未重放已有工具调用。")
                raise DshUnavailable(f"DSH {reason}，本轮已有工具调用，未自动重发。")
            raise DshUnavailable(f"DSH {reason}，没有生成回复。")
        if outcome != "completed":
            raise DshUnavailable(f"DSH 本轮未完成（{outcome}），没有生成回复。")
        return self.final_text(), self.usage, outcome

    async def verify_authorization(self) -> None:
        """运行期间每隔 5 秒复核本轮授权，超管、人设或模式变化时停止本轮"""
        if time.monotonic() - self.checked_at < 5:
            return
        self.checked_at = time.monotonic()
        PermissionUtils.ensure_current(self.context)
        check = self.context.state.get("_dsh_authorization_check")
        if check and await check() != self.binding["mode"]:
            raise DshUnavailable("DSH 模式或当前授权已变化，本轮已停止。")

    def final_text(self) -> str:
        """本轮最终答复：最后一条模型消息的文本，为空时取最近一条有文本的消息

        伴随工具调用的中间文本不并入答复

        返回:
            str: 答复文本
        """
        texts = list(self.responses.values())
        if texts and texts[-1].strip():
            return texts[-1]
        return next((t for t in reversed(texts) if t.strip()), "")

    async def answer_questions(self, questions: list[dict]) -> list[dict]:
        """逐个向用户转述 DSH 的提问并收集答复，回复选项编号时视为选中该项

        参数:
            questions: DSH 提问列表

        返回:
            list[dict]: 按 DSH 格式组织的答复
        """
        answers = []
        for q in questions:
            options = [str(o.get("label", "")) for o in q.get("options") or []]
            question = str(q.get("question", ""))
            if q.get("detail"):
                question += "\n\n" + str(q["detail"])
            if options:
                question += "\n" + "\n".join(
                    f"{i}. {label}" for i, label in enumerate(options, 1)
                )
            reply = (await self.ask(question)).strip()
            if reply.isdigit() and 0 < int(reply) <= len(options):
                reply = options[int(reply) - 1]
            answers.append(
                {
                    "id": q.get("id"),
                    "selected": [reply] if reply in options else [],
                    **({"custom": reply} if reply not in options else {}),
                }
            )
        return answers


class DshRuntime:
    """仅管理真寻拥有的桌面轮次；运行撤销与消息投递分别结算。"""

    _turns: ClassVar[dict[str, _Turn]] = {}
    # 每种 SDK 模式只保留最近一次成功；换地址、凭据或进程后代次自然失效。
    _sdk_success: ClassVar[dict[str, tuple[str, str, float]]] = {}

    @staticmethod
    def _compaction_group(version: str) -> dict:
        """生成仅作用于真寻聊天预设的原生压缩组件。"""
        config = {"maxOverflowRetries": 0}
        if controller_series(version) < (0, 4):
            config["compactionRetries"] = 0
        return {
            "id": "compaction",
            "name": "cordis:group",
            "group": True,
            "isolate": {"compaction": True, "toolResultPruner": True},
            "config": [
                {
                    "id": "compaction-basic",
                    "name": "@deepseek-ai/dsh-compaction-basic",
                    "config": config,
                },
                {
                    "id": "tool-result-pruner",
                    "name": "@deepseek-ai/dsh-compaction-tool-result-pruner",
                    "config": {
                        "thresholdChars": 8192,
                        "headChars": 4096,
                        "tailChars": 1024,
                    },
                },
            ],
        }

    @staticmethod
    def desktop_entries(version: str) -> tuple[dict, dict]:
        """生成绑定当前真寻目录与守卫修订的聊天预设和顶层转发组件。"""
        guard = INTEGRATION.resolve()
        revision = hashlib.sha256(guard.read_bytes()).hexdigest()
        plugins = [
            DshRuntime._compaction_group(version),
            {
                "id": "zhenxun-guard",
                "name": f"{guard.as_uri()}?revision={revision}",
                "config": {"root": str(DSH_PATH.resolve()), "mode": "chat"},
            },
        ]
        if controller_series(version) < (0, 3):
            plugins.insert(1, LEGACY_EXECUTOR.copy())
        preset = {
            "id": "preset-zhenxun-chat",
            "name": "@deepseek-ai/dsh-agent-preset",
            "config": {
                "id": CHAT_PRESET,
                "name": "Zhenxun chat",
                "plugins": plugins,
            },
        }
        return preset, {
            "id": "zhenxun-forwarding-retry",
            "name": plugins[-1]["name"],
            "config": {"root": str(DSH_PATH.resolve()), "mode": "bridge"},
        }

    @classmethod
    def chat_preset_patch(cls, version: str) -> str:
        """返回普通聊天预设的 YAML 表示。"""
        return yaml.safe_dump(
            [{"insert": [cls.desktop_entries(version)[0]]}], sort_keys=False
        )

    @staticmethod
    def verify_preset(document: dict, version: str) -> str:
        """核对聊天专用预设的完整组成与守卫文件修订，不接受同名替代能力。"""
        try:
            rows = yaml.safe_load(document["content"])
            if isinstance(rows, list):
                group = DshRuntime._compaction_group(version)
                if group in rows:
                    rows.remove(group)
            wanted = {"zhenxun-guard"}
            if controller_series(version) < (0, 3):
                wanted.add(LEGACY_EXECUTOR["id"])
            if (
                not isinstance(rows, list)
                or len(rows) != len(wanted)
                or {r.get("id") for r in rows} != wanted
            ):
                raise ValueError
            for row in rows:
                if set(row) - {"id", "name", "config"}:
                    raise ValueError
                name, config = row["name"], row.get("config") or {}
                if row["id"] == LEGACY_EXECUTOR["id"]:
                    if row != LEGACY_EXECUTOR:
                        raise ValueError
                else:
                    uri = urlsplit(name)
                    digest = hashlib.sha256(INTEGRATION.read_bytes()).hexdigest()
                    if (
                        uri.scheme != "file"
                        or uri.netloc
                        or uri.fragment
                        or uri.query != "revision=" + digest
                    ):
                        raise ValueError
                    source = Path(url2pathname(uri.path))
                    if (
                        source.name != "dsh_guard.mjs"
                        or hashlib.sha256(source.read_bytes()).hexdigest() != digest
                    ):
                        raise ValueError
                    if (
                        set(config) != {"root", "mode"}
                        or config["mode"] != "chat"
                        or Path(config["root"]).resolve() != DSH_PATH.resolve()
                    ):
                        raise ValueError
            return hashlib.sha256(document["content"].encode()).hexdigest()
        except (
            OSError,
            ValueError,
            TypeError,
            KeyError,
            AttributeError,
            yaml.YAMLError,
        ) as exc:
            raise DshUnavailable(
                "DSH 接入组件或预设校验未通过，"
                "请在「DSH 设置」中重新点击「配置并连接」。",
                {"category": "desktop_reload_required"},
            ) from exc

    @staticmethod
    async def desktop_login(client):
        """读取桌面账号状态，不将未知响应当成已登录。"""
        account = await client.rpc("account/getState", args={})
        state = account.get("status") if isinstance(account, dict) else None
        if state not in ("signed-out", "credential-stored"):
            raise DshUnavailable("桌面登录状态无法确认。")
        return state

    @staticmethod
    def _forwarding_ready(client, revision):
        """核验所连桌面进程实际加载的转发守卫。"""
        path = DSH_PATH / "forwarding-ready.json"
        try:
            if path.stat().st_mtime < client.identity[1]:
                return False
            marker = json.loads(path.read_bytes())
        except (ValueError, OSError):
            return False
        return (
            isinstance(marker, dict)
            and marker.get("pid") == client.identity[0]
            and marker.get("revision") == revision
        )

    @classmethod
    async def _desktop_readiness(cls, client, revision) -> dict:
        presets = await client.rpc("agentPresets/list", args={})
        entries = presets if isinstance(presets, list) else presets["presets"]
        ready = {
            "native_ready": cls._forwarding_ready(client, revision),
            "standard_ready": any(p.get("id") == "standard" for p in entries),
            "presets": {"chat": any(p.get("id") == CHAT_PRESET for p in entries)},
        }
        if ready["presets"]["chat"]:
            document = await client.rpc(
                "agentPresets/read", args={"agentPreset": CHAT_PRESET}
            )
            try:
                cls.verify_preset(document, client.version)
            except DshUnavailable:
                ready["presets"]["chat"] = False
                ready["chat_preset_issue"] = "普通聊天预设与当前真寻守卫不一致。"
            else:
                ready["chat_compaction_declared"] = cls._compaction_group(
                    client.version
                ) in yaml.safe_load(document["content"])
                if not ready["chat_compaction_declared"]:
                    ready["chat_preset_issue"] = (
                        "普通聊天可用，当前预设未声明原生压缩。"
                    )
        else:
            ready["chat_preset_issue"] = "桌面未加载真寻普通聊天预设。"
        return ready

    @classmethod
    async def status(cls, settings: DshSettings, *, inspect_profile=False) -> dict:
        """只读检查当前执行端；管理页另行检查桌面磁盘配置。"""
        if settings.transport == "sdk":
            from .dsh_sdk import SdkClient

            return await SdkClient.status(settings)
        return await cls.desktop_connection(
            settings, "check" if inspect_profile else None
        )

    @classmethod
    def _desktop_busy(cls) -> bool:
        """本进程是否有进行中的桌面运行"""
        return any(
            t.binding.get("transport") == "desktop" and not t.revoked
            for t in list(cls._turns.values())
        )

    @classmethod
    async def ensure_idle(cls, client, message: str) -> None:
        """确认桌面所有会话都未运行且本进程没有进行中的桌面运行

        参数:
            client: 桌面连接
            message: 不空闲时的提示
        """
        listing = await client.rpc("session/list", {})
        if (
            not isinstance(listing, dict)
            or not isinstance(listing.get("items"), list)
            or any(
                not isinstance(row, dict) or row.get("running") is not False
                for row in listing["items"]
            )
            or cls._desktop_busy()
        ):
            raise DshUnavailable(message)

    RESTART_COOLDOWN = 600
    """两次自动重启桌面的最短间隔（秒）"""
    _restarted_at: ClassVar[float] = float("-inf")
    _restarting: ClassVar[bool] = False

    @classmethod
    async def restart_desktop(cls, client, settings: DshSettings) -> None:
        """桌面空闲时重启以加载新的接入组件，冷却期内不重复重启

        参数:
            client: 桌面连接，重启前会被关闭
            settings: 当前 DSH 设置
        """
        from .dsh_desktop import restart_desktop

        if not settings.auto_restart:
            raise DshUnavailable("未开启自动重启桌面。")
        if cls._restarting:
            raise DshUnavailable("DSH 桌面正在自动重启，请稍后再试。")
        if time.monotonic() - cls._restarted_at < cls.RESTART_COOLDOWN:
            raise DshUnavailable("桌面刚自动重启过，请手动重启 DSH 桌面。")
        busy = "桌面有任务正在运行，未自动重启。"
        cls._restarting = True
        try:
            await cls.ensure_idle(client, busy)
            identity = client.identity
            await client.close()

            def stopping():
                if cls._desktop_busy():
                    raise DshUnavailable(busy)
                cls._restarted_at = time.monotonic()

            logger.info("DSH 桌面需要加载新的接入组件，正在自动重启桌面", LOG_NAME)
            await restart_desktop(identity, before_stop=stopping)
            logger.info("DSH 桌面已自动重启", LOG_NAME)
        finally:
            cls._restarting = False

    @classmethod
    async def desktop_connection(
        cls,
        settings: DshSettings,
        action: Literal["check", "configure"] | None,
        *,
        client=None,
    ) -> dict:
        """连接选定桌面，显式配置时合并 profile，再验证实际加载结果。"""
        from zhenxun.services.ai.llm.api import text_media_capabilities

        if settings.transport != "desktop":
            raise DshUnavailable("当前未选择 DSH 桌面。")
        media = text_media_capabilities()
        result = {
            "transport": "desktop",
            "connected": False,
            "logged_in": None,
            "guard_ready": None,
            "version": None,
            "presets": {},
            "capabilities": {
                "memory": False,
                "knowledge": False,
                "background": False,
                "shell": False,
                "subagents": False,
                "workspace_tools": True,
                "chat_tool_bridge": "requires_verified_preset",
                "images": True,
                "image_input": "native",
                "media_to_text": media,
                "native_agent": True,
            },
            "retry_policy": {
                "scope": "run",
                "max_retries": 4,
                "max_attempts": 5,
                "delays_seconds": [2, 5, 10, 20],
            },
            "migration_required": settings.migration_required,
        }
        if settings.migration_required:
            result["reason"] = (
                "DSH 配置仍是旧格式：请在 WebUI 的「AI 聊天 → DSH 设置」中"
                "重新选择连接方式并保存（桌面端可留空自动发现，无需 API Key）。"
            )
            return result
        owned = client is None
        try:
            location = (settings.desktop_url, settings.home, settings.desktop_install)
            profile = {}
            if action and owned:
                target, home = await asyncio.to_thread(discover_desktop, *location)
                profile = result["desktop_profile"] = {
                    "executable": str(target.executable),
                    "path": str(home.resolve() / "profiles/desktop/cordis.patch.yml"),
                }
                client = await DesktopClient.connect(target, home)
            elif owned:
                client = await DesktopClient.open(*location)
            else:
                profile = result["desktop_profile"] = {
                    "executable": str(client.executable),
                    "path": str(client.home / "profiles/desktop/cordis.patch.yml"),
                }
            result.update(
                connected=True, endpoint=client.endpoint, version=client.version
            )
            if issue := desktop_version_issue(client.version):
                result["reason"] = issue
                return result
            if action:
                from .dsh_profile import desktop_profile

                try:
                    entries = cls.desktop_entries(client.version)
                    profile.update(
                        await asyncio.to_thread(desktop_profile, client.home, entries)
                    )
                    if action == "configure" and profile.get("state") == "needs_config":
                        await cls.ensure_idle(
                            client, "桌面有活动或尚未确认空闲，未重新加载接入配置。"
                        )
                        profile.update(
                            await asyncio.to_thread(
                                desktop_profile, client.home, entries, write=True
                            )
                        )
                except DshUnavailable as exc:
                    profile.update(state="blocked", reason=str(exc))
            login = await cls.desktop_login(client)
            result.update(login_state=login, logged_in=login == "credential-stored")
            if not result["logged_in"] and not action:
                result["reason"] = "桌面已连接，请先登录。"
                return result
            revision = hashlib.sha256(INTEGRATION.read_bytes()).hexdigest()
            ready = await cls._desktop_readiness(client, revision)
            if action == "configure" and profile.get("state") == "current":
                for check in range(5):
                    if ready.get("chat_compaction_declared") and ready["native_ready"]:
                        break
                    await asyncio.sleep(1)
                    # 转发组件未加载时只等待其本地回执，不反复请求桌面预设。
                    if (
                        check < 4
                        and not ready["native_ready"]
                        and not cls._forwarding_ready(client, revision)
                    ):
                        continue
                    ready = await cls._desktop_readiness(client, revision)
            result.update(ready)
            if action:
                profile["loaded"] = bool(
                    ready.get("chat_compaction_declared") and ready["native_ready"]
                )
            if result.get("chat_preset_issue"):
                result["chat_preset_patch"] = cls.chat_preset_patch(client.version)
            result["reason"] = (
                "桌面已连接，每轮执行前会再次校验授权。"
                if result["logged_in"]
                else "桌面已连接，请先登录。"
            )
        except (Exception, RunInterrupted) as exc:
            if action and isinstance(exc, DshUnavailable) and exc.details:
                result.setdefault("desktop_profile", {}).update(exc.details)
            result["reason"] = (
                str(exc)
                if isinstance(exc, DshUnavailable)
                else "DSH 桌面状态不可确认。"
            )
        finally:
            if owned and client:
                await client.close()
        return result

    @classmethod
    def _recent_success(cls, turn: _Turn) -> bool:
        """只接受本轮或同一 SDK 工作进程、同一模型五分钟内的完整回答。"""
        context = turn.context
        model = context.run.current_model
        cutoff = time.monotonic() - 300
        generation = getattr(turn.client, "generation", None)
        recent = context.state.get("_dsh_success")
        if recent and recent[:2] == (generation, model) and recent[2] >= cutoff:
            return True
        if turn.binding.get("transport") != "sdk" or not generation or not model:
            return False
        last = cls._sdk_success.get(turn.binding["mode"])
        return bool(last and last[:2] == (generation, model) and last[2] >= cutoff)

    @classmethod
    async def authorize(cls, token: str, payload: dict) -> dict:
        """按当前运行、会话、预设摘要与真实权限核验一次桌面执行。"""
        turn = next(
            (t for t in cls._turns.values() if secrets.compare_digest(t.token, token)),
            None,
        )
        if turn is None or turn.revoked:
            raise DshUnavailable("运行授权已失效")
        context, binding = turn.context, turn.binding
        PermissionUtils.ensure_current(context)
        current = await DshBindings.current(binding["local_id"], binding["transport"])
        if current is None or current.remote_id != binding["remote_id"]:
            raise DshUnavailable("会话映射已失效")
        if (
            payload.get("sessionId") != binding["remote_id"]
            or payload.get("runId") != context.run.run_id
            or payload.get("revision")
            != hashlib.sha256(INTEGRATION.read_bytes()).hexdigest()
        ):
            raise DshUnavailable("桌面执行归属或守卫修订不匹配")
        if payload.get("scope") in {"retry-check", "retry-commit"}:
            check = context.state.get("_dsh_authorization_check")
            auth_retry = payload.get("authRetry")
            if (
                payload.get("requestId") != turn.request_id
                or current.run_id != context.run.run_id
                or current.input_id != turn.request_id
                or check is None
                or await check() != binding["mode"]
                or turn.revoked
                or turn.terminal_received
                or turn.bridge_tasks
                or context.run.operations.get("uncertain_tools")
                or any(
                    row.get("uncertain")
                    for row in context.run.operations.get("deliveries", {}).values()
                )
                or any(
                    row.get("status") in {"running", "unknown"}
                    for row in context.run.operations.get("dsh_tools", {}).values()
                )
            ):
                raise DshUnavailable("本轮不能继续重试。")
            if context.run.cancellation_token is None:
                raise DshUnavailable("本轮取消凭据不可用。")
            context.run.cancellation_token.raise_if_cancelled()
            deadline = context.run.budget.get("deadline")
            if (
                deadline is None
                or deadline <= time.monotonic()
                or turn.retries_used >= 4
            ):
                raise DshUnavailable("本轮重试预算已结束。")
            if auth_retry and (
                context.state.get("_dsh_auth_retried") or not cls._recent_success(turn)
            ):
                return {"allowed": False}
            if payload["scope"] == "retry-commit":
                if not turn.admitted or current.phase != "submitted":
                    raise DshUnavailable("未确认当前输入已接收，不能重试。")
                if payload.get("retry") != turn.retries_used + 1:
                    raise DshUnavailable("重试序号已失效。")
                if auth_retry:
                    context.state["_dsh_auth_retried"] = True
                turn.retries_used += 1
                context.run.operations.setdefault("dsh", {}).update(
                    retry_scope="run", retries_used=turn.retries_used
                )
            return {
                "allowed": True,
                "used": turn.retries_used,
                "remainingMs": int((deadline - time.monotonic()) * 1000),
            }
        if binding.get("transport") == "sdk":
            raise DshUnavailable("SDK 不使用桌面工具授权。")
        if binding.get("native"):
            raise DshUnavailable("原生转发仅提供本轮重试授权。")
        if (
            binding["preset"] != CHAT_PRESET
            or payload.get("mode") != "chat"
            or payload.get("tools")
        ):
            raise DshUnavailable("桌面工具清单不匹配")
        check = context.state.get("_dsh_authorization_check")
        if check is None or await check() != binding["mode"]:
            raise DshUnavailable("DSH 模式或当前授权已变化")
        name = payload.get("tool")
        if name and turn.text_only:
            raise DshUnavailable("本次续答未授权工具。")
        if name == "web_search":
            from zhenxun.services.ai.config import get_llm_config

            if context.state.get("_dsh_search_source") != "native" or (
                get_llm_config().web_search.mode not in {"native", "auto"}
            ):
                raise DshUnavailable("本轮未授权桌面原生搜索")
        elif name:
            raise DshUnavailable("工具未授权")
        model = payload.get("model") or {}
        provider = model.get("provider")
        if provider and provider not in {
            "deepseek",
            "deepseek-official",
            "deepseek-account",
        }:
            logger.warning(
                f"DSH 桌面当前使用自定义模型提供方 {provider}，继续执行。",
                LOG_NAME,
            )
        turn.proof = {
            "mode": binding["mode"],
            "tools": payload["tools"],
            "model": payload.get("model"),
            "revision": payload["revision"],
        }
        context.run.operations.setdefault("dsh", {}).update(
            {
                "session_id": binding["remote_id"],
                "mode": binding["mode"],
                "guard": "verified",
                "model": payload.get("model"),
                "stop": turn.stop_confirmation,
            }
        )
        if payload.get("model"):
            cls.record_selection(turn, payload["model"])
        return {"allowed": True}

    @classmethod
    async def start(cls, context, binding, settings, approve, ask) -> _Turn:
        from .dsh_connection import DshConnection
        from .dsh_control import DshControl, Foreground

        if settings.transport != binding.get("transport", "desktop"):
            raise DshUnavailable("DSH 连接方式已切换，请重新发送消息。")
        info = context.run.operations.setdefault("dsh", {})
        info["transport"] = settings.transport
        if info.setdefault("submission", "not_submitted") != "not_submitted":
            raise DshUnavailable("本轮输入可能已提交，未重复启动。")
        await DshConnection.listen()
        if settings.transport == "sdk":
            from .dsh_sdk import SdkClient

            return await SdkClient.start_turn(context, binding, settings, approve, ask)
        if settings.migration_required:
            raise DshUnavailable(
                "当前为旧版 DSH 配置，"
                "请先在 WebUI 的「AI 聊天 → DSH 设置」中重新保存连接配置。"
            )
        client = await DesktopClient.open(
            settings.desktop_url, settings.home, settings.desktop_install
        )
        turn = _Turn(context, binding, client, approve, ask)
        cls._turns[context.run.run_id] = turn
        try:
            if cls._restarting:
                raise DshUnavailable("DSH 桌面正在自动重启，请稍后再试。")
            if issue := desktop_version_issue(client.version):
                raise DshUnavailable(issue)
            if await cls.desktop_login(client) != "credential-stored":
                raise DshUnavailable("桌面未登录，未提交问题。")
            guard_revision = hashlib.sha256(INTEGRATION.read_bytes()).hexdigest()
            DshControl.verify_home(binding, client)
            DshControl.check_continuity(binding)

            observed = None
            if binding.get("created") or binding.get("creation") == "before_prompt":
                activity = await Foreground.observe(
                    client, "desktop", binding["remote_id"]
                )
                if activity is Foreground.BUSY:
                    raise DshUnavailable("当前会话正在执行或等待输入。")
                if activity is Foreground.MISSING:
                    if binding["created"]:
                        DshControl.check_missing(binding, client)
                        await DshBindings.replace(binding, "missing")
                        info["recovered"] = "missing"
                elif not binding["created"]:
                    raise DshUnavailable("原会话创建结果待核验，未覆盖或另建会话。")
                else:
                    observed = await Foreground.desktop_projection(
                        client, binding["remote_id"]
                    )
                    if (
                        not isinstance(observed, dict)
                        or observed.get("kind") != "sequenced"
                    ):
                        raise DshUnavailable("桌面会话投影无法核验，已保留原绑定。")
            if not binding["created"] and (
                await Foreground.desktop_projection(client, binding["remote_id"])
                is not None
            ):
                raise DshUnavailable("预留标识已有会话，未覆盖或另建会话。")
            if binding.get("native"):
                await cls._start_native(turn, settings, guard_revision, observed)
                return turn
            document = await client.rpc(
                "agentPresets/read", args={"agentPreset": binding["preset"]}
            )
            if binding["preset"] != CHAT_PRESET:
                raise DshUnavailable("此会话不是真寻聊天预设，请新建会话。")
            preset_revision = cls.verify_preset(document, client.version)
            workspace = (
                Path(binding["cwd"])
                if binding.get("cwd") and binding.get("inherited")
                else DSH_PATH / "workspaces" / binding["owner"]
            )
            group = None
            if binding["mode"] == "chat" and not binding.get("inherited"):
                group = await DshControl.chat_workspace(client)
                workspace = Path(group["path"])
                if binding["created"] and binding.get("cwd") != str(workspace):
                    raise DshUnavailable("工作目录已变化，请核对原工作区。未更换会话。")
            workspace.mkdir(parents=True, exist_ok=True)
            turn.write_lease(
                mode="chat",
                modelSelection=binding.get("model")
                if binding.get("inherited")
                else None,
                cwd=str(workspace.resolve()),
            )
            if not binding["created"]:
                await turn.update_binding(
                    creation="before_prompt",
                    desktop_home=str(client.home),
                    home_identity=DshControl.home_identity(client),
                )
                created = await client.rpc(
                    "session/create",
                    {
                        "sessionId": binding["remote_id"],
                        **(
                            {"workspaceId": group["workspaceId"]}
                            if group
                            else {"cwd": str(workspace.resolve())}
                        ),
                        "agentPreset": binding["preset"],
                    },
                )
                if (
                    not isinstance(created, dict)
                    or created.get("sessionId") != binding["remote_id"]
                    or not turn.proof
                ):
                    raise DshUnavailable(
                        "DSH 接入组件未完成执行前握手，"
                        "请在「DSH 设置」中重新点击「配置并连接」。"
                    )
                await turn.update_binding(
                    created=True,
                    creation=None,
                    desktop_home=str(client.home),
                    home_identity=DshControl.home_identity(client),
                    guard_revision=guard_revision,
                    preset_revision=preset_revision,
                    cwd=str(workspace),
                )
            state = await client.rpc(
                "session/state", {"sessionId": binding["remote_id"]}
            )
            if Foreground.read("desktop", state) is Foreground.BUSY:
                raise DshUnavailable("该 DSH 会话仍有未结束的执行，未提交新输入。")
            if (
                state["active"]
                and not binding.get("inherited")
                and binding.get("preset_revision") != preset_revision
            ):
                raise DshUnavailable("桌面预设已更新，请重启桌面端后继续原会话。")
            if not state["active"]:
                if observed is None:
                    observed = await client.rpc(
                        "session/projections", {"sessionId": binding["remote_id"]}
                    )
                turn.check_cold_inbox(observed, binding["preset"])
            await turn.update_binding(
                quarantined=None,
                inflight=turn.inflight(),
                preset_revision=preset_revision,
                guard_revision=guard_revision,
            )
            return turn
        except BaseException:
            await cls.release(turn)
            raise

    @classmethod
    async def _start_native(cls, turn, settings, revision, observed=None):
        """接入原生 Agent，保留其模型、思考等级、计划模式及执行权限。"""
        from .dsh_control import DshControl, Foreground

        binding, client, context = turn.binding, turn.client, turn.context
        if not cls._forwarding_ready(client, revision):
            raise DshUnavailable(
                "桌面未加载转发组件，请在 WebUI 的 DSH 设置中配置并连接。未发送问题。",
                {"category": "desktop_reload_required"},
            )
        if not binding["created"]:
            presets = await client.rpc("agentPresets/list", args={})
            entries = (
                presets if isinstance(presets, list) else presets.get("presets", [])
            )
            if not any(p.get("id") == "standard" for p in entries):
                raise DshUnavailable("桌面缺少 standard 预设，未创建会话。")
            workspace = DSH_PATH / "agent-workspaces" / binding["owner"]
            workspace.mkdir(parents=True, exist_ok=True)
            await turn.update_binding(
                creation="before_prompt",
                desktop_home=str(client.home),
                home_identity=DshControl.home_identity(client),
            )
            created = await client.rpc(
                "session/create",
                {
                    "sessionId": binding["remote_id"],
                    "cwd": str(workspace.resolve()),
                    "agentPreset": "standard",
                },
            )
            if (
                not isinstance(created, dict)
                or created.get("sessionId") != binding["remote_id"]
            ):
                raise DshUnavailable("桌面返回了不同会话，未提交问题。")
            await turn.update_binding(
                created=True,
                creation=None,
                desktop_home=str(client.home),
                home_identity=DshControl.home_identity(client),
                cwd=str(workspace.resolve()),
            )
        if observed is None:
            observed = await Foreground.desktop_projection(client, binding["remote_id"])
        if not observed or observed.get("kind") != "sequenced":
            raise DshUnavailable("原会话不存在或需要桌面处理格式升级。")
        info = DshControl.describe(
            {
                "sessionId": binding["remote_id"],
                "projections": observed,
                "cwd": binding.get("cwd"),
            }
        )
        if info["subagent"]:
            raise DshUnavailable("子代理会话不能作为独立会话接入。")
        state = await client.rpc("session/state", {"sessionId": binding["remote_id"]})
        if Foreground.read("desktop", state) not in {
            Foreground.IDLE,
            Foreground.UNLOADED,
        }:
            raise DshUnavailable("桌面会话仍有任务或等待输入，未抢占原任务。")
        if not state["active"]:
            turn.check_cold_inbox(observed, info["preset"])
        await client.rpc(
            "workspace/unarchiveSession", {"sessionId": binding["remote_id"]}
        )
        if not state["active"]:
            refreshed = await Foreground.desktop_projection(
                client, binding["remote_id"]
            )
            turn.cold_revision = None
            turn.check_cold_inbox(refreshed, info["preset"])
            observed = refreshed
        remote_permission = await cls.align_permission(turn, settings, observed)
        turn.write_lease(native=True)
        await turn.update_binding(
            model=info["model"],
            plan=info["plan"],
            preset=info["preset"],
            title=info["title"],
            remote_permission=remote_permission,
            quarantined=None,
            inflight=turn.inflight(),
        )
        turn.proof = {
            "mode": "native",
            "model": info["model"],
            "preset": info["preset"],
        }
        context.run.operations["dsh"] = {
            **context.run.operations.get("dsh", {}),
            "session_id": binding["remote_id"],
            "mode": "native",
            "guard": "desktop_permissions",
            "model": info["model"],
            "preset": info["preset"],
            "plan": info["plan"],
            "stop": "not_requested",
            "background_stop_guarantee": False,
        }
        cls.record_selection(turn, info["model"])

    @staticmethod
    async def align_permission(turn: _Turn, settings, observed) -> str | None:
        """真寻创建的 Agent 会话按真寻权限设置切换桌面权限预设，接入的已有会话只读取

        参数:
            turn: 本轮运行
            settings: DSH 设置
            observed: 会话投影

        返回:
            str | None: 会话当前的权限预设
        """
        binding = turn.binding
        values = (observed or {}).get("values") or {}
        current = (values.get("permissions") or {}).get("currentValue")
        if binding.get("inherited"):
            return current
        wanted = PERMISSION_PRESETS[settings.permission]
        if current != wanted:
            result = await turn.client.rpc(
                "commands/execute",
                args={
                    "agentId": binding["remote_id"],
                    "line": f"/permission {wanted}",
                    "submittedAttachments": [],
                },
            )
            outcome = result.get("result") if isinstance(result, dict) else None
            if not isinstance(outcome, dict) or outcome.get("kind") != "success":
                raise DshUnavailable("桌面未确认 Agent 权限切换，未提交问题。")
        if binding.get("permission") != settings.permission:
            turn.stage(permission=settings.permission)
        return wanted

    @classmethod
    async def text_follow_up(cls, previous: _Turn) -> _Turn:
        """在同一会话和时限内签发无工具的续答请求，独立核对收据并累计用量。"""
        from .dsh_control import Foreground

        context, binding = previous.context, previous.binding
        run = context.run
        client: Any = previous.client
        if cls._turns.get(run.run_id) is not previous or not previous.can_continue():
            raise DshUnavailable("无法确认上一请求已安全结束，未提交续答。")
        PermissionUtils.ensure_current(context)
        turn = _Turn(
            context,
            binding,
            client,
            previous.approve,
            previous.ask,
            usage=previous.usage,
            retries_used=previous.retries_used,
            text_only=True,
        )
        flight = turn.inflight()
        sdk = binding["transport"] == "sdk"
        if sdk:
            if client.run_id != run.run_id or not client.message_id:
                raise DshUnavailable("SDK 上一请求收据不匹配，未提交续答。")
            receipt = await client.call(
                "detach", {"run_id": run.run_id, "outcome": "completed"}, timeout=3
            )
            if not receipt or receipt.get("detached") is not True:
                raise DshUnavailable("未确认 SDK 已释放上一请求，未提交续答。")
            # SDK 用运行号幂等；本地运行不变，续答另用独立的宿主收据。
            flight["sdk_run_id"] = turn.request_id
            turn.proof = previous.proof
        elif (
            await Foreground.observe(client, "desktop", binding["remote_id"])
            is not Foreground.IDLE
        ):
            raise DshUnavailable("桌面会话已不再空闲，未提交续答。")
        PermissionUtils.ensure_current(context)
        await previous.update_binding(inflight=flight)
        context.state.pop("_dsh_chat_tools", None)
        context.state["_dsh_search_source"] = "off"
        if sdk:
            client.run_id = turn.request_id
            client.message_id = None
        else:
            turn.write_lease(
                mode="chat",
                cwd=str(Path(binding["cwd"]).resolve()),
                modelSelection=binding.get("model")
                if binding.get("inherited")
                else None,
                expires=time.time() + max(0, run.budget["deadline"] - time.monotonic()),
            )
        run.operations["dsh"]["submission"] = "not_submitted"
        cls._turns[run.run_id] = turn
        return turn

    @classmethod
    async def prompt(cls, turn: _Turn, content: list[dict]):
        if turn.binding.get("transport") == "sdk":
            return await turn.client.prompt(turn, content)
        from websockets.exceptions import WebSocketException

        if any(block.get("type") not in {"text", "image"} for block in content):
            raise DshUnavailable("DSH 不支持本次输入的附件类型。")

        async def collect():
            await turn.client.verify_process()
            async with turn.client.mux() as ws:
                follow, events = uuid.uuid4().hex, uuid.uuid4().hex
                await ws.send(
                    json.dumps(
                        {
                            "type": "open",
                            "streamId": follow,
                            "endpoint": "session/follow",
                            "payload": {
                                "args": {
                                    "request": {
                                        "address": {
                                            "kind": "session",
                                            "sessionId": turn.binding["remote_id"],
                                        },
                                        "activate": False,
                                        "maxMessages": 1,
                                    }
                                }
                            },
                        }
                    )
                )
                await ws.send(
                    json.dumps(
                        {
                            "type": "open",
                            "streamId": events,
                            "endpoint": "$events",
                            "payload": {"args": {}},
                        }
                    )
                )
                ready = False
                client_id = None
                submitted = False
                while True:
                    frame = await cls._receive(ws, turn)
                    if frame.get("type") in {"error", "end"}:
                        raise RunInterrupted("DSH 事件订阅")
                    value = frame.get("value") or {}
                    if frame.get("streamId") == events:
                        if value.get("type") == "ready":
                            client_id = value["clientId"]
                        elif (
                            value.get("type") == "waterfall"
                            and value.get("agentId") == turn.binding["remote_id"]
                            and client_id
                        ):
                            task = asyncio.create_task(
                                cls._answer_event(turn, client_id, value)
                            )
                            turn.pending.add(task)
                    elif frame.get("streamId") == follow:
                        if value.get("type") == "snapshot":
                            if submitted:
                                raise RunInterrupted("DSH 意外历史快照")
                            projection = value.get("projections")
                            # follow 快照直接给出投影；独立的 projections RPC 带 kind。
                            if (
                                isinstance(projection, dict)
                                and "kind" not in projection
                                and type(projection.get("asOfSeq")) is int
                                and isinstance(projection.get("values"), dict)
                            ):
                                projection = {"kind": "sequenced", **projection}
                            if turn.cold_revision is not None:
                                turn.check_cold_inbox(
                                    projection, turn.binding["preset"]
                                )
                            if (
                                isinstance(projection, dict)
                                and projection.get("kind") == "sequenced"
                            ):
                                values = projection.get("values")
                                if isinstance(values, dict):
                                    turn.note_pressure(values.get("contextPressure"))
                            ready = True
                        elif value.get("type") == "event":
                            outcome = cls.consume(turn, value.get("event") or {})
                            if outcome is not None:
                                if not turn.proof:
                                    raise DshUnavailable(
                                        "DSH 桌面端未完成接入组件校验，未确认本次结果。"
                                    )
                                return turn.finish(outcome)
                    for task in list(turn.pending):
                        if task.done():
                            turn.pending.remove(task)
                            task.result()
                    if ready and client_id and not submitted:
                        submitted = True
                        await turn.mark_submission("unknown")
                        receipt = await turn.client.rpc(
                            "session/prompt",
                            {
                                "sessionId": turn.binding["remote_id"],
                                "requestId": turn.request_id,
                                "mode": "queue",
                                "content": content,
                            },
                        )
                        if not receipt or receipt.get("accepted") is not True:
                            raise RunInterrupted("DSH 输入接收")
                        await turn.mark_submission("accepted")

        try:
            return await collect()
        except (WebSocketException, OSError, ValueError) as exc:
            raise RunInterrupted("DSH 事件连接") from exc

    @staticmethod
    async def _receive(ws, turn):
        incoming = asyncio.create_task(ws.recv())
        try:
            while True:
                done, _ = await asyncio.wait(
                    {incoming, *turn.pending}, return_when=asyncio.FIRST_COMPLETED
                )
                for task in done - {incoming}:
                    turn.pending.discard(task)
                    task.result()
                if incoming in done:
                    return json.loads(incoming.result())
        finally:
            if not incoming.done():
                incoming.cancel()
            await asyncio.gather(incoming, return_exceptions=True)

    @staticmethod
    def record_selection(turn: _Turn, model: dict | None) -> None:
        """记录执行端确认的模型选择，不修改远端默认值或原生参数。"""
        if not model or not model.get("model"):
            return
        selected = {
            key: model[key]
            for key in ("provider", "model", "reasoningEffort")
            if key in model
        }
        turn.context.run.current_model = "dsh:" + str(selected["model"])
        configuration = turn.context.state.setdefault("_configuration", {})
        configuration.update(model=turn.context.run.current_model, native=selected)
        turn.context.run.operations.setdefault("dsh", {})["model"] = selected
        if turn.binding.get("model") != selected:
            turn.stage(model=selected)

    @staticmethod
    def tool_start(context, call_id: str, name: str, arguments: str) -> str:
        """桥接回调和宿主事件可先后到达，同一编号只登记一次。"""
        tools = context.run.operations.setdefault("dsh_tools", {})
        if call_id in tools:
            return tools[call_id]["attempt_id"]
        attempt_id = uuid.uuid4().hex
        tools[call_id] = {"name": name, "status": "running", "attempt_id": attempt_id}
        if callback := context.state.get("_dsh_event"):
            callback(
                {
                    "type": "tool_start",
                    "run_id": context.run.run_id,
                    "tool_call_id": call_id,
                    "attempt_id": attempt_id,
                    "name": name,
                    "arguments": arguments,
                }
            )
        return attempt_id

    @staticmethod
    def tool_end(
        context,
        call_id: str,
        status: str,
        failed: bool,
        output: str,
        arguments: str | None = None,
    ) -> None:
        """桥接优先采用本地操作回执，不用宿主的二值结果覆盖。"""
        entry = context.run.operations["dsh_tools"][call_id]
        if entry["status"] not in {"running", "unknown"} or entry.get("settled"):
            return
        entry.update(status=status, settled=True)
        if callback := context.state.get("_dsh_event"):
            callback(
                {
                    "type": "tool_end",
                    "run_id": context.run.run_id,
                    "tool_call_id": call_id,
                    "attempt_id": entry["attempt_id"],
                    "name": entry["name"],
                    "status": status,
                    "is_error": failed,
                    "result": output,
                    "uncertain": status == "unknown",
                    "reused": status == "reused",
                    **({"arguments": arguments} if arguments is not None else {}),
                }
            )

    @classmethod
    def consume(
        cls, turn: _Turn, event: dict, *, message_id: str | None = None
    ) -> str | None:
        seq = event.get("seq")
        if turn.terminal_received or type(seq) is not int or seq in turn.seen:
            return None
        data, kind = event.get("data") or {}, event.get("type")
        if not isinstance(data, dict):
            return None
        turn.seen.add(seq)
        if kind == "turn/start":
            if not turn.admitted:
                turn.compactions.clear()
                turn.summary_seq = None
                turn.remote_turn = (
                    data["turn"] if type(data.get("turn")) is int else None
                )
            return None
        if (
            not turn.admitted
            and kind == "turn/end"
            and data.get("turn") == turn.remote_turn
        ):
            turn.compactions.clear()
            turn.summary_seq = None
            turn.remote_turn = None
            return None
        if kind == "user/message" and turn.remote_turn is not None:
            message = data.get("message") or data
            if message_id is not None:
                if message.get("id") == message_id:
                    turn.admitted = True
            elif (message.get("source") or {}).get("rpcId") == turn.request_id:
                turn.admitted = True
        turn.note_compaction(event, kind, data, seq)
        if not turn.admitted or data.get("turn") not in {None, turn.remote_turn}:
            return None
        if kind == "request/header":
            header = data.get("header") or {}
            selection = dict(header.get("config") or {})
            if (header.get("adapterDefaults") or {}).get("reasoningEffort") is True:
                selection.pop("reasoningEffort", None)
            DshRuntime.record_selection(turn, selection)
            info = turn.context.run.operations.setdefault("dsh", {})
            output = selection.get("maxTokens")
            info["output_limit"] = (
                output if type(output) is int and 0 < output < 2**32 else None
            )
            manifest = header.get("tools")
            if isinstance(manifest, list):
                info["model_tools"] = sorted(
                    {
                        t["name"][:128]
                        for t in manifest
                        if isinstance(t, dict) and isinstance(t.get("name"), str)
                    }
                )[:512]
            else:
                info.pop("model_tools", None)
        elif kind == "request/context":
            info = turn.context.run.operations.setdefault("dsh", {})
            model = turn.binding.get("model") or {}
            window, output = data.get("contextWindow"), info.get("output_limit")
            if (
                model
                and model.get("model") == data.get("model")
                and model.get("provider") == data.get("provider")
                and type(window) is int
                and 0 < window < 2**32
            ):
                limits = {"model": model, "window": window}
                if type(output) is int and 0 < output < window:
                    limits["output"] = output
                if limits != turn.binding.get("context_limits"):
                    turn.stage(context_limits=limits)
        elif kind == "model/selection" and data.get("model") and data.get("provider"):
            turn.context.run.operations.setdefault("dsh", {})[
                "next_selection_event"
            ] = {
                k: data[k]
                for k in ("model", "provider", "reasoningEffort")
                if k in data
            }
        tools = turn.context.run.operations.setdefault("dsh_tools", {})
        callback = turn.context.state.get("_dsh_event")
        if kind in {"llm/retry", "llm/retry-started"}:
            info = turn.context.run.operations.setdefault("dsh", {})
            if kind == "llm/retry":
                code = (data.get("failure") or {}).get("code")
                info["retry_code"] = (
                    code
                    if code
                    in (
                        "AUTH",
                        "STREAM_CLOSED",
                        "EMPTY_RESPONSE",
                        "SERVER",
                        "TIMEOUT",
                        "RATE_LIMIT",
                        "TRANSPORT",
                    )
                    else "UNKNOWN"
                )
            progress = {
                "attempt": int(data.get("retry") or 0) + 1,
                "max_attempts": 5,
                "delay_seconds": float(data.get("delayMs") or 0) / 1000,
                "state": "waiting" if kind == "llm/retry" else "running",
                "code": info.get("retry_code"),
            }
            info["retry"] = progress
            if data.get("policyKey") == "zhenxun-run-budget" or (
                kind == "llm/retry-started" and turn.retries_used
            ):
                # 存档中的序号按步骤重新计数，控制台展示整轮预算。
                used = turn.retries_used + int(kind == "llm/retry")
                progress.update(scope="run", retry=min(used, 4), max_retries=4)
            if callback:
                callback(
                    {"type": "retry", "run_id": turn.context.run.run_id, **progress}
                )
        if kind == "tool/call":
            call_id = str(data.get("callId") or "")
            if call_id and call_id not in tools:
                name = str(data.get("name") or "")
                bridge = turn.context.state.get("_dsh_chat_tools")
                aliases = getattr(bridge, "original_names", {})
                # 桥接参数须通过本地校验后才能展示。
                arguments = (
                    ""
                    if name in aliases
                    else json.dumps(data.get("arguments"), ensure_ascii=False)[:2000]
                )
                name = aliases.get(name, name)
                turn.calls[call_id] = {
                    "name": name,
                    "arguments": arguments,
                    "started": time.monotonic(),
                }
                DshRuntime.tool_start(turn.context, call_id, name, arguments)
        elif kind == "tool/result":
            turn.has_actions = True
            message = data.get("message") or {}
            call_id = str(message.get("toolCallId") or "")
            if call_id in turn.calls and not tools[call_id].get("settled"):
                failed = bool(message.get("isError"))
                output = "\n".join(
                    p.get("text", "")
                    for p in message.get("content", [])
                    if p.get("type") == "text"
                )[:2000]
                status = "failed" if failed else "completed"
                call = turn.calls[call_id]
                call.update(
                    result=output,
                    is_error=failed,
                    status=status,
                    duration=int((time.monotonic() - call["started"]) * 1000),
                )
                DshRuntime.tool_end(turn.context, call_id, status, failed, output)
        if kind in {"request/header", "step/start", "llm/retry-started"}:
            turn.request_time = event.get("time")
        if kind in {"assistant/message", "assistant/attempt"}:
            DshRuntime.record_settlement(turn, event)
        if kind == "assistant/message":
            message = data.get("message") or {}
            if any(
                part.get("type") not in {"text", "reasoning", "thinking"}
                for part in message.get("content") or []
            ):
                turn.has_actions = True
            message_id = message.get("id")
            if not message_id:
                return None
            generation = getattr(turn.client, "generation", None)
            model = turn.context.run.current_model
            success = (generation, model, time.monotonic())
            turn.context.state["_dsh_success"] = success
            if generation and model and turn.binding.get("transport") == "sdk":
                cls._sdk_success[turn.binding["mode"]] = success
            text = "".join(
                str(p.get("text") or "")
                for p in message.get("content") or []
                if p.get("type") == "text"
            )
            if message_id in turn.responses:
                if not turn.responses[message_id].strip() and text.strip():
                    turn.responses[message_id] = text
                return None
            turn.responses[message_id] = text
        if kind == "turn/end":
            if data.get("turn") is None or data["turn"] != turn.remote_turn:
                return None
            turn.terminal_received = True
            reason = data.get("reason") or {}
            if retry := turn.context.run.operations.get("dsh", {}).get("retry"):
                retry["state"] = (
                    "completed" if reason.get("kind") == "completed" else "ended"
                )
            error = reason.get("error")
            if not isinstance(error, dict):
                error = {}
            if error.get("message") == "Zhenxun tool manifest mismatch":
                raise DshUnavailable("本轮工具配置不一致，未生成回复。")
            if reason.get("kind") == "error":
                turn.note_model_error(error)
                if error.get("code") == "AUTH":
                    mode = turn.binding.get("mode")
                    last = cls._sdk_success.get(mode)
                    if last and last[:2] == (
                        getattr(turn.client, "generation", None),
                        turn.context.run.current_model,
                    ):
                        cls._sdk_success.pop(mode, None)
            return reason.get("kind", "unknown")
        return None

    @staticmethod
    def record_settlement(turn: _Turn, event: dict) -> None:
        """按当前轮的持久模型事件分别归集调用、耗时和用量。"""
        from zhenxun.services.ai.llm.stats import ModelStats

        data = event["data"]
        message = data.get("message") or {}
        ok = event["type"] == "assistant/message"
        receipt = message.get("id") if ok else event["seq"]
        key = (
            (event["type"], receipt) if receipt is not None else ("usage", event["seq"])
        )
        counts = data.get("usage")
        if not isinstance(counts, dict):
            for frame in reversed(data.get("stream") or []):
                chunk = frame.get("chunk", frame)
                if isinstance(chunk.get("usage"), dict):
                    counts = chunk["usage"]
                    break
        if key not in turn.settlements:
            source_model = (message.get("source") or {}).get("model")
            route = (
                ("dsh:" + source_model)
                if source_model
                else (turn.context.run.current_model or "dsh:unknown")
            )
            start, end = turn.request_time, event.get("time")
            timed = isinstance(start, int) and isinstance(end, int) and end >= start
            task = "dsh" if timed else "dsh_unmeasured"
            turn.settlements[key] = (route, task)
            if receipt is not None:
                ModelStats.add_counts(
                    route, task, 1, int(not ok), end - start if timed else 0, 0, 0
                )
            turn.request_time = None
        if key in turn.metered or not isinstance(counts, dict) or not counts:
            return

        def amount(name: str) -> int:
            value = counts.get(name)
            return value if type(value) is int and value >= 0 else 0

        cached = amount("cacheReadTokens")
        prompt = amount("inputTokens") + cached + amount("cacheWriteTokens")
        output = amount("outputTokens")
        turn.metered.add(key)
        turn.usage.prompt_tokens += prompt
        turn.usage.prompt_cache_miss_tokens += prompt - cached
        turn.usage.prompt_cache_hit_tokens += cached
        turn.usage.completion_tokens += output
        turn.usage.total_tokens += amount("totalTokens") or prompt + output
        turn.context.run.budget["tokens"] = turn.usage.total_tokens
        read = counts.get("cacheReadTokens")
        if type(read) is int and read >= 0:
            turn.context.run.record_cache(cached, prompt)
        ModelStats.add_counts(*turn.settlements[key], 0, 0, 0, prompt, output)

    @staticmethod
    async def save_calls(turn: _Turn) -> None:
        """把执行端自行执行的工具调用写入 Agent 调用记录，桥接工具在本地执行时已记录

        参数:
            turn: 当前轮次
        """
        if turn.calls_saved:
            return
        turn.calls_saved = True
        from zhenxun.models.ai_agent_call import AIAgentCall

        context = turn.context
        bridge = context.state.get("_dsh_chat_tools")
        bridged = bridge.receipts if bridge else {}
        for call_id, call in turn.calls.items():
            if "status" not in call:
                DshRuntime.tool_end(context, call_id, "unknown", True, "执行结果未确认")
        records = [
            AIAgentCall(
                run_id=context.run.run_id,
                tool_call_id=call_id,
                attempt_id=context.run.operations["dsh_tools"][call_id]["attempt_id"],
                status=call.get("status", "unknown"),
                session_id=context.session_id or "",
                user_id=context.get_user_id() or context.state.get("_agent_user") or "",
                group_id=context.get_group_id(),
                tool=call["name"][:255],
                arguments=call["arguments"],
                decision="dsh",
                result=call.get("result", "执行结果未确认"),
                is_error=call.get("is_error", True),
                duration=call.get("duration", 0),
            )
            for call_id, call in turn.calls.items()
            if call_id not in bridged
        ]
        if not records:
            return
        try:
            await AIAgentCall.bulk_create(records)
        except Exception as e:
            logger.warning(f"保存 DSH 工具调用记录失败: {e}", LOG_NAME)

    @classmethod
    async def _answer_event(cls, turn, client_id, value):
        event_id = value.get("eventId")
        if not isinstance(event_id, str) or event_id in turn.event_ids:
            return
        turn.event_ids.add(event_id)
        request = value.get("request") or {}
        PermissionUtils.ensure_current(turn.context)
        if value.get("event") == "approval/request":
            allowed = await turn.approve(
                str(request.get("toolName", "")), str(request.get("reason", ""))
            )
            answer = "allowed-once" if allowed else "rejected"
        elif value.get("event") == "user-questions/request":
            answer = {
                "answers": await turn.answer_questions(request.get("questions") or [])
            }
        else:
            return
        await turn.client.rpc(
            "$events/result",
            args={
                "clientId": client_id,
                "eventId": value["eventId"],
                "outcome": {"kind": "result", "value": answer},
            },
        )

    @classmethod
    async def interrupt(cls, turn):
        from .dsh_control import STOP_CONFIRMED, Foreground

        turn.revoked = True
        for task in tuple(turn.bridge_tasks):
            task.cancel()
        for entry in turn.context.run.operations.get("dsh_tools", {}).values():
            if entry["status"] == "running":
                entry["status"] = "unknown"
        from zhenxun.services.ai.run.session import session_manager

        remaining = session_manager.cleanup_remaining(turn.context)
        native = turn.binding.get("native")
        explicit = (
            turn.context.run.cancellation_token
            and turn.context.run.cancellation_token.reason == "cancelled"
        )
        try:
            flight = turn.binding.get("inflight") or {}
            if (
                flight.get("run_id") == turn.context.run.run_id
                and flight.get("submission") == "not_submitted"
            ):
                await turn.update_binding(inflight=None)
                turn.stop_confirmation = "not_submitted"
                turn.context.run.operations.setdefault("dsh", {})["stop"] = (
                    "not_submitted"
                )
                return
            if turn.terminal_received:
                turn.stop_confirmation = (
                    "foreground_confirmed" if native else "confirmed"
                )
            elif native and not explicit:
                state = await asyncio.wait_for(
                    turn.client.rpc(
                        "session/state", {"sessionId": turn.binding["remote_id"]}
                    ),
                    max(0.001, remaining),
                )
                activity = Foreground.read(
                    turn.binding.get("transport", "desktop"), state
                )
                turn.stop_confirmation = (
                    "unknown"
                    if activity is Foreground.UNLOADED
                    else "foreground_idle"
                    if activity is Foreground.IDLE
                    else "desktop_continues"
                )
            else:
                turn.stop_confirmation = await asyncio.wait_for(
                    turn.client.stop(
                        turn.binding["remote_id"],
                        turn.request_id,
                        force_cancel=not native or bool(explicit),
                    ),
                    max(0.001, remaining),
                )
                if native and turn.stop_confirmation == "confirmed":
                    turn.stop_confirmation = "foreground_confirmed"
        except (Exception, RunInterrupted):
            turn.stop_confirmation = "unknown"
        turn.context.run.operations.setdefault("dsh", {})["stop"] = (
            turn.stop_confirmation
        )
        info = turn.context.run.operations["dsh"]
        operations = turn.context.run.operations
        effects_unknown = (
            bool(operations.get("uncertain_tools"))
            or any(
                entry.get("status") == "unknown"
                for entry in operations.get("dsh_tools", {}).values()
            )
            or any(
                record.get("uncertain")
                for record in operations.get("deliveries", {}).values()
            )
        )
        submission = flight.get("submission", info.get("submission"))
        info["result_uncertain"] = (
            effects_unknown
            or submission == "unknown"
            or (submission == "accepted" and not turn.terminal_received)
        )
        overflow = (
            turn.terminal_received
            and (info.get("model_error") or {}).get("code") == "CONTEXT_WINDOW_EXCEEDED"
        )
        # 停止已确认不代表收到最终回答；未确认的提交和副作用仍须保留收据。
        settled = (
            turn.stop_confirmation in STOP_CONFIRMED
            and not effects_unknown
            and submission != "unknown"
            and (turn.terminal_received or turn.stop_confirmation != "foreground_idle")
        )
        reason = "context_overflow" if overflow else "interrupted"
        if effects_unknown:
            reason = (
                "context_overflow_effect_unknown"
                if overflow
                else "operation_unconfirmed"
            )
        elif turn.context.state.get("_output_filtered"):
            reason = "output_filtered"
        try:
            await turn.update_binding(
                quarantined=reason,
                overflow_input=(turn.binding.get("inflight") or {}).get("input_id")
                if overflow
                else turn.binding.get("overflow_input"),
                inflight=None if settled else turn.binding.get("inflight"),
            )
        except Exception as exc:
            turn.context.run.operations["dsh"]["mapping_error"] = type(exc).__name__
            logger.warning("DSH 停止结果未能写入映射，保留原记录等待核验。", LOG_NAME)

    @classmethod
    def extend(cls, turn, seconds: float) -> None:
        """延长桌面运行授权的有效期；SDK 运行由宿主心跳维持

        参数:
            turn: 当前轮次
            seconds: 延长秒数
        """
        if turn.binding.get("transport") == "sdk" or turn.revoked or seconds <= 0:
            return

        def mutate(lease: dict) -> bool:
            if lease.get("runId") != turn.context.run.run_id:
                return False
            lease["expires"] = float(lease.get("expires", 0)) + seconds
            return True

        try:
            mutate_json_locked(turn.lease_path, {}, mutate, write_if=bool)
        except (OSError, AtomicJsonRecordError):
            logger.warning("DSH 运行授权延期失败，后续工具调用可能被拒绝。", LOG_NAME)

    @classmethod
    async def release(cls, turn):
        turn.revoked = True
        try:
            if turn.dirty:
                try:
                    await turn.update_binding()
                except BindingConflict:
                    logger.warning(
                        "DSH 会话已变化，本轮模型与上下文信息未保存。", LOG_NAME
                    )
                except Exception as exc:
                    logger.warning(
                        "DSH 释放时保存绑定信息失败，将继续清理本地资源。",
                        LOG_NAME,
                        e=exc,
                    )
        finally:
            tasks = tuple(turn.bridge_tasks)
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            for task in turn.pending:
                task.cancel()
            if turn.pending:
                await asyncio.gather(*turn.pending, return_exceptions=True)
            cls._turns.pop(turn.context.run.run_id, None)
            if turn.binding.get("transport") == "sdk":
                await turn.client.close()
            else:
                try:
                    path = turn.lease_path
                    if path.exists():

                        def clear_owned(lease):
                            if lease.get("runId") == turn.context.run.run_id:
                                path.unlink(missing_ok=True)

                        mutate_json_locked(
                            path,
                            {},
                            clear_owned,
                            write_if=lambda _: False,
                            strict=True,
                        )
                except OSError:
                    turn.context.run.operations.setdefault("dsh", {})[
                        "cleanup_pending"
                    ] = True
                    logger.warning("DSH 运行已撤权，授权文件清理待重试。", LOG_NAME)
                finally:
                    await turn.client.close()

    @classmethod
    async def close(cls):
        async def stop(turn):
            try:
                await cls.interrupt(turn)
            finally:
                await cls.release(turn)

        await asyncio.gather(
            *(stop(t) for t in list(cls._turns.values())), return_exceptions=True
        )


def _image_block(raw: bytes, transport: Literal["sdk", "desktop"]) -> dict[str, str]:
    """校验图片并编码为当前 DSH 传输的原生内容块。"""
    from PIL import Image

    try:
        with Image.open(BytesIO(raw)) as image:
            mime = Image.MIME.get(image.format or "")
            if mime in {"image/png", "image/jpeg", "image/gif", "image/webp"}:
                image.verify()
            else:
                output = BytesIO()
                image.convert("RGBA").save(output, "PNG")
                raw, mime = output.getvalue(), "image/png"
    except (OSError, ValueError, SyntaxError, Image.DecompressionBombError) as exc:
        raise DshUnavailable("图片损坏或过大，未提交到 DSH。") from exc
    return {
        "type": "image",
        "data": base64.b64encode(raw).decode("ascii"),
        "mimeType" if transport == "sdk" else "mediaType": mime,
    }


async def content_blocks(
    parts: list[Any],
    *,
    transport: Literal["sdk", "desktop"],
    token=None,
    record_usage=None,
    check_input=None,
) -> list[dict[str, Any]]:
    """图片随本轮提示原生提交到 DSH，音视频转为文字，保留片段顺序

    参数:
        parts: 消息片段

    返回:
        list[dict[str, Any]]: 内容块
    """
    blocks: list[dict[str, Any]] = []
    for part in parts:
        if token:
            token.raise_if_cancelled()
        if isinstance(part, TextPart):
            if part.text:
                blocks.append({"type": "text", "text": part.text})
            continue
        if isinstance(part, AudioPart | VideoPart):
            from zhenxun.services.ai.llm.api import describe_text_input

            label = "语音" if isinstance(part, AudioPart) else "视频"
            try:
                text = await describe_text_input(part, token, record_usage)
            except LLMException as exc:
                logger.debug(f"DSH {label}转写降级为占位: {exc}", "ai_chat")
                text = f"[{label}（暂无法识别：{exc.message}）]"
            if check_input and check_input(text):
                raise DshUnavailable("这个话题我不方便聊，换个话题吧。")
            part.metadata = {**(part.metadata or {}), "text": text}
            blocks.append({"type": "text", "text": text})
            continue
        if isinstance(part, ImagePart):
            if part.url:
                try:
                    parsed = urlsplit(part.url)
                    valid = parsed.scheme in {"http", "https"} and bool(parsed.hostname)
                    valid = (
                        valid and not parsed.netloc.endswith(":") and parsed.port != 0
                    )
                except ValueError:
                    valid = False
                if not valid:
                    blocks.append(
                        {"type": "text", "text": "[图片（地址无效，未能读取）]"}
                    )
                    continue
            try:
                raw = await part.get_raw_bytes()
            except (OSError, ValueError):
                blocks.append({"type": "text", "text": "[图片（内容无法读取）]"})
                continue
            if not raw:
                blocks.append({"type": "text", "text": "[图片（内容为空）]"})
                continue
            blocks.append(await asyncio.to_thread(_image_block, raw, transport))
            continue
        kind = getattr(part, "type", "")
        blocks.append({"type": "text", "text": f"[{kind or '附件'}]"})
    return blocks
