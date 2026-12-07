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
from zhenxun.services.ai.run import dsh_claims, shared_agent
from zhenxun.services.ai.run.dsh_desktop import (
    DesktopClient,
    DshUnavailable,
    desktop_version_issue,
    discover_desktop,
)
from zhenxun.services.ai.utils.runtime import PermissionUtils
from zhenxun.services.log import logger
from zhenxun.utils.atomic_json import (
    AtomicJsonRecordError,
    mutate_json_locked,
    read_json_locked,
    write_json_locked,
)

LOG_NAME = "dsh"
DSH_PATH = DATA_PATH / "ai" / "dsh"
BOOT_ID = uuid.uuid4().hex
INTEGRATION = Path(__file__).with_name("dsh_guard.mjs")
PRESETS = {"chat": "zhenxun-chat"}
MODES = ("chat", "agent")
"""DSH 会话模式"""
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


class DshSettings(BaseModel):
    """显式选择桌面或 SDK；普通聊天支持在 DSH 不可用时降级到本地内置模型。"""

    transport: Literal["desktop", "sdk"] = "desktop"
    desktop_url: str = ""
    desktop_install: str = ""
    home: str = ""
    sdk_bin: str = "dsh"
    sdk_home: str = ""
    sdk_provider: str = ""
    sdk_model: str = ""
    sdk_thinking: str = ""
    permission: Literal["sandbox", "full"] = "sandbox"
    fallback_to_local: bool = True
    fallback_notice: bool = True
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


class DshSessions:
    """按可信所有者保存桌面会话，旧 SDK 文件不参与读取。"""

    FILE = DSH_PATH / "desktop-sessions.json"
    TRANSPORT = "desktop"
    resetting: ClassVar[set[tuple[str, str]]] = set()

    @classmethod
    def check_reset(cls, owner: str) -> None:
        """重置完成前不准入同一归属的新运行或切换。"""
        if (cls.TRANSPORT, owner) in cls.resetting:
            raise DshUnavailable("会话正在重置，未启动或切换对话。")

    @staticmethod
    def for_settings(settings):
        return SdkSessions if settings.transport == "sdk" else DshSessions

    @staticmethod
    def for_binding(binding):
        return SdkSessions if binding.get("transport") == "sdk" else DshSessions

    @classmethod
    def _read(cls) -> dict:
        if not cls.FILE.exists():
            return {"version": 1, "owners": {}, "archives": []}
        value = read_json_locked(cls.FILE, None, strict=True)
        cls._validate(value)
        return value

    @staticmethod
    def _validate(value):
        if (
            not isinstance(value, dict)
            or value.get("version") != 1
            or not isinstance(value.get("owners"), dict)
            or not isinstance(value.get("archives"), list)
        ):
            raise AtomicJsonRecordError("桌面会话记录损坏，需要人工处理")
        for key, item in value["owners"].items():
            if (
                not isinstance(item, dict)
                or item.get("owner") != key
                or item.get("mode") not in MODES
                or type(item.get("revision")) is not int
                or not re.fullmatch(
                    r"[a-zA-Z0-9_-]{1,128}", str(item.get("remote_id", ""))
                )
                or not item.get("local_id")
            ):
                raise AtomicJsonRecordError("桌面会话归属不可确认")

    @classmethod
    def _mutate(cls, callback):
        cls.FILE.parent.mkdir(parents=True, exist_ok=True)

        def edit(value):
            cls._validate(value)
            return callback(value)

        return mutate_json_locked(
            cls.FILE, {"version": 1, "owners": {}, "archives": []}, edit, strict=True
        )

    @classmethod
    def owner(cls, context, mode: str) -> str:
        return cls.owner_key(cls.mapping_caller(context, mode), mode)

    @staticmethod
    def mapping_caller(context, mode: str):
        """普通定时聊天按目标归属历史，授权与用量仍取真实创建者。"""
        caller = context.run.caller
        if mode == "chat" and caller and caller.source == "task":
            return context.state.get("_dsh_chat_target", caller)
        address = context.state.get("_chat_address")
        if mode == "chat" and address and address.scene == "guild_dm" and caller:
            from dataclasses import replace

            return replace(caller, user_id=f"guild_dm:{caller.user_id}")
        return caller

    @staticmethod
    def owner_key(caller, mode: str) -> str:
        """共享 Agent 不使用发起人作为会话归属，普通聊天仍按目的地隔离。"""
        if mode == "agent":
            if not caller or caller.source not in {"qq", "webui"} or not caller.user_id:
                raise DshUnavailable("无法确认共享 Agent 发起来源。")
            return shared_agent.OWNER
        return DshSessions.actor_key(caller, mode)

    @staticmethod
    def actor_key(caller, mode: str) -> str:
        """按调用者身份与模式计算会话所有者

        参数:
            caller: CallerIdentity
            mode: agent 或 chat

        返回:
            str: 所有者键
        """
        if caller is None or not caller.user_id:
            raise DshUnavailable("无法确认 DSH 会话发起人。")
        return DshSessions.address_key(caller, mode)

    @staticmethod
    def address_key(caller, mode: str) -> str:
        """计算持久化地址的归属键；群映射无需记录最初发言者。"""
        scene = (
            ["user", caller.user_id]
            if mode == "agent" or not caller.group_id
            else ["group", caller.group_id]
        )
        key = [
            caller.platform,
            caller.bot_id,
            "webui" if caller.source == "webui" else "bot",
            mode,
            *scene,
        ]
        return hashlib.sha256(json.dumps(key, ensure_ascii=False).encode()).hexdigest()

    @classmethod
    def route(cls, context, mode: str, persona_key: str) -> dict:
        caller = cls.mapping_caller(context, mode)
        owner = cls.owner_key(caller, mode)
        cls.check_reset(owner)

        def edit(data):
            item = data["owners"].get(owner)
            if mode == "agent" and item and not dsh_claims.verified(cls, item):
                raise DshUnavailable("共享 Agent 的会话归属无法核验，未提交。")
            address = context.state.get("_chat_address")
            if address and address.platform == "qq_api" and mode == "chat":
                from dataclasses import replace

                event = context.get_event()
                legacy_group = getattr(event, "group_id", None) or address.native_group
                legacy = replace(
                    caller,
                    user_id=address.native_user,
                    group_id=str(legacy_group) if caller.group_id else None,
                )
                old_key = cls.owner_key(legacy, mode)
                old = data["owners"].get(old_key)
                legacy_id = [legacy.group_id, legacy.user_id, address.message_id]
                if address.message_id and any(
                    (row.get("unresolved_run") or row.get("inflight") or {}).get(
                        "input_id"
                    )
                    == legacy_id
                    or row.get("overflow_input") == legacy_id
                    for row in [*data["archives"], old or {}]
                    if row.get("owner") == old_key
                ):
                    raise DshUnavailable("这条输入已有运行收据，未重复提交。")
                if (
                    item is None
                    and old
                    and (
                        not cls.managed(old)
                        or old.get("quarantined")
                        or old.get("inflight")
                    )
                ):
                    raise DshUnavailable(
                        "旧会话的归属或运行结果待核验，请在会话管理中确认。"
                    )
            dsh_claims.check_input(
                data, owner, mode, context.state.get("_dsh_input_id")
            )
            if (
                item
                and item.get("inflight")
                and item["inflight"].get("boot") != BOOT_ID
            ):
                item["quarantined"] = "previous_boot_interrupted"
            if item is None:
                if mode == "agent" and any(
                    row.get("mode") == mode
                    for row in [*data["archives"], *data["owners"].values()]
                ):
                    raise DshUnavailable("已有 Agent 会话尚未接管，未新建。")
                remote = "zx-" + uuid.uuid4().hex
                item = {
                    "transport": cls.TRANSPORT,
                    "origin": "managed",
                    "owner": owner,
                    "mode": mode,
                    "persona": persona_key,
                    "remote_id": remote,
                    "local_id": f"ai_chat:dsh:{owner}:{uuid.uuid4().hex}",
                    "revision": 1
                    + max(
                        (
                            row["revision"]
                            for row in data["archives"]
                            if row["owner"] == owner
                        ),
                        default=0,
                    ),
                    "created": False,
                    "inflight": None,
                    "quarantined": None,
                    "preset": ("sdk-native" if cls.TRANSPORT == "sdk" else "standard")
                    if mode == "agent"
                    else PRESETS["chat"],
                    "native": mode == "agent",
                    "identity": {
                        "source": caller.source,
                        "platform": caller.platform,
                        "bot_id": caller.bot_id,
                        "user_id": caller.user_id
                        if mode == "agent" or not caller.group_id
                        else None,
                        "group_id": caller.group_id if mode == "chat" else None,
                    },
                }
                data["owners"][owner] = item
            return dict(item)

        item = cls._mutate(edit)
        context.state["_dsh_binding"] = item
        context.state["_dsh_persona_at_admission"] = persona_key
        context.session_id = context.session.session_id = item["local_id"]
        return item

    @classmethod
    def switch(
        cls,
        caller,
        selected: dict | None,
        expected_revision: int,
        mode: str,
        *,
        previous: dict | None,
        target_records: list | None = None,
    ) -> dict:
        """按可信所有者和模式切换映射，普通聊天只复用自身记录。"""
        if mode not in MODES:
            raise DshUnavailable("未知的 DSH 模式。")
        owner = (
            previous["owner"]
            if previous and caller is None
            else cls.owner_key(caller, mode)
        )
        cls.check_reset(owner)
        remote_id = selected["remote_id"] if selected else "zx-" + uuid.uuid4().hex

        def edit(data):
            current = data["owners"].get(owner)
            if (
                current != previous
                or (current["revision"] if current else 0) != expected_revision
            ):
                raise DshUnavailable("会话映射已变化，请重新选择。")
            if mode == "agent":
                if owner != shared_agent.OWNER or (
                    current
                    and (
                        not dsh_claims.verified(cls, current)
                        or dsh_claims.blocked(current)
                    )
                ):
                    raise DshUnavailable("当前 Agent 的归属或收据待核验。")
                if selected:
                    observed = dsh_claims.records_for(data, remote_id)
                    if observed != target_records:
                        raise DshUnavailable("所选 Agent 的归属已变化，请刷新。")
                    if observed:
                        return dsh_claims.adopt(data, observed, current, cls)
            for item in [*data["archives"], *data["owners"].values()]:
                if item["remote_id"] == remote_id and item["owner"] != owner:
                    raise DshUnavailable("该会话已分配给其他用户。")
            owned = next(
                (
                    item
                    for item in reversed([*data["archives"], *data["owners"].values()])
                    if item["remote_id"] == remote_id
                    and item["owner"] == owner
                    and item["mode"] == mode
                ),
                None,
            )
            if (
                mode == "chat"
                and selected
                and (
                    not owned
                    or owned.get("native")
                    or owned.get("quarantined")
                    or owned.get("inflight")
                )
            ):
                raise DshUnavailable("不能接入无可信归属或结果待核验的普通聊天。")
            if (
                mode == "chat"
                and selected
                and not owned.get("created")
                and owned is not current
            ):
                raise DshUnavailable("该会话未在桌面创建成功，请新建会话。")
            if selected and any(
                row["remote_id"] == remote_id and row.get("unresolved_run")
                for row in data["archives"]
            ):
                raise DshUnavailable("目标会话仍有待核验的旧运行，请新建会话。")
            if current:
                archived = {
                    **current,
                    "archive_reason": "selection_changed",
                    "inflight": None,
                }
                if current.get("inflight"):
                    archived.update(
                        unresolved_run=current["inflight"],
                        quarantined="previous_run_unknown",
                    )
                data["archives"].append(archived)
            item = {
                "transport": cls.TRANSPORT,
                "owner": owner,
                "mode": mode,
                "persona": owned.get("persona", "") if owned and mode == "chat" else "",
                "remote_id": remote_id,
                "local_id": owned["local_id"]
                if owned and mode == "chat"
                else f"ai_chat:dsh:{owner}:{uuid.uuid4().hex}",
                "revision": 1
                + max(
                    expected_revision,
                    max(
                        (
                            row["revision"]
                            for row in data["archives"]
                            if row["owner"] == owner
                        ),
                        default=0,
                    ),
                ),
                "created": selected.get("created", True) if selected else False,
                "inflight": None,
                "quarantined": None,
                "preset": selected["preset"]
                if selected
                else PRESETS["chat"]
                if mode == "chat"
                else ("sdk-native" if cls.TRANSPORT == "sdk" else "standard"),
                "native": False
                if mode == "chat"
                else selected["native"]
                if selected
                else True,
                "inherited": bool(owned.get("inherited", False))
                if owned and mode == "chat"
                else bool(selected),
                "origin": owned.get("origin", "managed")
                if owned and mode == "chat"
                else "selected"
                if selected
                else "managed",
                "cwd": selected["cwd"] if selected else None,
                "model": selected["model"] if selected else None,
                "plan": selected["plan"] if selected else None,
                "title": selected["title"] if selected else "新建桌面会话",
                "identity": previous["identity"]
                if previous and caller is None
                else {
                    "source": caller.source,
                    "platform": caller.platform,
                    "bot_id": caller.bot_id,
                    "user_id": caller.user_id
                    if mode == "agent" or not caller.group_id
                    else None,
                    "group_id": caller.group_id if mode == "chat" else None,
                },
            }
            if owned and mode == "chat":
                for key in (
                    "guard_revision",
                    "preset_revision",
                    "sdk_home",
                    "desktop_home",
                    "home_identity",
                    "applied_persona",
                    "context_limits",
                ):
                    if key in owned:
                        item[key] = owned[key]
            if selected and mode == "agent":
                for key in ("desktop_home", "sdk_home", "home_identity", "permission"):
                    if key in selected:
                        item[key] = selected[key]
            data["owners"][owner] = item
            return dict(item)

        return cls._mutate(edit)

    @classmethod
    def refresh(cls, item: dict, *, input_id=None) -> None:
        """取得执行权后读取前一轮结算，不接受已解除的会话映射。"""
        data = cls._read()
        current = data["owners"].get(item["owner"])
        if not current or any(
            current[key] != item[key] for key in ("local_id", "remote_id", "revision")
        ):
            raise DshUnavailable("会话已新开或重置，请重新提问。")
        dsh_claims.check_input(data, item["owner"], item["mode"], input_id)
        item.update(current)

    @classmethod
    def update(cls, item: dict, **changes) -> dict:
        def edit(data):
            current = data["owners"].get(item["owner"])
            if current != item:
                raise DshUnavailable("DSH 会话已变化，本次操作已放弃。")
            current.update(changes)
            return dict(current)

        updated = cls._mutate(edit)
        item.update(updated)
        return updated

    @staticmethod
    def managed(item: dict) -> bool:
        """判断会话是否由真寻创建

        参数:
            item: 会话记录

        返回:
            bool: 是否由真寻创建
        """
        if item.get("origin"):
            return item["origin"] == "managed"
        return not item.get("inherited")

    @staticmethod
    def candidate(item: dict) -> dict:
        """准备独立的托管候选会话，不改变现有映射。"""
        candidate = {
            key: item[key]
            for key in (
                "transport",
                "owner",
                "origin_owner",
                "mode",
                "persona",
                "local_id",
                "identity",
            )
            if key in item
        }
        agent = item["mode"] == "agent"
        candidate.update(
            remote_id="zx-" + uuid.uuid4().hex,
            revision=item["revision"] + 1,
            created=False,
            inflight=None,
            overflow_input=None,
            quarantined=None,
            delivery_note=None,
            applied_persona=None,
            model=None,
            cwd=None,
            plan=None,
            origin="managed",
            inherited=False,
            native=agent,
            preset=("sdk-native" if item.get("transport") == "sdk" else "standard")
            if agent
            else PRESETS["chat"],
        )
        return candidate

    @classmethod
    def rotate_remote(cls, item: dict, reason: str, candidate: dict) -> None:
        def edit(data):
            current = data["owners"].get(item["owner"])
            if (
                current != item
                or candidate.get("created") is not True
                or candidate["revision"] != item["revision"] + 1
                or any(
                    candidate[k] != item[k]
                    for k in ("owner", "local_id", "mode", "transport")
                )
                or dsh_claims.records_for(data, candidate["remote_id"])
            ):
                raise DshUnavailable("会话已变化")
            data["archives"].append(
                {
                    **current,
                    "archive_reason": reason,
                    "unresolved_run": current.get("inflight")
                    or current.get("unresolved_run"),
                    "inflight": None,
                }
            )
            data["owners"][item["owner"]] = dict(candidate)
            return dict(candidate)

        updated = cls._mutate(edit)
        item.clear()
        item.update(updated)

    @classmethod
    def reset(cls, session_id: str, *, previous: dict | None = None) -> None:
        """解除当前映射并保留归属记录；调用方须先等待运行停止。"""
        if not session_id.startswith("ai_chat:dsh:"):
            return

        def edit(data):
            for owner, item in list(data["owners"].items()):
                if item["local_id"] == session_id:
                    if previous is not None and item != previous:
                        raise DshUnavailable("会话记录已变化，未解除关联。")
                    if item.get("inflight"):
                        raise DshUnavailable("运行停止尚未确认，不能重置会话。")
                    data["archives"].append({**item, "archive_reason": "unmapped"})
                    del data["owners"][owner]
                    return
            if previous is not None:
                raise DshUnavailable("会话已解除或切换，未操作后续映射。")

        cls._mutate(edit)


class SdkSessions(DshSessions):
    FILE = DSH_PATH / "sdk-sessions.json"
    TRANSPORT = "sdk"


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
    stop_confirmation: str = "not_requested"
    revoked: bool = False
    pending: set = field(default_factory=set)
    bridge_tasks: set = field(default_factory=set)
    event_ids: set[str] = field(default_factory=set)
    calls: dict[str, dict] = field(default_factory=dict)
    calls_saved: bool = False
    checked_at: float = 0.0

    previous: dict | None = None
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
            raise DshUnavailable("桌面原会话有待处理输入，或无法核验收件箱，未唤醒。")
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

    def update_binding(self, **changes):
        if self.previous is not None:
            self.binding.update(changes)
        else:
            DshSessions.for_binding(self.binding).update(self.binding, **changes)

    def mark_submission(self, phase: Literal["not_submitted", "unknown", "accepted"]):
        """在发送边界持久化本轮提交状态，通信中断时不覆盖旧收据。"""
        flight = self.binding.get("inflight") or {}
        if flight.get("run_id") != self.context.run.run_id:
            raise DshUnavailable("运行归属已变化，未提交输入。")
        DshSessions.for_binding(self.binding).update(
            self.binding, inflight={**flight, "submission": phase}
        )
        self.context.run.operations.setdefault("dsh", {})["submission"] = phase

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

    def finish(self, outcome: str) -> tuple[str, UsageInfo, str]:
        """按远端报告的结束原因给出本轮结果，远端明确报告未完成时按失败处理

        参数:
            outcome: 远端报告的结束原因

        返回:
            tuple[str, UsageInfo, str]: 最终文本、用量与结束原因
        """
        if (
            outcome == "error"
            and self.context.run.operations.get("dsh", {})
            .get("model_error", {})
            .get("code")
            == "CONTEXT_WINDOW_EXCEEDED"
        ):
            raise DshUnavailable("DSH 模型上下文已满，可新建会话；本轮未重发。")
        if outcome != "completed":
            reason = "模型请求失败" if outcome == "error" else f"未完成（{outcome}）"
            raise DshUnavailable(f"DSH 本轮{reason}，没有生成回复。")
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

    @staticmethod
    def _compaction_group() -> dict:
        """生成仅作用于真寻聊天预设的原生压缩组件。"""
        return {
            "id": "compaction",
            "name": "cordis:group",
            "group": True,
            "isolate": {"compaction": True, "toolResultPruner": True},
            "config": [
                {
                    "id": "compaction-basic",
                    "name": "@deepseek-ai/dsh-compaction-basic",
                    "config": {"compactionRetries": 0, "maxOverflowRetries": 0},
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
    def desktop_entries() -> tuple[dict, dict]:
        """生成绑定当前真寻目录与守卫修订的聊天预设和顶层转发组件。"""
        guard = INTEGRATION.resolve()
        revision = hashlib.sha256(guard.read_bytes()).hexdigest()
        plugins = [
            DshRuntime._compaction_group(),
            {"id": "native-executor", "name": "@deepseek-ai/dsh-tool-executor-native"},
            {
                "id": "zhenxun-guard",
                "name": f"{guard.as_uri()}?revision={revision}",
                "config": {"root": str(DSH_PATH.resolve()), "mode": "chat"},
            },
        ]
        preset = {
            "id": "preset-zhenxun-chat",
            "name": "@deepseek-ai/dsh-agent-preset",
            "config": {
                "id": PRESETS["chat"],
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
    def chat_preset_patch(cls) -> str:
        """返回普通聊天预设的 YAML 表示。"""
        return yaml.safe_dump([{"insert": [cls.desktop_entries()[0]]}], sort_keys=False)

    @staticmethod
    def verify_preset(document: dict) -> str:
        """核对聊天专用预设的完整组成与守卫文件修订，不接受同名替代能力。"""
        try:
            rows = yaml.safe_load(document["content"])
            if isinstance(rows, list):
                group = DshRuntime._compaction_group()
                if group in rows:
                    rows.remove(group)
            wanted = {"native-executor", "zhenxun-guard"}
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
                if row["id"] == "native-executor":
                    if name != "@deepseek-ai/dsh-tool-executor-native":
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
                "DSH 专用预设或守卫组成不符，未提交问题。",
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
            "presets": {
                mode: any(p.get("id") == name for p in entries)
                for mode, name in PRESETS.items()
            },
        }
        if ready["presets"]["chat"]:
            document = await client.rpc(
                "agentPresets/read", args={"agentPreset": PRESETS["chat"]}
            )
            try:
                cls.verify_preset(document)
            except DshUnavailable:
                ready["presets"]["chat"] = False
                ready["chat_preset_issue"] = "普通聊天预设与当前真寻守卫不一致。"
            else:
                ready["chat_compaction_declared"] = (
                    cls._compaction_group() in yaml.safe_load(document["content"])
                )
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
                "DSH 设置仍是旧格式：请在聊天设置的 DSH 项中改用 desktop_url 与 home，"
                "无需 API Key。"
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
                    entries = cls.desktop_entries()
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
                result["chat_preset_patch"] = cls.chat_preset_patch()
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
        current = (
            DshSessions.for_binding(binding)._read()["owners"].get(binding["owner"])
        )
        if (
            not current
            or current["local_id"] != binding["local_id"]
            or (
                current != turn.previous
                if turn.previous is not None
                else current["remote_id"] != binding["remote_id"]
            )
            or (
                turn.previous is not None
                and (payload.get("tool") or payload.get("scope"))
            )
        ):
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
            if (
                payload.get("requestId") != turn.request_id
                or check is None
                or await check() != binding["mode"]
                or turn.revoked
                or turn.terminal_received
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
            if payload["scope"] == "retry-commit":
                if payload.get("retry") != turn.retries_used + 1:
                    raise DshUnavailable("重试序号已失效。")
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
            binding["preset"] != PRESETS["chat"]
            or payload.get("mode") != "chat"
            or payload.get("tools")
        ):
            raise DshUnavailable("桌面工具清单不匹配")
        check = context.state.get("_dsh_authorization_check")
        if check is None or await check() != binding["mode"]:
            raise DshUnavailable("DSH 模式或当前授权已变化")
        name = payload.get("tool")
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
            raise DshUnavailable("执行器传输已变化，请重新选择会话。")
        info = context.run.operations.setdefault("dsh", {})
        if info.setdefault("submission", "not_submitted") != "not_submitted":
            raise DshUnavailable("本轮输入可能已提交，未重复启动。")
        agent = binding["mode"] == "agent"
        await DshConnection.listen()
        if settings.transport == "sdk":
            from .dsh_sdk import SdkClient

            return await SdkClient.start_turn(context, binding, settings, approve, ask)
        if settings.migration_required:
            raise DshUnavailable(
                "旧 SDK 配置不能连接桌面，请更新 desktop_url 与 home。"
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

            observed = None

            async def recover(reason):
                nonlocal binding, observed
                if not binding.get("desktop_home"):
                    raise DshUnavailable("无法确认原桌面数据目录，未自动更换。")
                candidate = await DshControl.recover(context, binding, client, reason)
                turn.previous = binding
                binding = turn.binding = candidate
                observed = None

            async def commit():
                if turn.previous is not None:
                    old = turn.previous
                    reason = context.run.operations["dsh"]["recovered"]
                    await DshControl.recover(
                        context, old, client, reason, candidate=binding
                    )
                    turn.binding, turn.previous = old, None

            stale_state = bool(
                binding.get("inflight")
                or binding.get("quarantined")
                or binding.get("unresolved_run")
            )
            if binding.get("created") or binding.get("creation") == "before_prompt":
                activity = await Foreground.observe(
                    client, "desktop", binding["remote_id"]
                )
                if activity is Foreground.BUSY:
                    raise DshUnavailable("当前会话正在执行或等待输入。")
                if activity is Foreground.MISSING:
                    if not agent or dsh_claims.replaceable(
                        {
                            **binding,
                            "inflight": None,
                            "unresolved_run": None,
                            "quarantined": None,
                        }
                    ):
                        if stale_state:
                            DshSessions.for_binding(binding).update(
                                binding,
                                inflight=None,
                                unresolved_run=None,
                                quarantined=None,
                            )
                        await recover("missing")
                    else:
                        raise DshUnavailable(
                            "共享 Agent 原桌面会话已不存在，请重新选择或新建。"
                        )
                else:
                    quarantine = binding.get("quarantined")
                    if not agent and quarantine in {
                        "context_overflow",
                        "context_overflow_effect_unknown",
                        "delivery_or_filter_changed",
                    }:
                        await recover(quarantine)
                    else:
                        if stale_state:
                            DshSessions.for_binding(binding).update(
                                binding,
                                inflight=None,
                                unresolved_run=None,
                                quarantined=None,
                            )
                        observed = await client.rpc(
                            "session/projections", {"sessionId": binding["remote_id"]}
                        )
                        if (
                            isinstance(observed, dict)
                            and observed.get("kind") == "migration-required"
                        ):
                            await recover("unreadable")
                        elif not binding.get("created"):
                            await recover("partial_create")
            elif stale_state:
                DshSessions.for_binding(binding).update(
                    binding, inflight=None, unresolved_run=None, quarantined=None
                )
            if (
                not binding.get("created")
                and binding.get("creation") != "before_prompt"
                and await client.rpc(
                    "session/projections", {"sessionId": binding["remote_id"]}
                )
                is not None
            ):
                # 桌面对已存在且不可复用的同名会话会另起新 ID，先换用新会话 ID。
                await recover("partial_create")
            if binding.get("native"):
                await cls._start_native(turn, settings, guard_revision, observed)
                await commit()
                return turn
            document = await client.rpc(
                "agentPresets/read", args={"agentPreset": binding["preset"]}
            )
            if binding["preset"] != PRESETS["chat"]:
                raise DshUnavailable("此会话不是真寻聊天预设，请新建会话。")
            preset_revision = cls.verify_preset(document)
            if binding["created"] and not binding.get("inherited"):
                if binding.get("guard_revision") != guard_revision:
                    await recover("guard_changed")
                elif binding.get("preset_revision") != preset_revision:
                    await recover("preset_changed")
            workspace = (
                Path(binding["cwd"])
                if binding.get("cwd")
                and (binding.get("inherited") or binding.get("origin_owner"))
                else DSH_PATH
                / "workspaces"
                / binding.get("origin_owner", binding["owner"])
            )
            group = None
            if binding["mode"] == "chat" and not binding.get("inherited"):
                group = await DshControl.chat_workspace(client)
                workspace = Path(group["path"])
                if binding["created"] and binding.get("cwd") != str(workspace):
                    await recover("workspace_changed")
            workspace.mkdir(parents=True, exist_ok=True)
            turn.write_lease(
                mode="chat",
                modelSelection=binding.get("model")
                if binding.get("inherited")
                else None,
                cwd=str(workspace.resolve()),
            )
            if not binding["created"]:
                turn.update_binding(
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
                    raise DshUnavailable("专用守卫没有完成执行前握手，未提交问题。")
                turn.update_binding(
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
            if not state["active"]:
                if observed is None:
                    observed = await client.rpc(
                        "session/projections", {"sessionId": binding["remote_id"]}
                    )
                turn.check_cold_inbox(observed, binding["preset"])
            turn.update_binding(inflight=turn.inflight())
            await commit()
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
            turn.update_binding(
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
            turn.update_binding(
                created=True,
                creation=None,
                desktop_home=str(client.home),
                home_identity=DshControl.home_identity(client),
                cwd=str(workspace.resolve()),
            )
        if observed is None:
            observed = await client.rpc(
                "session/projections", {"sessionId": binding["remote_id"]}
            )
        if not observed or observed.get("kind") != "sequenced":
            raise DshUnavailable("原会话不存在或需要桌面处理格式升级。")
        info = DshControl.describe(
            {
                "sessionId": binding["remote_id"],
                "projections": observed,
                "cwd": binding["cwd"],
            }
        )
        if info["subagent"]:
            raise DshUnavailable("子代理会话不能作为独立 QQ 会话接入。")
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
            refreshed = await client.rpc(
                "session/projections", {"sessionId": binding["remote_id"]}
            )
            turn.cold_revision = None
            turn.check_cold_inbox(refreshed, info["preset"])
        turn.write_lease(native=True)
        turn.update_binding(
            model=info["model"],
            plan=info["plan"],
            preset=info["preset"],
            title=info["title"],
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
                                    raise DshUnavailable("桌面未提供有效执行守卫证据。")
                                return turn.finish(outcome)
                    for task in list(turn.pending):
                        if task.done():
                            turn.pending.remove(task)
                            task.result()
                    if ready and client_id and not submitted:
                        submitted = True
                        turn.mark_submission("unknown")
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
                        turn.mark_submission("accepted")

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
            turn.update_binding(model=selected)

    @staticmethod
    def consume(
        turn: _Turn, event: dict, *, message_id: str | None = None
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
        elif kind == "request/context":
            info = turn.context.run.operations.setdefault("dsh", {})
            model = turn.binding.get("model") or {}
            window, output = data.get("contextWindow"), info.get("output_limit")
            if (
                model
                and model.get("model") == data.get("model")
                and model.get("provider") == data.get("provider")
                and type(window) is int
                and type(output) is int
                and 0 < output < window < 2**32
            ):
                limits = {"model": model, "window": window, "output": output}
                if limits != turn.binding.get("context_limits"):
                    DshSessions.for_binding(turn.binding).update(
                        turn.binding, context_limits=limits
                    )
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
            progress = {
                "attempt": int(data.get("retry") or 0) + 1,
                "max_attempts": 5,
                "delay_seconds": float(data.get("delayMs") or 0) / 1000,
                "state": "waiting" if kind == "llm/retry" else "running",
                "code": (data.get("failure") or {}).get("code"),
            }
            turn.context.run.operations.setdefault("dsh", {})["retry"] = progress
            if data.get("policyKey") == "zhenxun-run-budget" or (
                kind == "llm/retry-started" and turn.retries_used
            ):
                progress.update(scope="run", retry=data.get("retry"), max_retries=4)
            if callback:
                callback(
                    {"type": "retry", "run_id": turn.context.run.run_id, **progress}
                )
        if kind == "tool/call":
            call_id = str(data.get("callId") or "")
            arguments = json.dumps(data.get("arguments"), ensure_ascii=False)[:2000]
            tools[call_id] = {"name": data.get("name"), "status": "running"}
            turn.calls[call_id] = {
                "name": str(data.get("name") or ""),
                "arguments": arguments,
                "started": time.monotonic(),
            }
            if callback:
                callback(
                    {
                        "type": "tool_start",
                        "run_id": turn.context.run.run_id,
                        "tool_call_id": call_id,
                        "name": data.get("name"),
                        "arguments": arguments,
                    }
                )
        elif kind == "tool/result":
            message = data.get("message") or {}
            call_id = str(message.get("toolCallId") or "")
            if call_id in tools:
                failed = bool(message.get("isError"))
                output = "\n".join(
                    p.get("text", "")
                    for p in message.get("content", [])
                    if p.get("type") == "text"
                )[:2000]
                tools[call_id]["status"] = "failed" if failed else "completed"
                if call := turn.calls.get(call_id):
                    call.update(
                        result=output,
                        is_error=failed,
                        duration=int((time.monotonic() - call["started"]) * 1000),
                    )
                if callback:
                    callback(
                        {
                            "type": "tool_end",
                            "run_id": turn.context.run.run_id,
                            "tool_call_id": call_id,
                            "name": tools[call_id]["name"],
                            "is_error": failed,
                            "result": output,
                        }
                    )
        if kind in {"request/header", "step/start", "llm/retry-started"}:
            turn.request_time = event.get("time")
        if kind in {"assistant/message", "assistant/attempt"}:
            DshRuntime.record_settlement(turn, event)
        if kind == "assistant/message":
            message = data.get("message") or {}
            message_id = message.get("id")
            if not message_id:
                return None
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
            error = reason.get("error")
            if not isinstance(error, dict):
                error = {}
            if reason.get("kind") == "error":
                diagnostics = {}
                code = error.get("code")
                if isinstance(code, str) and re.fullmatch(
                    r"[A-Z][A-Z0-9_]{0,63}", code
                ):
                    diagnostics["code"] = code
                status = error.get("status") or error.get("statusCode")
                if type(status) is int and 100 <= status <= 599:
                    diagnostics["status"] = status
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
                            match = re.search(
                                pattern, str(error.get("message") or "")[:1024], re.I
                            )
                            value = (
                                int(match[1].replace(",", ""))
                                if match and match[1].replace(",", "").isdigit()
                                else None
                            )
                        if type(value) is int and 0 <= value < 2**32:
                            diagnostics[key] = value
                turn.context.run.operations.setdefault("dsh", {})["model_error"] = (
                    diagnostics
                )
            if error.get("message") == "Zhenxun tool manifest mismatch":
                raise DshUnavailable("本轮工具配置不一致，未生成回复。")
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
        if "cacheReadTokens" in counts:
            turn.context.run.budget["reported_cache_read"] = (
                turn.usage.prompt_cache_hit_tokens
            )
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
        records = [
            AIAgentCall(
                run_id=context.run.run_id,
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
                DshSessions.for_binding(turn.binding).update(
                    turn.binding, inflight=None
                )
                turn.stop_confirmation = "not_submitted"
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
        effects_unknown = any(
            entry.get("status") == "unknown"
            for entry in turn.context.run.operations.get("dsh_tools", {}).values()
        ) or any(
            record.get("uncertain")
            for record in turn.context.run.operations.get("deliveries", {}).values()
        )
        info["result_uncertain"] = (
            effects_unknown
            or info.get("submission") == "unknown"
            or (info.get("submission") == "accepted" and not turn.terminal_received)
        )
        overflow = (
            turn.terminal_received
            and (info.get("model_error") or {}).get("code") == "CONTEXT_WINDOW_EXCEEDED"
        )
        try:
            DshSessions.for_binding(turn.binding).update(
                turn.binding,
                quarantined="context_overflow_effect_unknown"
                if overflow and effects_unknown
                else "context_overflow"
                if overflow
                else "interrupted",
                overflow_input=(turn.binding.get("inflight") or {}).get("input_id")
                if overflow
                else turn.binding.get("overflow_input"),
                inflight=None
                if not info["result_uncertain"]
                and turn.stop_confirmation in STOP_CONFIRMED
                else turn.binding.get("inflight"),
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
            return
        try:
            path = turn.lease_path
            if path.exists():

                def clear_owned(lease):
                    if lease.get("runId") == turn.context.run.run_id:
                        path.unlink(missing_ok=True)

                mutate_json_locked(
                    path, {}, clear_owned, write_if=lambda _: False, strict=True
                )
        except OSError:
            turn.context.run.operations.setdefault("dsh", {})["cleanup_pending"] = True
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
