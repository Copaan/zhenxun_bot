"""DSH 对话绑定：本地对话与远端会话的唯一对应关系

每个本地对话在每种接入方式下最多有一条未关闭的绑定，所有写入都按修订号比较，
远端会话 id 由真寻预先生成，重复创建也指向同一个会话。运行期以字典视图传递绑定，
视图中的 `revision` 是绑定 id，换绑后变化，普通写入不变。
"""

import hashlib
import json
from pathlib import Path
from typing import Any
import uuid

from tortoise.exceptions import IntegrityError
from tortoise.timezone import now
from tortoise.transactions import in_transaction

from zhenxun.models.ai_chat_conversation import AIChatConversation
from zhenxun.models.ai_chat_scene import AIChatScene
from zhenxun.models.ai_dsh_binding import AIDshBinding
from zhenxun.services.log import logger
from zhenxun.services.platform_identity import scoped_group_id, scoped_user_id

from . import shared_agent

TRANSPORTS = ("desktop", "sdk")
"""DSH 接入方式"""
MODES = ("chat", "agent")
"""DSH 会话模式"""
CHAT_PRESET = "zhenxun-chat"
"""真寻聊天预设"""
PERMISSION_PRESETS = {"sandbox": "workspace-write", "full": "danger-full-access"}
"""真寻 Agent 权限设置对应的 DSH 权限预设"""
PRESET_PERMISSIONS = {value: key for key, value in PERMISSION_PRESETS.items()}
"""DSH 权限预设反向映射为真寻 Agent 权限设置"""
BOOT_ID = uuid.uuid4().hex
"""本进程启动标识，用于识别上次进程遗留的在途运行"""
LEGACY_FILES = {"desktop": "desktop-sessions.json", "sdk": "sdk-sessions.json"}
"""旧版映射文件"""
PHASES = {"not_submitted": "pending", "accepted": "submitted", "unknown": "unknown"}
"""运行期提交阶段与绑定提交阶段的对应"""
SUBMISSIONS = {value: key for key, value in PHASES.items()}
"""绑定提交阶段与运行期提交阶段的对应"""
LEGACY_COLUMNS = {
    "transport",
    "owner",
    "origin_owner",
    "local_id",
    "remote_id",
    "revision",
    "created",
    "origin",
    "inherited",
    "mode",
    "permission",
    "desktop_home",
    "sdk_home",
    "inflight",
    "archive_reason",
    "native",
}
"""旧版映射中换算为绑定列或由绑定推出的字段，其余字段原样保存在附加属性"""


class BindingConflict(ValueError):
    """绑定已被其他操作修改或已存在未关闭的绑定"""


def open_key(session_id: str, transport: str) -> str:
    """未关闭绑定的唯一键

    参数:
        session_id: 对话的会话id
        transport: 接入方式

    返回:
        str: 唯一键
    """
    return f"{session_id}:{transport}"


def new_remote_id() -> str:
    """生成托管远端会话id

    返回:
        str: 远端会话id
    """
    return "zx-" + uuid.uuid4().hex


def default_preset(mode: str, transport: str) -> str:
    """新建远端会话使用的预设

    参数:
        mode: chat 或 agent
        transport: 接入方式

    返回:
        str: 预设名
    """
    if mode == "chat":
        return CHAT_PRESET
    return "sdk-native" if transport == "sdk" else "standard"


def workspace_key(session_id: str) -> str:
    """对话在真寻数据目录中的工作区键

    参数:
        session_id: 对话的会话id

    返回:
        str: 工作区键
    """
    return hashlib.sha256(session_id.encode()).hexdigest()


def unsent_interjection(delivery: dict) -> bool:
    """只认明确让位且没有发生投递的插话，不从 silent 或空正文推断。"""
    return bool(
        (delivery.get("interjection") or {}).get("yield_reason")
        and delivery.get("status") == "skipped"
        and delivery.get("reply_kind") == "silent"
        and delivery.get("attempted") is False
        and delivery.get("effective_reply") is False
        and delivery.get("uncertain") is False
        and delivery.get("operation_uncertain") is False
        and delivery.get("tool_uncertain") is False
        and not delivery.get("attachment")
        and not delivery.get("tool_delivery_failure")
    )


def view(binding: AIDshBinding) -> dict:
    """把绑定换算为运行期使用的字典

    参数:
        binding: 绑定

    返回:
        dict: 绑定视图
    """
    extra = dict(binding.extra or {})
    agent = binding.mode == "agent"
    item = {
        **extra,
        "id": binding.id,
        "revision": binding.id,
        "_cas": binding.revision,
        "transport": binding.transport,
        "mode": binding.mode,
        "remote_id": binding.remote_id,
        "local_id": binding.session_id,
        "owner": extra.get("workspace") or workspace_key(binding.session_id),
        "origin": "selected" if binding.source == "adopted" else "managed",
        "inherited": binding.source == "adopted",
        "native": agent,
        "preset": extra.get("preset")
        or default_preset(binding.mode, binding.transport),
        "created": binding.state == "ready",
        "closed": binding.state == "closed",
        "permission": binding.permission,
        "desktop_home": binding.home or None
        if binding.transport == "desktop"
        else None,
        "sdk_home": binding.home or None if binding.transport == "sdk" else None,
        "inflight": {
            "boot": extra.get("boot"),
            "run_id": binding.run_id,
            "request_id": binding.input_id,
            "sdk_run_id": extra.get("sdk_run_id"),
            "submission": SUBMISSIONS.get(binding.phase or "", "unknown"),
            "input_id": extra.get("source_input"),
        }
        if binding.run_id
        else None,
    }
    for key in ("workspace", "boot", "source_input", "sdk_run_id"):
        item.pop(key, None)
    return item


def _columns(item: dict, changes: dict) -> tuple[dict, dict]:
    """把视图字段的修改拆分为列修改与附加属性"""
    columns: dict[str, Any] = {}
    extra = dict(item.get("_extra") or {})
    for key, value in changes.items():
        if key == "created":
            columns["state"] = "ready" if value else "new"
        elif key == "inflight":
            flight = value or {}
            columns.update(
                run_id=str(flight["run_id"])[:32] if flight.get("run_id") else None,
                input_id=str(flight.get("request_id") or "")[:128] or None,
                phase=PHASES.get(flight.get("submission", ""), "unknown")
                if flight.get("run_id")
                else None,
            )
            extra["boot"] = flight.get("boot")
            extra["source_input"] = flight.get("input_id")
            extra["sdk_run_id"] = flight.get("sdk_run_id")
        elif key == "permission":
            columns["permission"] = value
        elif key in {"desktop_home", "sdk_home"}:
            columns["home"] = str(value or "")[:512]
        elif key in {"origin", "inherited"}:
            selected = value == "selected" if key == "origin" else bool(value)
            columns["source"] = "adopted" if selected else "managed"
        elif key in {"id", "revision", "_cas", "transport", "mode", "remote_id"}:
            raise BindingConflict(f"绑定字段 {key} 不能直接修改。")
        elif key in {"local_id", "owner", "closed"}:
            raise BindingConflict(f"绑定字段 {key} 不能直接修改。")
        else:
            extra[key] = value
    return columns, {k: v for k, v in extra.items() if v is not None}


def legacy_scene(item: dict) -> str | None:
    """按旧版映射记录的模式与身份换算出对话所属场景

    参数:
        item: 旧版映射记录

    返回:
        str | None: 场景标识，无法确认归属时为空
    """
    if item.get("mode") == "agent":
        return shared_agent.SCENE
    identity = item.get("identity")
    if not isinstance(identity, dict):
        return None
    user = identity.get("user_id")
    if identity.get("source") == "webui":
        return None
    bot, platform = identity.get("bot_id"), identity.get("platform") or ""
    if not bot:
        return None
    if group := identity.get("group_id"):
        return f"ai_chat:{bot}:{scoped_group_id(group, platform)}"
    if not user:
        return None
    user = str(user)
    prefix = "guild_dm:" if user.startswith("guild_dm:") else ""
    user = scoped_user_id(user.removeprefix(prefix), platform)
    return f"ai_chat:{bot}:private:{prefix}{user}"


class DshBindings:
    """DSH 对话绑定的读写，同一对话同一时间只允许一轮运行。"""

    @staticmethod
    async def current(session_id: str, transport: str) -> AIDshBinding | None:
        """读取对话在指定接入方式下未关闭的绑定

        参数:
            session_id: 对话的会话id
            transport: 接入方式

        返回:
            AIDshBinding | None: 绑定，没有时为空
        """
        return await AIDshBinding.get_or_none(open_key=open_key(session_id, transport))

    @staticmethod
    async def of_remote(
        transport: str, remote_id: str, using_db=None
    ) -> AIDshBinding | None:
        """按远端会话id读取绑定

        参数:
            transport: 接入方式
            remote_id: 远端会话id
            using_db: 事务连接

        返回:
            AIDshBinding | None: 绑定
        """
        query = AIDshBinding.filter(transport=transport, remote_id=remote_id)
        if using_db is not None:
            query = query.using_db(using_db)
        return await query.first()

    @staticmethod
    async def reserve(
        session_id: str,
        transport: str,
        mode: str,
        *,
        source: str = "managed",
        remote_id: str | None = None,
        state: str = "new",
        permission: str | None = None,
        home: str = "",
        extra: dict | None = None,
        using_db=None,
    ) -> AIDshBinding:
        """为对话预留一条绑定，托管会话的远端id预先生成

        参数:
            session_id: 对话的会话id
            transport: 接入方式
            mode: chat 或 agent
            source: managed 或 adopted
            remote_id: 远端会话id，为空时生成托管id
            state: 初始状态，接入已有远端会话时为 ready
            permission: 已知的远端权限预设
            home: 已知的数据目录
            extra: 附加属性
            using_db: 事务连接

        返回:
            AIDshBinding: 新绑定
        """
        if transport not in TRANSPORTS:
            raise ValueError("未知的 DSH 接入方式。")
        if mode not in MODES:
            raise ValueError("未知的 DSH 模式。")
        try:
            return await AIDshBinding.create(
                session_id=session_id,
                transport=transport,
                remote_id=remote_id or new_remote_id(),
                open_key=open_key(session_id, transport),
                state=state,
                source=source,
                mode=mode,
                permission=permission,
                home=home,
                extra=extra or {},
                using_db=using_db,
            )
        except IntegrityError as error:
            raise BindingConflict(
                "此对话已绑定其他远端会话，或该远端会话已被其他对话使用。"
            ) from error

    @staticmethod
    async def update(binding: AIDshBinding, using_db=None, **changes: Any) -> None:
        """按修订号更新绑定，修订号不一致时不写入

        参数:
            binding: 读取时的绑定，成功后同步为新值
            using_db: 事务连接
            **changes: 要修改的字段
        """
        ts = now()
        query = AIDshBinding.filter(id=binding.id, revision=binding.revision)
        if using_db is not None:
            query = query.using_db(using_db)
        if not await query.update(
            **changes, revision=binding.revision + 1, updated_at=ts
        ):
            raise BindingConflict("远端会话绑定已变化，请重新读取。")
        for key, value in changes.items():
            setattr(binding, key, value)
        binding.revision += 1
        binding.updated_at = ts

    @classmethod
    async def close(cls, binding: AIDshBinding, reason: str, using_db=None) -> None:
        """关闭绑定，对话之后可以再预留新的绑定

        参数:
            binding: 绑定
            reason: 关闭原因
            using_db: 事务连接
        """
        changes: dict[str, Any] = {
            "state": "closed",
            "open_key": None,
            "closed_reason": reason[:32],
            "closed_at": now(),
            "run_id": None,
            "input_id": None,
            "phase": None,
        }
        if binding.run_id:
            extra = dict(binding.extra or {})
            extra["unresolved_run"] = {
                "run_id": binding.run_id,
                "input_id": extra.get("source_input"),
                "request_id": binding.input_id,
                "phase": binding.phase,
            }
            changes["extra"] = extra
        await cls.update(binding, using_db=using_db, **changes)

    @classmethod
    async def rotate(cls, binding: AIDshBinding, reason: str) -> AIDshBinding:
        """关闭当前绑定并为同一对话预留新的托管远端会话

        参数:
            binding: 当前绑定
            reason: 更换原因

        返回:
            AIDshBinding: 新绑定
        """
        extra = binding.extra or {}
        keep = {
            key: extra[key]
            for key in ("workspace", "identity", "persona", "home_identity")
            if extra.get(key) is not None
        }
        # 创建远端会话不代表已收到首条输入，轮换说明随新绑定保留到提交确认。
        keep["pending_recovery"] = reason
        # 同源重建保留最近一次确认的来源和历史范围；主动隔离不继承正文或收据。
        if reason == "provider_changed":
            keep["sdk_isolated"] = True
        else:
            for key in (
                "sdk_route",
                "sdk_scope",
                "sdk_isolated",
                "delivery_issue",
                "delivery_note",
                "delivery_receipt",
            ):
                if extra.get(key):
                    keep[key] = extra[key]
        async with in_transaction() as connection:
            await cls.close(binding, reason, using_db=connection)
            return await cls.reserve(
                binding.session_id,
                binding.transport,
                binding.mode,
                home=binding.home,
                extra=keep,
                using_db=connection,
            )

    @staticmethod
    async def _load(item: dict) -> AIDshBinding:
        binding = await AIDshBinding.get_or_none(id=item["id"])
        if (
            binding is None
            or binding.state == "closed"
            or binding.revision != item["_cas"]
        ):
            raise BindingConflict("DSH 会话绑定已变化，本次操作已放弃。")
        return binding

    @classmethod
    async def save(cls, item: dict, **changes: Any) -> dict:
        """按视图写入修改，视图过期时不写入；成功后同步更新传入的视图

        参数:
            item: 绑定视图
            **changes: 视图字段的修改

        返回:
            dict: 新视图
        """
        binding = await cls._load(item)
        columns, extra = _columns({**item, "_extra": binding.extra}, changes)
        await cls.update(binding, extra=extra, **columns)
        item.clear()
        item.update(view(binding))
        return item

    @classmethod
    async def refresh(cls, item: dict) -> dict:
        """取得执行权后重读绑定，已关闭或已换绑时拒绝

        参数:
            item: 绑定视图

        返回:
            dict: 最新视图
        """
        binding = await AIDshBinding.get_or_none(id=item["id"])
        if binding is None or binding.state == "closed":
            raise BindingConflict("当前对话已新建、重置或删除，请重新提问。")
        item.clear()
        item.update(view(binding))
        return item

    @classmethod
    async def replace(cls, item: dict, reason: str) -> dict:
        """关闭视图对应的绑定并换用新的托管远端会话，同步更新传入的视图

        参数:
            item: 绑定视图
            reason: 更换原因

        返回:
            dict: 新视图
        """
        fresh = await cls.rotate(await cls._load(item), reason)
        item.clear()
        item.update(view(fresh))
        return item

    @classmethod
    async def route(
        cls, session_id: str, transport: str, mode: str, extra: dict
    ) -> dict:
        """读取对话的当前绑定，没有时预留托管远端会话

        参数:
            session_id: 对话的会话id
            transport: 接入方式
            mode: chat 或 agent
            extra: 新建时写入的附加属性

        返回:
            dict: 绑定视图
        """
        binding = await cls.current(session_id, transport)
        if binding is None:
            try:
                binding = await cls.reserve(
                    session_id,
                    transport,
                    mode,
                    extra={**extra, "workspace": workspace_key(session_id)},
                )
            except BindingConflict:
                binding = await cls.current(session_id, transport)
                if binding is None:
                    raise
        if binding.mode != mode:
            raise BindingConflict(
                "此对话已绑定为其他类型（普通聊天 / 共享 Agent），"
                "请发送 /new 新建对话。"
            )
        return view(binding)

    @classmethod
    async def admit(
        cls,
        session_id: str,
        transport: str,
        mode: str,
        *,
        input_id=None,
        extra: dict | None = None,
    ) -> dict:
        """准入时取得对话的绑定，重复输入不再提交，上次进程遗留的在途运行改为隔离

        参数:
            session_id: 对话的会话id
            transport: 接入方式
            mode: chat 或 agent
            input_id: 来源消息标识
            extra: 新建绑定时写入的附加属性

        返回:
            dict: 绑定视图
        """
        if await cls.seen(session_id, input_id):
            raise BindingConflict("这条消息已处理或正在处理中，未重复提交。")
        item = await cls.route(session_id, transport, mode, extra or {})
        flight = item.get("inflight")
        if flight and flight.get("boot") != BOOT_ID and not item.get("quarantined"):
            try:
                await cls.save(item, quarantined="previous_boot_interrupted")
            except BindingConflict:
                refreshed = await cls.current(session_id, transport)
                if refreshed is None:
                    raise
                item = view(refreshed)
        return item

    @classmethod
    async def adopt(
        cls,
        session_id: str,
        transport: str,
        remote_id: str,
        extra: dict,
        using_db=None,
    ) -> dict:
        """把已有的远端 Agent 会话接入对话，曾关闭的绑定改指此对话并视为接入，
        附加属性只保留本次接入的展示信息

        参数:
            session_id: 对话的会话id
            transport: 接入方式
            remote_id: 远端会话id
            extra: 远端会话的展示信息，含 home 数据目录
            using_db: 事务连接

        返回:
            dict: 绑定视图
        """
        extra = {k: v for k, v in extra.items() if v is not None}
        home = str(extra.pop("home", "") or "")[:512]
        raw_permission = str(
            extra.get("remote_permission") or extra.get("permission") or ""
        )
        permission = PRESET_PERMISSIONS.get(
            raw_permission,
            raw_permission if raw_permission in PERMISSION_PRESETS else None,
        )
        binding = await cls.of_remote(transport, remote_id, using_db)
        if binding is None:
            binding = await cls.reserve(
                session_id,
                transport,
                "agent",
                source="adopted",
                remote_id=remote_id,
                state="ready",
                permission=permission,
                home=home,
                extra=extra,
                using_db=using_db,
            )
            return view(binding)
        if binding.state != "closed" or binding.mode != "agent":
            raise BindingConflict("远端会话已被其他对话使用。")
        try:
            await cls.update(
                binding,
                using_db=using_db,
                session_id=session_id,
                open_key=open_key(session_id, transport),
                state="ready",
                source="adopted",
                permission=permission,
                home=home or binding.home,
                closed_reason=None,
                closed_at=None,
                extra=extra,
            )
        except IntegrityError as error:
            raise BindingConflict("此对话已绑定其他远端会话。") from error
        return view(binding)

    @classmethod
    async def close_session(cls, session_id: str, reason: str, using_db=None) -> int:
        """关闭对话在各接入方式下未关闭的绑定，下次运行时换用新的远端会话

        参数:
            session_id: 对话的会话id
            reason: 关闭原因
            using_db: 事务连接

        返回:
            int: 关闭的绑定数
        """
        query = AIDshBinding.filter(session_id=session_id, open_key__isnull=False)
        if using_db is not None:
            query = query.using_db(using_db)
        rows = await query
        for binding in rows:
            await cls.close(binding, reason, using_db=using_db)
        return len(rows)

    @staticmethod
    async def active(transport: str, *, running: bool = False) -> list[dict]:
        """读取指定接入方式下仍然打开的绑定，最近更新的在前

        参数:
            transport: 接入方式
            running: 是否只返回有在途远端运行的绑定

        返回:
            list[dict]: 绑定视图
        """
        query = AIDshBinding.filter(transport=transport, open_key__isnull=False)
        if running:
            query = query.filter(run_id__isnull=False)
        return [view(row) for row in await query.order_by("-updated_at")]

    @staticmethod
    async def claimed(transport: str, remote_ids: list[str]) -> dict[str, AIDshBinding]:
        """批量读取远端会话的绑定

        参数:
            transport: 接入方式
            remote_ids: 远端会话id

        返回:
            dict[str, AIDshBinding]: 远端会话id到绑定
        """
        rows = await AIDshBinding.filter(transport=transport, remote_id__in=remote_ids)
        return {row.remote_id: row for row in rows}

    @staticmethod
    async def has_inflight(
        *session_ids: str,
        transport: str | None = None,
        include_unknown: bool = False,
    ) -> bool:
        """判断这些对话是否存在尚未结束的远端在途运行绑定

        参数:
            *session_ids: 对话的会话id
            transport: 仅检查指定接入方式，为空时检查全部接入方式
            include_unknown: 是否包含提交阶段未知的历史记录

        返回:
            bool: 是否存在在途远端运行
        """
        ids = {sid for sid in session_ids if sid}
        if not ids:
            return False
        query = AIDshBinding.filter(
            session_id__in=ids, open_key__isnull=False, run_id__isnull=False
        )
        if transport is not None:
            query = query.filter(transport=transport)
        if not include_unknown:
            query = query.exclude(phase="unknown")
        return await query.exists()

    @staticmethod
    async def opened(session_ids: list[str], transport: str) -> dict[str, dict]:
        """批量读取对话在指定接入方式下的当前绑定

        参数:
            session_ids: 对话的会话id
            transport: 接入方式

        返回:
            dict[str, dict]: 会话id到绑定视图
        """
        rows = await AIDshBinding.filter(
            open_key__in=[open_key(s, transport) for s in session_ids]
        )
        return {row.session_id: view(row) for row in rows}

    @staticmethod
    async def seen(session_id: str, input_id) -> bool:
        """判断同一条输入是否已在此对话留有运行记录

        参数:
            session_id: 对话的会话id
            input_id: 来源消息标识

        返回:
            bool: 已有记录时为真
        """
        if not input_id:
            return False
        rows = await AIDshBinding.filter(session_id=session_id).order_by("-id").limit(8)
        for row in rows:
            extra = row.extra or {}
            unresolved = extra.get("unresolved_run") or {}
            if input_id in (
                extra.get("source_input") if row.run_id else None,
                extra.get("accepted_input"),
                extra.get("overflow_input"),
                unresolved.get("input_id") if isinstance(unresolved, dict) else None,
            ):
                return True
        return False

    @classmethod
    async def import_legacy(
        cls, folder: Path, active_transport: str | None = None
    ) -> dict[str, int]:
        """把旧版映射文件导入绑定表，已导入的远端会话跳过，无法确认归属的只保留
        已关闭的绑定，成功后原文件改名备份

        参数:
            folder: 旧版映射文件所在目录
            active_transport: 当前 DSH 接入方式，其映射对应的对话设为场景当前对话

        返回:
            dict[str, int]: 导入摘要
        """
        summary = {
            "bindings": 0,
            "conversations": 0,
            "unassigned": 0,
            "skipped": 0,
            "files": 0,
        }
        for transport, name in LEGACY_FILES.items():
            path = folder / name
            if not path.is_file():
                continue
            data = json.loads(path.read_text("utf8"))
            if (
                not isinstance(data, dict)
                or not isinstance(data.get("owners"), dict)
                or not isinstance(data.get("archives"), list)
            ):
                raise ValueError(f"{name} 不是可识别的旧版映射，未导入。")
            async with in_transaction() as connection:
                current = await cls._import_records(
                    transport, data, summary, connection
                )
                if transport == active_transport:
                    for scene, session_id in current.items():
                        await cls._point_scene(scene, session_id, connection)
            path.replace(path.with_name(path.name + ".v1.bak"))
            summary["files"] += 1
        if summary["files"]:
            logger.info(f"DSH 旧版会话映射已导入：{summary}", "dsh")
        if summary["unassigned"]:
            logger.warning(
                f"{summary['unassigned']} 个 DSH 旧会话无法确认归属，只保留已关闭的"
                "绑定，聊天记录仍在 DSH 远端，原始映射见 *.v1.bak",
                "dsh",
            )
        return summary

    @staticmethod
    async def _point_scene(scene: str, session_id: str, connection) -> None:
        """把场景的当前对话指向导入的 DSH 对话"""
        row = await AIChatScene.filter(scene_id=scene).using_db(connection).first()
        if row is None:
            await AIChatScene.create(
                scene_id=scene,
                current_id=session_id,
                settings={"_scope_version": 1, "_execution_revision": 1},
                using_db=connection,
            )
            return
        settings = dict(row.settings or {})
        settings["_execution_revision"] = settings.get("_execution_revision", 0) + 1
        await (
            AIChatScene.filter(id=row.id)
            .using_db(connection)
            .update(
                current_id=session_id,
                revision=row.revision + 1,
                settings=settings,
            )
        )

    @classmethod
    async def _import_records(cls, transport, data, summary, connection) -> dict:
        """导入一个旧版映射文件，当前映射优先，同一远端会话只保留一条

        返回:
            dict: 场景到当前映射对应对话的会话id
        """
        rows = [
            (item, None) for item in data["owners"].values() if isinstance(item, dict)
        ]
        rows += [
            (item, str(item.get("archive_reason") or "archived"))
            for item in reversed(data["archives"])
            if isinstance(item, dict)
        ]
        seen: set[str] = set()
        opened: set[str] = set()
        current: dict[str, str] = {}
        for item, reason in rows:
            remote_id, local_id = item.get("remote_id"), item.get("local_id")
            if (
                not isinstance(remote_id, str)
                or not isinstance(local_id, str)
                or item.get("mode") not in MODES
                or remote_id in seen
            ):
                summary["skipped"] += 1
                continue
            seen.add(remote_id)
            if (
                await AIDshBinding.filter(transport=transport, remote_id=remote_id)
                .using_db(connection)
                .exists()
            ):
                summary["skipped"] += 1
                continue
            scene = legacy_scene(item)
            if scene is None:
                reason = "unassigned"
                summary["unassigned"] += 1
            reusable = (
                reason in {None, "selection_changed"}
                and local_id not in opened
                and not await AIDshBinding.filter(
                    open_key=open_key(local_id, transport)
                )
                .using_db(connection)
                .exists()
            )
            if reusable:
                opened.add(local_id)
            if (
                scene is not None
                and reason is None
                and (item["mode"] == "chat" or item.get("owner") == shared_agent.OWNER)
            ):
                current[scene] = local_id
            if (
                scene is not None
                and not await AIChatConversation.filter(session_id=local_id)
                .using_db(connection)
                .exists()
            ):
                await AIChatConversation.create(
                    session_id=local_id,
                    scene_id=scene,
                    name=str(item.get("title") or "DSH 对话")[:80],
                    archived=reason == "unmapped",
                    using_db=connection,
                )
                summary["conversations"] += 1
            await AIDshBinding.create(
                **cls._legacy_fields(transport, item, reason, reusable),
                using_db=connection,
            )
            summary["bindings"] += 1
        return current

    @staticmethod
    def _legacy_fields(transport, item, reason, reusable) -> dict[str, Any]:
        """把旧版映射记录换算为绑定字段，未换算为列的字段保存在附加属性"""
        extra = {
            key: value
            for key, value in item.items()
            if key not in LEGACY_COLUMNS and value is not None
        }
        extra["workspace"] = item.get("origin_owner") or item.get("owner")
        if not reusable:
            extra.pop("quarantined", None)
        flight = item.get("inflight")
        running = reusable and isinstance(flight, dict) and flight.get("run_id")
        created = item.get("created") is True
        fields: dict[str, Any] = {
            "session_id": item["local_id"],
            "transport": transport,
            "remote_id": item["remote_id"],
            "open_key": open_key(item["local_id"], transport) if reusable else None,
            "state": ("ready" if created else "new") if reusable else "closed",
            "source": "adopted"
            if item.get("inherited") or item.get("origin") == "selected"
            else "managed",
            "mode": item["mode"],
            "permission": item.get("permission"),
            "home": str(item.get("sdk_home") or item.get("desktop_home") or "")[:512],
        }
        if running:
            fields.update(
                run_id=str(flight["run_id"])[:32],
                input_id=str(flight.get("request_id") or "")[:128] or None,
                phase=PHASES.get(str(flight.get("submission")), "unknown"),
            )
            extra.update(boot=flight.get("boot"), source_input=flight.get("input_id"))
        if not reusable:
            fields.update(closed_reason=(reason or "duplicate")[:32], closed_at=now())
        fields["extra"] = {k: v for k, v in extra.items() if v is not None}
        return fields
