"""DSH 会话选择与工作区展示；不替换桌面 Agent 的模型或执行权限。"""

from __future__ import annotations

from enum import Enum
import re

from zhenxun.services.ai.run.dsh_desktop import (
    DesktopClient,
    DesktopSessionMissing,
    DshUnavailable,
)

from . import dsh_claims, shared_agent

STOP_CONFIRMED = frozenset(
    {"confirmed", "foreground_confirmed", "foreground_idle", "target_removed"}
)
"""已确认远端停止执行的停止结果"""


class Foreground(Enum):
    IDLE = "idle"
    UNLOADED = "unloaded"
    MISSING = "missing"
    BUSY = "busy"

    @classmethod
    def read(cls, transport: str, data: dict):
        """按执行端协议核验前台活动；未加载不代表旧操作已停止。"""
        if not isinstance(data, dict) or type(data.get("running")) is not bool:
            raise DshUnavailable("无法确认会话状态，请刷新后重试。")
        if transport == "sdk":
            if type(data.get("loaded")) is not bool:
                raise DshUnavailable("无法确认 SDK 会话是否已加载。")
            if not data["loaded"]:
                if (
                    data["running"]
                    or data.get("confirmed") is not False
                    or data.get("queue", []) != []
                    or data.get("pendingInput", []) != []
                ):
                    raise DshUnavailable("SDK 前台状态不一致。")
                return cls.UNLOADED
            fields = ("queue", "pendingInput") if "pendingInput" in data else ("queue",)
        elif transport == "desktop":
            fields = ("queue", "pendingInput")
        else:
            raise DshUnavailable("未知的会话执行端。")
        if any(not isinstance(data.get(key), list) for key in fields):
            raise DshUnavailable("执行端未提供完整的队列状态。")
        if data["running"] or any(data[key] for key in fields):
            return cls.BUSY
        return cls.IDLE

    @classmethod
    async def observe(cls, client, transport, remote_id):
        args = {"sessionId": remote_id}
        try:
            return cls.read(transport, await client.rpc("session/state", args))
        except DesktopSessionMissing:
            if (
                transport == "desktop"
                and await client.rpc("session/projections", args) is None
            ):
                return cls.MISSING
            raise


class DshControl:
    @classmethod
    async def actions(cls, settings, item, client):
        """按本地登记和远端前台状态给出管理操作，写入时仍需复核。"""
        if client is None:
            return "offline", "宿主不可达，请先连接", []
        if not item:
            return "new", "尚未建立会话", ["new", "select"]
        flight = item.get("inflight")
        stop = ["stop"] if flight else []
        agent = item.get("mode") == "agent"
        if agent:
            if item["owner"] != shared_agent.OWNER:
                return "legacy", "旧 Agent，可在共享会话选择器中接管", stop
            if dsh_claims.blocked(item):
                return "previous_unknown", "共享 Agent 有未决运行，未切换", stop
        try:
            cls.check_local(item)
            if agent:
                shared_agent.check_live(item["local_id"])
        except (DshUnavailable, ValueError):
            return "local_active", "有运行或排队输入", stop
        cls.verify_home(item, client, required=agent and item.get("created") is True)
        if item.get("created") or flight:
            activity = await Foreground.observe(
                client, settings.transport, item["remote_id"]
            )
            if activity is Foreground.BUSY:
                return "remote_busy", "正在执行或等待输入", stop
            if flight:
                return "previous_unknown", "旧结果待核验，可新建", ["new", *stop]
            if activity is Foreground.MISSING:
                return (
                    "missing",
                    "原会话不存在，可新建或选择其他会话",
                    ["new", "select"],
                )
        return (
            "idle",
            "可切换会话" if item.get("quarantined") else "空闲",
            ["new", "select", "reset", "archive"],
        )

    @classmethod
    async def inspect(cls, settings, item, mode, *, clients=None):
        from zhenxun.services.ai.core.exceptions import RunInterrupted

        from .dsh import DESKTOP_VERSION

        client = None
        try:
            key = mode if settings.transport == "sdk" else "desktop"
            if clients is not None and key in clients:
                client = clients[key]
            else:
                if clients is not None:
                    clients[key] = None
                client = await cls.client(settings, mode)
                if clients is not None:
                    clients[key] = client
            if (
                mode == "agent"
                and settings.transport == "desktop"
                and client
                and client.version != DESKTOP_VERSION
            ):
                return (
                    "unverified",
                    "桌面版本不在已核验范围，不接管会话",
                    ["stop"] if item and item.get("inflight") else [],
                )
            return await cls.actions(settings, item, client)
        except (
            RunInterrupted,
            DshUnavailable,
            OSError,
            ValueError,
            TypeError,
            KeyError,
        ):
            return "unverified", "状态未确认，请检查连接", []
        finally:
            if client and clients is None:
                await client.close()

    @staticmethod
    def check_local(item, context=None):
        """切换前检查会话中其他运行，包括已准入的排队请求。"""
        from .session import session_manager

        if item and any(
            active is not context
            and active.session_id == item["local_id"]
            and task
            and not task.done()
            for active, task in session_manager.runs.values()
        ):
            raise DshUnavailable("当前会话仍有运行，请先停止或等待完成后切换。")

    @staticmethod
    def verify_home(item, client, *, required=False):
        """核对映射所指宿主，接管已有 Agent 时须有原目录证据。"""
        key = "sdk_home" if item.get("transport") == "sdk" else "desktop_home"
        if required and not item.get(key):
            raise DshUnavailable("原 Agent 的宿主数据目录不可核验。")
        if item.get(key) and item[key] != str(client.home):
            raise DshUnavailable("数据目录已变化，未操作原会话。")
        if item.get("home_identity") and item[
            "home_identity"
        ] != DshControl.home_identity(client):
            raise DshUnavailable("原会话数据目录身份不符，未操作。")

    @staticmethod
    def home_identity(client):
        """识别当前宿主数据目录，不以相同路径代替目录身份。"""
        stat = client.home.stat()
        return [stat.st_dev, stat.st_ino] if stat.st_ino else None

    @classmethod
    async def recover(cls, context, binding, client, reason, *, prepare_only=False):
        """仅在本轮提交之前轮换托管会话，旧运行的收据原样归档。"""
        from .dsh import DshSessions

        records = DshSessions.for_binding(binding)
        cls.verify_home(binding, client)
        flight = binding.get("inflight") or {}
        info = context.run.operations.setdefault("dsh", {})
        if (
            not records.managed(binding)
            or binding["owner"] == shared_agent.OWNER
            or binding.get("quarantined") == "context_overflow_effect_unknown"
            or binding["owner"] != records.owner(context, binding["mode"])
            or flight.get("run_id") == context.run.run_id
            or info.get("submission") != "not_submitted"
            or info.get("recovered")
            or (
                context.run.operations.get("deliveries")
                or context.run.operations.get("dsh_tools")
            )
        ):
            raise DshUnavailable("无法自动更换当前会话，请在管理页处理。")
        cls.check_local(binding, context)
        activity = await Foreground.observe(
            client, binding["transport"], binding["remote_id"]
        )
        if activity is Foreground.BUSY or (
            reason == "missing"
            and binding["transport"] == "desktop"
            and activity is not Foreground.MISSING
        ):
            raise DshUnavailable("旧会话仍在运行或等待输入，未切换。")
        check = context.state["_dsh_authorization_check"]
        if await check() != binding["mode"]:
            raise DshUnavailable("本轮权限已变化，未切换。")
        context.run.cancellation_token.raise_if_cancelled()
        cls.check_local(binding, context)
        if not prepare_only:
            records.rotate_remote(binding, reason)
            info["recovery_committed"] = reason
        info["recovered"] = reason

    @staticmethod
    async def client(settings, mode="agent"):
        if settings.transport == "sdk":
            from .dsh_sdk import SdkClient

            return await SdkClient.open(settings, mode)
        return await DesktopClient.open(settings.desktop_url, settings.home)

    @staticmethod
    def describe(row: dict) -> dict:
        """从被动投影取得可展示的会话设置，不返回消息或凭据。"""
        values = (row.get("projections") or {}).get("values") or {}
        selection = values.get("modelSelection") or {}
        return {
            "remote_id": row["sessionId"],
            "title": values.get("title") or row["sessionId"],
            "cwd": row.get("cwd"),
            "preset": values.get("agentPreset"),
            "model": selection.get("next") or selection.get("lastUsed"),
            "last_used_model": selection.get("lastUsed"),
            "plan": values.get("plan"),
            "permissions": values.get("permissions"),
            "running": bool(row.get("running")),
            "format": row.get("formatStatus"),
            "subagent": bool(values.get("subagent")),
            "revision": (row.get("projections") or {}).get("asOfSeq"),
        }

    @classmethod
    async def list(cls, settings, owner: str, *, mode: str = "agent") -> list[dict]:
        """列出可供当前所有者接入的桌面会话，排除其他用户已认领会话。"""
        from .dsh import DshSessions

        records = DshSessions.for_settings(settings)._read()
        if mode == "chat":
            items = {}
            for row in [*records["archives"], *records["owners"].values()]:
                if (
                    row["owner"] == owner
                    and row["mode"] == "chat"
                    and not row.get("native")
                ):
                    items[row["remote_id"]] = {
                        **{
                            key: row.get(key)
                            for key in (
                                "remote_id",
                                "model",
                                "cwd",
                                "plan",
                                "preset",
                                "created",
                            )
                        },
                        "native": False,
                        "title": row.get("title") or row["remote_id"],
                        "running": bool(row.get("inflight")),
                        "quarantined": bool(row.get("quarantined")),
                        "subagent": False,
                        "format": "current",
                    }
            return list(items.values())
        claims = {}
        for row in [*records["archives"], *records["owners"].values()]:
            claims.setdefault(row["remote_id"], []).append(row)
        client = await cls.client(settings)
        try:
            rows = (await client.rpc("session/list", {})).get("items", [])
            workspaces = (
                {} if settings.transport == "sdk" else await client.workspace_snapshot()
            )
            archived = set(workspaces.get("archivedSessionIds") or [])
            result = []
            for row in rows:
                session_id = row.get("remote_id", row.get("sessionId", ""))
                if not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", session_id):
                    continue
                if session_id in claims:
                    if owner != shared_agent.OWNER:
                        continue
                    try:
                        dsh_claims.target(
                            DshSessions.for_settings(settings), claims[session_id]
                        )
                    except DshUnavailable:
                        continue
                item = row if settings.transport == "sdk" else cls.describe(row)
                if item["subagent"] or item["format"] != "current":
                    continue
                item["archived"] = session_id in archived
                result.append(item)
            return result
        finally:
            await client.close()

    @classmethod
    async def sdk_detail(cls, client, selected):
        """核对候选会话的冷读取修订，不激活会话。"""
        remote_id = selected["remote_id"]
        detail = await client.call(
            "control", {"method": "describe", "args": {"sessionId": remote_id}}
        )
        if (
            detail.get("revision") != selected.get("revision")
            or detail.get("remote_id") != remote_id
            or detail.get("detail_readable") is not True
        ):
            raise DshUnavailable("目标会话已变化或不可读，请刷新。")
        return detail

    @classmethod
    async def choose(
        cls,
        caller,
        settings,
        remote_id: str | None,
        expected_revision: int | None,
        *,
        mode: str = "agent",
        previous: dict | None = None,
        expected_remote_revision: str | None = None,
        authorize=None,
    ):
        """显式选择原生会话，不复制历史，不改变模型、模式或目录。"""
        options = {
            "mode": mode,
            "previous": previous,
            "expected_remote_revision": expected_remote_revision,
            "authorize": authorize,
        }
        if mode == "agent":
            async with shared_agent.mapping_lock(settings.transport):
                return await cls._choose(
                    caller, settings, remote_id, expected_revision, **options
                )
        return await cls._choose(
            caller, settings, remote_id, expected_revision, **options
        )

    @classmethod
    async def _choose(
        cls,
        caller,
        settings,
        remote_id,
        expected_revision,
        *,
        mode="agent",
        previous=None,
        expected_remote_revision=None,
        expected_claims=None,
        context=None,
        authorize=None,
    ):
        from .dsh import DshSessions
        from .session import session_manager

        records = DshSessions.for_settings(settings)
        owner = (
            previous["owner"]
            if caller is None and previous
            else records.owner_key(caller, mode)
        )
        data = records._read()
        before = data["owners"].get(owner)
        claims = (
            dsh_claims.records_for(data, remote_id)
            if remote_id and mode == "agent"
            else []
        )
        if expected_claims is not None and expected_claims != claims:
            raise DshUnavailable("旧 Agent 已在其他入口变化，请重试。")
        target = dsh_claims.target(records, claims) if claims else None
        ids = {row["local_id"] for row in claims}
        if before:
            ids.add(before["local_id"])
            if mode == "agent":
                linked = dsh_claims.records_for(data, before["remote_id"])
                dsh_claims.target(records, linked)
                ids.update(row["local_id"] for row in linked)

        async def check_agent():
            if mode == "agent":
                try:
                    await shared_agent.check_receipts(*ids, context=context)
                    shared_agent.check_live(
                        *ids, shared=context is None, context=context
                    )
                except ValueError as exc:
                    raise DshUnavailable(str(exc)) from exc

        await check_agent()
        if previous is not None and before != previous:
            raise DshUnavailable("会话归属或运行收据已变化，请刷新。")
        revision = before["revision"] if before else 0
        if expected_revision is not None and revision != expected_revision:
            raise DshUnavailable("当前会话已变化，请刷新后重新选择。")

        cls.check_local(before)
        action = "select" if remote_id else "new"
        _, label, allowed = await cls.inspect(settings, before, mode)
        if action not in allowed:
            raise DshUnavailable(label)
        selected = None
        if remote_id:
            matches = [
                item
                for item in await cls.list(settings, owner, mode=mode)
                if item["remote_id"] == remote_id
            ]
            if len(matches) != 1:
                raise DshUnavailable("会话不存在、由其他用户使用或不能独立接入。")
            selected = matches[0]
            if (
                expected_remote_revision is not None
                and str(selected.get("revision")) != expected_remote_revision
            ):
                raise DshUnavailable("所选会话在预览后已变化，请刷新后重新选择。")
            if selected["running"] or selected.get("quarantined"):
                raise DshUnavailable("目标会话正在执行，未接管或中断桌面任务。")
            if mode == "agent" or selected.get("created"):
                client = await cls.client(settings, mode)
                try:
                    if target:
                        cls.verify_home(target, client, required=True)
                    if mode == "agent" and settings.transport == "sdk":
                        selected = await cls.sdk_detail(client, selected)
                    if mode == "agent":
                        selected[
                            "sdk_home"
                            if settings.transport == "sdk"
                            else "desktop_home"
                        ] = str(client.home)
                        selected["home_identity"] = cls.home_identity(client)
                    state = await client.rpc("session/state", {"sessionId": remote_id})
                    if Foreground.read(settings.transport, state) is Foreground.BUSY:
                        raise DshUnavailable("目标聊天仍有执行，不能切换。")
                finally:
                    await client.close()
            if selected["preset"] in {"zhenxun-chat", "zhenxun-agent"}:
                selected["native"] = False
            else:
                selected["native"] = True
        if remote_id:
            _, label, allowed = await cls.inspect(settings, before, mode)
            if action not in allowed:
                raise DshUnavailable(label)
        cls.check_local(before)
        if selected and mode == "agent" and settings.transport == "sdk":
            client = await cls.client(settings, mode)
            try:
                cls.verify_home(selected, client)
                state = await client.call(
                    "control",
                    {
                        "method": "targetCurrent",
                        "args": {
                            "sessionId": remote_id,
                            "revision": selected["revision"],
                        },
                    },
                )
                if state.get("current") is not True:
                    raise DshUnavailable("目标会话已变化或不再空闲，请刷新。")
            finally:
                await client.close()
            cls.check_local(before)
        if selected and mode == "agent" and settings.transport == "desktop":
            client = await cls.client(settings, mode)
            try:
                cls.verify_home(selected, client)
                args = {"sessionId": remote_id}
                projection = await client.rpc("session/projections", args)
                if (
                    not isinstance(projection, dict)
                    or projection.get("kind") != "sequenced"
                    or type(selected.get("revision")) is not int
                    or projection.get("asOfSeq") != selected["revision"]
                    or await Foreground.observe(client, "desktop", remote_id)
                    is not Foreground.IDLE
                ):
                    raise DshUnavailable("目标桌面会话已变化或不再空闲，请刷新。")
            finally:
                await client.close()
        if authorize:
            await authorize()
        await check_agent()
        group = (
            cls.group_target(before, caller)
            if mode == "chat" and not remote_id
            else None
        )
        item = records.switch(
            caller, selected, revision, mode, previous=before, target_records=claims
        )
        if before and item != before:
            session_manager.invalidate(before["local_id"])
        if group:
            from zhenxun.builtin_plugins.ai_chat._buffer import ChatBuffer

            ChatBuffer.reset(*group)
        return item

    @classmethod
    async def route_agent(cls, context, settings, persona_key, authorize):
        """首次使用此执行端时核验并接管旧会话；已有选择不因发言者改变。"""
        from .dsh import DshSessions

        records = DshSessions.for_settings(settings)
        async with shared_agent.mapping_lock(settings.transport):
            data = records._read()
            if shared_agent.OWNER not in data["owners"]:
                dsh_claims.check_input(
                    data,
                    shared_agent.OWNER,
                    "agent",
                    context.state.get("_dsh_input_id"),
                )
                candidates = await dsh_claims.candidates(records, data)
                if candidates:
                    if settings.transport == "sdk":
                        from .dsh_sdk import SdkClient

                        client = await SdkClient.ensure(settings, "agent")
                        await client.close()
                    client = await cls.client(settings)
                    try:
                        choices = {
                            r["remote_id"]: r
                            for r in await cls.list(settings, shared_agent.OWNER)
                        }
                        for claims in candidates:
                            candidate = claims[-1]
                            rid = candidate["remote_id"]
                            if (
                                rid not in choices
                                or choices[rid].get("running")
                                or choices[rid].get("archived")
                            ):
                                continue
                            try:
                                cls.verify_home(candidate, client, required=True)
                                ids = {row["local_id"] for row in claims}
                                await shared_agent.check_receipts(*ids, context=context)
                                shared_agent.check_live(
                                    *ids, shared=False, context=context
                                )
                                activity = await Foreground.observe(
                                    client, settings.transport, rid
                                )
                            except (ValueError, DshUnavailable):
                                continue
                            if activity in {Foreground.IDLE, Foreground.UNLOADED}:
                                break
                        else:
                            raise DshUnavailable("没有可安全接管的旧 Agent，未新建。")
                    finally:
                        await client.close()
                    await cls._choose(
                        context.run.caller,
                        settings,
                        rid,
                        0,
                        expected_claims=claims,
                        context=context,
                        authorize=authorize,
                    )
            await authorize()
            return records.route(context, "agent", persona_key)

    @staticmethod
    def group_target(item, caller=None) -> tuple[str, str] | None:
        """从原入口或已核验的普通映射还原背景所属 Bot 和群。"""
        from .context import CallerIdentity
        from .dsh import DshSessions

        if caller is None:
            try:
                caller = CallerIdentity(**item["identity"])
            except (KeyError, TypeError) as exc:
                raise DshUnavailable("缺少原入口地址，请在原会话中操作。") from exc
        if (
            not caller.platform
            or not (caller.user_id or caller.group_id)
            or (item and DshSessions.address_key(caller, "chat") != item["owner"])
        ):
            raise DshUnavailable("原入口与会话归属不符，未修改群背景。")
        return (
            (caller.bot_id, caller.group_id)
            if caller.bot_id and caller.group_id
            else None
        )

    @classmethod
    async def release(
        cls, settings, item, *, archive=False, clear_history=False, caller=None
    ):
        """在当前归属下解除映射，并按需清理对应的短期历史。"""
        from zhenxun.builtin_plugins.ai_chat._data_source import AIChatManager

        from .dsh import DshSessions

        async def clear():
            group = (
                cls.group_target(item, caller)
                if clear_history and item["mode"] == "chat"
                else None
            )
            records = DshSessions.for_binding(item)
            key = (records.TRANSPORT, item["owner"])
            records.check_reset(item["owner"])
            records.resetting.add(key)
            try:
                await cls._release(settings, item, archive=archive)
                if clear_history:
                    await AIChatManager.reset(item["local_id"])
                    if group:
                        from zhenxun.builtin_plugins.ai_chat._buffer import ChatBuffer

                        ChatBuffer.reset(*group)
            finally:
                records.resetting.discard(key)

        if item.get("mode") == "agent":
            async with shared_agent.mapping_lock(settings.transport):
                await clear()
        else:
            await clear()

    @classmethod
    async def _release(cls, settings, item, *, archive=False):
        """核验前台空闲后解除关联，不取消已有任务。"""
        from .dsh import DshSessions
        from .session import session_manager

        records = DshSessions.for_binding(item)
        data = records._read()
        if data["owners"].get(item["owner"]) != item:
            raise DshUnavailable("会话或运行已变化，未解除关联。")
        if item.get("mode") == "agent":
            if item["owner"] != shared_agent.OWNER or dsh_claims.blocked(item):
                raise DshUnavailable("旧 Agent 或未决收据不能在此解除关联。")
            claims = dsh_claims.records_for(data, item["remote_id"])
            dsh_claims.target(records, claims)
            ids = {row["local_id"] for row in claims}
            try:
                await shared_agent.check_receipts(*ids)
                shared_agent.check_live(*ids)
            except ValueError as exc:
                raise DshUnavailable(str(exc)) from exc
        cls.check_local(item)
        if not item.get("created") and not item.get("inflight"):
            records.reset(item["local_id"], previous=item)
            session_manager.invalidate(item["local_id"])
            return
        client = await cls.client(settings, item["mode"])
        try:
            cls.verify_home(item, client, required=item["mode"] == "agent")
            state = await client.rpc("session/state", {"sessionId": item["remote_id"]})
            activity = Foreground.read(settings.transport, state)
            if activity is Foreground.BUSY or item.get("inflight"):
                raise DshUnavailable("远端运行尚未确认停止，未解除关联。")
            cls.check_local(item)
            if archive and settings.transport == "desktop":
                await client.rpc(
                    "workspace/archiveSession", {"sessionId": item["remote_id"]}
                )
            cls.check_local(item)
            records.reset(item["local_id"], previous=item)
            session_manager.invalidate(item["local_id"])
        finally:
            await client.close()

    @classmethod
    async def stop_owned(cls, settings, item, run_id: str | None = None) -> dict:
        """依据持久收据查询并停止所属请求，不重新附着转发或重放输入。"""
        import asyncio

        from zhenxun.services.ai.core.exceptions import RunInterrupted

        from .dsh import DshSessions

        records = DshSessions.for_binding(item)
        result = {"state": "unknown", "foreground_only": bool(item.get("native"))}
        client = None

        def receipt(value):
            flight = value.get("inflight") or {}
            return (
                value["local_id"],
                value["remote_id"],
                value["revision"],
                flight.get("run_id"),
                flight.get("request_id"),
            )

        expected = receipt(item)
        try:
            records.refresh(item)
            if receipt(item) != expected:
                return {**result, "reason": "会话或运行已变化，未执行停止"}
            inflight = item.get("inflight") or {}
            if run_id and inflight.get("run_id") != run_id:
                return {**result, "reason": "运行已变化，未停止后续任务"}
            client = await cls.client(settings, item["mode"])
            cls.verify_home(item, client)
            records.refresh(item)
            if receipt(item) != expected:
                return {**result, "reason": "连接期间运行已变化，未执行停止"}
            if not inflight:
                state = await client.rpc(
                    "session/state", {"sessionId": item["remote_id"]}
                )
                activity = Foreground.read(settings.transport, state)
                if activity is Foreground.BUSY:
                    return {**result, "reason": "存在非本次转发的原生活动，未中断"}
                return {
                    **result,
                    "state": "foreground_idle"
                    if activity is Foreground.IDLE
                    else "unknown",
                }
            if settings.transport == "sdk":
                result = await client.call(
                    "stop_run",
                    {"run_id": inflight["run_id"], "session_id": item["remote_id"]},
                    timeout=10,
                )
            else:
                result["state"] = await client.stop(
                    item["remote_id"], inflight["request_id"]
                )
                if item.get("native") and result["state"] == "confirmed":
                    result["state"] = "foreground_confirmed"
            if result.get("state") in STOP_CONFIRMED:
                records.refresh(item)
                if receipt(item) == expected:
                    records.update(
                        item,
                        inflight=inflight
                        if inflight.get("submission") == "unknown"
                        else None,
                        stop=result["state"],
                    )
            return result
        except asyncio.CancelledError:
            raise
        except (Exception, RunInterrupted) as error:
            return {**result, "reason": f"停止结果待核验（{type(error).__name__}）"}
        finally:
            if client:
                try:
                    await client.close()
                except Exception:
                    from zhenxun.services.log import logger

                    logger.warning("DSH 停止查询连接关闭失败", "AI")

    @classmethod
    async def parameter(cls, settings, item, parameter, value):
        """查询原生选择；SDK 仅在空闲时修改当前会话的模型参数。"""
        from .dsh import DshSessions

        records = DshSessions.for_binding(item)
        if item.get("mode") == "agent" and value:
            async with shared_agent.mapping_lock(settings.transport):
                if records._read()["owners"].get(shared_agent.OWNER) != item:
                    raise DshUnavailable("共享会话已变化，请刷新。")
                try:
                    await shared_agent.check_receipts(item["local_id"])
                    shared_agent.check_live(item["local_id"])
                except ValueError as exc:
                    raise DshUnavailable(str(exc)) from exc
                return await cls._parameter(settings, item, parameter, value)
        return await cls._parameter(settings, item, parameter, value)

    @classmethod
    async def _parameter(cls, settings, item, parameter, value):
        from .dsh import DshSessions

        rows = await cls.list(settings, item["owner"], mode=item["mode"])
        selected = next((r for r in rows if r["remote_id"] == item["remote_id"]), None)
        if not selected:
            raise DshUnavailable("会话未找到，请刷新后选择。")
        if settings.transport == "sdk" and not selected.get("loaded"):
            client = await cls.client(settings, item["mode"])
            try:
                selected = await client.call(
                    "control",
                    {"method": "describe", "args": {"sessionId": item["remote_id"]}},
                )
            finally:
                await client.close()
        if not value:
            return str(
                selected.get("preset")
                if parameter == "mode"
                else (selected.get("model") or {}).get("reasoningEffort")
                if parameter == "thinking"
                else selected.get("model")
            )
        if settings.transport != "sdk" or parameter == "mode":
            raise DshUnavailable(
                "此运行时未提供已核验的会话级修改接口；请在 DSH 原生界面处理，"
                "不会改默认值或作为 prompt 发送。"
            )
        if selected.get("running") or not selected.get("loaded"):
            raise DshUnavailable("仅能修改已加载且空闲的 SDK 会话。")
        model = dict(selected.get("model") or {})
        if not model:
            raise DshUnavailable("无法确认原模型选择。")
        if parameter == "model":
            from .dsh_sdk import SdkClient

            SdkClient.credentials(settings.model_copy(update={"sdk_model": value}))
            model["model"] = value
        else:
            if len(value) > 32 or not re.fullmatch(r"[a-zA-Z0-9_-]+", value):
                raise DshUnavailable("无效的思考等级。")
            model["reasoningEffort"] = value
        client = await cls.client(settings, item["mode"])
        try:
            await client.call(
                "control",
                {
                    "method": "prepare",
                    "args": {"sessionId": item["remote_id"], "model": model},
                },
            )
            confirmed = await client.call(
                "control",
                {"method": "describe", "args": {"sessionId": item["remote_id"]}},
            )
            if confirmed.get("model") != model:
                raise DshUnavailable("模型选择回读不一致，请重新查询。")
            DshSessions.for_binding(item).update(item, model=model)
            return "已修改当前 SDK 会话；其他会话与桌面默认值不变。"
        finally:
            await client.close()

    @staticmethod
    async def chat_workspace(client) -> dict:
        """普通聊天在同一空目录展示为真寻分组，历史仍按会话隔离。"""
        from .dsh import DSH_PATH

        path = DSH_PATH / "chat"
        path.mkdir(parents=True, exist_ok=True)
        result = await client.rpc("workspace/create", {"path": str(path.resolve())})
        workspace = result["workspace"]
        if workspace.get("title") != "真寻":
            changed = await client.rpc(
                "workspace/rename",
                {"workspaceId": workspace["workspaceId"], "title": "真寻"},
            )
            workspace = changed["workspace"]
        return workspace
