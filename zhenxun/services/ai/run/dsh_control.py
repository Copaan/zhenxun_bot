"""DSH 会话状态、原生会话接入与停止；绑定读写见 dsh_session。"""

from __future__ import annotations

from enum import Enum
from functools import lru_cache
import re

from zhenxun.services.ai.run.dsh_desktop import (
    DesktopClient,
    DesktopSessionMissing,
    DshUnavailable,
    desktop_version_issue,
)

from . import shared_agent
from .dsh_session import CHAT_PRESET, DshBindings, unsent_interjection, view

STOP_CONFIRMED = frozenset(
    {"confirmed", "foreground_confirmed", "foreground_idle", "target_removed"}
)
"""已确认远端停止执行的停止结果"""


@lru_cache(maxsize=32)
def _warn_rebuilt_home(home: str, identity: tuple):
    """同一目录重建只提示一次，避免每个绑定在状态刷新时重复告警。"""
    from zhenxun.services.log import logger

    logger.warning(
        f"DSH 数据目录 inode 已变化（路径仍匹配 {home}），继续使用当前目录。", "dsh"
    )


class _DetailUnavailable(DshUnavailable):
    """SDK 无法读取详情，尚未确认历史丢失。"""


class Foreground(Enum):
    IDLE = "idle"
    UNLOADED = "unloaded"
    MISSING = "missing"
    BUSY = "busy"

    @classmethod
    def read(cls, transport: str, data: dict):
        """按执行端协议核验前台活动；未加载不代表旧操作已停止。"""
        if transport == "sdk":
            from .dsh_sdk_host import sdk_foreground

            try:
                return cls(sdk_foreground(data))
            except ValueError as exc:
                raise DshUnavailable(str(exc)) from exc
        if transport != "desktop":
            raise DshUnavailable("未知的会话执行端。")
        if not isinstance(data, dict) or type(data.get("running")) is not bool:
            raise DshUnavailable("无法确认会话状态，请刷新后重试。")
        if type(data.get("active")) is not bool or not isinstance(
            data.get("pendingInput"), list
        ):
            raise DshUnavailable("执行端未提供完整的队列状态。")
        if (
            not data["active"]
            and not data["running"]
            and "queue" in data
            and data["queue"] is None
        ):
            return cls.BUSY if data["pendingInput"] else cls.UNLOADED
        if not isinstance(data.get("queue"), list):
            raise DshUnavailable("桌面队列状态无法确认。")
        # 权限切换等留下的 context 条目随下一次提问并入，不是待执行的输入。
        queued = [
            item
            for item in data["queue"]
            if not isinstance(item, dict) or item.get("placement") != "context"
        ]
        if data["running"] or queued or data["pendingInput"]:
            return cls.BUSY
        return cls.IDLE

    @staticmethod
    async def desktop_projection(client, remote_id):
        """迁移前的缓存投影不能用作新建或换绑依据。"""
        value = await client.rpc("session/projections", {"sessionId": remote_id})
        if isinstance(value, dict) and value.get("kind") == "migration-required":
            raise DshUnavailable(
                "会话需要迁移，已保留原绑定。请在 DSH 桌面端打开原会话，"
                "完成迁移后重试。"
            )
        return value

    @classmethod
    async def observe(cls, client, transport, remote_id):
        args = {"sessionId": remote_id}
        try:
            return cls.read(transport, await client.rpc("session/state", args))
        except DesktopSessionMissing:
            if transport != "desktop":
                raise
            if await cls.desktop_projection(client, remote_id) is not None:
                raise DshUnavailable(
                    "DSH 桌面端返回的会话状态不一致，"
                    "暂无法确认会话是否存在，请稍后重试。"
                ) from None
            return cls.MISSING


class DshControl:
    @staticmethod
    def check_continuity(item):
        """新一轮准入前核对上轮收据。前台空闲不能证明旧输入未执行。"""
        flight = item.get("inflight")
        if item.get("unresolved_run") or (
            flight and flight.get("submission") != "not_submitted"
        ):
            raise DshUnavailable(
                "上轮提交或停止结果待确认，已保留原会话。"
                "请先在 DSH 设置中核对任务，必要时停止原任务。"
            )
        reason = item.get("quarantined")
        if reason in (
            None,
            "interrupted",
            "previous_boot_interrupted",
            "context_overflow",
        ):
            return
        if reason == "output_filtered":
            raise DshUnavailable(
                "上轮输出已过滤，原生历史仍含原文。请在 DSH 设置中"
                + (
                    "从可见历史恢复。"
                    if item.get("mode") == "chat"
                    else "手动切换 Agent 会话。"
                )
            )
        if reason in ("delivery_or_filter_changed", "settlement_unconfirmed"):
            raise DshUnavailable(
                "上轮投递或过滤结果尚未核对，已暂停并保留原会话。"
                "请在 DSH 设置的会话绑定中核对状态与恢复选项，勿重复执行。"
            )
        raise DshUnavailable(
            "上轮操作结果尚未确认，已保留原会话。请核对原任务，勿重复执行。"
        )

    @staticmethod
    def check_missing(item, client):
        """仅在原存储确认丢失托管普通聊天时允许重建，不替换待确认的恢复。"""
        if item["mode"] != "chat" or item.get("origin") != "managed":
            raise DshUnavailable(
                "未找到原生会话，未自动替换。请核对原存档后手动新建或重新接入。"
            )
        if item.get("pending_recovery"):
            raise DshUnavailable("上次恢复尚未确认，未重复新建。请检查原数据目录。")
        identity = item.get("home_identity")
        if (
            not item.get(item["transport"] + "_home")
            or not identity
            or identity != DshControl.home_identity(client)
        ):
            raise DshUnavailable("未能确认原数据目录身份，已保留绑定，请核对目录。")

    @staticmethod
    async def _verified_yield(item: dict) -> bool:
        """用最后受理的消息和远端标识核对旧隔离，不能凭空闲或 silent 放行。"""
        from zhenxun.models.ai_agent_run import AIAgentRun

        accepted = item.get("accepted_input")
        if not isinstance(accepted, list) or not accepted or not accepted[-1]:
            return False
        # 只跨过明确没提交的暂停轮，不能跳过未知结果去匹配更早的插话。
        recent = await (
            AIAgentRun.filter(session_id=item["local_id"])
            .order_by("-id")
            .limit(16)
            .only("details", "tools", "source", "status")
        )
        for run in recent:
            dsh = (run.details or {}).get("dsh") or {}
            if (
                dsh.get("session_action") != "paused"
                or dsh.get("submission") != "not_submitted"
            ):
                break
        else:
            return False
        if (
            run.source != "interject"
            or run.status != "silent"
            or run.tools
            or not run.details
        ):
            return False
        delivery = run.details.get("delivery") or {}
        return (
            dsh.get("session_id") == item["remote_id"]
            and dsh.get("transport") == item["transport"]
            and dsh.get("submission") == "accepted"
            and dsh.get("result", dsh.get("end_reason")) == "completed"
            and not dsh.get("result_uncertain")
            and not dsh.get("bridge_calls")
            and not run.details.get("dsh_tools")
            and unsent_interjection(delivery)
            and str(delivery["interjection"].get("trigger_id")) == accepted[-1]
        )

    @classmethod
    async def actions(cls, settings, item, client):
        """按绑定和远端前台状态给出可执行的停止与接入操作，写入时仍需复核。"""
        if client is None:
            return "offline", "宿主不可达，请先连接", []
        if not item:
            return "new", "尚未建立会话", ["select"]
        flight = item.get("inflight")
        stop = ["stop"] if flight else []
        agent = item.get("mode") == "agent"
        try:
            cls.check_local(item)
            if agent:
                shared_agent.check_live(item["local_id"])
        except (DshUnavailable, ValueError):
            return "local_active", "有运行或排队输入", stop
        cls.verify_home(item, client, required=agent and item.get("created") is True)
        activity = None
        if item.get("created") or flight:
            activity = await Foreground.observe(
                client, settings.transport, item["remote_id"]
            )
            if activity is Foreground.BUSY:
                return "remote_busy", "正在执行或等待输入", stop
            if flight and flight.get("submission") != "not_submitted":
                return (
                    "previous_unknown",
                    "旧结果待核验，可新建对话",
                    ["select", *stop] if agent else stop,
                )
        try:
            cls.check_continuity(item)
            if item.get("created") and activity is Foreground.MISSING:
                cls.check_missing(item, client)
                return "missing", "远端会话不存在，下次提问将复核后重建", []
        except DshUnavailable as error:
            if (
                not flight
                and not item.get("unresolved_run")
                and not item.get("pending_recovery")
                and item.get("origin") == "managed"
                and item.get("mode") == "chat"
                and activity
                in (Foreground.IDLE, Foreground.UNLOADED, Foreground.MISSING)
            ):
                reason = item.get("quarantined")
                if reason == "output_filtered":
                    return "filtered", "上轮输出已过滤，不能续用原生历史。", ["recover"]
                if reason == "delivery_or_filter_changed" and await cls._verified_yield(
                    item
                ):
                    return (
                        "yielded",
                        "上轮插话已让位，未发送，可恢复对话。",
                        ["recover"],
                    )
            return "previous_unknown", error.message, ["select"] if agent else []
        return (
            "idle",
            "空闲，上轮已中断" if item.get("quarantined") else "空闲",
            ["select"],
        )

    @classmethod
    async def inspect(cls, settings, item, mode, *, clients=None, prepare=False):
        from zhenxun.services.ai.core.exceptions import RunInterrupted

        client = None
        try:
            key = mode if settings.transport == "sdk" else "desktop"
            if clients is not None and key in clients:
                client = clients[key]
            else:
                if clients is not None:
                    clients[key] = None
                client = await cls.client(settings, mode, prepare=prepare)
                if clients is not None:
                    clients[key] = client
            if (
                mode == "agent"
                and settings.transport == "desktop"
                and client
                and (issue := desktop_version_issue(client.version))
            ):
                return (
                    "unverified",
                    issue,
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
        """核对映射所指宿主目录路径，容忍目录重建或迁移导致的 inode 变化。"""
        from pathlib import Path

        key = "sdk_home" if item.get("transport") == "sdk" else "desktop_home"
        if required and not item.get(key):
            raise DshUnavailable("原 Agent 的宿主数据目录不可核验。")
        if item.get(key):
            try:
                expected = Path(item[key]).expanduser().resolve()
                actual = Path(client.home).expanduser().resolve()
                same = expected == actual
            except OSError:
                same = item[key] == str(client.home)
            if not same:
                raise DshUnavailable("数据目录已变化，未操作原会话。")
        if item.get("home_identity"):
            identity = DshControl.home_identity(client)
            if item["home_identity"] != identity:
                _warn_rebuilt_home(str(client.home), tuple(identity or ()))

    @staticmethod
    def home_identity(client):
        """识别当前宿主数据目录，不以相同路径代替目录身份。"""
        stat = client.home.stat()
        return [stat.st_dev, stat.st_ino] if stat.st_ino else None

    @staticmethod
    async def client(settings, mode="agent", *, prepare=False):
        """只读检查不唤醒宿主；显式会话操作可按需就绪对应的 SDK 工作进程。"""
        if settings.transport == "sdk":
            from .dsh_sdk import SdkClient

            if prepare:
                return await SdkClient.ensure(settings, mode)
            return await SdkClient.open(settings, mode)
        return await DesktopClient.open(
            settings.desktop_url, settings.home, settings.desktop_install
        )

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
            "subagent": row.get("origin") == "subagent" or bool(values.get("subagent")),
            "revision": (row.get("projections") or {}).get("asOfSeq"),
        }

    @classmethod
    async def list(
        cls,
        settings,
        *,
        session_id: str | None = None,
        client=None,
        prepare: bool = False,
    ) -> list[dict]:
        """列出可接入的原生 Agent 会话，已被其他对话使用的会话不列出

        参数:
            settings: DSH 设置
            session_id: 当前对话的会话id，其绑定的远端会话标记为当前
            client: 已打开的连接
            prepare: 是否按需启动 SDK 执行端

        返回:
            list[dict]: 远端会话
        """
        owns_client = client is None
        if owns_client:
            client = await cls.client(settings, "agent", prepare=prepare)
        try:
            listing = await client.rpc("session/list", {})
            if not isinstance(listing, dict) or not isinstance(
                listing.get("items"), list
            ):
                raise DshUnavailable("未能从 DSH 获取有效的会话列表。")
            archived = set()
            if settings.transport == "desktop":
                workspace = await client.workspace_snapshot()
                ids = (
                    workspace.get("archivedSessionIds")
                    if isinstance(workspace, dict)
                    else None
                )
                if not isinstance(ids, list) or not all(
                    isinstance(i, str) for i in ids
                ):
                    raise DshUnavailable("桌面未提供可核验的归档状态。")
                archived.update(ids)
            id_field = "remote_id" if settings.transport == "sdk" else "sessionId"
            rows = {}
            for row in listing["items"]:
                remote_id = row.get(id_field) if isinstance(row, dict) else None
                if (
                    not isinstance(remote_id, str)
                    or not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", remote_id)
                    or remote_id in rows
                ):
                    raise DshUnavailable("会话列表的标识无效或重复。")
                rows[remote_id] = row
            claims = await DshBindings.claimed(settings.transport, list(rows))
            result = []
            for remote_id, row in rows.items():
                binding = claims.get(remote_id)
                opened = binding is not None and binding.state != "closed"
                if binding is not None and (
                    binding.mode != "agent"
                    or (opened and binding.session_id != session_id)
                ):
                    continue
                item = row if settings.transport == "sdk" else cls.describe(row)
                if item.get("preset") == CHAT_PRESET:
                    continue
                if (
                    type(row.get("running")) is not bool
                    or type(item.get("subagent")) is not bool
                ):
                    raise DshUnavailable("会话列表的活动或子代理状态无效。")
                if item["subagent"] or item.get("format") != "current":
                    continue
                result.append(
                    {
                        **item,
                        "archived": remote_id in archived,
                        "current": opened,
                        "managed": binding is not None and binding.source == "managed",
                    }
                )
            return result
        finally:
            if owns_client:
                await client.close()

    @classmethod
    async def sdk_detail(cls, client, selected):
        """核对候选会话的冷读取修订，不激活会话。"""
        remote_id = selected["remote_id"]
        try:
            detail = await client.call(
                "control", {"method": "describe", "args": {"sessionId": remote_id}}
            )
        except DshUnavailable as exc:
            raise _DetailUnavailable("SDK 无法读取目标会话详情。") from exc
        revision = selected.get("revision")
        if (
            not isinstance(detail, dict)
            or not isinstance(revision, str)
            or not revision.strip()
            or detail.get("revision") != revision
            or detail.get("remote_id") != remote_id
            or detail.get("detail_readable") is not True
        ):
            raise DshUnavailable("目标会话已变化或不可读，请刷新。")
        return detail

    @classmethod
    async def target(
        cls, settings, remote_id: str, *, expected_remote_revision: str | None = None
    ) -> dict:
        """核验要接入的原生 Agent 会话空闲、可读且未被其他对话使用

        参数:
            settings: DSH 设置
            remote_id: 远端会话id
            expected_remote_revision: 预览时的远端修订

        返回:
            dict: 会话信息，home 为数据目录
        """
        client = await cls.client(settings, "agent", prepare=True)
        try:
            if settings.transport == "desktop" and (
                issue := desktop_version_issue(client.version)
            ):
                raise DshUnavailable(issue)
            matches = [
                item
                for item in await cls.list(settings, client=client)
                if item["remote_id"] == remote_id and not item["current"]
            ]
            if len(matches) != 1:
                raise DshUnavailable("会话不存在、已被其他对话使用或不能独立接入。")
            selected = matches[0]
            if (
                expected_remote_revision is not None
                and str(selected.get("revision")) != expected_remote_revision
            ):
                raise DshUnavailable("所选会话在预览后已变化，请刷新后重新选择。")
            if selected["running"]:
                raise DshUnavailable("目标会话正在执行，未接入。")
            if selected.get("preset") == CHAT_PRESET:
                raise DshUnavailable("真寻聊天会话不能作为 Agent 接入。")
            if settings.transport == "sdk":
                selected = await cls.sdk_detail(client, selected)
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
                if not isinstance(state, dict) or state.get("current") is not True:
                    raise DshUnavailable("目标会话已变化或不再空闲，请刷新。")
            else:
                projection = await client.rpc(
                    "session/projections", {"sessionId": remote_id}
                )
                if (
                    not isinstance(projection, dict)
                    or projection.get("kind") != "sequenced"
                    or type(selected.get("revision")) is not int
                    or projection.get("asOfSeq") != selected["revision"]
                    or await Foreground.observe(client, "desktop", remote_id)
                    not in {Foreground.IDLE, Foreground.UNLOADED}
                ):
                    raise DshUnavailable("目标桌面会话已变化或不再空闲，请刷新。")
            return {
                **selected,
                "home": str(client.home),
                "home_identity": cls.home_identity(client),
                "sdk_route": getattr(client, "route_id", None),
            }
        finally:
            await client.close()

    @classmethod
    async def stop_owned(cls, settings, item, run_id: str | None = None) -> dict:
        """依据持久收据查询并停止所属请求，不重新附着转发或重放输入。"""
        import asyncio

        from zhenxun.services.ai.core.exceptions import RunInterrupted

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
                flight.get("sdk_run_id"),
            )

        expected = receipt(item)
        try:
            await DshBindings.refresh(item)
            if receipt(item) != expected:
                return {**result, "reason": "会话或运行已变化，未执行停止"}
            inflight = item.get("inflight") or {}
            if run_id and inflight.get("run_id") != run_id:
                return {**result, "reason": "运行已变化，未停止后续任务"}
            client = await cls.client(settings, item["mode"])
            cls.verify_home(item, client)
            await DshBindings.refresh(item)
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
                    {
                        "run_id": inflight.get("sdk_run_id") or inflight["run_id"],
                        "session_id": item["remote_id"],
                    },
                    timeout=10,
                )
            else:
                result["state"] = await client.stop(
                    item["remote_id"],
                    inflight["request_id"],
                    force_cancel=not item.get("native"),
                )
                if item.get("native") and result["state"] == "confirmed":
                    result["state"] = "foreground_confirmed"
            if result.get("state") in STOP_CONFIRMED:
                await DshBindings.refresh(item)
                if receipt(item) == expected:
                    latest_inflight = item.get("inflight") or {}
                    await DshBindings.save(
                        item,
                        inflight=latest_inflight
                        if latest_inflight.get("submission") == "unknown"
                        else None,
                    )
            return result
        except asyncio.CancelledError:
            raise
        except (Exception, RunInterrupted) as error:
            from zhenxun.services.log import logger

            logger.warning(f"DSH 停止确认失败：{type(error).__name__}: {error}", "AI")
            return {**result, "reason": "停止请求未收到确认，请刷新状态核对"}
        finally:
            if client:
                try:
                    await client.close()
                except Exception:
                    from zhenxun.services.log import logger

                    logger.warning("DSH 停止查询连接关闭失败", "AI")

    @classmethod
    async def parameter(cls, settings, item, parameter, value):
        """查询当前远端会话参数；SDK 仅在空闲时修改当前会话的模型参数。"""
        if item.get("mode") == "agent" and value:
            async with shared_agent.mapping_lock(settings.transport):
                current = await DshBindings.current(item["local_id"], item["transport"])
                if current is None or current.id != item["id"]:
                    raise DshUnavailable("会话已变化，请刷新。")
                item = view(current)
                try:
                    await shared_agent.check_receipts(
                        item["local_id"], protect_history=True
                    )
                    shared_agent.check_live(item["local_id"])
                except ValueError as exc:
                    raise DshUnavailable(str(exc)) from exc
                return await cls._parameter(settings, item, parameter, value)
        if value:
            cls.check_local(item)
            if await DshBindings.has_inflight(
                item["local_id"], transport=settings.transport
            ):
                raise DshUnavailable("当前对话仍有进行中的远端任务，请稍后再修改参数。")
        return await cls._parameter(settings, item, parameter, value)

    @classmethod
    async def _parameter(cls, settings, item, parameter, value):
        if not item.get("created"):
            raise DshUnavailable("当前对话尚未在 DSH 端建立远端会话。")
        client = await cls.client(settings, item["mode"])
        try:
            cls.verify_home(item, client, required=False)
            if settings.transport == "sdk":
                selected = await client.call(
                    "control",
                    {"method": "describe", "args": {"sessionId": item["remote_id"]}},
                )
            else:
                projection = await client.rpc(
                    "session/projections", {"sessionId": item["remote_id"]}
                )
                if not isinstance(projection, dict):
                    raise DshUnavailable(
                        "未在 DSH 桌面端找到当前远端会话，"
                        "可能已被删除；可发送 /new 新建对话。"
                    )
                selected = cls.describe(
                    {"sessionId": item["remote_id"], "projections": projection}
                )
            if not value:
                if parameter == "mode":
                    return f"当前预设：{selected.get('preset') or '未知'}"
                raw_model = selected.get("model")
                if parameter == "thinking":
                    effort = (
                        raw_model.get("reasoningEffort")
                        if isinstance(raw_model, dict)
                        else None
                    )
                    return f"当前思考等级：{effort or '默认（未单独指定）'}"
                if isinstance(raw_model, dict):
                    model_id = raw_model.get("model") or "未知"
                    provider = (
                        None
                        if settings.transport == "sdk"
                        else raw_model.get("provider")
                    )
                    effort = raw_model.get("reasoningEffort")
                    label = f"{provider}/{model_id}" if provider else str(model_id)
                    if effort:
                        label += f"（思考等级：{effort}）"
                    return f"当前模型：{label}"
                return f"当前模型：{raw_model or '未设置'}"
            if settings.transport != "sdk":
                raise DshUnavailable(
                    "DSH 桌面端不支持通过命令修改当前会话参数，"
                    "请在 DSH 桌面端直接调整。"
                )
            if parameter == "mode":
                raise DshUnavailable(
                    "DSH 独立 SDK 不支持通过命令修改当前会话的预设模式（仅支持查看）。"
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
            await DshBindings.save(item, model=model)
            return "已修改当前 SDK 会话；其他会话与新会话默认设置不变。"
        finally:
            await client.close()

    @staticmethod
    async def chat_workspace(client) -> dict:
        """普通聊天在同一空目录展示为真寻分组，历史仍按会话隔离。"""
        from .dsh import DSH_PATH

        path = DSH_PATH / "chat"
        path.mkdir(parents=True, exist_ok=True)
        result = await client.rpc("workspace/create", {"path": str(path.resolve())})
        workspace = result.get("workspace") if isinstance(result, dict) else None
        if not isinstance(workspace, dict) or not workspace.get("workspaceId"):
            raise DshUnavailable("桌面未返回有效的真寻工作区。")
        if workspace.get("title") != "真寻":
            changed = await client.rpc(
                "workspace/rename",
                {"workspaceId": workspace["workspaceId"], "title": "真寻"},
            )
            if isinstance(changed, dict) and isinstance(changed.get("workspace"), dict):
                workspace = changed["workspace"]
        return workspace
