import asyncio
from collections.abc import Awaitable, Callable
import time
from typing import Any

from nonebot_plugin_alconna import UniMessage

from zhenxun.models.ai_chat_group import AIChatGroup
from zhenxun.models.ai_persona import AIPersona
from zhenxun.models.ai_token_usage import AITokenUsage
from zhenxun.services.ai.context.memory.engine import chat_backend
from zhenxun.services.ai.context.memory.models import HistorySettlement
from zhenxun.services.ai.flow.agent.agent import Agent
from zhenxun.services.ai.message_segments import is_voice
from zhenxun.services.ai.run.context import RunContext
from zhenxun.services.ai.run.session import session_manager
from zhenxun.services.log import logger

from ._agent import record_run, start_run
from ._data_source import MODULE
from ._reply import DeliveryResult, delivery_target, is_silent_marker, parse_silent

FAILED_NOTICE = "本轮没有可交付的回复，请查看运行详情。"
"""无具体失败原因时在管理端投递报告中显示的摘要。"""
AfterSettle = Callable[[dict, BaseException | None], Awaitable[None]]
"""结算时在写运行记录前执行的附加步骤，参数为投递报告与异常"""


class ChatTurn:
    """一轮聊天的登记与结算：生成前分配运行id并标记本轮写入的历史；结束后按实际
    送达的内容改写短期记忆、计入用量并写运行记录。成功、失败或被取消都只结算一次，
    结算不会被取消打断"""

    def __init__(
        self,
        context: RunContext,
        agent: Agent,
        source: str,
        persona: AIPersona | None,
        text: str,
        sender: str,
        *,
        usage_id: str | None = None,
        revision: int | None = None,
    ):
        """
        参数:
            context: 运行上下文
            agent: 运行的 Agent
            source: 来源：qq、webui、task 或 interject
            persona: 人设
            text: 写入运行记录的输入文本
            sender: 发送者标识
            usage_id: 计入每日用量的用户，为空时不计入
            revision: 发起时的会话修订号，为空时取当前值
        """
        session_id = context.session_id or ""
        self.context = context
        self.agent = agent
        self.source = source
        self.persona = persona.name if persona else None
        self.text = text
        self.usage_id = usage_id
        self.revision = (
            session_manager.revision(session_id) if revision is None else revision
        )
        self.run_id = start_run(context)
        from ._send import reply_completion

        reply_completion(context)
        session_manager.register(context)
        context.run.root_session_id = session_id
        context.run.root_revision = self.revision
        self.started, self.started_at = time.monotonic(), time.time()
        self.result: Any = None
        self.delivery = DeliveryResult()
        self.reply_kind = "skipped"
        self.target = delivery_target(
            context.get_bot(), context.get_group_id(), context.get_recipient_id()
        )
        self._task: asyncio.Task | None = None
        context.run.history_metadata = {
            "chat_run": self.run_id,
            "chat_revision": self.revision,
            "chat_settled": False,
            "source": source,
            "sender": sender,
            "persona": self.persona,
        }

    def select_agent(self, agent: Agent, persona: AIPersona | None) -> None:
        """在执行窗口选定 Agent，并让历史及结算采用同一人设。"""
        self.agent = agent
        self.persona = persona.name if persona else None
        self.context.run.history_metadata["persona"] = self.persona

    @property
    def current(self) -> bool:
        """会话在本轮开始后没有被重置"""
        return self.revision == session_manager.revision(self.context.session_id or "")

    @property
    def tokens(self) -> int:
        """本轮已知的模型用量，含子代理"""
        fallback = self.result.usage.total_tokens if self.result else 0
        return int(self.context.run.budget.get("tokens", fallback))

    @property
    def tool_texts(self) -> list[str]:
        """本轮通过发送工具发出的文本"""
        return [
            entry["text"]
            for entry in self.context.run.operations.get("deliveries", {})
            .get(self.target, {})
            .get("entries", [])
            if entry["origin"] == "tool"
            and entry.get("reply_epoch", 0)
            == (
                self.context.run.reply_control.epoch
                if self.context.run.reply_control
                else 0
            )
        ]

    def resolve_reply(self, result, error: BaseException | None = None) -> str | None:
        """按运行结果和当前目标的发送收据判定回复，不在这里执行投递。"""
        from zhenxun.services.ai.core.exceptions import ControlFlowExit

        self.result = result
        run = self.context.run
        if isinstance(error, asyncio.CancelledError | ControlFlowExit) or (
            result and result.stopped
        ):
            self.reply_kind = "skipped"
            return None
        if error is not None or result is None:
            self.reply_kind = "failure"
            return None
        if result.outcome not in {None, "completed"}:
            self.reply_kind = "failure"
            return None
        record = run.operations.get("deliveries", {}).get(self.target, {})
        if record.get("uncertain") or record.get("tool_delivery_failure"):
            self.reply_kind = "failure"
            return None
        text = str(result.output or "")
        issue = self.context.state.get("_chat_reply_issue")
        if self.context.run.reply_control and self.context.run.reply_control.closed:
            self.reply_kind = "tool_reply"
            return None
        if (reply := parse_silent(text)) and issue != "output_blocked":
            from ._attachments import split_declaration

            body, declaration = split_declaration(reply)
            if declaration is not None:
                run.operations.setdefault(
                    "attachment", {"status": "unsupported", "notice_only": not body}
                )
                reply = f"{body}\n\n（当前会话不支持发送附件。）".strip()
            self.reply_kind = "answer"
            return reply
        if self.tool_texts:
            self.reply_kind = "tool_reply"
            return None
        issue = result.reason or issue
        if not issue and (
            self.source == "interject" or (self.source == "task" and text.strip())
        ):
            self.reply_kind = "silent"
            return None
        self.reply_kind = "failure"
        if run.outcome in {None, "completed"} and result.outcome == "completed":
            run.outcome = result.outcome = "failed"
            result.reason = issue or (
                "silent_marker" if is_silent_marker(text) else "empty_reply"
            )
            if "dsh" in run.operations:
                run.operations["dsh"]["reply_issue"] = result.reason
            run.user_notice = (
                run.user_notice
                or (text if issue == "output_blocked" else None)
                or {
                    "silent_marker": "这次没有生成回复。",
                    "tool_markup_only": "模型返回了异常格式，请重试一次。",
                }.get(result.reason, "这次没有收到有效回复，请稍后再试。")
            )
        return None

    def report(self, error: BaseException | None = None) -> dict:
        """汇总投递结果：本轮回复（含失败提示）确认送达时为已送达，出错前只由发送工具
        发出部分内容时为部分送达

        参数:
            error: 本轮的异常

        返回:
            dict: 投递报告
        """
        report = self.delivery.as_dict()
        operations = self.context.run.operations
        if operations.get("silent_correction"):
            report["silent_correction"] = True
        if attachment := operations.get("attachment"):
            report["attachment"] = dict(attachment)
        record = operations.get("deliveries", {}).get(self.target)
        if record and record.get("tool_delivery_failure"):
            report["tool_delivery_failure"] = (
                f"当前答复累计确认 {len(self.tool_texts)} 条；"
                f"最后一批{record['tool_delivery_failure']}"
            )
        if record and record.get("search_hint"):
            report["search_hint"] = dict(record["search_hint"])
        if record and record.get("interactions"):
            report["interactions"] = record["interactions"]
        records = [record] if record else []
        entries = [entry for record in records for entry in record["entries"]]
        if record and record.get("media_issues"):
            report["media_issues"] = [
                {"input_segment": epoch, "media": label, "reason": reason}
                for (epoch, label), reason in record["media_issues"].items()
            ]
        if self.source in {"qq", "interject", "task"}:
            state = self.context.state
            report["stickers"] = {
                "candidates": len(state.get("_sticker_candidates", {})),
                "found": len(state.get("_sticker_found", {})),
                "sent": (record or {}).get("sticker_ids", []),
                "issues": (record or {}).get("sticker_issues", []),
                "only": bool(state.get("_sticker_only")),
            }
            report["attempted"] = bool(
                self.delivery.attempted
                or entries
                or (record and record.get("attempted"))
            )
        report["text"] = "\n".join(
            [entry["text"] for entry in entries] if entries else self.delivery.parts
        )
        report["uncertain"] |= any(record["uncertain"] for record in records)
        final_sent = (
            not entries and self.delivery.status == "sent" and bool(self.delivery.parts)
        )
        failed = (
            (bool(error) and not final_sent)
            or bool(report.get("media_issues"))
            or bool(attachment and attachment.get("status") != "sent")
            or any(
                record["failed"] or record.get("sticker_partial") for record in records
            )
            or report["status"] in {"failed", "partial"}
        )
        if report["uncertain"]:
            report["status"] = "partial" if report["text"] else "unknown"
        elif failed:
            if report["text"]:
                report["status"] = "partial"
            elif report.get("media_issues") or attachment:
                report["status"] = "failed"
        elif report["text"]:
            report["status"] = "sent"
        if entries:
            report["receipts"] = [entry["receipt"] for entry in entries]
        report["deduplicated"] = sum(record["deduplicated"] for record in records)
        report["reused_operations"] = operations.get("reused_operations", 0)
        report["permission_reason"] = operations.get("permission_reason")
        # 工具缺少回执与远端缺少终态是两类证据，重试仍按原有合并口径判断。
        report["tool_uncertain"] = bool(operations.get("uncertain_tools")) or any(
            item.get("status") in {"running", "unknown"}
            for item in operations.get("dsh_tools", {}).values()
        )
        report["operation_uncertain"] = (
            report["tool_uncertain"]
            or operations.get("dsh", {}).get("stop") == "unknown"
            or operations.get("dsh", {}).get("submission") == "unknown"
            or operations.get("dsh", {}).get("result_uncertain") is True
        )
        report["tool_conflicts"] = self.context.state.get("_tool_conflicts", [])
        report["contributors"] = sorted(
            {entry["agent"] for entry in entries if entry["agent"]}
        )
        report["reply_kind"] = (
            "tool_reply"
            if self.tool_texts
            and self.reply_kind == "answer"
            and not self.delivery.parts
            and report["deduplicated"]
            else self.reply_kind
        )
        if control := self.context.run.reply_control:
            report["reply_completion"] = {
                "closed": control.closed,
                "input_segment": control.epoch,
            }
        if self.reply_kind == "failure":
            report["reply_issue"] = (
                (self.result.reason if self.result else None)
                or self.context.run.user_notice
                or FAILED_NOTICE
            )
        report["effective_reply"] = bool(
            self.tool_texts
            or (
                self.reply_kind == "answer"
                and not (attachment and attachment.get("notice_only"))
                and (
                    self.delivery.parts or self.context.state.get("_chat_sticker_sent")
                )
            )
            or (attachment and attachment.get("status") == "sent")
        )
        if (
            self.source == "interject"
            and report["status"] == "skipped"
            and not report["effective_reply"]
            and not error
            and self.reply_kind != "failure"
        ):
            report["reply_kind"] = "silent"
        if claim := self.context.state.get("_interjection"):
            report["interjection"] = {
                "mode": claim.mode,
                "trigger_id": claim.trigger.message_id if claim.trigger else None,
                "target_id": claim.target.message_id if claim.target else None,
                "quoted_id": claim.quoted,
                "yield_reason": claim.reason or None,
            }
        report["chargeable_reply"] = (
            self.source == "qq"
            and not error
            and self.context.run.outcome == "completed"
            and report["effective_reply"]
            and report["status"] == "sent"
            and not report["uncertain"]
            and not report["operation_uncertain"]
        )
        return report

    async def reply(
        self,
        value: Any,
        error: BaseException | None,
        message: UniMessage,
        setting: AIChatGroup | None,
        persona: AIPersona | None,
    ) -> None:
        """投递正常回复与业务拒绝；模型故障时直接对话优先发送人设出错提示，
        定时任务等其他来源发送通用提示

        参数:
            value: 运行结果，失败时为空
            error: 运行异常
            message: 用户消息
            setting: 群聊设置
            persona: 人设
        """
        from zhenxun.services.ai.core.exceptions import LLMException

        from ._data_source import AIChatManager
        from ._reply import collection_reply, send_reply
        from ._stickers import split_sticker, sticker_issue

        self.result = value
        context, delivery = self.context, self.delivery
        group_id = context.get_group_id()
        directed = self.source != "interject"
        if not isinstance(error, asyncio.CancelledError):
            if check := context.state.get("_chat_delivery_check"):
                await check()
        record = context.run.operations.get("deliveries", {}).get(self.target, {})
        if context.run.reply_control and context.run.reply_control.closed:
            from ._send import REPLY_CLOSED

            if value and (tail := parse_silent(str(value.output or ""))):
                _, skipped = split_sticker(tail)
                if skipped is not None and skipped not in record.get("sticker_ids", ()):
                    sticker_issue(context, skipped, REPLY_CLOSED)
            self.reply_kind = "tool_reply"
            delivery.status = "skipped"
            return
        if error is not None:
            self.resolve_reply(value, error)
            if directed and isinstance(error, LLMException):
                notice = (
                    error.message
                    if (error.details or {}).get("code") == "quota_denied"
                    else (
                        context.run.user_notice
                        or (
                            persona.error_message
                            if persona and self.source == "qq"
                            else None
                        )
                        or getattr(error, "user_friendly_message", None)
                        or error.message
                        or "AI 暂时没有响应，请稍后再试。"
                    )
                )
                await send_reply(notice, group_id, result=delivery, context=context)
            else:
                delivery.status = "failed"
            return
        if record.get("uncertain") or value is None:
            self.reply_kind = "failure"
            delivery.status = "failed"
            return
        if failure := record.get("tool_delivery_failure"):
            self.reply_kind = "failure"
            delivery.status = "failed"
            if self.source == "qq" and not value.stopped:
                await send_reply(
                    failure,
                    group_id,
                    result=delivery,
                    context=context,
                    failure_notice=True,
                )
            return
        if value.stopped:
            delivery.status = "skipped"
            return
        if not directed and AIChatManager.directed_pending(context.session_id or ""):
            if claim := context.state.get("_interjection"):
                claim.give_way("answered")
            delivery.status = "skipped"
            return
        attachment = context.state.pop("_qq_attachment", None)
        if context.state.get("_sticker_only"):
            attachment = None
        if context.run.operations.get("attachment", {}).get("name") and not attachment:
            return
        reply = self.resolve_reply(value)
        if self.reply_kind == "failure" and not attachment:
            delivery.status = "failed"
            if directed:
                if context.state.get("_chat_reply_issue") == "output_blocked":
                    from ._safety import OUTPUT_NOTICE

                    await send_reply(OUTPUT_NOTICE, group_id, context=context)
                elif notice := context.run.user_notice:
                    await send_reply(notice, group_id, context=context)
            return
        sticker_id = None
        if reply:
            reply, sticker_id = split_sticker(reply)
            reply = (
                ""
                if context.state.get("_sticker_only")
                else collection_reply(context, reply)
            )
            if not reply and sticker_id is None and not directed:
                self.reply_kind = "tool_reply" if self.tool_texts else "silent"
        if attachment and reply == f"[附件：{attachment[0]}]":
            reply = ""
        if reply:
            voice = setting.voice_reply if setting and setting.voice_reply else None
            voice_input = any(is_voice(seg) for seg in message)
            await send_reply(
                reply, group_id, voice_input, voice, delivery, context=context
            )
        else:
            delivery.status = "skipped"
        if attachment:
            from ._attachments import send_export

            await send_export(context, attachment, delivery)
            if delivery.status == "sent":
                self.reply_kind = "answer"
            elif not reply:
                self.reply_kind = "failure"
        if sticker_id is not None:
            await self.reply_sticker(sticker_id)
        if not directed and delivery.status == "skipped":
            record = context.run.operations.get("deliveries", {}).get(self.target, {})
            if (
                record.get("attempted")
                and not record.get("entries")
                and (issues := record.get("sticker_issues"))
            ):
                self.reply_kind = "failure"
                delivery.status, delivery.error = "failed", issues[-1]["reason"]

    async def reply_sticker(self, sticker_id: int) -> None:
        """正文确认或去重后独立投递表情，保留文字成功、表情失败的部分回执。"""
        from ._stickers import send_marked, sticker_issue

        delivery = self.delivery
        if delivery.status not in {"sent", "skipped"}:
            sticker_issue(self.context, sticker_id, "正文投递未完成，不再补发表情。")
            return
        if check := self.context.state.get("_chat_delivery_check"):
            await check()
        reason = await send_marked(self.context, sticker_id)
        if reason is None:
            delivery.status = "sent"
        elif delivery.parts or self.tool_texts:
            delivery.status, delivery.error = "partial", reason
        elif self.source != "interject":
            delivery.status, delivery.error = "failed", reason

    async def settle(
        self, error: BaseException | None = None, after: AfterSettle | None = None
    ) -> None:
        """结算本轮，重复调用时等待第一次结算完成

        参数:
            error: 本轮的异常
            after: 写运行记录前执行的附加步骤
        """
        if self._task is None:
            self._task = asyncio.create_task(self._settle(error, after))
        try:
            await asyncio.shield(self._task)
        except asyncio.CancelledError:
            await asyncio.shield(self._task)
            raise

    async def _settle(
        self, error: BaseException | None, after: AfterSettle | None
    ) -> None:
        report = self.report(error)
        self.context.state["_delivery"] = report
        if self.usage_id and (used := self.tokens):
            try:
                await AITokenUsage.add_usage(self.usage_id, used)
            except Exception as exc:
                report["usage_error"] = type(exc).__name__
                logger.warning("本轮用量结算未确认", MODULE)
        receipt = HistorySettlement()
        backend = chat_backend(self.agent.memory_config)
        if backend:
            try:
                history = report
                if "dsh" in self.context.run.operations:
                    history = {
                        **report,
                        "dsh_scope": self.context.state.get("_dsh_history_scope"),
                        "dsh_recoverable": bool(
                            not error
                            and self.context.run.operations["dsh"].get("submission")
                            == "accepted"
                            and report["effective_reply"]
                            and not report["operation_uncertain"]
                            and self.context.state.get("_chat_reply_issue")
                            != "output_blocked"
                        ),
                    }
                receipt = await backend.settle_run(
                    self.context.session_id or "",
                    self.run_id,
                    self.revision,
                    history,
                    self.started_at,
                )
            except Exception as exc:
                report["history_error"] = type(exc).__name__
                logger.warning("本轮历史保存未确认", MODULE)
        self._confirm_background(receipt, report, history_enabled=backend is not None)
        if after:
            try:
                await after(report, error)
            except Exception as exc:
                logger.warning(f"本轮结算后续步骤失败: {type(exc).__name__}", MODULE)
        await record_run(
            self.context,
            self.source,
            self.persona,
            self.text,
            self.started,
            result=self.result,
            error=error,
        )

    def _confirm_background(
        self, receipt, report: dict, *, history_enabled: bool
    ) -> None:
        """仅确认当前修订中有效送达且输入已保存的背景区段。"""
        from ._buffer import ChatBuffer

        snapshots = self.context.state.get("_background_snapshots", {})
        if not snapshots:
            return
        confirmed = 0
        reason = "no_effective_delivery"
        if not self.current:
            reason = "stale_revision"
        elif report.get("effective_reply"):
            claims = (
                set(snapshots)
                if not history_enabled
                else receipt.visible_claims
                if isinstance(receipt, HistorySettlement)
                and receipt.status == "confirmed"
                else set()
            )
            for claim in claims:
                if snapshot := snapshots.get(claim):
                    confirmed += ChatBuffer.confirm(
                        snapshot, self.run_id, self.revision
                    )
            reason = "history_unconfirmed" if confirmed < len(snapshots) else None
        self.context.state["_background_receipt"] = {
            "status": "confirmed" if confirmed == len(snapshots) else "unconfirmed",
            "read": len(snapshots),
            "confirmed": confirmed,
            "truncated": any(s.truncated for s in snapshots.values()),
            "reason": reason,
        }
        if self.source == "interject":
            snapshot = next(iter(snapshots.values()))
            seq = snapshot.sequences
            self.context.state["_background_receipt"].update(
                count=len(seq),
                first=seq[0] if seq else None,
                last=seq[-1] if seq else None,
                anchor=snapshot.anchor,
            )
