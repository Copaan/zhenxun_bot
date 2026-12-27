"""聊天记录查询、保留策略与确认后执行的维护操作。"""

import asyncio
from datetime import date, datetime, timedelta
from pathlib import Path
import secrets
import sqlite3
import time
from typing import Literal

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field
from tortoise import Tortoise
from tortoise.expressions import Q

from zhenxun.configs.config import Config
from zhenxun.models.chat_history import ChatHistory, ChatHistoryMaintenance
from zhenxun.services.db_context.utils import db_dialect
from zhenxun.services.log import logger
from zhenxun.services.message_load import (
    confirm_sqlite_integrity,
    signal_sqlite_damage,
    sqlite_damage,
)
from zhenxun.services.sqlite_health import check_file, wal_version_risk
from zhenxun.utils.time_utils import TimeUtils

from ....base_model import Result
from ....security import decode_access_token_status
from ....utils import authentication, webui_db_call

router = APIRouter(prefix="/history", dependencies=[authentication()])
_previews = {}
_active = {}
_tasks = set()
_check: dict[Path, dict] = {}
_DAMAGED = "SQLite 文件或索引疑似损坏，已暂停清理。请保留原库并检查完整性。"


class Retention(BaseModel):
    rows: int = Field(ge=0, le=36500)
    segments: int = Field(ge=0, le=36500)


class Selection(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    scope: Literal["all", "bot", "groups", "privates", "group", "private"]
    bot: str = Field(default="", max_length=255)
    platform: str = Field(default="", max_length=255)
    legacy_platform: bool = Field(default=False, strict=True)
    target: str = Field(default="", max_length=255)
    sender: Literal["all", "user", "bot"] = "all"
    start: date | None = None
    end: date | None = None
    before: date | None = None

    def query(self, destructive=False):
        """按存储 Bot 和所选平台限定记录；日期上界为不包含的本地午夜。"""
        if self.scope == "all":
            if self.bot or self.platform or self.legacy_platform:
                raise HTTPException(422, "全库范围不能指定 Bot 或平台")
        elif not self.bot:
            raise HTTPException(422, "非全库范围必须指定存储 Bot ID")
        elif bool(self.platform) == self.legacy_platform:
            raise HTTPException(
                422, "请填写记录平台，或选择「仅未标记平台」，二者只能选一项"
            )
        if (self.scope in {"group", "private"}) != bool(self.target):
            raise HTTPException(422, "单会话操作必须指定对应群或用户 ID")
        if self.before and (self.start or self.end):
            raise HTTPException(422, "截止日期与日期区间不能混用")
        if bool(self.start) != bool(self.end) or (self.start and self.start > self.end):
            raise HTTPException(422, "请指定有效的完整日期区间")
        if self.end == date.max or (destructive and not (self.before or self.end)):
            raise HTTPException(422, "清理必须指定有效日期范围")
        q = ChatHistory.all()
        if self.bot:
            platform_filter = (
                Q(platform__isnull=True) | Q(platform="")
                if self.legacy_platform
                else Q(platform=self.platform)
            )
            q = q.filter(platform_filter, bot_id=self.bot)
        if self.scope in {"groups", "group"}:
            q = q.filter(group_id__isnull=False)
        if self.scope in {"privates", "private"}:
            q = q.filter(group_id__isnull=True)
        if self.target:
            q = q.filter(
                **{"group_id" if self.scope == "group" else "user_id": self.target}
            )
        if self.sender != "all":
            q = q.filter(is_bot=self.sender == "bot")
        if self.start:
            q = q.filter(create_time__gte=TimeUtils.get_day_start(self.start))
        if end := self.before or (self.end and self.end + timedelta(days=1)):
            q = q.filter(create_time__lt=TimeUtils.get_day_start(end))
        return q


class Browse(Selection):
    cursor_time: datetime | None = None
    cursor_id: int | None = Field(default=None, gt=0)


class Preview(Selection):
    action: Literal["segments", "rows"]


class Confirm(BaseModel):
    token: str = Field(min_length=16, max_length=128)
    confirm_all: bool = False


def _subject(request):
    principal, status = decode_access_token_status(
        request.headers.get("Authorization", "")
    )
    if status != "valid" or not principal:
        raise HTTPException(401, "登录已失效")
    return str(principal["sub"])


async def _read(query, operation):
    """限制管理查询等待，并向页面区分数据库繁忙。"""
    try:
        return await webui_db_call(query, operation)
    except (TimeoutError, asyncio.TimeoutError) as exc:
        raise HTTPException(503, "数据库繁忙，请稍后重试") from exc
    except Exception as exc:
        if signal_sqlite_damage(exc):
            raise HTTPException(503, _DAMAGED) from exc
        raise


def _sqlite_path() -> Path | None:
    """只检查实际运行中的 SQLite 文件，不接受前端指定路径。"""
    if db_dialect() != "sqlite":
        return None
    filename = Tortoise.get_connection("default").filename
    return Path(filename).resolve() if filename != ":memory:" else None


def _ensure_cleanup_allowed():
    if sqlite_damage() is not None:
        raise HTTPException(409, _DAMAGED)


@router.post("/integrity")
async def check_integrity():
    """在已有维护锁内异步执行一次只读检查，通过状态接口续查。"""
    path = _sqlite_path()
    if path is None:
        raise HTTPException(409, "仅支持文件型 SQLite 数据库")
    lock = ChatHistory.maintenance_lock
    if lock.locked():
        raise HTTPException(409, "已有维护任务正在运行")
    await lock.acquire()
    previous = sqlite_damage()
    result = _check[path] = {"state": "checking", "updated": None}
    _previews.clear()

    async def work():
        outcome = "inconclusive"
        try:
            check = asyncio.create_task(asyncio.to_thread(check_file, path))
            try:
                await asyncio.shield(check)
            except asyncio.CancelledError:
                await asyncio.gather(check, return_exceptions=True)
                raise
            if path == _sqlite_path() and confirm_sqlite_integrity(previous):
                outcome = "ok"
        except Exception as exc:
            if path == _sqlite_path() and signal_sqlite_damage(exc):
                outcome = "corrupt"
            else:
                logger.warning(
                    f"SQLite 检查未完成：{type(exc).__name__}", "chat_history"
                )
        finally:
            result.update(state=outcome, updated=TimeUtils.now())
            lock.release()

    task = asyncio.create_task(work())
    _tasks.add(task)
    task.add_done_callback(_tasks.discard)
    return Result.ok(dict(result))


def _policy():
    return {
        "rows": Config.get_config("chat_history", "RETENTION_DAYS", 0),
        "segments": Config.get_config("chat_history", "SEGMENT_DAYS", 30),
    }


@router.get("/status")
async def history_status():
    path = _sqlite_path()
    jobs_error = None
    try:
        jobs = await _read(ChatHistoryMaintenance.all().values(), "History.maintenance")
    except HTTPException as exc:
        if path is None or exc.status_code != 503:
            raise
        jobs = []
        jobs_error = "维护记录暂不可读，已提交数量待确认。"
    for job in jobs:
        if job["status"] == "running":
            fallback = ChatHistory.unsaved_status.get(job["slot"])
            if fallback and fallback[0] == job["run_id"]:
                job["status"] = fallback[1]
            elif (
                job["boot"] != ChatHistory.maintenance_boot
                or not ChatHistory.maintenance_lock.locked()
            ):
                job["status"] = "interrupted"
        job.pop("boot")
    sqlite = None
    if path is not None:
        sqlite = {
            **_check.get(path, {"state": "unchecked", "updated": None}),
            "version": sqlite3.sqlite_version,
            "wal_risk": wal_version_risk(sqlite3.sqlite_version_info),
            "damaged": sqlite_damage() is not None,
        }
        if sqlite["damaged"] and sqlite["state"] in {"ok", "unchecked"}:
            sqlite.update(state="corrupt", updated=None)
    return Result.ok(
        {
            "policy": _policy(),
            "recording": Config.get_config("chat_history", "FLAG", True),
            "timezone": str(TimeUtils.zone()),
            "jobs": jobs,
            "jobs_error": jobs_error,
            "sqlite": sqlite,
        }
    )


@router.put("/policy")
async def save_policy(policy: Retention):
    Config.set_config("chat_history", "RETENTION_DAYS", policy.rows)
    Config.set_config("chat_history", "SEGMENT_DAYS", policy.segments, auto_save=True)
    return Result.ok(_policy())


@router.post("/browse")
async def browse(selection: Browse):
    q = selection.query()
    if (selection.cursor_time is None) != (selection.cursor_id is None):
        raise HTTPException(422, "分页游标不完整")
    if selection.cursor_time:
        q = q.filter(
            Q(create_time__lt=selection.cursor_time)
            | Q(create_time=selection.cursor_time, id__lt=selection.cursor_id),
            create_time__lte=selection.cursor_time,
        )
    cols = [
        "id",
        "create_time",
        "bot_id",
        "platform",
        "group_id",
        "user_id",
        "is_bot",
        "message_id",
    ]
    if selection.target:
        cols.append("plain_text")
    rows = await _read(
        q.order_by("-create_time", "-id").limit(51).values(*cols), "History.page"
    )
    for row in rows:
        if "plain_text" in row:
            row["plain_text"] = (row["plain_text"] or "")[:1000]
    return Result.ok({"items": rows[:50], "more": len(rows) > 50})


@router.post("/preview")
async def preview(selection: Preview, request: Request):
    subject = _subject(request)
    _ensure_cleanup_allowed()
    query = selection.query(True)
    if selection.action == "segments":
        query = query.filter(segments__isnull=False)
    high = await _read(ChatHistory.high_water(), "History.high_water")
    query = query.filter(id__lte=high)
    ids = await _read(
        query.order_by("create_time", "id").limit(1001).values_list("id", flat=True),
        "History.preview",
    )
    now = time.monotonic()
    for key, record in list(_previews.items()):
        if record[0] <= now or record[1] == subject:
            del _previews[key]
    token = secrets.token_urlsafe(32)
    _previews[token] = (now + 120, subject, selection, high, query)
    return Result.ok(
        {
            "token": token,
            "matched": len(ids),
            "at_least": len(ids) == 1001,
            "high": high,
            "selection": selection.model_dump(mode="json"),
            "timezone": str(TimeUtils.zone()),
        }
    )


@router.post("/execute")
async def execute(confirm: Confirm, request: Request):
    subject = _subject(request)
    _ensure_cleanup_allowed()
    record = _previews.get(confirm.token)
    if not record or record[0] <= time.monotonic() or record[1] != subject:
        raise HTTPException(409, "预览已失效，请重新预览")
    _, _, selection, high, query = record
    if (
        selection.scope == "all"
        and selection.action == "rows"
        and not confirm.confirm_all
    ):
        raise HTTPException(422, "全库删除整行须再次确认")
    lock = ChatHistory.maintenance_lock
    if lock.locked():
        raise HTTPException(409, "已有聊天记录维护正在运行")
    await lock.acquire()
    try:
        del _previews[confirm.token]
        job = await ChatHistory.maintenance_job(
            "manual", subject, dict(**selection.model_dump(mode="json"), high=high)
        )
        stop = asyncio.Event()
        _active[job.run_id] = stop

        async def work():
            try:
                await ChatHistory.prune(
                    [(selection.action, query)], high, job, stop=stop, budget=120
                )
            except Exception as exc:
                logger.error("聊天记录清理中断", "chat_history", e=exc)
            finally:
                _active.pop(job.run_id, None)
                lock.release()

        task = asyncio.create_task(work())
        _tasks.add(task)
        task.add_done_callback(_tasks.discard)
    except BaseException as exc:
        lock.release()
        if signal_sqlite_damage(exc):
            raise HTTPException(503, _DAMAGED) from exc
        raise
    return Result.ok({"run_id": job.run_id})


@router.post("/stop/{run_id}")
async def stop_job(run_id: str):
    if run_id not in _active:
        raise HTTPException(409, "该次清理已结束或不属于当前运行周期")
    _active[run_id].set()
    return Result.ok(info="已请求停止后续批次")
