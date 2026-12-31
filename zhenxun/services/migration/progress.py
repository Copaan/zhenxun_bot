"""迁移只在有工作量证据的可撤销步骤中止，发布沿用任务修订。"""

from __future__ import annotations

import asyncio
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar, copy_context
from datetime import datetime
import os
from pathlib import Path
import re
import shutil
import sqlite3
import sys
import threading
import time

from zhenxun.services.lifecycle.deadline import (
    IDLE_LIMITS,
    ProgressWindow,
    supervised_work,
)

from . import state

STAGES = ("preparing", "snapshot", "maintenance", "schema", "importing", "orm")
_current: ContextVar[Work | None] = ContextVar("migration_work", default=None)
_stop: ContextVar[threading.Event | None] = ContextVar("migration_stop", default=None)


_LABELS = {
    "preparing": "在线预检",
    "snapshot": "最终快照",
    "maintenance": "停机维护",
    "schema": "核对目标结构",
    "importing": "导入与复核",
    "orm": "插件数据库升级",
}
_UNITS = {
    "rows": "行",
    "tables": "张表",
    "files": "个文件",
    "bytes": "字节",
    "pages": "页",
    "statements": "条语句",
    "keys": "个键",
}


def _item(value: str) -> str:
    """只显示表名或文件名，不把目录、连接信息或控制字符带到日志和界面。"""
    if not value or re.search(r"[:@?=#\x00-\x1f]", value):
        return ""
    return value.replace("\\", "/").rsplit("/", 1)[-1][:120]


def public_status(record: dict) -> dict:
    """按真实工作量或阶段变化计时，不用任务记录的普通更新时间续期。"""
    phase = record["state"]
    prep = record.get("preparation") or {}
    progress = record.get("progress") or {}
    stage = progress.get("stage")
    valid = {
        "preparing": (prep.get("phase"),),
        "pending": ("snapshot", "maintenance"),
        "snapshot_ready": ("maintenance",),
        "applying": ("maintenance",),
        "importing": ("schema", "importing"),
        "verifying": ("schema", "importing"),
        "committing": (),
        "rollback_import": ("schema", "importing"),
        "rollback_verifying": ("schema", "importing"),
        "rollback_target": ("maintenance",),
    }
    if (
        not stage
        or stage not in valid.get(phase, ())
        or (
            progress.get("advanced_at")
            and progress["advanced_at"] < (record.get("stage_started_at") or "")
        )
    ):
        progress = {}
    if (
        progress.get("startup_id")
        and stage in {"schema", "importing"}
        and (record.get("expected_worker_startup_id") != progress["startup_id"])
    ):
        progress = {}
    public = {
        k: progress[k]
        for k in (
            "stage",
            "action",
            "index",
            "total",
            "rows",
            "unit",
            "protected",
            "committing",
        )
        if k in progress
    }
    if public:
        public["item"] = _item(progress.get("item", ""))
    now = state.now()
    last = max(
        filter(None, (record.get("stage_started_at"), progress.get("advanced_at"))),
        default=None,
    )
    level = 0
    if last and phase in valid and not (phase == "preparing" and prep.get("retryable")):
        idle = (
            datetime.fromisoformat(now) - datetime.fromisoformat(last)
        ).total_seconds()
        level = sum(idle >= value for value in IDLE_LIMITS)
    return {
        "progress": public or None,
        "observed_at": now,
        "last_progress_at": last,
        "idle_level": level,
        "can_cancel": bool(
            record.get("record_version") == 2
            and not record.get("commit_decision")
            and not record.get("target_cleared")
            and not progress.get("committing")
            and (
                (phase == "preparing" and prep.get("phase") != "switching")
                or (
                    phase in {"pending", "importing"}
                    and progress.get("protected") is False
                )
            )
        ),
    }


def _console(text: str, *, warning=False):
    """维护进程没有 NoneBot 驱动，沿用启动器的控制台输出。"""
    logger = getattr(sys.modules.get("zhenxun.services.log"), "logger", None)
    if logger:
        (logger.warning if warning else logger.info)(text, "迁移")
    else:
        from zhenxun.services.launcher.supervisor import launcher_log

        launcher_log("迁移：" + text)


class Work:
    def __init__(self, record, stage, publish):
        self.write = publish or state.publish_progress
        self.record = record
        self.stage = stage
        startup = os.environ.get(
            "ZHENXUN_MAINTENANCE_STARTUP_ID"
            if stage == "maintenance"
            else "ZHENXUN_WORKER_STARTUP_ID"
        )
        self.window = ProgressWindow((record["operation_id"], startup or ""))
        self.items = {}
        self.actions = set()
        self.scan = 0
        self.last = None
        self.last_log = None
        self.latest = {}
        self.published = None
        self.interruptible = False
        self.committing = False
        self.reason = ""
        self.owner = threading.get_ident()
        try:
            self.loop = asyncio.get_running_loop()
        except RuntimeError:
            self.loop = None

    def update(self, action, item, count, unit, safe, total):
        key = (self.scan, action, item, unit)
        number = self.items.setdefault(key, len(self.items))
        position = (STAGES.index(self.stage), number, count)
        if not self.window.advance(self.window.identity, position):
            return
        self.interruptible = (
            safe
            and not self.committing
            and self.stage != "maintenance"
            and not (
                self.record.get("target_cleared")
                or self.record.get("state", "").startswith("rollback")
            )
        )
        first_action = action not in self.actions
        self.actions.add(action)
        self.latest = {
            "stage": self.stage,
            "action": action,
            "item": item,
            "index": count,
            "unit": unit,
            "total": total,
            "position": list(position),
            "startup_id": self.window.identity[1],
            "protected": not self.interruptible,
            "committing": self.committing,
        }
        if self.stage == "preparing":
            self.latest["stage"] = self.record.get("preparation", {}).get(
                "phase", "preparing"
            )
        if action == "导入":
            self.latest.update(table=item, rows=count)
        now = time.monotonic()
        if self.last is None or now - self.last >= 0.75 or first_action:
            self.publish()

    def describe(self):
        p = self.latest
        name = _item(p["item"])
        text = _LABELS[self.stage] + " / " + p["action"]
        if name and name not in (self.stage, p["action"]):
            text += " / " + name
        if unit := _UNITS.get(p["unit"]):
            text += f" · {p['index']:,} {unit}"
        return text

    def publish(self):
        if self.latest and self.latest != self.published:
            self.write(self.record, self.latest)
            self.published = self.latest
            self.last = time.monotonic()
            if self.latest["action"] != "准备" and (
                self.last_log is None or self.last - self.last_log >= 30
            ):
                _console(self.describe())
                self.last_log = self.last

    async def monitor(self, task):
        while True:
            await asyncio.sleep(min(5, IDLE_LIMITS[0]))
            level = self.window.notice(IDLE_LIMITS)
            if not level:
                continue
            text = f"{self.describe()}：{self.window.idle:.1f} 秒未见新进展"
            if level == 3 and self.interruptible and not task.done():
                self.reason = text + "，已请求协作停止"
                _console(self.reason, warning=True)
                task.cancel()
                return
            _console(
                text + ("，等待安全结束，不强制中断" if not self.interruptible else ""),
                warning=True,
            )


@contextmanager
def tracking(record: dict, stage: str, *, publish=None):
    """作用域必须位于任务归属内，失败处理之前等待清理完成。"""
    work = Work(record, stage, publish)
    token = _current.set(work)
    watcher = None
    try:
        with supervised_work(snapshot=stage == "snapshot"):
            work.update("准备", stage, 0, "step", False, None)
            if work.loop:
                watcher = work.loop.create_task(work.monitor(asyncio.current_task()))
            try:
                yield
                if stage == "preparing":
                    work.publish()
            except asyncio.CancelledError as exc:
                if work.reason:
                    raise TimeoutError(work.reason) from exc
                raise
            finally:
                if watcher:
                    watcher.cancel()
    finally:
        _current.reset(token)


def report(action: str, item: str, count=0, unit="rows", *, safe=False, total=None):
    """按确定的遍历顺序登记工作项，旧项回调不再推进高水位。"""
    check_stop()
    work = _current.get()
    if not work:
        return

    def update():
        work.update(action, item, count, unit, safe, total)

    if work.owner == threading.get_ident():
        update()
    elif not work.loop:
        # 停机维护由同步主流程串行等待，不跨线程发布。
        return
    else:

        async def deliver():
            update()

        asyncio.run_coroutine_threadsafe(deliver(), work.loop).result()


def begin_scan():
    """进入另一轮独立核验，例如备份前、备份后及提交前各扫描一次。"""
    work = _current.get()
    if work:
        work.scan += 1


class ImportCancelled(RuntimeError):
    """在可安全回退的导入边界收到了中止请求。"""


def checkpoint() -> None:
    """只在正向导入的安全点响应任务中止，不干扰回滚、清库后收尾或提交。"""
    work = _current.get()
    if (
        work
        and work.record.get("state") == "importing"
        and not work.committing
        and not work.record.get("target_cleared")
        and state.cancellation_requested(work.record)
    ):
        raise ImportCancelled("migration_canceled")


def protect(action: str = ""):
    """取消登记与进入写保护共用归属锁；事务退出时不再检查取消。"""
    work = _current.get()
    if not work:
        return
    work.interruptible = False
    if not action:
        return
    guard = (
        state.mutation.mutation_guard(work.record["operation_id"])
        if work.record.get("state") == "importing"
        else nullcontext()
    )
    with guard:
        checkpoint()
        work.committing = True
        report(action, action, unit="step")
        work.publish()


def check_stop():
    stop = _stop.get()
    if stop and stop.is_set():
        raise InterruptedError("migration_work_stopped")


async def blocking(function, *args, **kwargs):
    """工作线程协作退出前不释放事务、覆盖文件或删除临时目录。"""
    return await run_worker(asyncio.to_thread, function, *args, **kwargs)


async def run_worker(submit, function, *args, stop_on_cancel=True, **kwargs):
    """为普通线程和连接专属线程传递进度上下文，并在取消时等待实际退出。"""
    stop = threading.Event()
    token = _stop.set(stop)
    work = _current.get()
    # 同步维护进程在 tracking 内临时创建事件循环。
    bind = work is not None and work.loop is None
    if bind:
        work.loop = asyncio.get_running_loop()
    try:
        task = asyncio.create_task(
            submit(copy_context().run, function, *args, **kwargs)
        )
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            # 提交和补偿必须完成；取消只延迟返回，不打断工作线程。
            if stop_on_cancel and not (work and work.committing):
                stop.set()
            drained = asyncio.gather(task, return_exceptions=True)
            while not drained.done():
                try:
                    await asyncio.shield(drained)
                except asyncio.CancelledError:
                    continue
            raise
    finally:
        if bind:
            work.loop = None
        _stop.reset(token)


def sqlite_backup(source, target, destination: Path):
    """忙重试不计为新页，完整性校验不使用复制阶段的取消策略。"""

    def copied(status, remaining, total):
        check_stop()
        if status in (sqlite3.SQLITE_OK, sqlite3.SQLITE_DONE):
            report(
                "复制快照", "SQLite", total - remaining, "pages", safe=True, total=total
            )

    pages = source.execute("PRAGMA page_count").fetchone()[0]
    size = source.execute("PRAGMA page_size").fetchone()[0]
    if (
        pages * size - destination.stat().st_size
        > shutil.disk_usage(destination.parent).free
    ):
        raise RuntimeError("migration_staging_space_insufficient")
    source.backup(target, pages=256, progress=copied)
    report("完整性校验", "SQLite", unit="step")


def copy_file(source, destination):
    name = Path(source).name
    with open(source, "rb") as src, open(destination, "wb") as dst:
        copy_stream(src, dst, name)
    shutil.copystat(source, destination)
    return destination


def copy_stream(src, dst, name):
    size = 0
    while block := src.read(1024 * 1024):
        dst.write(block)
        size += len(block)
        report("复制文件", name, size, "bytes", safe=True)
