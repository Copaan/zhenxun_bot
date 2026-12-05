"""知识库资料来源同步：游戏 Wiki / 网页栏目、本地目录与 RSS/JSON 热搜榜单。"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
from pathlib import Path
import time
from urllib.parse import urlsplit
from uuid import uuid4

from tortoise.transactions import in_transaction

from zhenxun.configs.path_config import DATA_PATH
from zhenxun.models.ai_knowledge_base import AIKnowledgeBase
from zhenxun.models.ai_knowledge_chunk import AIKnowledgeChunk
from zhenxun.models.ai_knowledge_doc import AIKnowledgeDoc
from zhenxun.models.ai_knowledge_source import AIKnowledgeEntry as Entry
from zhenxun.models.ai_knowledge_source import AIKnowledgeSource as Source
from zhenxun.services.ai.utils.doc_parse import (
    DOC_TYPES,
    PLAIN_TYPES,
    TEXT_TYPES,
    parse,
)
from zhenxun.services.log import logger

from ._kb_fetch import (
    Backoff,
    Page,
    Reader,
    Withdrawn,
    extract,
    folder_path,
    parse_feed,
    read_folder_file,
    safe_url,
    within,
)
from ._knowledge import KnowledgeManage

BATCH = 10
MAX_ENTRIES = 20000
MAX_ENTRY_CHARS = 200000
DEFAULT_DAILY_CHARS = 500000
FOLDER_TYPES = TEXT_TYPES | PLAIN_TYPES | DOC_TYPES

_jobs: dict[int, tuple[int, asyncio.Task]] = {}
_closing = True
_has_sources = False


def now() -> int:
    return int(time.time())


def key(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def fingerprint(kb: AIKnowledgeBase) -> tuple:
    return (kb.embedding_model, kb.dimensions, kb.chunk_size, kb.chunk_overlap)


def root() -> Path:
    path = Path(
        os.environ.get("ZX_KNOWLEDGE_ROOT") or DATA_PATH / "knowledge-inbox"
    ).expanduser()
    path.mkdir(parents=True, exist_ok=True)
    return path.resolve()


def source_config(
    kind: str,
    name: str,
    location: str,
    scope: str = "",
    sitemap: str = "",
    interval: int = 0,
    usage: str = "archive",
    daily_chars: int = DEFAULT_DAILY_CHARS,
) -> dict:
    """规范化资料来源配置

    参数:
        kind: website / folder / trend
        name: 来源名称
        location: 入口 URL 或相对目录路径
        scope: 网站收录路径前缀，留空默认跟随入口路径
        sitemap: 可选同站 sitemap 地址
        interval: 更新间隔（秒），0 使用默认
        usage: archive（归档正文）或 metadata（仅目录/榜单）
        daily_chars: 每日向量化字符预算

    返回:
        dict: 规范化后的来源字段字典
    """
    if kind not in {"folder", "website", "trend"} or not name.strip():
        raise ValueError("请选择来源类型并填写名称。")
    options: dict = {
        "usage": "metadata" if kind == "trend" else usage,
        "daily_chars": max(1000, int(daily_chars or DEFAULT_DAILY_CHARS)),
        "interval": max(int(interval or 0), 21600 if kind == "website" else 900),
    }
    if kind == "folder":
        folder = folder_path(root(), location or ".")
        if not folder.is_dir():
            raise ValueError("资料目录不存在或不可访问。")
        rel = folder.relative_to(root()).as_posix()
        location = rel
        scope = rel
    else:
        location = safe_url(location)
        scope = safe_url(scope or location)
        if not within(location, scope):
            raise ValueError("入口地址不在设定的栏目范围内。")
        if sitemap:
            sitemap = safe_url(sitemap)
            if kind != "website" or urlsplit(sitemap)[:2] != urlsplit(location)[:2]:
                raise ValueError("Sitemap 必须与站点同源。")
            options["sitemap"] = sitemap
    return {
        "kind": kind,
        "name": name.strip()[:128],
        "location": location,
        "scope": scope,
        "options": options,
        "key": key(json.dumps([kind, location, scope])),
    }


def folder_read(src: Source, location: str) -> Page:
    base = folder_path(root(), src.scope)
    p = folder_path(base, location)
    if p.is_dir():
        links = []
        for f in p.iterdir():
            if f.name.startswith("."):
                continue
            try:
                rel = f.relative_to(base).as_posix()
                if f.is_dir() or (f.is_file() and f.suffix.lower() in FOLDER_TYPES):
                    links.append((rel, f.name))
                    if len(links) > MAX_ENTRIES:
                        raise ValueError("目录文件过多，请缩小订阅范围。")
            except (FileNotFoundError, PermissionError):
                continue
        return Page(p.name, links=sorted(links))
    if not p.is_file() or p.suffix.lower() not in FOLDER_TYPES:
        raise ValueError("不支持的资料文件类型。")
    data = read_folder_file(root(), p.relative_to(root()).as_posix())
    text = parse(data, p.suffix.lower(), False).text.strip()
    if not text:
        raise ValueError("文件没有可读正文。")
    return Page(p.name, text)


async def read_page(src: Source, entry: Entry, reader: Reader):
    loc = entry.location
    if src.kind == "folder":
        page = await asyncio.to_thread(folder_read, src, loc)
        if src.options.get("usage") == "metadata":
            page.body = ""
        return page, {}
    is_map = loc == src.options.get("sitemap")
    scope = loc if is_map else src.scope
    headers = {}
    if entry.etag:
        headers["If-None-Match"] = entry.etag
    if entry.modified:
        headers["If-Modified-Since"] = entry.modified
    status, h, data, url = await reader.get(loc, scope, headers)
    if status == 304:
        if not headers or not entry.verified:
            raise ValueError("无可核对的旧修订。")
        return None, h
    page = await asyncio.to_thread(extract, data, url, src.scope)
    if not page.body and not page.links and not is_map:
        raise ValueError("页面未提取到有效正文或站内链接（可能是纯前端动态渲染页）。")
    if is_map or src.options.get("usage") == "metadata":
        page.body = ""
    return page, h


async def preview(config: dict) -> dict:
    """预览来源的抓取结果（样例正文与发现的链接）。"""
    src = Source(**config)
    async with Reader() as reader:
        if src.kind == "trend":
            _, _, data, url = await reader.get(src.location, "")
            snapshot = parse_feed(data, url)
            sample_lines = [
                f"{item['rank']}. {item['title']}" for item in snapshot["items"][:5]
            ]
            return {
                "example": "\n".join(sample_lines),
                "links": [],
                "kind": f"榜单/资讯源（共 {len(snapshot['items'])} 条）",
            }
        entry = Entry(
            location="." if src.kind == "folder" else src.location, etag="", modified=""
        )
        notice = ""
        try:
            page, _ = await read_page(src, entry, reader)
        except (Withdrawn, Backoff):
            raise
        except ValueError as ex:
            if not src.options.get("sitemap"):
                raise
            notice = f"入口暂不可读取，已回退预览 Sitemap：{ex}"
            entry.location = src.options["sitemap"]
            page, _ = await read_page(src, entry, reader)
            if not page.links:
                raise ValueError("没有发现可用正文或同范围链接。") from None
        return {
            "example": page.body[:600],
            "links": page.links[:8],
            "kind": "正文 + 目录"
            if page.body and page.links
            else "正文"
            if page.body
            else "仅目录链接",
            "notice": notice,
        }


async def create_source(kb_id: int, config: dict) -> Source:
    global _has_sources
    async with in_transaction() as db:
        if (
            not await AIKnowledgeBase.filter(id=kb_id)
            .using_db(db)
            .select_for_update()
            .first()
        ):
            raise ValueError("知识库不存在。")
        src = await Source.create(kb_id=kb_id, **config, using_db=db)
        if src.kind != "trend":
            for loc in filter(
                None,
                [
                    "." if src.kind == "folder" else src.location,
                    src.options.get("sitemap"),
                ],
            ):
                await Entry.get_or_create(
                    kb_id=kb_id,
                    source_id=src.id,
                    key=key(loc),
                    defaults={"location": loc, "title": src.name},
                    using_db=db,
                )
    _has_sources = True
    return src


async def _locked(src: Source, db):
    current = Source.filter(id=src.id, enabled=True, revision=src.revision)
    if src.lease:
        current = current.filter(lease=src.lease, lease_until__gt=now())
    live = await current.using_db(db).select_for_update().first()
    if not live:
        raise ValueError("来源已暂停或撤销。")
    return live


class BudgetReached(ValueError):
    """当日自动向量化额度不足，保留条目到下一周期。"""


async def reserve(src: Source, length: int):
    async with in_transaction() as db:
        live = await _locked(src, db)
        day = now() // 86400
        used = live.used_chars if live.budget_day == day else 0
        limit = live.options.get("daily_chars", DEFAULT_DAILY_CHARS)
        if length > min(MAX_ENTRY_CHARS, limit):
            raise ValueError("单条正文超过自动入库上限，请调大每日预算或手动上传。")
        if length + used > limit:
            raise BudgetReached("当日自动入库额度已用完，次日继续。")
        await (
            Source.filter(id=live.id)
            .using_db(db)
            .update(used_chars=used + length, budget_day=day)
        )


async def sync_entry(src: Source, e: Entry, kb: AIKnowledgeBase, reader: Reader):
    sig = fingerprint(kb)
    config_key = key(str(sig))
    if e.options.get("config") != config_key:
        e.etag = e.modified = ""
    if not await Source.filter(id=src.id, enabled=True, revision=src.revision).exists():
        raise ValueError("来源已暂停或撤销。")
    page, h = await read_page(src, e, reader)
    title = (page.title or e.title)[:255] if page else e.title
    digest = (
        key(json.dumps([title, page.body, sig], ensure_ascii=False))
        if page and page.body
        else ""
    )
    chunks = None
    if digest and digest != e.digest:
        await reserve(src, len(page.body))
        chunks = await KnowledgeManage._text_chunks(
            kb, AIKnowledgeDoc(id=0, kb_id=kb.id, filename=title), page.body
        )
        if not chunks:
            raise ValueError("没有可发布的正文分块。")
    async with KnowledgeManage._lock(kb.id), in_transaction() as db:
        await _locked(src, db)
        live = await Entry.filter(id=e.id).using_db(db).select_for_update().first()
        current = await AIKnowledgeBase.filter(id=kb.id).using_db(db).first()
        if (
            not live
            or live.digest != e.digest
            or not current
            or fingerprint(current) != sig
        ):
            raise ValueError("资料或索引配置已变化，请重新同步。")
        if page and live.doc_id and not page.body:
            raise ValueError("已发布正文暂不可读，保留旧版。")
        if page and page.links:
            links = {
                loc: label or loc for loc, label in page.links if loc != e.location
            }
            if len(links) > MAX_ENTRIES:
                raise ValueError("单页链接过多，请缩小范围。")
            known: set[str] = set()
            hashed = {key(loc): (loc, t) for loc, t in links.items()}
            keys = list(hashed)
            for offset in range(0, len(keys), 400):
                known.update(
                    await Entry.filter(
                        source_id=src.id, key__in=keys[offset : offset + 400]
                    )
                    .using_db(db)
                    .values_list("key", flat=True)
                )
            new = [
                Entry(
                    kb_id=kb.id,
                    source_id=src.id,
                    key=k,
                    location=v[0],
                    title=v[1][:255],
                    depth=e.depth + 1,
                )
                for k, v in hashed.items()
                if k not in known
            ]
            if (
                new
                and await Entry.filter(source_id=src.id).using_db(db).count() + len(new)
                > MAX_ENTRIES
            ):
                raise ValueError("来源达到条目上限，请缩小范围。")
            if new:
                await Entry.bulk_create(new, batch_size=100, using_db=db)
        if chunks is not None:
            doc = (
                await AIKnowledgeDoc.filter(id=live.doc_id).using_db(db).first()
                if live.doc_id
                else None
            )
            if not doc:
                doc = await AIKnowledgeDoc.create(
                    kb_id=kb.id, filename=title, kind="source", using_db=db
                )
            for c in chunks:
                c.doc_id = doc.id
            await AIKnowledgeChunk.filter(doc_id=doc.id).using_db(db).delete()
            await AIKnowledgeChunk.bulk_create(chunks, batch_size=100, using_db=db)
            doc.filename, doc.size, doc.status, doc.chunks = (
                title[:255],
                len(page.body.encode()),
                "ready",
                len(chunks),
            )
            await doc.save(using_db=db)
            live.doc_id, live.digest = doc.id, digest
        live.verified = now()
        live.due = live.verified + src.options["interval"]
        live.error = ""
        live.priority = False
        live.title = title
        live.options = {"config": config_key}
        if page is not None:
            live.etag = h.get("ETag", "")[:255]
            live.modified = h.get("Last-Modified", "")[:128]
        await live.save(using_db=db)
    if chunks is not None:
        KnowledgeManage.invalidate(kb.id)


async def batch(src: Source):
    """认领并执行一轮来源同步。"""
    token = uuid4().hex
    target = Source.filter(id=src.id, enabled=True, revision=src.revision)
    if not await target.filter(
        due=src.due, due__lte=now(), lease_until__lte=now(), blocked_until__lte=now()
    ).update(lease=token, lease_until=now() + 300):
        return
    current = target.filter(lease=token)
    try:
        live = await current.first()
        if live:
            await asyncio.wait_for(_work(live, current), 240)
    except asyncio.TimeoutError:
        await current.update(error="本次同步超时，保留已完成进度。", due=now() + 900)
    finally:
        await current.update(lease="", lease_until=0)


async def _work(src: Source, current):
    try:
        async with Reader() as reader:
            if src.kind == "trend":
                _, _, data, url = await reader.get(src.location, "")
                snapshot = parse_feed(data, url)
                await current.update(
                    snapshot=snapshot,
                    snapshot_at=snapshot["as_of"],
                    verified=now(),
                    due=now() + src.options["interval"],
                    error="",
                )
                return
            kb = await AIKnowledgeBase.get(id=src.kb_id)
            due = Entry.filter(source_id=src.id, due__lte=now())
            rows = await due.order_by("depth", "due", "id").limit(BATCH)
            error = ""
            for e in rows:
                if not await current.exists():
                    break
                try:
                    await sync_entry(src, e, kb, reader)
                except BudgetReached as ex:
                    await Entry.filter(id=e.id).update(
                        error=str(ex), due=(now() // 86400 + 1) * 86400
                    )
                    error = str(ex)
                except Withdrawn as ex:
                    async with KnowledgeManage._lock(kb.id), in_transaction() as db:
                        await _locked(src, db)
                        record = (
                            await Entry.filter(id=e.id)
                            .using_db(db)
                            .select_for_update()
                            .first()
                        )
                        if record and record.doc_id:
                            await (
                                AIKnowledgeChunk.filter(doc_id=record.doc_id)
                                .using_db(db)
                                .delete()
                            )
                            await (
                                AIKnowledgeDoc.filter(id=record.doc_id)
                                .using_db(db)
                                .delete()
                            )
                        await (
                            Entry.filter(id=e.id)
                            .using_db(db)
                            .update(
                                doc_id=None,
                                digest="",
                                etag="",
                                modified="",
                                verified=0,
                                priority=False,
                                error=str(ex),
                                due=now() + src.options["interval"],
                            )
                        )
                    KnowledgeManage.invalidate(kb.id)
                    error = str(ex)
                except Backoff:
                    raise
                except Exception as ex:
                    error = (
                        str(ex)[:240]
                        if isinstance(ex, ValueError)
                        else f"读取失败：{type(ex).__name__}"
                    )
                    await Entry.filter(id=e.id).update(
                        error=error,
                        priority=False,
                        due=now() + max(900, src.options["interval"]),
                    )
            next_due = await Entry.filter(source_id=src.id).order_by("due").first()
            await current.update(
                error=error,
                due=max(now() + 60, next_due.due if next_due else now() + 900),
                **({"verified": now()} if rows and not error else {}),
            )
    except Backoff as ex:
        await current.update(
            error=str(ex),
            blocked_until=now() + ex.seconds,
            due=now() + max(src.options["interval"], ex.seconds),
        )
    except Exception as ex:
        message = (
            str(ex)[:240]
            if isinstance(ex, ValueError)
            else f"同步失败：{type(ex).__name__}"
        )
        await current.update(
            error=message, due=now() + max(900, src.options["interval"])
        )


def launch(src: Source) -> bool:
    if _closing or src.id in _jobs or len(_jobs) >= 3:
        return False
    task = asyncio.create_task(batch(src))
    _jobs[src.id] = (src.kb_id, task)

    def done(t):
        _jobs.pop(src.id, None)
        if not t.cancelled() and (exc := t.exception()):
            logger.error("知识来源同步异常", e=exc)

    task.add_done_callback(done)
    return True


async def cancel_for_kb(kb_id: int) -> None:
    """取消指定知识库下正在执行的来源同步任务。"""
    tasks = [task for sid, (kid, task) in list(_jobs.items()) if kid == kb_id]
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


async def tick():
    if _closing or not _has_sources:
        return
    if len(_jobs) >= 3:
        return
    for src in (
        await Source.filter(
            enabled=True,
            due__lte=now(),
            lease_until__lte=now(),
            blocked_until__lte=now(),
        )
        .exclude(id__in=list(_jobs))
        .order_by("due", "id")
        .limit(3)
    ):
        launch(src)


async def start():
    """初始化来源调度；中断的上传可从已保留的原件重试。"""
    global _closing, _has_sources
    _has_sources = await Source.all().exists()
    await (
        AIKnowledgeDoc.filter(status__in=["pending", "processing"])
        .exclude(id__in=list(KnowledgeManage._running))
        .update(status="failed", error="处理被中断，可使用原件重试。")
    )
    _closing = False


async def stop():
    global _closing
    _closing = True
    tasks = [*(t for _, t in _jobs.values()), *list(KnowledgeManage._tasks)]
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def control(src: Source, action: str, revision: int):
    async with KnowledgeManage._lock(src.kb_id), in_transaction() as db:
        live = (
            await Source.filter(id=src.id, revision=revision)
            .using_db(db)
            .select_for_update()
            .first()
        )
        if not live:
            raise ValueError("来源已变化，请刷新。")
        if action == "revoke":
            entries = Entry.filter(source_id=src.id)
            ids = (
                await entries.using_db(db)
                .exclude(doc_id=None)
                .values_list("doc_id", flat=True)
            )
            for i in range(0, len(ids), 400):
                await (
                    AIKnowledgeChunk.filter(doc_id__in=ids[i : i + 400])
                    .using_db(db)
                    .delete()
                )
                await (
                    AIKnowledgeDoc.filter(id__in=ids[i : i + 400]).using_db(db).delete()
                )
            await entries.using_db(db).delete()
            await live.delete(using_db=db)
        elif action in {"pause", "resume", "sync"}:
            if action in {"sync", "resume"} and live.blocked_until > now():
                raise ValueError("来源仍在限流等待期。")
            if action == "sync" and not live.enabled:
                raise ValueError("请先恢复来源。")
            if action == "sync" and (live.lease_until > now() or src.id in _jobs):
                return
            live.revision += 1
            if action != "sync":
                live.enabled = action == "resume"
                live.lease = ""
                live.lease_until = 0
            if action == "sync" and src.id not in _jobs:
                await (
                    Entry.filter(source_id=src.id, due__gt=now())
                    .using_db(db)
                    .update(due=0)
                )
            live.due = 0
            await live.save(using_db=db)
        else:
            raise ValueError("未知操作。")
    KnowledgeManage.invalidate(src.kb_id)
    if action in {"pause", "revoke"} and (pair := _jobs.get(src.id)):
        pair[1].cancel()
    if action in {"resume", "sync"}:
        launch(live)
