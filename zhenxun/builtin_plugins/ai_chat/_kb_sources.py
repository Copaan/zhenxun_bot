"""资料来源授权、分层补齐、增量发布与榜单快照。"""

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
from zhenxun.services.ai.utils.doc_parse import DOC_TYPES, TEXT_TYPES, parse
from zhenxun.services.log import logger

from ._kb_fetch import (
    Backoff,
    Page,
    Reader,
    Withdrawn,
    extract,
    folder_path,
    read_folder_file,
    safe_url,
    within,
)
from ._knowledge import KnowledgeManage

BATCH = 8
MAX_ENTRIES = 20000
_jobs: dict[int, asyncio.Task] = {}
_closing = True
_has_sources = False


def now():
    return int(time.time())


def key(value):
    return hashlib.sha256(value.encode()).hexdigest()


def fingerprint(kb):
    return (kb.embedding_model, kb.dimensions, kb.chunk_size, kb.chunk_overlap)


def root():
    return Path(
        os.environ.get("ZX_KNOWLEDGE_ROOT") or DATA_PATH / "knowledge-inbox"
    ).absolute()


def source_config(
    kind,
    name,
    location,
    scope="",
    sitemap="",
    render=False,
    interval=0,
    assets=(),
    usage="archive",
    daily_chars=120000,
):
    """规范化用户实际批准的来源与用途，不把资源链接升级为资料来源。"""
    if kind not in {"folder", "website", "trend"} or not name.strip():
        raise ValueError("请选择来源类型并填写名称。")
    options = {
        "usage": usage,
        "daily_chars": daily_chars,
        "interval": max(interval, 21600 if kind == "website" else 900),
    }
    if kind == "folder":
        folder = folder_path(root(), location or ".")
        if not folder.is_dir():
            raise ValueError("资料目录不可用。")
        location = folder.relative_to(root()).as_posix()
        scope = location
        options["root"] = key(str(root().resolve()))
    else:
        location = safe_url(location)
        scope = safe_url(scope or location)
        if not within(location, scope):
            raise ValueError("入口不在授权栏目内。")
        host = urlsplit(location).hostname or ""
        if (
            host == "bilibili.com"
            or host.endswith(".bilibili.com")
            or host in {"s.weibo.com", "weibo.com", "www.weibo.com"}
        ):
            raise ValueError("平台网页不是获准的数据接口，请提供独立授权的榜单数据源。")
        if sitemap:
            sitemap = safe_url(sitemap)
            if kind != "website" or urlsplit(sitemap)[:2] != urlsplit(location)[:2]:
                raise ValueError("分区地图必须与栏目同源。")
            options["sitemap"] = sitemap
        if render:
            if kind != "website":
                raise ValueError("只有网页正文支持隔离渲染。")
            options["render"] = True
            approved = [safe_url(a) for a in assets]
            if len(approved) > 6 or any(
                urlsplit(a).path not in {"", "/"} or urlsplit(a).query for a in approved
            ):
                raise ValueError("请填写最多 6 个独立的渲染资源源站，不含路径。")
            options["assets"] = approved
    return {
        "kind": kind,
        "name": name.strip()[:128],
        "location": location,
        "scope": scope,
        "options": options,
        "key": key(json.dumps([kind, location, scope])),
    }


def folder_read(src, location):
    if src.options.get("root") != key(str(root().resolve())):
        raise ValueError("服务器资料根目录发生变化，请重新授权。")
    base = folder_path(root(), src.scope)
    p = folder_path(base, location)
    if p.is_dir():
        links = []
        for f in p.iterdir():
            try:
                rel = f.relative_to(base).as_posix()
                f = folder_path(base, rel)
                if f.is_dir() or (
                    f.is_file() and f.suffix.lower() in TEXT_TYPES | DOC_TYPES
                ):
                    links.append((rel, f.name))
                    if len(links) > MAX_ENTRIES:
                        raise ValueError("目录太大，请缩小订阅范围。")
            except (FileNotFoundError, PermissionError):
                continue
            except ValueError:
                if len(links) > MAX_ENTRIES:
                    raise
                continue
        return Page(p.name, links=sorted(links))
    if (
        not p.is_file()
        or p.stat().st_nlink != 1
        or p.suffix.lower() not in TEXT_TYPES | DOC_TYPES
    ):
        raise ValueError("不是允许的资料文件。")
    data = read_folder_file(root(), p.relative_to(root()).as_posix())
    text = parse(data, p.suffix.lower(), False).text.strip()
    if not text:
        raise ValueError("文件没有可读正文。")
    return Page(p.name, text)


def ranking(data):
    """授权 JSON 榜单要求提供实际采样时间，防止陈旧数据冒充实时榜。"""
    try:
        value = json.loads(data)
        at = value["as_of"]
        if type(at) is not int or not now() - 1800 < at <= now() + 60:
            raise ValueError
        rows = []
        for row in value["items"][:100]:
            title = row["title"]
            if not isinstance(title, str) or not title.strip():
                raise ValueError
            rows.append(
                {
                    "rank": len(rows) + 1,
                    "title": title[:200],
                    "url": safe_url(row["url"]),
                }
            )
        if not rows:
            raise ValueError
        return {"as_of": at, "items": rows}
    except (KeyError, TypeError, ValueError, AttributeError) as ex:
        raise ValueError(
            "榜单需提供有效的 as_of Unix 秒和非空 items（title、url）。"
        ) from ex


async def read_page(src, entry, reader):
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
        if src.options.get("render"):
            from ._kb_render import render_page

            page = await render_page(
                url, src.scope, reader, src.options.get("assets", [])
            )
        if not page.body and not page.links:
            raise ValueError("只有页面空壳或无有效正文；需要授权接口或隔离渲染。")
    if is_map or src.options.get("usage") == "metadata":
        page.body = ""
    return page, h


async def preview(config):
    src = Source(**config)
    async with Reader() as reader:
        if src.kind == "trend":
            _, _, data, _ = await reader.get(src.location, src.scope)
            snapshot = ranking(data)
            return {
                "example": str(snapshot["items"][0]["title"]),
                "links": [],
                "kind": "榜单（不入库）",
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
            notice = f"入口暂不可读取，仅预览分区地图：{ex}"
            entry.location = src.options["sitemap"]
            page, _ = await read_page(src, entry, reader)
            if not page.links:
                raise ValueError("没有可用正文或已批准栏目链接。") from None
        return {
            "example": page.body[:600],
            "links": page.links[:8],
            "kind": "正文" if page.body else "仅目录",
            "notice": notice,
        }


async def create_source(kb_id, config):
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


async def _locked(src, db):
    current = Source.filter(id=src.id, enabled=True, revision=src.revision)
    if src.lease:
        current = current.filter(lease=src.lease, lease_until__gt=now())
    live = await current.using_db(db).select_for_update().first()
    if not live:
        raise ValueError("来源已暂停或撤销。")
    return live


class BudgetReached(ValueError):
    """当日自动向量化额度不足，保留条目到下一周期。"""


async def reserve(src, length):
    """只为变化的正文预留字符预算；请求结果未知时不退还额度。"""
    async with in_transaction() as db:
        live = await _locked(src, db)
        day = now() // 86400
        used = live.used_chars if live.budget_day == day else 0
        limit = live.options.get("daily_chars", 120000)
        if length > min(64000, limit):
            raise ValueError("单条正文超过自动入库预算，请缩小范围或手动上传。")
        if length + used > limit:
            raise BudgetReached("当日自动向量化额度不足，下一周期继续。")
        await (
            Source.filter(id=live.id)
            .using_db(db)
            .update(used_chars=used + length, budget_day=day)
        )


async def sync_entry(src, e, kb, reader):
    sig = fingerprint(kb)
    config_key = key(str(sig))
    if e.options.get("config") != config_key or src.options.get("render"):
        # 动态页的 ETag 可能只对应脚本外壳。
        e.etag = e.modified = ""
    permitted = Source.filter(id=src.id, enabled=True, revision=src.revision)
    if not await permitted.exists():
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
                loc: title or loc for loc, title in page.links if loc != e.location
            }
            if len(links) > MAX_ENTRIES:
                raise ValueError("栏目过大，请缩小范围。")
            known = set()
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
                f"{title[:230]} [{key(src.key+e.key)[:16]}]",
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


async def batch(src):
    """通过有期限的数据库认领，合并多入口的同源同步。"""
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


async def _work(src, current):
    try:
        async with Reader() as reader:
            if src.kind == "trend":
                _, _, data, _ = await reader.get(src.location, src.scope)
                snapshot = ranking(data)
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
            # 三类各自保留最低配额，余量再按深度回填。
            rows = []
            for q, order, size in [
                (due.filter(priority=True), ("id",), 2),
                (due.filter(verified__gt=0), ("due", "depth", "id"), 2),
                (due.filter(verified=0), ("id",), 1),
                (due, ("depth", "due", "id"), BATCH),
            ]:
                limit = min(size, BATCH - len(rows))
                if limit:
                    rows.extend(
                        await q.exclude(id__in=[x.id for x in rows])
                        .order_by(*order)
                        .limit(limit)
                    )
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


def launch(src):
    if _closing or src.id in _jobs or len(_jobs) >= 3:
        return False
    task = asyncio.create_task(batch(src))
    _jobs[src.id] = task

    def done(t):
        _jobs.pop(src.id, None)
        if not t.cancelled() and (exc := t.exception()):
            logger.error("知识来源同步异常", e=exc)

    task.add_done_callback(done)
    return True


async def tick():
    if _closing or not _has_sources:
        return
    await Source.filter(
        kind="trend", snapshot_at__gt=0, snapshot_at__lte=now() - 1800
    ).update(snapshot=[], snapshot_at=0)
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
    """初始化来源调度；中断的上传可以从已保留的原件重试。"""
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
    tasks = [*list(_jobs.values()), *list(KnowledgeManage._tasks)]
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def control(src, action, revision):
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
    if action in {"pause", "revoke"} and (job := _jobs.get(src.id)):
        job.cancel()
    if action in {"resume", "sync"}:
        launch(live)


async def prioritize(ids, topic):
    topic = topic.strip()
    if not 2 <= len(topic) <= 80 or "://" in topic:
        return False
    candidates = (
        await Source.filter(kb_id__in=ids, enabled=True)
        .exclude(kind="trend")
        .values("id", "options")
    )
    sources = [s["id"] for s in candidates if s["options"].get("usage") == "archive"]
    entry = (
        await Entry.filter(
            source_id__in=sources,
            title__icontains=topic,
            doc_id=None,
            priority=False,
            due__lte=now(),
        )
        .order_by("depth", "id")
        .first()
    )
    if not entry:
        return False
    if await Entry.filter(source_id=entry.source_id, priority=True).count() >= BATCH:
        return False
    async with in_transaction() as db:
        live = (
            await Source.filter(id=entry.source_id, enabled=True, kb_id__in=ids)
            .using_db(db)
            .select_for_update()
            .first()
        )
        if (
            not live
            or await Entry.filter(source_id=live.id, priority=True).using_db(db).count()
            >= BATCH
        ):
            return False
        return bool(
            await Entry.filter(id=entry.id, priority=False, doc_id=None)
            .using_db(db)
            .update(priority=True)
        )
