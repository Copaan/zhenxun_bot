"""内置 AI 聊天的知识库管理：可选组件、知识库、文档与检索测试"""

from __future__ import annotations

import asyncio
import base64
import io
import secrets
import time
from typing import Any, Literal

from fastapi import APIRouter, File, Form, HTTPException, Query, UploadFile
from pydantic import BaseModel, Field
from tortoise.expressions import Q
from tortoise.functions import Count

from ....base_model import Result
from ....utils import authentication

router = APIRouter()

THUMB_SIZE = 240
"""分块图片缩略图边长"""


class BasePayload(BaseModel):
    name: str = Field(min_length=1, max_length=64)
    description: str = Field(default="", max_length=500)
    embedding_model: str | None = Field(default=None, max_length=255)
    chunk_size: int = Field(default=500, ge=100, le=4000)
    chunk_overlap: int = Field(default=50, ge=0, le=1000)
    top_k: int = Field(default=5, ge=1, le=20)


class GlobalPayload(BaseModel):
    enabled: bool


class SearchPayload(BaseModel):
    kb_ids: list[int] = Field(min_length=1, max_length=20)
    query: str = Field(min_length=1, max_length=500)
    top_k: int | None = Field(default=None, ge=1, le=20)


class SourcePayload(BaseModel):
    kind: Literal["website", "folder", "trend"]
    name: str = Field(min_length=1, max_length=128)
    location: str = Field(min_length=1, max_length=2048)
    scope: str = Field(default="", max_length=2048)
    sitemap: str = Field(default="", max_length=2048)
    usage: Literal["preview", "metadata", "archive"] = "preview"
    render: bool = False
    assets: list[str] = Field(default_factory=list, max_length=6)
    interval: int = Field(default=0, ge=0, le=30 * 86400)
    daily_chars: int = Field(default=120000, ge=1000, le=2000000)


class SourceApproval(BaseModel):
    token: str = Field(min_length=20, max_length=100)


class SourceAction(BaseModel):
    action: Literal["sync", "pause", "resume", "revoke"]
    revision: int


_previews: dict[str, tuple[float, int, dict]] = {}


def _base_item(kb: Any, docs: int = 0) -> dict[str, Any]:
    from zhenxun.builtin_plugins.ai_chat._knowledge import (
        KnowledgeManage,
        global_bases,
    )

    return {
        "id": kb.id,
        "name": kb.name,
        "description": kb.description,
        "embedding_model": kb.embedding_model,
        "dimensions": kb.dimensions,
        "chunk_size": kb.chunk_size,
        "chunk_overlap": kb.chunk_overlap,
        "top_k": kb.top_k,
        "docs": docs,
        "global": kb.id in global_bases(),
        "rebuilding": KnowledgeManage.progress(kb.id),
        "created_at": kb.created_at,
        "updated_at": kb.updated_at,
    }


def _doc_item(doc: Any) -> dict[str, Any]:
    return {
        "id": doc.id,
        "kb_id": doc.kb_id,
        "filename": doc.filename,
        "kind": doc.kind,
        "size": doc.size,
        "chunks": doc.chunks,
        "status": doc.status,
        "error": doc.error,
        "created_at": doc.created_at,
        "updated_at": doc.updated_at,
    }


def _thumb(data: bytes) -> str | None:
    """生成图片缩略图的 data URL"""
    from PIL import Image

    try:
        with Image.open(io.BytesIO(data)) as image:
            image.thumbnail((THUMB_SIZE, THUMB_SIZE))
            buffer = io.BytesIO()
            image.convert("RGB").save(buffer, "JPEG", quality=80)
    except Exception:
        return None
    return f"data:image/jpeg;base64,{base64.b64encode(buffer.getvalue()).decode()}"


async def _image_thumb(image_path: str | None) -> str | None:
    from zhenxun.builtin_plugins.ai_chat._knowledge import KnowledgeManage

    if not image_path:
        return None
    path = KnowledgeManage.image_file(image_path)
    if not path.exists():
        return None
    return await asyncio.to_thread(_thumb, await asyncio.to_thread(path.read_bytes))


async def _get_base(kb_id: int) -> Any:
    from zhenxun.models.ai_knowledge_base import AIKnowledgeBase

    kb = await AIKnowledgeBase.get_or_none(id=kb_id)
    if kb is None:
        raise HTTPException(404, detail="知识库不存在")
    return kb


@router.get("/knowledge/status", dependencies=[authentication()], response_model=Result)
async def knowledge_status() -> Result:
    from zhenxun.builtin_plugins.ai_chat._components import component_status
    from zhenxun.builtin_plugins.ai_chat._knowledge import SUPPORTED_TYPES
    from zhenxun.services.ai.llm.manager import get_default_model

    return Result.ok(
        {
            "components": component_status("kb_docs", "kb_ocr"),
            "models": {
                task: get_default_model(task)
                for task in ("embedding", "vision", "rerank")
            },
            "types": sorted(SUPPORTED_TYPES),
        }
    )


@router.get("/knowledge/bases", dependencies=[authentication()], response_model=Result)
async def list_bases() -> Result:
    from zhenxun.models.ai_knowledge_base import AIKnowledgeBase
    from zhenxun.models.ai_knowledge_doc import AIKnowledgeDoc

    bases = await AIKnowledgeBase.all().order_by("id")
    counts = dict(
        await AIKnowledgeDoc.annotate(n=Count("id"))
        .group_by("kb_id")
        .values_list("kb_id", "n")
    )
    return Result.ok([_base_item(kb, counts.get(kb.id, 0)) for kb in bases])


@router.post("/knowledge/bases", dependencies=[authentication()], response_model=Result)
async def create_base(payload: BasePayload) -> Result:
    from zhenxun.builtin_plugins.ai_chat._knowledge import KnowledgeManage

    try:
        kb = await KnowledgeManage.create_base(**payload.model_dump())
    except ValueError as e:
        raise HTTPException(422, detail=str(e)) from e
    return Result.ok(_base_item(kb), info="知识库已创建。")


@router.put(
    "/knowledge/bases/{kb_id}", dependencies=[authentication()], response_model=Result
)
async def update_base(kb_id: int, payload: BasePayload) -> Result:
    from zhenxun.builtin_plugins.ai_chat._knowledge import KnowledgeManage

    kb = await _get_base(kb_id)
    try:
        kb = await KnowledgeManage.update_base(kb, **payload.model_dump())
    except ValueError as e:
        raise HTTPException(422, detail=str(e)) from e
    info = "已保存，正在后台重建。" if KnowledgeManage.progress(kb_id) else "已保存。"
    return Result.ok(_base_item(kb), info=info)


@router.put(
    "/knowledge/bases/{kb_id}/global",
    dependencies=[authentication()],
    response_model=Result,
)
async def set_global_base(kb_id: int, payload: GlobalPayload) -> Result:
    from zhenxun.builtin_plugins.ai_chat._knowledge import set_global_base

    kb = await _get_base(kb_id)
    set_global_base(kb_id, payload.enabled)
    return Result.ok(
        _base_item(kb), info="已全局启用。" if payload.enabled else "已取消全局启用。"
    )


@router.delete(
    "/knowledge/bases/{kb_id}", dependencies=[authentication()], response_model=Result
)
async def delete_base(kb_id: int) -> Result:
    from zhenxun.builtin_plugins.ai_chat._knowledge import KnowledgeManage

    await _get_base(kb_id)
    await KnowledgeManage.delete_base(kb_id)
    return Result.ok(info="知识库已删除。")


@router.post(
    "/knowledge/bases/{kb_id}/rebuild",
    dependencies=[authentication()],
    response_model=Result,
)
async def rebuild_base(kb_id: int) -> Result:
    from zhenxun.builtin_plugins.ai_chat._knowledge import KnowledgeManage

    await _get_base(kb_id)
    if not KnowledgeManage.rebuild(kb_id):
        return Result.ok(info="正在重建中。")
    return Result.ok(info="已开始在后台重建。")


@router.get(
    "/knowledge/bases/{kb_id}/docs",
    dependencies=[authentication()],
    response_model=Result,
)
async def list_docs(
    kb_id: int, offset: int = Query(0, ge=0), limit: int = Query(50, ge=1, le=200)
) -> Result:
    from zhenxun.builtin_plugins.ai_chat._knowledge import KnowledgeManage
    from zhenxun.models.ai_knowledge_doc import AIKnowledgeDoc

    kb = await _get_base(kb_id)
    query = AIKnowledgeDoc.filter(kb_id=kb_id)
    docs = await query.order_by("-id").offset(offset).limit(limit)
    return Result.ok(
        {
            "items": [_doc_item(doc) for doc in docs],
            "total": await query.count(),
            "rebuilding": KnowledgeManage.progress(kb.id),
        }
    )


@router.post(
    "/knowledge/bases/{kb_id}/docs",
    dependencies=[authentication()],
    response_model=Result,
)
async def upload_doc(
    kb_id: int,
    file: UploadFile = File(...),
    extract_images: bool = Form(default=False),
) -> Result:
    from zhenxun.builtin_plugins.ai_chat._knowledge import (
        MAX_FILE_SIZE,
        KnowledgeManage,
    )

    kb = await _get_base(kb_id)
    data = await file.read(MAX_FILE_SIZE + 1)
    try:
        doc = await KnowledgeManage.add_document(
            kb, file.filename or "", data, extract_images
        )
    except ValueError as e:
        raise HTTPException(422, detail=str(e)) from e
    return Result.ok(_doc_item(doc), info="已接收，重复原件不会再次入库。")


@router.delete(
    "/knowledge/docs/{doc_id}", dependencies=[authentication()], response_model=Result
)
async def delete_doc(doc_id: int) -> Result:
    from zhenxun.builtin_plugins.ai_chat._knowledge import KnowledgeManage
    from zhenxun.models.ai_knowledge_doc import AIKnowledgeDoc

    doc = await AIKnowledgeDoc.get_or_none(id=doc_id)
    if doc is None:
        raise HTTPException(404, detail="文档不存在")
    if doc.kind == "source":
        raise HTTPException(409, detail="请在来源管理中撤销来源。")
    await KnowledgeManage.delete_document(doc)
    return Result.ok(info="文档已删除。")


@router.get(
    "/knowledge/docs/{doc_id}/chunks",
    dependencies=[authentication()],
    response_model=Result,
)
async def list_chunks(
    doc_id: int,
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=20, ge=1, le=100),
) -> Result:
    from zhenxun.models.ai_knowledge_chunk import AIKnowledgeChunk

    query = AIKnowledgeChunk.filter(doc_id=doc_id)
    chunks = await query.order_by("seq", "id").offset(offset).limit(limit)
    return Result.ok(
        {
            "total": await query.count(),
            "items": [
                {
                    "id": c.id,
                    "seq": c.seq,
                    "content": c.content,
                    "has_vector": bool(c.vector),
                    "has_image_vector": bool(c.image_vector),
                    "thumb": await _image_thumb(c.image_path),
                }
                for c in chunks
            ],
        }
    )


@router.post(
    "/knowledge/search", dependencies=[authentication()], response_model=Result
)
async def search(payload: SearchPayload) -> Result:
    from zhenxun.builtin_plugins.ai_chat._knowledge import KnowledgeManage
    from zhenxun.models.ai_knowledge_doc import AIKnowledgeDoc

    hits, notices = await KnowledgeManage.search(
        payload.kb_ids, payload.query, payload.top_k
    )
    names = dict(
        await AIKnowledgeDoc.filter(id__in=[h.doc_id for h in hits]).values_list(
            "id", "filename"
        )
    )
    return Result.ok(
        {
            "notices": notices,
            "items": [
                {
                    "chunk_id": h.chunk_id,
                    "kb_id": h.kb_id,
                    "doc_id": h.doc_id,
                    "filename": names.get(h.doc_id, ""),
                    "content": h.content,
                    "score": round(h.score, 4),
                    "thumb": await _image_thumb(h.image_path),
                }
                for h in hits
            ],
        }
    )


@router.post(
    "/knowledge/docs/{doc_id}/retry",
    dependencies=[authentication()],
    response_model=Result,
)
async def retry_document(doc_id: int) -> Result:
    from zhenxun.builtin_plugins.ai_chat._knowledge import KnowledgeManage
    from zhenxun.models.ai_knowledge_doc import AIKnowledgeDoc

    doc = await AIKnowledgeDoc.get_or_none(id=doc_id)
    if not doc:
        raise HTTPException(404, detail="文档不存在")
    try:
        await KnowledgeManage.retry_document(doc)
    except ValueError as ex:
        raise HTTPException(409, detail=str(ex)) from ex
    return Result.ok(info="已安排从原件重试。")


@router.get(
    "/knowledge/bases/{kb_id}/sources",
    dependencies=[authentication()],
    response_model=Result,
)
async def list_sources(kb_id: int) -> Result:
    from zhenxun.models.ai_knowledge_source import AIKnowledgeEntry as Entry
    from zhenxun.models.ai_knowledge_source import AIKnowledgeSource as Source

    await _get_base(kb_id)
    rows = (
        await Source.filter(kb_id=kb_id)
        .order_by("id")
        .values(
            "id",
            "name",
            "kind",
            "location",
            "scope",
            "options",
            "enabled",
            "revision",
            "verified",
            "budget_day",
            "used_chars",
            "due",
            "error",
        )
    )
    counts = (
        await Entry.filter(kb_id=kb_id)
        .annotate(
            n=Count("id"),
            published=Count("doc_id"),
            queued=Count("id", _filter=Q(due__lte=int(time.time()))),
            unchecked=Count("id", _filter=~Q(error="")),
        )
        .group_by("source_id")
        .values("source_id", "n", "published", "queued", "unchecked")
    )
    by_id = {c["source_id"]: c for c in counts}
    for row in rows:
        if row.pop("budget_day") != int(time.time()) // 86400:
            row["used_chars"] = 0
        stats = by_id.get(row["id"], {})
        row.update(
            discovered=stats.get("n", 0),
            published=stats.get("published", 0),
            queued=stats.get("queued", 0),
            unchecked=stats.get("unchecked", 0),
        )
    return Result.ok(rows)


@router.post(
    "/knowledge/bases/{kb_id}/sources/preview",
    dependencies=[authentication()],
    response_model=Result,
)
async def preview_source(kb_id: int, payload: SourcePayload) -> Result:
    from zhenxun.builtin_plugins.ai_chat import _kb_sources as sources

    await _get_base(kb_id)
    try:
        cfg = await asyncio.to_thread(sources.source_config, **payload.model_dump())
        if cfg["kind"] == "trend" and payload.usage == "archive":
            raise ValueError("榜单只允许短期元数据。")
        view = await sources.preview(cfg)
    except (ValueError, OSError) as ex:
        detail = str(ex) if isinstance(ex, ValueError) else "来源或资料根目录不可访问。"
        raise HTTPException(422, detail=detail) from ex
    except Exception as ex:
        raise HTTPException(422, detail=f"来源预览失败：{type(ex).__name__}") from ex
    if payload.usage != "preview":
        token = secrets.token_urlsafe(32)
        while _previews:
            oldest = next(iter(_previews))
            if len(_previews) < 64 and _previews[oldest][0] > time.monotonic():
                break
            _previews.pop(oldest)
        _previews[token] = (time.monotonic() + 300, kb_id, cfg)
        view["token"] = token
    return Result.ok(view)


@router.post(
    "/knowledge/bases/{kb_id}/sources",
    dependencies=[authentication()],
    response_model=Result,
)
async def approve_source(kb_id: int, payload: SourceApproval) -> Result:
    from tortoise.exceptions import IntegrityError

    from zhenxun.builtin_plugins.ai_chat import _kb_sources as sources

    item = _previews.pop(payload.token, None)
    if not item or item[0] < time.monotonic() or item[1] != kb_id:
        raise HTTPException(409, detail="预览已失效，请重新预览。")
    try:
        src = await sources.create_source(kb_id, item[2])
    except (IntegrityError, ValueError) as ex:
        raise HTTPException(409, detail="来源重复或知识库已变化。") from ex
    sources.launch(src)
    return Result.ok(info="已启用订阅。")


@router.post(
    "/knowledge/bases/{kb_id}/sources/{source_id}/control",
    dependencies=[authentication()],
    response_model=Result,
)
async def control_source(kb_id: int, source_id: int, payload: SourceAction) -> Result:
    from zhenxun.builtin_plugins.ai_chat._kb_sources import control
    from zhenxun.models.ai_knowledge_source import AIKnowledgeSource

    src = await AIKnowledgeSource.get_or_none(id=source_id, kb_id=kb_id)
    if not src:
        raise HTTPException(404, detail="来源不存在。")
    try:
        await control(src, payload.action, payload.revision)
    except ValueError as ex:
        raise HTTPException(409, detail=str(ex)) from ex
    return Result.ok(
        info="已撤销并移除该来源资料。"
        if payload.action == "revoke"
        else "已更新来源调度。"
    )
