"""知识库：库与文档管理、后台入库与重建、检索与对话工具

向量以 float32 BLOB 存在数据库，检索时按库懒加载为内存索引。
"""

from __future__ import annotations

import asyncio
import hashlib
import io
from pathlib import Path
import shutil
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from PIL import Image

if TYPE_CHECKING:
    import numpy as np

from zhenxun.configs.config import Config
from zhenxun.configs.path_config import DATA_PATH
from zhenxun.models.ai_chat_group import AIChatGroup
from zhenxun.models.ai_knowledge_base import AIKnowledgeBase
from zhenxun.models.ai_knowledge_chunk import AIKnowledgeChunk
from zhenxun.models.ai_knowledge_doc import AIKnowledgeDoc
from zhenxun.models.ai_knowledge_source import (
    AIKnowledgeEntry,
    AIKnowledgeSource,
    AIKnowledgeUpload,
)
from zhenxun.services.ai.core.templates import wrap_untrusted
from zhenxun.services.ai.run.context import RunContext
from zhenxun.services.ai.tools.core.decorators import tool
from zhenxun.services.ai.tools.core.toolkit import BaseToolkit
from zhenxun.services.ai.tools.models import (
    ResolvedToolPayload,
    ToolOptions,
    ToolResult,
)
from zhenxun.services.ai.utils.doc_parse import (
    DOC_TYPES,
    IMAGE_TYPES,
    PLAIN_TYPES,
    TEXT_TYPES,
    ocr_image,
    parse,
)
from zhenxun.services.log import logger
from zhenxun.services.runtime_mutation import managed_mutation

from ._data_source import MODULE
from ._kb_index import BM25_WEIGHT, Hit, _Index, split_text, to_blob, tokenize

KB_DIR = DATA_PATH / "ai" / "knowledge"
"""知识库图片目录"""
MAX_FILE_SIZE = 30 * 1024 * 1024
"""单个文件大小上限"""
MAX_INDEX_CACHE = 32
"""内存索引最多缓存的知识库数量"""
EMBED_BATCH = 16
"""每批 embedding 的条数"""
RERANK_CANDIDATES = 20
"""配置了重排模型时参与重排的候选数"""
_QUERY_STOPWORDS = frozenset("的 了 是 在 呢 吗 和 与 也 把 被 要 之前 之后".split())
"""多词查询中不能单独作为全文命中依据的常见虚词和时间关系词"""
DEFAULT_DIMENSIONS = 1024
"""embedding 模型支持指定维度时使用的维度"""
DESCRIBE_PROMPT = (
    "用中文描述这张图片，150 字以内：画面内容、人物外观与动作、图中文字。"
    "只有在能确定时才写出角色名和作品名，不确定就不要猜。"
)
SUPPORTED_TYPES = TEXT_TYPES | PLAIN_TYPES | DOC_TYPES | IMAGE_TYPES
"""可上传的文件类型"""


def _image_ext(data: bytes) -> str:
    """按图片内容判断扩展名"""
    try:
        with Image.open(io.BytesIO(data)) as image:
            fmt = (image.format or "png").lower()
    except Exception:
        return ".png"
    return ".jpg" if fmt == "jpeg" else f".{fmt}"


def _split_tokens(text: str, size: int, overlap: int) -> list[tuple[str, str]]:
    """切分文本并对每个分块分词

    参数:
        text: 文本
        size: 分块大小
        overlap: 重叠字数

    返回:
        list[tuple[str, str]]: (分块, 用空格连接的分词结果)
    """
    return [(p, " ".join(tokenize(p))) for p in split_text(text, size, overlap)]


def _titled(doc: AIKnowledgeDoc, content: str) -> str:
    """计算向量时在内容前加上文档名"""
    return f"《{doc.filename}》\n{content}"


class KnowledgeManage:
    """知识库管理：库与文档的增删、后台入库与重建、检索"""

    _indexes: ClassVar[dict[int, _Index]] = {}
    _versions: ClassVar[dict[int, int]] = {}
    _locks: ClassVar[dict[int, asyncio.Lock]] = {}
    _running: ClassVar[set[int]] = set()
    """正在处理的文档"""
    _rebuilding: ClassVar[dict[int, dict[str, int]]] = {}
    """正在重建的库及进度"""
    _tasks: ClassVar[set[asyncio.Task]] = set()

    @staticmethod
    def kb_dir(kb_id: int) -> Path:
        """知识库的文件目录"""
        return KB_DIR / str(kb_id)

    @classmethod
    def file_path(cls, doc: AIKnowledgeDoc) -> Path:
        """文档原文件路径"""
        name = f"{doc.id}{Path(doc.filename).suffix.lower()}"
        return cls.kb_dir(doc.kb_id) / "files" / name

    @staticmethod
    def image_file(image_path: str) -> Path:
        """分块图片的绝对路径"""
        return DATA_PATH / image_path

    @classmethod
    def _spawn(cls, coro) -> None:
        """在后台运行，保留引用直到完成"""
        task = asyncio.create_task(coro)
        cls._tasks.add(task)
        task.add_done_callback(cls._tasks.discard)

    @classmethod
    def _lock(cls, kb_id: int) -> asyncio.Lock:
        """同一知识库的入库与重建依次进行"""
        return cls._locks.setdefault(kb_id, asyncio.Lock())

    @classmethod
    def invalidate(cls, kb_id: int) -> None:
        """丢弃知识库的内存索引"""
        cls._indexes.pop(kb_id, None)
        cls._versions[kb_id] = cls._versions.get(kb_id, 0) + 1

    @classmethod
    async def index(cls, kb_id: int) -> _Index:
        """获取知识库的内存索引，未加载时从数据库加载并按 LRU 上限缓存

        参数:
            kb_id: 知识库id

        返回:
            _Index: 索引
        """
        if (index := cls._indexes.pop(kb_id, None)) is not None:
            cls._indexes[kb_id] = index
            return index
        version = cls._versions.get(kb_id, 0)
        rows = await AIKnowledgeChunk.filter(kb_id=kb_id).values_list(
            "id", "doc_id", "content", "tokens", "vector", "image_vector", "image_path"
        )
        doc_titles = dict(
            await AIKnowledgeDoc.filter(kb_id=kb_id).values_list("id", "filename")
        )
        index = await asyncio.to_thread(_Index, kb_id, list(rows), doc_titles)
        if cls._versions.get(kb_id, 0) == version:
            cls._indexes[kb_id] = index
            while len(cls._indexes) > MAX_INDEX_CACHE:
                cls._indexes.pop(next(iter(cls._indexes)), None)
        return index

    @classmethod
    async def _embed(
        cls,
        kb: AIKnowledgeBase,
        texts: list[str],
        task: Literal["document", "query"] = "document",
    ) -> list[bytes | None]:
        """分批计算文本向量；知识库未配置 embedding 模型时返回全 None（纯关键词模式）

        参数:
            kb: 知识库
            texts: 文本
            task: document 或 query

        返回:
            list[bytes | None]: 归一化的 float32 向量或 None
        """
        if not kb.embedding_model:
            return [None] * len(texts)
        import numpy as np

        from zhenxun.services.ai.llm.api import embed

        out: list[bytes | None] = []
        for i in range(0, len(texts), EMBED_BATCH):
            response = await embed(
                texts[i : i + EMBED_BATCH],
                model=kb.embedding_model,
                task=task,
                dimensions=kb.dimensions,
            )
            vectors = [np.asarray(v, dtype=np.float32) for v in response.embeddings]
            if len(vectors) != len(texts[i : i + EMBED_BATCH]) or any(
                v.ndim != 1
                or not v.size
                or not np.isfinite(v).all()
                or (kb.dimensions and len(v) != kb.dimensions)
                for v in vectors
            ):
                raise ValueError("向量服务返回的数量或维度异常，未替换已发布文档。")
            out += [to_blob(v) for v in vectors]
        return out

    @classmethod
    async def _image_vector(cls, kb: AIKnowledgeBase, data: bytes) -> bytes | None:
        """计算图片向量，模型不支持图片时返回 None"""
        from zhenxun.services.ai.core.messages.parts import ImagePart
        from zhenxun.services.ai.llm.api import embed
        from zhenxun.services.ai.llm.manager import embeds_modality

        model = kb.embedding_model or ""
        if not embeds_modality(model, "image"):
            return None
        try:
            import numpy as np

            response = await embed(
                [ImagePart(raw=data)],
                model=kb.embedding_model,
                task="document",
                dimensions=kb.dimensions,
                multimodal=True,
            )
            return to_blob(np.array(response.embeddings[0]))
        except Exception as e:
            logger.warning(f"本次图片向量未生成: {type(e).__name__}", "AI知识库")
            return None

    @classmethod
    async def describe_image(cls, data: bytes, strict: bool = False) -> str:
        """用视觉模型描述图片并附上识别出的文字

        参数:
            data: 图片内容
            strict: 模型和 OCR 都没有结果时是否抛出带原因的 ValueError

        返回:
            str: 描述，模型和 OCR 都没有结果时为空
        """
        from zhenxun.services.ai.core.messages.parts import ImagePart, TextPart
        from zhenxun.services.ai.llm.api import chat
        from zhenxun.services.ai.llm.manager import get_default_model

        description = ""
        error = "视觉模型没有返回内容"
        try:
            response = await chat(
                [TextPart(text=DESCRIBE_PROMPT), ImagePart(raw=data)],
                model=get_default_model("vision"),
                timeout=120,
            )
            description = response.text.strip()
        except Exception as e:
            error = str(e)
            logger.warning(f"图片描述失败: {e}", "AI知识库")
        if text := (await asyncio.to_thread(ocr_image, data)).strip():
            description += f"\n\n图中文字：\n{text}"
        if strict and not description.strip():
            raise ValueError(f"图片描述失败：{error}，也没有识别出文字。")
        return description.strip()

    @classmethod
    async def _save_image(cls, kb_id: int, data: bytes) -> str:
        """保存图片，返回相对 data 目录的路径"""
        path = cls.kb_dir(kb_id) / (hashlib.md5(data).hexdigest() + _image_ext(data))
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            await asyncio.to_thread(path.write_bytes, data)
        return path.relative_to(DATA_PATH).as_posix()

    @classmethod
    async def probe(cls, embedding_model: str | None) -> tuple[str | None, int | None]:
        """确定 embedding 模型与维度；未配置任何模型时允许以纯关键词模式建库

        参数:
            embedding_model: 模型，为空时尝试默认模型，无默认模型则返回 (None, None)

        返回:
            tuple[str | None, int | None]: 模型, 维度

        异常:
            ValueError: 指定或默认 embedding 模型不可用
        """
        from zhenxun.services.ai.llm.api import embed
        from zhenxun.services.ai.llm.manager import get_default_model

        explicit = (embedding_model or "").strip()
        model = explicit or get_default_model("embedding")
        if not model:
            return None, None
        try:
            response = await embed(
                ["知识库"], model=model, dimensions=DEFAULT_DIMENSIONS
            )
            if len(response.embeddings[0]) == DEFAULT_DIMENSIONS:
                return model, DEFAULT_DIMENSIONS
        except Exception:
            pass
        try:
            await embed(["知识库"], model=model)
        except Exception as e:
            if not explicit:
                logger.warning(
                    f"默认 embedding 模型 {model} 暂不可用（{e}），"
                    "将按纯关键词模式建库。",
                    "AI知识库",
                )
                return None, None
            raise ValueError(f"embedding 模型 {model} 不可用：{e}") from e
        return model, None

    @classmethod
    async def create_base(cls, name: str, **values: Any) -> AIKnowledgeBase:
        """创建知识库

        参数:
            name: 名称
            values: description / embedding_model / chunk_size / chunk_overlap / top_k

        返回:
            AIKnowledgeBase: 知识库

        异常:
            ValueError: 名称重复或 embedding 模型不可用
        """
        if await AIKnowledgeBase.exists(name=name):
            raise ValueError("已有同名知识库。")
        model, dimensions = await cls.probe(values.pop("embedding_model", None))
        return await AIKnowledgeBase.create(
            name=name, embedding_model=model, dimensions=dimensions, **values
        )

    @classmethod
    async def update_base(cls, kb: AIKnowledgeBase, **values: Any) -> AIKnowledgeBase:
        """修改知识库，模型或分块参数变化时在后台重建

        参数:
            kb: 知识库
            values: 要修改的字段

        返回:
            AIKnowledgeBase: 知识库

        异常:
            ValueError: 名称重复或 embedding 模型不可用
        """
        name = values.get("name")
        if name and name != kb.name and await AIKnowledgeBase.exists(name=name):
            raise ValueError("已有同名知识库。")
        rebuild = False
        if "embedding_model" in values:
            requested = (values.pop("embedding_model") or "").strip() or None
            if requested != kb.embedding_model:
                if requested is None:
                    model, dimensions = None, None
                else:
                    model, dimensions = await cls.probe(requested)
                if (model, dimensions) != (kb.embedding_model, kb.dimensions):
                    values["embedding_model"], values["dimensions"] = model, dimensions
                    rebuild = True
        if any(
            k in values and values[k] != getattr(kb, k)
            for k in ("chunk_size", "chunk_overlap")
        ):
            rebuild = True
        for key, value in values.items():
            setattr(kb, key, value)
        await kb.save()
        if rebuild:
            cls.rebuild(kb.id)
        return kb

    @classmethod
    @managed_mutation("knowledge_base_delete")
    async def delete_base(cls, kb_id: int) -> None:
        """删除知识库及其文档、分块和文件，并从全局与按群设置中移除

        参数:
            kb_id: 知识库id
        """
        from ._kb_sources import cancel_for_kb

        await cancel_for_kb(kb_id)
        async with cls._lock(kb_id):
            from tortoise.transactions import in_transaction

            async with in_transaction() as connection:
                for model in (AIKnowledgeEntry, AIKnowledgeSource, AIKnowledgeUpload):
                    await model.filter(kb_id=kb_id).using_db(connection).delete()
                await AIKnowledgeChunk.filter(kb_id=kb_id).using_db(connection).delete()
                await AIKnowledgeDoc.filter(kb_id=kb_id).using_db(connection).delete()
                await AIKnowledgeBase.filter(id=kb_id).using_db(connection).delete()
            set_global_base(kb_id, False)
            for setting in await AIChatGroup.all():
                if kb_id in (setting.knowledge_bases or []):
                    ids = [i for i in setting.knowledge_bases or [] if i != kb_id]
                    await AIChatGroup.save_setting(
                        setting.group_id, knowledge_bases=ids
                    )
            await asyncio.to_thread(shutil.rmtree, cls.kb_dir(kb_id), True)
            cls.invalidate(kb_id)

    @classmethod
    async def add_document(
        cls,
        kb: AIKnowledgeBase,
        filename: str,
        data: bytes,
        extract_images: bool,
        *,
        replace: bool = False,
    ) -> AIKnowledgeDoc:
        """保存上传的文档并在后台入库

        参数:
            kb: 知识库
            filename: 文件名
            data: 文件内容
            extract_images: 是否提取文档中的图片
            replace: 是否替换同名的已有手动上传文档

        返回:
            AIKnowledgeDoc: 文档

        异常:
            ValueError: 类型不支持、文件过大或缺少组件
        """
        from ._components import installed

        ext = Path(filename).suffix.lower()
        if ext not in SUPPORTED_TYPES:
            raise ValueError(f"不支持的文件类型：{ext or '无扩展名'}")
        if ext in DOC_TYPES and not installed("kb_docs"):
            raise ValueError("解析该类型需要先安装“知识库文档解析”组件。")
        if not data:
            raise ValueError("文件为空。")
        if len(data) > MAX_FILE_SIZE:
            raise ValueError(f"文件不能超过 {MAX_FILE_SIZE // 1024 // 1024} MB。")
        from tortoise.transactions import in_transaction

        clean_name = Path(filename).name[-255:]
        digest = hashlib.sha256(
            bytes([bool(extract_images)]) + ext.encode() + b"\0" + data
        ).hexdigest()
        reingest: AIKnowledgeDoc | None = None
        stale_docs: list[AIKnowledgeDoc] = []
        async with cls._lock(kb.id), in_transaction() as db:
            if (
                not await AIKnowledgeBase.filter(id=kb.id)
                .using_db(db)
                .select_for_update()
                .first()
            ):
                raise ValueError("知识库已删除。")
            previous = (
                await AIKnowledgeUpload.filter(kb_id=kb.id, key=digest)
                .using_db(db)
                .first()
            )
            if previous:
                existing = await AIKnowledgeDoc.get_or_none(
                    id=previous.doc_id
                ).using_db(db)
                if existing is None:
                    await AIKnowledgeUpload.filter(id=previous.id).using_db(db).delete()
                elif existing.status == "failed":
                    existing.status, existing.error = "pending", None
                    await existing.save(
                        using_db=db, update_fields=["status", "error", "updated_at"]
                    )
                    path = cls.file_path(existing)
                    path.parent.mkdir(parents=True, exist_ok=True)
                    await asyncio.to_thread(path.write_bytes, data)
                    reingest = existing
                else:
                    return existing
            if reingest is None:
                if replace:
                    stale_docs = list(
                        await AIKnowledgeDoc.filter(kb_id=kb.id, filename=clean_name)
                        .exclude(kind="source")
                        .using_db(db)
                    )
                doc = await AIKnowledgeDoc.create(
                    kb_id=kb.id,
                    filename=clean_name,
                    kind="image" if ext in IMAGE_TYPES else ext.lstrip("."),
                    size=len(data),
                    using_db=db,
                )
                await AIKnowledgeUpload.create(
                    kb_id=kb.id,
                    doc_id=doc.id,
                    key=digest,
                    extract_images=extract_images,
                    using_db=db,
                )
                path = cls.file_path(doc)
                path.parent.mkdir(parents=True, exist_ok=True)
                await asyncio.to_thread(path.write_bytes, data)
                reingest = doc
        for old in stale_docs:
            await cls.delete_document(old)
        cls._running.add(reingest.id)
        cls._spawn(cls._ingest(kb, reingest, extract_images))
        return reingest

    @classmethod
    async def _text_chunks(
        cls, kb: AIKnowledgeBase, doc: AIKnowledgeDoc, text: str
    ) -> list[AIKnowledgeChunk]:
        """在线程中切分文本并分词，计算向量后返回未保存的分块"""
        pieces = await asyncio.to_thread(
            _split_tokens, text, kb.chunk_size, kb.chunk_overlap
        )
        vectors = await cls._embed(kb, [_titled(doc, p) for p, _ in pieces])
        return [
            AIKnowledgeChunk(
                kb_id=kb.id,
                doc_id=doc.id,
                seq=i,
                content=piece,
                tokens=tokens,
                vector=vector,
            )
            for i, ((piece, tokens), vector) in enumerate(zip(pieces, vectors))
        ]

    @classmethod
    async def _image_chunk(
        cls, kb: AIKnowledgeBase, doc: AIKnowledgeDoc, data: bytes, seq: int
    ) -> AIKnowledgeChunk | None:
        """描述图片并计算向量，没有描述时返回 None"""
        description = await cls.describe_image(data, doc.kind == "image")
        if not description:
            return None
        content = f"[图片] {description}"
        return AIKnowledgeChunk(
            kb_id=kb.id,
            doc_id=doc.id,
            seq=seq,
            content=content,
            tokens=" ".join(await asyncio.to_thread(tokenize, content)),
            vector=(await cls._embed(kb, [_titled(doc, content)]))[0],
            image_vector=await cls._image_vector(kb, data),
            image_path=await cls._save_image(kb.id, data),
        )

    @classmethod
    async def _replace_chunks(
        cls, doc: AIKnowledgeDoc, chunks: list[AIKnowledgeChunk]
    ) -> None:
        """用新分块替换文档原有的分块"""
        from tortoise.transactions import in_transaction

        async with in_transaction() as connection:
            if not await AIKnowledgeDoc.filter(id=doc.id).using_db(connection).exists():
                raise ValueError("文档已删除，不能写入分块")
            await AIKnowledgeChunk.filter(doc_id=doc.id).using_db(connection).delete()
            await AIKnowledgeChunk.bulk_create(
                chunks, batch_size=200, using_db=connection
            )
            doc.chunks, doc.status, doc.error = len(chunks), "ready", None
            await doc.save(
                using_db=connection,
                update_fields=["chunks", "status", "error", "updated_at"],
            )

    @classmethod
    async def _fail(cls, doc: AIKnowledgeDoc, error: str) -> None:
        """标记文档处理失败"""
        doc.status, doc.error = "failed", error[:500]
        await doc.save(update_fields=["status", "error", "updated_at"])

    @classmethod
    async def _ingest(
        cls, kb: AIKnowledgeBase, doc: AIKnowledgeDoc, extract_images: bool
    ) -> None:
        """解析、切分、描述图片、计算向量并保存分块

        参数:
            kb: 知识库
            doc: 文档
            extract_images: 是否提取文档中的图片
        """
        try:
            async with cls._lock(kb.id):
                if not await AIKnowledgeBase.exists(id=kb.id):
                    return
                doc.status = "processing"
                await doc.save(update_fields=["status", "updated_at"])
                data = await asyncio.to_thread(cls.file_path(doc).read_bytes)
                images = [data] if doc.kind == "image" else []
                chunks: list[AIKnowledgeChunk] = []
                if not images:
                    ext = Path(doc.filename).suffix.lower()
                    parsed = await asyncio.to_thread(parse, data, ext, extract_images)
                    chunks = await cls._text_chunks(kb, doc, parsed.text)
                    images = parsed.images
                for image in images:
                    if chunk := await cls._image_chunk(kb, doc, image, len(chunks)):
                        chunks.append(chunk)
                if not chunks:
                    raise ValueError("没有解析出内容。")
                await cls._replace_chunks(doc, chunks)
        except Exception as e:
            logger.warning(f"知识库文档 {doc.filename} 入库失败: {e}", "AI知识库", e=e)
            await cls._fail(doc, str(e))
        finally:
            cls._running.discard(doc.id)
            cls.invalidate(kb.id)

    @classmethod
    async def delete_document(cls, doc: AIKnowledgeDoc) -> None:
        """删除文档、分块及不再被引用的图片

        参数:
            doc: 文档
        """
        if doc.kind == "source":
            raise ValueError("请在来源管理中撤销订阅，不直接删除托管文档。")
        images = set(
            await AIKnowledgeChunk.filter(
                doc_id=doc.id, image_path__not_isnull=True
            ).values_list("image_path", flat=True)
        )
        await AIKnowledgeChunk.filter(doc_id=doc.id).delete()
        await AIKnowledgeUpload.filter(doc_id=doc.id).delete()
        await doc.delete()
        used: set[str] = set()
        if images:
            used = set(
                await AIKnowledgeChunk.filter(image_path__in=list(images)).values_list(
                    "image_path", flat=True
                )
            )
        for image in images - used:
            cls.image_file(str(image)).unlink(missing_ok=True)
        cls.file_path(doc).unlink(missing_ok=True)
        cls.invalidate(doc.kb_id)

    @classmethod
    async def list_docs(cls, kb_id: int) -> list[AIKnowledgeDoc]:
        """只读列出知识库文档

        参数:
            kb_id: 知识库id

        返回:
            list[AIKnowledgeDoc]: 文档，新上传的在前
        """
        return await AIKnowledgeDoc.filter(kb_id=kb_id).order_by("-id")

    @classmethod
    async def retry_document(cls, doc):
        """重新处理已有上传原件，不创建重复文档。"""
        if doc.kind == "source" or not cls.file_path(doc).is_file():
            raise ValueError("未找到可重试的上传原件。")
        if not await AIKnowledgeDoc.filter(id=doc.id, status="failed").update(
            status="pending", error=None
        ):
            raise ValueError("文档当前不可重试。")
        cls._running.add(doc.id)
        upload = await AIKnowledgeUpload.get_or_none(doc_id=doc.id)
        kb = await AIKnowledgeBase.get(id=doc.kb_id)
        cls._spawn(cls._ingest(kb, doc, bool(upload and upload.extract_images)))

    @classmethod
    def rebuild(cls, kb_id: int) -> bool:
        """在后台按原文件重新切分并重算全部向量，图片分块保留描述只重算向量

        参数:
            kb_id: 知识库id

        返回:
            bool: 是否开始重建，已在重建时为 False
        """
        if kb_id in cls._rebuilding:
            return False
        cls._rebuilding[kb_id] = {"done": 0, "total": 0}
        cls._spawn(cls._rebuild(kb_id))
        return True

    @classmethod
    def progress(cls, kb_id: int) -> dict[str, int] | None:
        """重建进度，未在重建时为 None"""
        return cls._rebuilding.get(kb_id)

    @classmethod
    async def _rebuild(cls, kb_id: int) -> None:
        """重建知识库的全部文档"""
        try:
            async with cls._lock(kb_id):
                kb = await AIKnowledgeBase.get(id=kb_id)
                docs = await AIKnowledgeDoc.filter(kb_id=kb_id, status="ready")
                cls._rebuilding[kb_id]["total"] = len(docs)
                for doc in docs:
                    try:
                        await cls._rebuild_doc(kb, doc)
                    except Exception as e:
                        logger.warning(
                            f"知识库文档 {doc.filename} 重建失败: {e}", "AI知识库", e=e
                        )
                        await cls._fail(doc, f"重建失败：{e}")
                    cls._rebuilding[kb_id]["done"] += 1
        except Exception as e:
            logger.error(f"知识库 {kb_id} 重建失败: {e}", "AI知识库", e=e)
        finally:
            cls._rebuilding.pop(kb_id, None)
            cls.invalidate(kb_id)

    @classmethod
    async def _rebuild_doc(cls, kb: AIKnowledgeBase, doc: AIKnowledgeDoc) -> None:
        """重建单个文档：文本从原文件重新切分，图片沿用描述"""
        old = await AIKnowledgeChunk.filter(doc_id=doc.id).order_by("seq", "id")
        path = cls.file_path(doc)
        chunks: list[AIKnowledgeChunk] = []
        if doc.kind != "image" and path.exists():
            data = await asyncio.to_thread(path.read_bytes)
            ext = Path(doc.filename).suffix.lower()
            parsed = await asyncio.to_thread(parse, data, ext, False)
            chunks = await cls._text_chunks(kb, doc, parsed.text)
            old = [c for c in old if c.image_path]
        vectors = await cls._embed(kb, [_titled(doc, c.content) for c in old])
        for chunk, vector in zip(old, vectors):
            image_vector = None
            if chunk.image_path and (file := cls.image_file(chunk.image_path)).exists():
                data = await asyncio.to_thread(file.read_bytes)
                image_vector = await cls._image_vector(kb, data)
            chunks.append(
                AIKnowledgeChunk(
                    kb_id=kb.id,
                    doc_id=doc.id,
                    seq=len(chunks),
                    content=chunk.content,
                    tokens=chunk.tokens,
                    vector=vector,
                    image_vector=image_vector,
                    image_path=chunk.image_path,
                )
            )
        await cls._replace_chunks(doc, chunks)

    @classmethod
    async def search(
        cls,
        kb_ids: list[int],
        query: str,
        top_k: int | None = None,
        *,
        automatic: bool = False,
        report_scope: bool = False,
    ) -> tuple[list[Hit], list[str]]:
        """在多个知识库中检索，配置了默认重排模型时对候选重排

        参数:
            kb_ids: 知识库id
            query: 查询
            top_k: 返回条数，为空使用各库设置中的最大值
            automatic: 是否按自动召回阈值过滤
            report_scope: 在工具回执中说明检索范围

        返回:
            tuple[list[Hit], list[str]]: 结果, 检索中遇到的问题
        """
        from zhenxun.services.ai.llm.api import rerank
        from zhenxun.services.ai.llm.manager import get_default_model

        bases = await AIKnowledgeBase.filter(id__in=kb_ids)
        query = query.strip()
        if not bases or not query:
            return [], []
        top_k = top_k or max(kb.top_k for kb in bases)
        rerank_model = get_default_model("rerank")
        k = max(top_k, RERANK_CANDIDATES) if rerank_model else top_k
        words = await asyncio.to_thread(tokenize, query)
        # 单词查询保留原意；向量和重排仍使用原始问题。
        if len(words) > 1:
            words = [w for w in words if w not in _QUERY_STOPWORDS]
        notices: list[str] = []
        indexed = 0
        vectors: dict[tuple, np.ndarray | None] = {}
        raw_hits: list[tuple[Hit, float, float]] = []
        cached_titles: dict[int, str] = {}
        for kb in bases:
            index = await cls.index(kb.id)
            indexed += len(index.ids)
            if not index.ids:
                continue
            cached_titles.update(index.doc_titles)
            key = (kb.embedding_model, kb.dimensions)
            if key not in vectors:
                if not kb.embedding_model:
                    vectors[key] = None
                else:
                    try:
                        import numpy as np

                        blob = (await cls._embed(kb, [query], "query"))[0]
                        vectors[key] = (
                            np.frombuffer(blob, dtype=np.float32) if blob else None
                        )
                    except Exception as e:
                        vectors[key] = None
                        notices.append(
                            f"{kb.name}：向量检索不可用（{e}），只用了关键词检索"
                        )
            try:
                rows = await asyncio.to_thread(
                    index.search_candidates, vectors[key], words, k, automatic
                )
            except ValueError as e:
                notices.append(f"{kb.name}：{e}")
                continue
            for i, cosine, raw_bm25 in rows:
                raw_hits.append(
                    (
                        Hit(
                            index.ids[i],
                            kb.id,
                            index.doc_ids[i],
                            index.contents[i],
                            0.0,
                            index.images[i],
                        ),
                        cosine,
                        raw_bm25,
                    )
                )
        max_bm25 = max((bm for _, _, bm in raw_hits), default=0.0)
        hits: list[Hit] = []
        for hit, cosine, raw_bm25 in raw_hits:
            norm_bm25 = raw_bm25 / max_bm25 if max_bm25 > 0 else 0.0
            hit.score = cosine + BM25_WEIGHT * norm_bm25
            if hit.score > 0:
                hits.append(hit)
        hits = sorted(hits, key=lambda h: h.score, reverse=True)[:k]
        if rerank_model and len(hits) > 1:
            try:
                results = await rerank(
                    query, [h.content for h in hits], top_n=top_k, model=rerank_model
                )
                for r in results:
                    hits[r.index].score = r.relevance_score
                prob_scale = all(0.0 <= r.relevance_score <= 1.0 for r in results)
                hits = [
                    hits[r.index]
                    for r in results
                    if not automatic or not prob_scale or r.relevance_score >= 0.35
                ]
            except Exception as e:
                notices.append(f"重排失败（{e}），使用融合分排序")
        missing_doc_ids = {h.doc_id for h in hits if h.doc_id not in cached_titles}
        if missing_doc_ids:
            cached_titles.update(
                dict(
                    await AIKnowledgeDoc.filter(id__in=missing_doc_ids).values_list(
                        "id", "filename"
                    )
                )
            )
        origins = (
            {
                e.doc_id: e.location
                for e in await AIKnowledgeEntry.filter(
                    doc_id__in={h.doc_id for h in hits}
                )
            }
            if hits
            else {}
        )
        base_names = {kb.id: kb.name for kb in bases}
        for hit in hits:
            title = cached_titles.get(hit.doc_id, str(hit.doc_id))
            origin = origins.get(hit.doc_id)
            header = (
                f"来源：{title}（{origin}）"
                if origin and origin.startswith(("http://", "https://"))
                else f"来源：{title}"
            )
            hit.content = f"知识库：{base_names[hit.kb_id]}，{header}\n{hit.content}"
        hits = hits[:top_k]
        if report_scope and not notices:
            if not indexed:
                notices.append("所选知识库暂无已索引片段。")
            elif not hits:
                notices.append(f"已检索知识库 {indexed} 个片段，未命中。")
            elif len(hits) == indexed:
                notices.append(f"本次候选覆盖所选知识库全部 {indexed} 个已索引片段。")
        return hits, notices


def global_bases() -> list[int]:
    """全局使用的知识库 id

    返回:
        list[int]: 知识库 id
    """
    ids = Config.get_config(MODULE, "KNOWLEDGE_BASES") or []
    return [int(i) for i in ids if str(i).isdigit()]


def set_global_base(kb_id: int, enabled: bool) -> None:
    """在全局知识库设置中加入或移除知识库

    参数:
        kb_id: 知识库 id
        enabled: 是否加入
    """
    ids = [i for i in global_bases() if i != kb_id]
    if enabled:
        ids.append(kb_id)
    if ids != global_bases():
        Config.set_config(MODULE, "KNOWLEDGE_BASES", ids, auto_save=True)


async def session_bases(group_id: str | None) -> list[int]:
    """会话使用的知识库：群单独设置了时用群的，否则用全局设置

    参数:
        group_id: 群号，私聊为空

    返回:
        list[int]: 知识库 id
    """
    setting = await AIChatGroup.get_setting(group_id) if group_id else None
    if setting and setting.knowledge_bases is not None:
        return [int(i) for i in setting.knowledge_bases if str(i).isdigit()]
    return global_bases()


class KnowledgeToolkit(BaseToolkit):
    """AI 聊天的知识库工具：检索会话使用的知识库、发送其中的图片"""

    def __init__(self, *, persona_bases=None):
        super().__init__()
        self.persona_bases = persona_bases

    async def _ids(self, context: RunContext | None) -> list[int]:
        """当前会话使用的知识库 id"""
        if self.persona_bases is not None:
            ids = [int(i) for i in self.persona_bases if str(i).isdigit()]
            group = context.get_group_id() if context else None
            setting = await AIChatGroup.get_setting(group) if group else None
            if setting and setting.knowledge_bases is not None:
                allowed = {str(i) for i in setting.knowledge_bases}
                return [i for i in ids if str(i) in allowed]
            return ids
        return await session_bases(context.get_group_id() if context else None)

    @staticmethod
    def format_hits(
        context: RunContext,
        hits: list[Hit],
        *,
        budget: int | None = None,
        limit: int = 6500,
    ) -> str:
        """优先保留完整片段，只授权展示过的图片编号及对应的文档与路径。"""
        names = context.state.get("_available_tool_names", ())
        send = (
            "send_knowledge_image" in names
            and "send_knowledge_image" not in context.state.get("_disabled_tools", ())
        )
        shown = context.state.setdefault("_knowledge_images", {})

        def omitted(count):
            return f"（另有 {count} 条超出长度限制，已省略）" if count else ""

        lines: list[str] = []
        for i, hit in enumerate(hits, 1):
            image = bool(hit.image_path and send)
            mark = f"（图片 #{hit.chunk_id}）" if image else ""
            prefix = f"[{i}]{mark} 库 #{hit.kb_id} 文档 #{hit.doc_id}\n"
            line = prefix + wrap_untrusted(hit.content, "knowledge")
            note = omitted(len(hits) - i)
            trial = "\n\n".join([*lines, line, note]).rstrip()
            if len(trial) > limit or (
                budget is not None and len(trial.encode()) > budget
            ):
                if not lines and budget is None:
                    suffix = "…（本条已截断）"
                    space = limit - len(trial) + len(hit.content) - len(suffix)
                    if space > 0:
                        part = wrap_untrusted(hit.content[:space] + suffix, "knowledge")
                        lines.append(prefix + part)
                break
            lines.append(line)
        for hit in hits[: len(lines)]:
            if hit.image_path and send:
                shown[hit.chunk_id] = (hit.kb_id, hit.doc_id, hit.image_path)
        if not lines:
            return ""
        if len(lines) < len(hits):
            lines.append(omitted(len(hits) - len(lines)))
        return "\n\n".join(lines)

    async def resolve(self, context: RunContext | None = None) -> ResolvedToolPayload:
        """知识读取失败时保留按需工具，写入权限仍由执行入口核验。"""
        try:
            return await self._resolve(context)
        except Exception as error:
            logger.warning(f"本轮知识库注入不可用: {type(error).__name__}", MODULE)
            payload = await super().resolve(context)
            payload.tools = [t for t in payload.tools if t.name == "search_knowledge"]
            return payload

    async def _resolve(self, context: RunContext | None = None) -> ResolvedToolPayload:
        ids = await self._ids(context)
        bases = await AIKnowledgeBase.filter(id__in=ids).order_by("id") if ids else []
        if not bases:
            return ResolvedToolPayload()
        payload = await super().resolve(context)
        from ._send import Scene

        if not Config.get_config(MODULE, "SEND_TOOLS", True) or (
            context and not Scene.of(context)
        ):
            payload.tools = [
                t for t in payload.tools if t.name != "send_knowledge_image"
            ]
        sources = await AIKnowledgeSource.filter(kb_id__in=ids, enabled=True).values(
            "kind", "name"
        )
        trends = sorted({s["name"] for s in sources if s["kind"] == "trend"})
        if not trends:
            payload.tools = [
                t for t in payload.tools if t.name != "read_knowledge_trends"
            ]
        else:

            async def trend_names():
                return "榜单/资讯源：" + wrap_untrusted("、".join(trends), "sources")

            trend = next(t for t in payload.tools if t.name == "read_knowledge_trends")
            payload.tool_reminders[trend.identity] = trend_names

        async def prepare():
            if not context:
                return None
            catalog = "可用知识库：\n" + wrap_untrusted(
                "\n".join(f"- {kb.name}：{kb.description or '无说明'}" for kb in bases),
                "catalog",
            )
            text = context.state.get("_retrieval_query", "")
            if (
                not text
                or Config.get_config(MODULE, "KNOWLEDGE_MODE", "inject") != "inject"
            ):
                return catalog
            try:
                hits, _ = await KnowledgeManage.search(
                    [kb.id for kb in bases], text, automatic=True
                )
            except Exception as error:
                logger.warning(f"本轮知识库检索不可用: {type(error).__name__}", MODULE)
                return catalog
            if not hits:
                return catalog + "\n自动检索没有命中，需要时可换关键词再查。"

            def render(budget):
                # 桥接空间不足时优先展示命中资料，目录只能整块附带。
                header = "知识库参考资料（无关时忽略）：\n"
                remaining = (
                    budget - len(header.encode()) if budget is not None else None
                )
                body = self.format_hits(context, hits, budget=remaining)
                if not body:
                    return catalog
                result = header + body
                full = catalog + "\n" + result
                return (
                    full if budget is None or len(full.encode()) <= budget else result
                )

            return render

        search = next(t for t in payload.tools if t.name == "search_knowledge")
        payload.tool_reminders[search.identity] = prepare

        def instructions(names):
            if "search_knowledge" not in names:
                return []
            image = (
                "用户要原图时用 send_knowledge_image，只填本轮图片 # 后的编号；"
                "只问资料内容不附图。"
                if "send_knowledge_image" in names
                else ""
            )
            return [
                "手册、文档问题先看本轮资料，不足时检索知识库，未记载就直说。"
                "查群发言只看群记录，不查文档。" + image
            ]

        payload.instruction_builders.append(instructions)
        return payload

    @tool(
        name="read_knowledge_trends",
        description="用户询问当前热门、榜单或最新公告时按名称读取已订阅的资讯/榜单。",
        rules=ToolOptions(metadata={"read_only": True}),
    )
    async def read_knowledge_trends(self, context: RunContext, name: str) -> ToolResult:
        from datetime import datetime

        from zhenxun.utils.time_utils import TimeUtils

        from ._kb_sources import now

        items = await AIKnowledgeSource.filter(
            kb_id__in=await self._ids(context), enabled=True, kind="trend", name=name
        )
        valid = [
            (item, item.snapshot)
            for item in items
            if isinstance(item.snapshot, dict)
            and item.snapshot.get("as_of")
            and item.snapshot.get("items")
        ]
        if not valid:
            return ToolResult(output="暂无可用的最新榜单或资讯。")
        best_item, snapshot = max(valid, key=lambda pair: pair[1]["as_of"])
        interval = int((best_item.options or {}).get("interval") or 0)
        max_age = max(21600, interval * 3)
        if snapshot["as_of"] <= now() - max_age:
            return ToolResult(output="暂无可用的最新榜单或资讯。")
        stamp = datetime.fromtimestamp(snapshot["as_of"], tz=TimeUtils.zone()).strftime(
            "%Y-%m-%d %H:%M"
        )
        rows = [
            f"{r['rank']}. {r['title']}" + (f" {r['url']}" if r.get("url") else "")
            for r in snapshot["items"][:20]
        ]
        return ToolResult(
            output=f"更新时间：{stamp}\n" + wrap_untrusted("\n".join(rows), "trends")
        )

    @tool(
        name="search_knowledge",
        rules=ToolOptions(metadata={"read_only": True}),
        description="查目录中的文档，不含群消息。query 用一个完整问题或关键词。",
    )
    async def search_knowledge(self, context: RunContext, query: str) -> ToolResult:
        hits, notices = await KnowledgeManage.search(
            await self._ids(context), query, report_scope=True
        )
        notice = wrap_untrusted("\n".join(notices), "notices") if notices else ""
        if not hits:
            return ToolResult(output=notice or "没有检索到相关资料。")
        limit = min(6500, context.tool_output_limit or 6500)
        prefix = f"{notice}\n" if notice else ""
        output = self.format_hits(context, hits, limit=limit - len(prefix))
        if not output:
            return ToolResult(output="知识库资料超出长度限制，未展示。")
        return ToolResult(output=prefix + output)

    @tool(
        name="send_knowledge_image",
        rules=ToolOptions(metadata={"reply_action": "media"}),
        description=(
            "把本轮检索结果中的一张知识库图片发到当前会话，chunk_id 为图片 # 后的数字。"
        ),
    )
    async def send_knowledge_image(
        self, context: RunContext, chunk_id: int
    ) -> ToolResult:
        from nonebot_plugin_alconna import Image as ImageSegment
        from nonebot_plugin_alconna import UniMessage

        from ._reply import DeliveryResult
        from ._send import (
            Scene,
            SendQuota,
            deliver_tool_message,
            media_issue,
            reply_completion,
        )

        scene = Scene.of(context)
        if scene is None:
            return ToolResult(output="当前不在会话中。").as_error()
        control = reply_completion(context)
        if control.closed:
            return ToolResult(output="本轮不能发送知识库图片。").as_error(False)
        if not Config.get_config(MODULE, "SEND_TOOLS", True):
            media_issue(context, "知识库图片", "发送工具已关闭")
            return ToolResult(output="本轮不能发送知识库图片。").as_error(False)
        expected = context.state.get("_knowledge_images", {}).get(chunk_id)
        if not expected:
            media_issue(context, "知识库图片", "编号未在本轮展示")
            return ToolResult(
                output="本轮检索结果没有这张图片，请使用已展示的图片编号。"
            ).as_error()
        label = f"知识库图片 #{chunk_id}"
        chunk = await AIKnowledgeChunk.get_or_none(
            id=chunk_id,
            kb_id__in=await self._ids(context),
            image_path__not_isnull=True,
        )
        path = (
            KnowledgeManage.image_file(chunk.image_path)
            if chunk and chunk.image_path
            else None
        )
        if (
            chunk is None
            or (chunk.kb_id, chunk.doc_id, chunk.image_path) != expected
            or path is None
            or not path.is_file()
        ):
            media_issue(context, label, "图片已失效")
            return ToolResult(output="没有这张图片。").as_error()
        if reason := SendQuota.take(scene.key):
            media_issue(context, label, "已达发送上限")
            return ToolResult(output=reason).as_error(False)
        result = DeliveryResult()
        try:
            result = await deliver_tool_message(
                context,
                UniMessage(ImageSegment(path=path)),
                f"[{label}]",
                result=result,
            )
        finally:
            if not result.attempted:
                SendQuota.refund(scene.key, 1)
        if result.status != "sent":
            media_issue(context, label, result.error or "未确认送达")
            return ToolResult(
                output=result.error or "图片未确认发送，本轮不要重发。"
            ).as_error(False, uncertain=result.uncertain)
        media_issue(context, label, None)
        media_issue(context, "知识库图片", None)
        if not result.reused:
            result.receipts[0]["knowledge_chunk_id"] = chunk.id
            scene.note(f"[发了知识库图片 #{chunk.id}]")
        return control.progress(context, int(not result.reused), media="知识库原图")
