from tortoise import fields

from zhenxun.services.db_context import Model


class AIKnowledgeSource(Model):
    """一个知识库获准同步的范围；暂停保留资料，撤销移除资料。"""

    id = fields.IntField(pk=True)
    kb_id = fields.IntField(db_index=True)
    key = fields.CharField(64)
    kind = fields.CharField(16)
    name = fields.CharField(128)
    location = fields.TextField()
    scope = fields.TextField()
    options = fields.JSONField(default=dict)
    enabled = fields.BooleanField(default=True)
    revision = fields.IntField(default=1)
    due = fields.BigIntField(default=0, db_index=True)
    verified = fields.BigIntField(default=0)
    error = fields.CharField(255, default="")
    snapshot_at = fields.BigIntField(default=0)
    blocked_until = fields.BigIntField(default=0)
    lease = fields.CharField(32, default="")
    lease_until = fields.BigIntField(default=0)
    budget_day = fields.IntField(default=0)
    used_chars = fields.IntField(default=0)
    snapshot = fields.JSONField(default=list)

    class Meta:
        table = "ai_knowledge_source"
        unique_together = (("kb_id", "key"),)


class AIKnowledgeEntry(Model):
    """稳定来源标识与当前已发布文档；目录候选不产生检索分块。"""

    id = fields.IntField(pk=True)
    kb_id = fields.IntField(db_index=True)
    source_id = fields.IntField(db_index=True)
    key = fields.CharField(64)
    location = fields.TextField()
    title = fields.CharField(255)
    depth = fields.IntField(default=0)
    doc_id = fields.IntField(null=True, db_index=True)
    digest = fields.CharField(64, default="")
    etag = fields.CharField(255, default="")
    modified = fields.CharField(128, default="")
    verified = fields.BigIntField(default=0)
    due = fields.BigIntField(default=0)
    priority = fields.BooleanField(default=False)
    error = fields.CharField(255, default="")
    options = fields.JSONField(default=dict)

    class Meta:
        table = "ai_knowledge_entry"
        unique_together = (("kb_id", "source_id", "key"),)
        indexes = (("source_id", "due"),)


class AIKnowledgeUpload(Model):
    """手工上传的内容指纹与重试解析选项。"""

    id = fields.IntField(pk=True)
    kb_id = fields.IntField(db_index=True)
    doc_id = fields.IntField(unique=True)
    key = fields.CharField(64)
    extract_images = fields.BooleanField(default=False)

    class Meta:
        table = "ai_knowledge_upload"
        unique_together = (("kb_id", "key"),)
