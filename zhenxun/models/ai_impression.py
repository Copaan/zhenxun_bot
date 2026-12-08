from tortoise import fields

from zhenxun.services.db_context import Model


class AIImpression(Model):
    id = fields.IntField(pk=True, generated=True, auto_increment=True)
    """自增id"""
    scope = fields.CharField(255, description="范围")
    """群里为 group:<群号>，私聊为 private"""
    user_id = fields.CharField(255, description="用户")
    """区分平台后的用户id，与长期记忆一致"""
    content = fields.TextField(description="印象")
    """印象正文"""
    revision = fields.IntField(default=0, description="修订号")
    """每次修改加一，整理时据此放弃被并发修改的印象"""
    source = fields.CharField(16, default="auto", description="来源")
    """auto 整理记忆时更新，webui 手动修改"""
    created_at = fields.DatetimeField(auto_now_add=True, description="创建时间")
    updated_at = fields.DatetimeField(auto_now=True, description="修改时间")

    class Meta:  # pyright: ignore [reportIncompatibleVariableOverride]
        table = "ai_impression"
        table_description = "AI 对用户的印象"
        unique_together = (("scope", "user_id"),)
