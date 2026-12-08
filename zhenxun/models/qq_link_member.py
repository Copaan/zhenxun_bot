from tortoise import fields

from zhenxun.services.db_context import Model


class QQLinkMember(Model):
    id = fields.IntField(pk=True, generated=True, auto_increment=True)
    """自增id"""
    authorization = fields.ForeignKeyField(
        "models.QQLinkAuthorization",
        related_name="members",
        on_delete=fields.CASCADE,
        description="来源授权",
    )
    app_id = fields.CharField(128, description="官方机器人AppID")
    subject_digest = fields.CharField(64, description="openid摘要")
    """sha256(openid)，与业务身份映射的 subject_digest 一致"""
    uin = fields.CharField(20, description="QQ号")
    group_openid = fields.CharField(128, default="", description="匹配所在官方群")
    evidence = fields.JSONField(default=dict, description="匹配依据")
    created_at = fields.DatetimeField(auto_now_add=True, description="创建时间")

    class Meta:  # pyright: ignore [reportIncompatibleVariableOverride]
        table = "qq_link_members"
        table_description = "QQ 官方成员与 QQ 号的绑定"
        unique_together = (("authorization", "app_id", "subject_digest"),)
        indexes = (("app_id", "subject_digest"), ("app_id", "uin"))
