from tortoise import fields

from zhenxun.services.db_context import Model


class QQLinkGroup(Model):
    id = fields.IntField(pk=True, generated=True, auto_increment=True)
    """自增id"""
    authorization = fields.ForeignKeyField(
        "models.QQLinkAuthorization",
        related_name="groups",
        on_delete=fields.CASCADE,
        description="来源授权",
    )
    app_id = fields.CharField(128, description="官方机器人AppID")
    group_openid = fields.CharField(128, description="官方群openid")
    group_id = fields.CharField(20, description="QQ群号")
    created_at = fields.DatetimeField(auto_now_add=True, description="创建时间")

    class Meta:  # pyright: ignore [reportIncompatibleVariableOverride]
        table = "qq_link_groups"
        table_description = "QQ 官方群与 QQ 群的配对"
        unique_together = (("authorization", "app_id", "group_openid"),)
        indexes = (("app_id", "group_openid"), ("group_id",))
