from tortoise import fields

from zhenxun.services.db_context import Model


class QQLinkAuthorization(Model):
    id = fields.CharField(32, pk=True, description="授权id")
    """一次扫码结果，审批前是待审批批次"""
    uin = fields.CharField(20, description="扫码QQ号")
    source = fields.CharField(16, default="apply", description="来源")
    """apply 管理员申请，login 超级用户自行登录"""
    status = fields.CharField(16, default="pending", description="状态")
    """pending 待审批，active 生效，rejected 已拒绝，revoked 已撤销"""
    summary = fields.JSONField(default=dict, description="批次摘要")
    """审批时展示的群配对、待定与冲突统计"""
    operator = fields.CharField(64, default="", description="审批或撤销人")
    created_at = fields.DatetimeField(auto_now_add=True, description="创建时间")
    decided_at = fields.DatetimeField(null=True, description="审批时间")
    revoked_at = fields.DatetimeField(null=True, description="撤销时间")

    class Meta:  # pyright: ignore [reportIncompatibleVariableOverride]
        table = "qq_link_authorizations"
        table_description = "QQ 官方关联授权"
        indexes = (("uin", "status"),)
