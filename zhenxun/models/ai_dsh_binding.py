from tortoise import fields

from zhenxun.services.db_context import Model


class AIDshBinding(Model):
    id = fields.IntField(pk=True, generated=True, auto_increment=True)
    """自增id"""
    session_id = fields.CharField(255, db_index=True, description="所属对话")
    """所属本地对话的会话id"""
    transport = fields.CharField(8, description="接入方式")
    """desktop 或 sdk"""
    remote_id = fields.CharField(128, description="远端会话id")
    """远端会话id，托管会话由真寻预先生成"""
    open_key = fields.CharField(
        272, null=True, unique=True, description="未关闭绑定的唯一键"
    )
    """未关闭时为 `会话id:接入方式`，关闭后为空，保证每个对话每种接入方式只有一条"""
    state = fields.CharField(8, default="new", description="状态")
    """new 已预留未创建，ready 可用，closed 已关闭"""
    source = fields.CharField(8, default="managed", description="来源")
    """managed 由真寻创建，adopted 接入的已有远端会话"""
    mode = fields.CharField(8, default="chat", description="模式")
    """chat 或 agent"""
    permission = fields.CharField(32, null=True, description="远端权限预设")
    """远端会话实际固定的权限预设，未知时为空"""
    home = fields.CharField(512, default="", description="数据目录")
    """远端会话所在的数据目录，未知时为空"""
    run_id = fields.CharField(32, null=True, description="在途运行")
    """本轮在途的运行id"""
    input_id = fields.CharField(128, null=True, description="在途输入")
    """本轮提交给远端的输入id，用于向远端核实结果"""
    phase = fields.CharField(16, null=True, description="提交阶段")
    """pending 未提交，submitted 已被远端接受，unknown 提交结果未知"""
    closed_reason = fields.CharField(32, null=True, description="关闭原因")
    extra = fields.JSONField(default=dict, description="远端附加属性")
    """模型、标题、工作目录、上下文上限、已应用人设、组件修订等"""
    revision = fields.IntField(default=0, description="修订")
    created_at = fields.DatetimeField(auto_now_add=True, description="创建时间")
    updated_at = fields.DatetimeField(auto_now=True, description="修改时间")
    closed_at = fields.DatetimeField(null=True, description="关闭时间")

    class Meta:  # pyright: ignore [reportIncompatibleVariableOverride]
        table = "ai_dsh_binding"
        table_description = "AI 对话与 DSH 远端会话的绑定"
        unique_together = (("transport", "remote_id"),)
