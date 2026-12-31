from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator

from zhenxun.utils.enum import BlockType


class PluginSwitch(BaseModel):
    """
    插件开关
    """

    module: str
    """模块"""
    status: bool
    """开关状态"""
    expected_revision: str | None = Field(default=None, min_length=64, max_length=64)


class PluginUnload(BaseModel):
    """
    手动卸载/重新加载全局禁用插件
    """

    module: str
    """模块"""
    unloaded: bool
    """True 为卸载，False 为重新加载"""


class UpdatePlugin(BaseModel):
    """
    插件修改参数
    """

    module: str
    """模块"""
    expected_revision: str | None = Field(default=None, min_length=64, max_length=64)
    """旧客户端提交的全局策略修订号"""
    expected_detail_revision: str | None = Field(
        default=None, min_length=64, max_length=64
    )
    """插件详情编辑时读取的单条记录修订号"""
    default_status: bool | None = None
    """是否默认开启"""
    limit_superuser: bool | None = None
    """是否仅限超级用户调用"""
    level: int | None = None
    """等级"""
    cost_gold: int | None = None
    """花费金币"""
    menu_type: str | None = None
    """菜单类型"""
    block_type: BlockType | None = None
    """禁用类型"""
    ignore_statistics: bool | None = None
    """是否不统计调用次数，为空时保留现有设置"""

    @field_validator(
        "default_status", "limit_superuser", "level", "cost_gold", "menu_type"
    )
    @classmethod
    def not_null(cls, value):
        if value is None:
            raise ValueError("基础设置不能为 null")
        return value


class PluginInfo(BaseModel):
    """
    基本插件信息
    """

    id: int
    policy_revision: str | None = None
    detail_revision: str | None = None
    ambiguous: bool = False
    store_key: str | None = None
    runtime_module: str | None = None
    uninstall_supported: bool = False
    uninstall_reason: str | None = None
    usage: str = ""
    commands: list[str] = Field(default_factory=list)
    homepage: str | None = None
    management_source: str = "manual"
    management_route: str | None = None
    management_key: str | None = None
    """插件id"""
    module: str
    """模块"""
    plugin_name: str
    """插件名称"""
    default_status: bool
    """是否默认开启"""
    limit_superuser: bool
    """是否仅限超级用户调用"""
    level: int
    """等级"""
    cost_gold: int
    """花费金币"""
    ignore_statistics: bool
    """是否不统计调用次数"""
    menu_type: str
    """菜单类型"""
    version: str
    """版本"""
    status: bool
    """状态"""
    author: str | None = None
    """作者"""
    block_type: BlockType | None = Field(None, description="插件禁用状态 (None: 启用)")
    """禁用状态"""
    is_builtin: bool = False
    """是否为内置插件"""
    allow_switch: bool = True
    """是否允许开关"""
    supports_plugin_range: bool = True
    """本体提供按范围启用及跨群管理接口"""
    allow_setting: bool = True
    """是否允许设置"""
    parked: bool = False
    """是否已手动卸载以释放资源"""


class PluginCount(BaseModel):
    """
    插件数量
    """

    paused_plugins: list[str] = Field(default_factory=list)
    normal: int = 0
    """普通插件"""
    admin: int = 0
    """管理员插件"""
    superuser: int = 0
    """超级用户插件"""
    other: int = 0
    """其他插件"""


class BatchUpdatePluginItem(BaseModel):
    module: str = Field(..., description="插件模块名")
    default_status: bool | None = Field(None, description="默认状态(开关)")
    menu_type: str | None = Field(None, description="菜单类型")
    block_type: BlockType | None = Field(
        None, description="插件禁用状态 (None: 启用, ALL: 禁用)"
    )


class BatchUpdatePlugins(BaseModel):
    updates: list[BatchUpdatePluginItem] = Field(
        ..., description="要批量更新的插件列表"
    )


class PluginDetail(PluginInfo):
    """
    插件详情
    """

    config_groups: list[dict[str, Any]] = Field(default_factory=list)
    """插件相关的 config.yaml 配置组"""
    config_revision: str = ""
    """config.yaml 文件版本"""
    env_fields: list[dict[str, Any]] = Field(default_factory=list)
    """插件声明的 .env 环境配置项"""
    env_revision: str = ""
    """.env 配置文件版本"""
    env_source_file: str = ""
    """环境配置来源文件名"""


class RenameMenuTypePayload(BaseModel):
    old_name: str = Field(..., description="旧菜单类型名称")
    new_name: str = Field(..., description="新菜单类型名称")


class PluginIr(BaseModel):
    resolution: dict | None = None
    resolution_revision: str | None = None
    download_source: Literal["auto", "ali", "git"] = "auto"
    id: int | None = None
    """插件id"""
    store_key: str | None = Field(default=None, min_length=3, max_length=300)
    """稳定商店键 source:module"""
    operation_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")
    confirm_source_build: bool = False
    force: bool = False


class PluginReloadPayload(BaseModel):
    module: str | None = Field(
        default=None,
        min_length=1,
        max_length=200,
        # Dotted Python module path. Constrained so a reference cannot carry
        # path separators or other non-identifier text into unit resolution.
        pattern=r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$",
    )
    store_key: str | None = Field(default=None, min_length=3, max_length=300)
    operation_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")


class BatchUpdateResult(BaseModel):
    """
    批量更新插件结果
    """

    success: bool = Field(..., description="是否全部成功")
    """是否全部成功"""
    updated_count: int = Field(..., description="更新成功的数量")
    """更新成功的数量"""
    errors: list[dict[str, str]] = Field(
        default_factory=list, description="错误信息列表"
    )
    """错误信息列表"""


class InstallDependenciesPayload(BaseModel):
    """
    安装依赖
    """

    handle_type: Literal["install", "uninstall"] = Field(..., description="处理类型")
    """处理类型"""

    dependencies: list[str] = Field(..., description="依赖列表")
    """依赖列表"""
    preview_id: str | None = None
    expected_fingerprint: str | None = None
    operation_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")
    confirmed: bool = False
    confirm_source_build: bool = False
    summary_revision: str | None = None
    resolution: dict | None = None
    remove_conflicts: list[str] = Field(default_factory=list)
    only_unreferenced: bool = False
    manual_only: bool = False


class ArchiveInstallPayload(BaseModel):
    """本地插件压缩包安装参数"""

    resolution_revision: str | None = None

    upload_id: str = Field(..., pattern=r"^[0-9a-f]{32}$")
    module_name: str | None = Field(default=None, min_length=1, max_length=120)
    extra_requirements: list[str] = Field(default_factory=list)
    resolution: dict | None = None
    remove_conflicts: list[str] = Field(default_factory=list)
    overwrite: bool = False
    operation_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")
