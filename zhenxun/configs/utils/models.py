from collections.abc import Callable
from datetime import datetime
from typing import Any, Literal

from nonebot.log import logger
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from zhenxun.utils.enum import BlockType, LimitWatchType, PluginLimitType, PluginType
from zhenxun.utils.pydantic_compat import model_dump

__all__ = [
    "AICallableParam",
    "AICallableProperties",
    "AICallableTag",
    "BaseBlock",
    "Command",
    "ConfigModel",
    "ConfigUICondition",
    "ConfigUIModel",
    "Example",
    "PluginCdBlock",
    "PluginCountBlock",
    "PluginExtraData",
    "PluginSetting",
    "RegisterConfig",
    "Task",
]


class ConfigUICondition(BaseModel):
    """Declarative visibility condition consumed by configuration clients."""

    path: str
    operator: Literal["eq", "neq", "in", "contains"] = "eq"
    value: Any


class ConfigUIModel(BaseModel):
    """Optional presentation metadata for a registered configuration field."""

    label: str | None = None
    section: str | None = None
    order: int = 0
    component: str | None = None
    placeholder: str | None = None
    options: list[Any] = Field(default_factory=list)
    minimum: float | None = None
    maximum: float | None = None
    step: float | None = None
    unit: str | None = None
    secret: bool = False
    advanced: bool = False
    effect: Literal["hot_reload", "new_session", "restart_required"] = "hot_reload"
    visible_when: ConfigUICondition | None = None
    item_schema: dict[str, Any] | None = None


class Example(BaseModel):
    """
    示例
    """

    exec: str
    """执行命令"""
    description: str = ""
    """命令描述"""


class Command(BaseModel):
    """
    具体参数说明
    """

    command: str
    """命令名称"""
    params: list[str] = Field(default_factory=list)
    """参数"""
    description: str = ""
    """描述"""
    examples: list[Example] = Field(default_factory=list)
    """示例列表"""


class RegisterConfig(BaseModel):
    """
    注册配置项
    """

    key: str
    """配置项键"""
    value: Any
    """配置项值"""
    module: str | None = None
    """模块名"""
    help: str | None
    """配置注解"""
    default_value: Any | None = None
    """默认值"""
    type: object = None
    """参数类型"""
    arg_parser: Callable | None = None
    """参数解析"""
    ui: ConfigUIModel | None = None
    """WebUI 展示元数据"""


class ConfigModel(BaseModel):
    """
    配置项
    """

    value: Any = None
    """配置项值"""
    help: str | None = None
    """配置注解"""
    default_value: Any | None = None
    """默认值"""
    type: Any = None
    """参数类型"""
    arg_parser: Callable | None = None
    """参数解析"""
    ui: ConfigUIModel | None = None
    """WebUI 展示元数据"""

    def to_dict(self, **kwargs):
        return model_dump(self, **kwargs)


class BaseBlock(BaseModel):
    """
    插件阻断基本类（插件阻断限制）
    """

    status: bool = True
    """限制状态"""
    check_type: BlockType = BlockType.ALL
    """检查类型"""
    watch_type: LimitWatchType = LimitWatchType.USER
    """监听对象"""
    result: str | None = None
    """阻断时回复内容"""
    _type: PluginLimitType = PluginLimitType.BLOCK
    """类型"""

    def to_dict(self, **kwargs):
        return model_dump(self, **kwargs)


class PluginCdBlock(BaseBlock):
    """
    插件cd限制
    """

    cd: int = 5
    """cd"""
    _type: PluginLimitType = PluginLimitType.CD
    """类型"""


class PluginCountBlock(BaseBlock):
    """
    插件次数限制
    """

    max_count: int
    """最大调用次数"""
    _type: PluginLimitType = PluginLimitType.COUNT
    """类型"""


class PluginSetting(BaseModel):
    """
    插件基本配置
    """

    level: int = 5
    """群权限等级"""
    default_status: bool = True
    """进群默认开关状态"""
    limit_superuser: bool = False
    """是否仅限超级用户调用"""
    cost_gold: int = 0
    """调用插件花费金币"""
    impression: float = 0.0
    """调用插件好感度限制"""


class AICallableProperties(BaseModel):
    type: str
    """参数类型"""
    description: str
    """参数描述"""


class AICallableParam(BaseModel):
    type: str
    """类型"""
    properties: dict[str, AICallableProperties]
    """参数列表"""
    required: list[str]
    """必要参数"""


class AICallableTag(BaseModel):
    name: str
    """工具名称"""
    parameters: AICallableParam | None = None
    """工具参数"""
    description: str
    """工具描述"""
    func: Callable | None = None
    """工具函数"""

    def to_dict(self):
        result = model_dump(self)
        del result["func"]
        return result


class SchedulerModel(BaseModel):
    trigger: Literal["date", "interval", "cron"]
    """trigger"""
    day: int | None = None
    """天数"""
    hour: int | None = None
    """小时"""
    minute: int | None = None
    """分钟"""
    second: int | None = None
    """秒"""
    run_date: datetime | None = None
    """运行日期"""
    id: str | None = None
    """id"""
    max_instances: int | None = None
    """最大运行实例"""
    args: list | None = None
    """参数"""
    kwargs: dict | None = None
    """参数"""


class Task(BaseBlock):
    module: str
    """被动技能模块名"""
    name: str
    """被动技能名称"""
    status: bool = True
    """全局开关状态"""
    create_status: bool = False
    """初次加载默认开关状态"""
    default_status: bool = True
    """进群时默认状态"""
    scheduler: SchedulerModel | None = None
    """定时任务配置"""
    run_func: Callable | None = None
    """运行函数"""
    check: Callable | None = None
    """检查函数"""
    check_args: list = Field(default_factory=list)
    """检查函数参数"""


class PluginExtraData(BaseModel):
    """
    插件扩展信息
    """

    author: str | None = None
    """作者"""
    version: str | None = None
    """版本"""
    plugin_type: PluginType = PluginType.NORMAL
    """插件类型"""
    menu_type: str = "功能"
    """菜单类型"""
    admin_level: int | None = None
    """大于 0 时仅限超级用户与群主、管理员调用"""
    configs: list[RegisterConfig] | None = None
    """插件配置"""
    setting: PluginSetting | None = None
    """插件基本配置"""
    limits: list[BaseBlock | PluginCdBlock | PluginCountBlock] | None = None
    """插件限制"""
    commands: list[Command] = Field(default_factory=list)
    """命令列表，用于说明帮助"""
    ignore_prompt: bool = False
    """是否忽略阻断提示"""
    tasks: list[Task] | None = None
    """技能被动"""
    superuser_help: str | None = None
    """超级用户帮助"""
    admin_guide: dict[str, list[tuple[str, str, str]]] = Field(default_factory=dict)
    """群管速查：主题 -> (操作、指令、说明)。未声明时使用插件详情入口。"""
    superuser_guide: dict[str, list[tuple[str, str]]] = Field(default_factory=dict)
    """超级用户速查：主题 -> (操作、指令)。不参与命令注册和权限判断。"""
    aliases: set[str] = Field(default_factory=set)
    """额外名称"""
    sql_list: list[str] | None = None
    """常用sql"""
    is_show: bool = True
    """是否显示在菜单中"""
    ignore_statistics: bool = False
    """是否不统计调用次数"""
    smart_tools: list[AICallableTag] | None = None
    """智能模式函数工具集"""
    introduction: str | None = None
    """BOT自我介绍时插件的自我介绍"""
    precautions: list[str] | None = None
    """BOT自我介绍时插件的注意事项"""
    supported_platform_scopes: set[str] | None = None
    """插件明确支持的平台作用域；未声明时沿用兼容行为"""
    required_platform_capabilities: set[str] = Field(default_factory=set)
    """插件运行所需的平台能力"""

    def to_dict(self, **kwargs):
        return model_dump(self, **kwargs)

    @classmethod
    def from_extra(cls, extra: Any, plugin_name: str = "") -> "PluginExtraData":
        """解析插件元数据中的 extra，无效字段使用默认值

        参数:
            extra: PluginMetadata.extra
            plugin_name: 插件名称，用于日志

        返回:
            PluginExtraData: 插件扩展信息
        """
        if not isinstance(extra, dict) or not extra:
            return cls()
        try:
            return cls(**extra)
        except (ValidationError, TypeError) as error:
            invalid = (
                {str(item["loc"][0]) for item in error.errors() if item.get("loc")}
                if isinstance(error, ValidationError)
                else set(extra)
            )
        key = (plugin_name, tuple(sorted(invalid)))
        if key not in _INVALID_EXTRA_WARNED:
            _INVALID_EXTRA_WARNED.add(key)
            logger.warning(
                f"插件 {plugin_name or '<unknown>'} 的 extra 字段无效，"
                f"已使用默认值: {', '.join(sorted(invalid))}"
            )
        try:
            return cls(**{k: v for k, v in extra.items() if str(k) not in invalid})
        except (ValidationError, TypeError):
            return cls()

    group_config_model: type[BaseModel] | None = None
    """插件的分群配置模型"""

    model_config = ConfigDict(arbitrary_types_allowed=True)


_INVALID_EXTRA_WARNED: set[tuple[str, tuple[str, ...]]] = set()
