from nonebot.compat import model_dump
from pydantic import BaseModel, Field

from zhenxun.utils.enum import PluginType


class StorePluginInfo(BaseModel):
    """插件信息"""

    name: str
    """插件名"""
    module: str
    """模块名"""
    module_path: str
    """模块路径"""
    description: str
    """简介"""
    usage: str
    """用法"""
    author: str
    """作者"""
    version: str
    """版本"""
    plugin_type: PluginType
    """插件类型"""
    is_dir: bool
    """是否为文件夹插件"""
    github_url: str | None = None
    """github链接"""
    ali_url: str | None = None
    """ali链接"""
    capabilities: list[str] = Field(default_factory=list)
    """WebUI 可发现的插件能力标签"""

    def to_dict(self, **kwargs):
        return model_dump(self, **kwargs)
