from difflib import SequenceMatcher
import math
import re
from typing import Any

from zhenxun.utils.common_utils import format_usage_for_markdown

from .models import StorePluginInfo

PAGE_HEIGHT = 3200
"""商店单页的预计高度上限"""
SEARCH_PAGE_SIZE = 20
"""搜索结果每页的插件数量"""
OTHER_CATEGORY = "其他"
SHELF_ORDER = (
    "娱乐",
    "游戏",
    "图片",
    "AI",
    "订阅资讯",
    "工具",
    "管理",
    OTHER_CATEGORY,
)
"""货架的展示顺序"""
ROLE_NAMES = {
    "ADMIN": "群管理",
    "SUPERUSER": "超级用户",
    "ADMIN_SUPERUSER": "管理/超管",
}

_LITERALS = {"<": "\ue000", "*": "\ue001"}
# 按顺序匹配，先命中的分类优先
_CATEGORY_KEYWORDS: dict[str, str] = {
    "管理": (
        "管理 群管 审核 进群 入群 退群 加群 欢迎 禁言 白名单 黑名单 违禁 撤回 广播"
        " 数据库 插件商店 权限"
    ),
    "游戏": (
        "csgo cs2 buff steam minecraft 我的世界 原神 星铁 绝区零 鸣潮 崩坏 方舟"
        " 三角洲 洛克王国 火影 米游 王者 瓦罗兰特 lol 战绩 抽卡 手游"
    ),
    "AI": "ai gpt llm deepseek 大模型 智能 chat 聊天",
    "娱乐": (
        "语录 游戏 娱乐 大冒险 大作战 农场 银行 金币 红包 轮盘 21点 24点 点歌 签 运势"
        " 鸡汤 热评 复读 戳 骂 鲁迅 词云 朋友 群友 咖啡 吃什么 拍他 点赞 roll 赛马"
        " 塔罗 笑话"
    ),
    "图片": ("图 pix pid p站 coser 二次元 表情 番 漫画 动漫 壁纸 头像 本子"),
    "订阅资讯": (
        "订阅 推送 热搜 日报 新闻 早报 资讯 解析 封面 b站 微博 github rss epic 天气"
        " 预警"
    ),
    "工具": (
        "工具 翻译 查询 搜索 识别 总结 下载 信息 词库 词条 古诗 计算 二维码 说话 提醒"
        " 转换"
    ),
}
_ICON_KEYWORDS: dict[str, str] = {
    "银行 金币 红包 buff": "coin",
    "天气": "sun",
    "签": "star",
    "点歌 音乐": "bell",
    "语录 古诗 词库 攻略 鸡汤 鲁迅": "book",
    "咖啡": "cup",
    "农场": "pudding",
    "朋友 群友 点赞 coser": "heart",
    "21点 24点 大冒险 大作战 轮盘": "card",
    "热搜": "chart",
    "查询 识 搜 查服 roll": "aim",
    "词云": "cloud",
    "统计 排行 评分 总结": "chart",
    "消息 热评 说 骂 广播 欢迎 联系": "chat",
    "下载 封面": "picture",
    "更新 重置": "bell",
    "抽卡 收集": "gift",
    "戳 拍": "ahoge",
    "订阅 推送 日报 rss": "mail",
    "审核 验证 禁言 白名单": "wrench",
}


def _contains(text: str, keywords: str) -> bool:
    """文字是否包含任一关键词

    参数:
        text: 小写文字
        keywords: 空格分隔的关键词，英文关键词需要是完整单词

    返回:
        bool: 是否包含
    """
    return any(
        re.search(rf"(?<![a-z]){word}(?![a-z])", text)
        if word.isascii()
        else word in text
        for word in keywords.split()
    )


def plugin_category(name: str, description: str) -> str:
    """按名称和简介中的关键词判断插件所属货架，名称优先

    参数:
        name: 插件名
        description: 插件简介

    返回:
        str: 货架名称
    """
    for text in (name.lower(), description.lower()):
        for category, keywords in _CATEGORY_KEYWORDS.items():
            if _contains(text, keywords):
                return category
    return OTHER_CATEGORY


def version_text(version: str) -> str:
    """整理展示用的版本号，去掉提交哈希后缀

    参数:
        version: 原始版本号

    返回:
        str: 展示用的版本号
    """
    version = version.strip()
    if re.fullmatch(r"(?=\d*[a-f])[0-9a-f]{6,40}", version):
        return f"版本 {version[:6]}"
    version = re.sub(r"-[0-9a-f]{7,}$", "", version)
    return re.sub(r"^[vV]?(?=\d)", "v", version)


def _brief(name: str, description: str, limit: float = 22) -> str:
    """货架上的一句话简介，与名称重复时留空

    参数:
        name: 插件名
        description: 插件简介
        limit: 最大宽度，汉字算 1，半角字符算 0.55

    返回:
        str: 简介
    """
    if re.sub(r"\W", "", description.lower()) == re.sub(r"\W", "", name.lower()):
        return ""
    width = 0.0
    for index, char in enumerate(description):
        width += 1 if ord(char) > 255 else 0.55
        if width > limit:
            return description[: index - 1].rstrip("，,、。 ") + "…"
    return description


def plugin_goods(
    index: int, plugin: StorePluginInfo, installed: dict[str, str], third_party: bool
) -> dict[str, Any]:
    """插件商店的商品数据

    参数:
        index: 插件 ID
        plugin: 插件信息
        installed: 已安装插件的模块名与版本号
        third_party: 是否为第三方插件

    返回:
        dict[str, Any]: 商品数据
    """
    name = plugin.name.strip()
    description = " ".join(plugin.description.split())
    current = installed.get(plugin.module)
    version, new_version = version_text(current or plugin.version), ""
    if current and current != plugin.version:
        new_version = version_text(plugin.version)
        if new_version == version:
            version, new_version = current, plugin.version
    return {
        "id": index,
        "name": name,
        "description": description,
        "brief": _brief(name, description),
        "usage": plugin.usage,
        "author": plugin.author,
        "third": third_party,
        "category": plugin_category(name, description),
        "icon": next(
            (
                icon
                for keywords, icon in _ICON_KEYWORDS.items()
                if _contains(name.lower(), keywords)
            ),
            None,
        ),
        "role": ROLE_NAMES.get(plugin.plugin_type.value, ""),
        "version": version,
        "new_version": new_version,
        "installed": plugin.module in installed,
    }


def usage_markdown(usage: str) -> str:
    """把插件用法整理为 Markdown

    命令里的 < 和单个 * 换成占位符，由模板在转换后还原，避免被当成标签或斜体

    参数:
        usage: 插件用法

    返回:
        str: Markdown 文本
    """
    return re.sub(
        r"^[ \t]*\* |\*{2,}|[<*]",
        lambda match: _LITERALS.get(match[0], match[0]),
        format_usage_for_markdown(usage),
        flags=re.MULTILINE,
    )


def store_pages(goods: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """按货架把全部商品分到高度相近的几页，可更新的插件只放在更新专柜

    参数:
        goods: 商品数据列表

    返回:
        list[dict[str, Any]]: 每页的模板数据
    """
    updates = [item for item in goods if item["new_version"]]
    shelves = []
    for name in SHELF_ORDER:
        items = [
            item
            for item in goods
            if item["category"] == name and not item["new_version"]
        ]
        if items:
            height = 70 + 124 * math.ceil(len(items) / 3)
            shelves.append((height, {"name": name, "goods": items}))
    height = 560 + (200 + 45 * len(updates) if updates else 0)
    total = height + sum(shelf[0] for shelf in shelves)
    count = math.ceil(total / PAGE_HEIGHT)
    pages: list[list[dict[str, Any]]] = [[]]
    for shelf_height, shelf in shelves:
        if len(pages) < count and height + shelf_height / 2 > total / count:
            pages.append([])
            height = 0
        pages[-1].append(shelf)
        height += shelf_height
    return [
        {
            "total": len(goods),
            "installed": sum(item["installed"] for item in goods),
            "updates": updates,
            "page": page,
            "shelves": items,
        }
        for page, items in enumerate(pages, 1)
    ]


def search_pages(goods: list[dict[str, Any]], keyword: str) -> list[dict[str, Any]]:
    """按名称、作者和简介搜索商品，没有结果时附上名称相近的商品

    只有一个结果时，用法整理为 Markdown 供完整展示

    参数:
        goods: 商品数据列表
        keyword: 关键词

    返回:
        list[dict[str, Any]]: 每页的模板数据
    """
    key = keyword.strip().lower()
    matched: list[dict[str, Any]] = []
    described: list[dict[str, Any]] = []
    scores: list[tuple[float, dict[str, Any]]] = []
    for item in goods:
        name = item["name"].lower()
        if key in name or key in item["author"].lower():
            matched.append(item)
        elif key in item["description"].lower():
            described.append(item)
        scores.append((SequenceMatcher(None, key, name).ratio(), item))
    results = matched + described
    if len(results) == 1:
        results = [{**results[0], "usage": usage_markdown(results[0]["usage"])}]
    similar = []
    if not results:
        scores.sort(key=lambda score: score[0], reverse=True)
        similar = [item for ratio, item in scores[:6] if ratio >= 0.4]
    starts = range(0, max(1, len(results)), SEARCH_PAGE_SIZE)
    return [
        {
            "keyword": keyword,
            "count": len(results),
            "page": page,
            "pages": len(starts),
            "goods": results[start : start + SEARCH_PAGE_SIZE],
            "similar": similar,
        }
        for page, start in enumerate(starts, 1)
    ]
