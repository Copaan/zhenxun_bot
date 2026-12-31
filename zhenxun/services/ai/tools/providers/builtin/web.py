import asyncio
from itertools import count
import re
from typing import Any
from urllib.parse import quote

from zhenxun.services.ai.config import get_llm_config
from zhenxun.services.ai.config.presets import detect_preset, tool_api_host
from zhenxun.services.ai.core.exceptions import LLMException, ResponseParseException
from zhenxun.services.ai.core.stream_events import UserCustomEvent
from zhenxun.services.ai.core.templates import wrap_untrusted
from zhenxun.services.ai.run.context import RunContext
from zhenxun.services.ai.tools.core.decorators import tool
from zhenxun.services.ai.tools.core.toolkit import BaseToolkit
from zhenxun.services.ai.tools.models import (
    ResolvedToolPayload,
    ToolOptions,
    ToolResult,
)
from zhenxun.services.ai.utils.logger import log_tool as logger
from zhenxun.services.network_proxy import ManagedAsyncClient

from .native import Native

_REUSE_KEY = {
    "api.deepseek.com": "deepseek",
    "api.moonshot.cn": "kimi",
    "api.moonshot.ai": "kimi",
    "open.bigmodel.cn": "glm",
    "api.jina.ai": "jina",
}
"""可以复用同厂商服务商密钥的搜索服务"""
_FETCH = ("deepseek", "kimi", "jina")
"""提供网页读取的搜索服务，其余服务读取网页时使用 Jina Reader"""
_SNIPPET_LIMIT = 500
_FETCH_LIMIT = 8000
_PAGE_CACHE_CHARS = 1_000_000
"""单轮网页正文缓存总字符上限，不跨会话保留"""
_ROTATION = count()
"""多个密钥轮换使用的起始序号"""
_KEY_ERRORS = {401, 402, 403, 429, 432, 433}
"""与密钥有关、换一个密钥可能成功的状态码（Tavily 用 432/433 表示额度用尽）"""
SEARCH_HINT = "__search_hint__"
"""运行上下文 state 中的搜索提示语，本轮首次联网搜索前发送到会话"""

_WEB_GUIDANCE = (
    "## 联网搜索\n"
    "用联网搜索核实公开事实和近期信息，不用公网搜索代替群记录或内部资料。"
)
_FETCH_GUIDANCE = "对方给出网页链接并询问内容时，优先读取链接正文。"
_NO_FETCH_GUIDANCE = "当前仅能查看搜索摘要，无法直接抓取完整网页正文。"


def dsh_native_guidance(can_fetch: bool) -> str:
    """原生搜索只返回摘要，网页读取能力以实际桥接清单为准。"""
    return (
        _WEB_GUIDANCE
        + "本轮使用原生 web_search。"
        + ("" if can_fetch else _NO_FETCH_GUIDANCE)
    )


def _web_instructions(names: frozenset[str]) -> list[str]:
    """按实际可用的搜索与网页正文工具生成说明。"""
    fetch = names & {"web_fetch", "url_context"}
    if names & {"web_search", "google_search"}:
        return [_WEB_GUIDANCE + (_FETCH_GUIDANCE if fetch else _NO_FETCH_GUIDANCE)]
    return ["## 网页阅读\n" + _FETCH_GUIDANCE] if fetch else []


def _search_service(
    vendor: str | None = None,
) -> tuple[str, list[str], str | None] | None:
    """确定搜索服务与密钥

    参数:
        vendor: 指定服务，为空时使用配置的服务，未配置时取第一个可复用密钥的服务商

    返回:
        tuple | None: (服务, 密钥列表, 接口域名)，没有可用服务时为 None
    """
    settings = get_llm_config().web_search
    vendor = vendor or settings.provider
    if vendor and settings.api_keys and vendor == settings.provider:
        return vendor, settings.api_keys, None
    from zhenxun.services.ai.llm.health import health_manager

    for provider in get_llm_config().providers:
        host = tool_api_host(provider.base_url)
        preset = _REUSE_KEY.get(host or "")
        if preset and (not vendor or preset == vendor):
            if keys := health_manager.available_keys(provider, set()):
                return preset, keys, host
    if vendor == "jina":
        return vendor, [], None
    return None


def _fetch_only(service: tuple[str, list[str], str | None] | None) -> bool:
    """无密钥的 Jina 仅提供 Reader，不能替代原生搜索。"""
    return service is not None and service[0] == "jina" and not service[1]


def _clip(text: Any, limit: int) -> str:
    text = str(text or "").strip()
    return text if len(text) <= limit else f"{text[:limit]}…"


def _format_results(items: list[tuple[Any, Any, Any, Any]]) -> str:
    """把 (标题, 链接, 摘要, 日期) 列表格式化为文本"""
    if not items:
        return "没有找到相关结果。"
    lines = []
    for index, (title, url, snippet, date) in enumerate(items, 1):
        head = f"{index}. {title or url}"
        if date:
            head += f" ({date})"
        lines.append(f"{head}\n   链接: {url}\n   {_clip(snippet, _SNIPPET_LIMIT)}")
    return "\n".join(lines)


async def _request(
    method: str, url: str, keys: list[str], json: dict | None = None
) -> Any:
    """请求搜索接口，多个密钥时轮流作为起点；只有密钥失效、额度用尽或被限流
    （401/402/403/429/432/433）时换下一个密钥，其他错误直接失败

    参数:
        method: 请求方法
        url: 接口地址
        keys: 密钥列表，为空时不带鉴权
        json: 请求体

    返回:
        Any: 响应 JSON
    """
    keys = list(dict.fromkeys(k for k in keys if k))
    start = next(_ROTATION) % len(keys) if keys else 0
    error: Exception | None = None
    async with ManagedAsyncClient(timeout=30, follow_redirects=False) as client:
        for key in [*keys[start:], *keys[:start]] or [None]:
            headers = {"Accept": "application/json"}
            if key:
                headers["Authorization"] = f"Bearer {key}"
            response = await client.request(method, url, json=json, headers=headers)
            if 200 <= response.status_code < 300:
                try:
                    return response.json()
                except ValueError:
                    raise ResponseParseException("联网服务未返回有效 JSON。") from None
            reason = (
                "联网服务暂不可用"
                if response.status_code >= 500
                else "联网请求未获接受"
            )
            error = LLMException(f"{reason}（HTTP {response.status_code}）。")
            if response.status_code not in _KEY_ERRORS:
                break
            if len(keys) > 1:
                logger.warning(f"搜索接口密钥不可用，换下一个密钥: {error}")
    raise error or LLMException("搜索接口请求失败")


def _response_object(data: Any) -> dict:
    """排除 HTTP 成功但业务失败的响应，不向模型转发服务端错误正文。"""
    if not isinstance(data, dict):
        raise ResponseParseException("联网服务响应结构无效。")
    if (
        data.get("error")
        or data.get("success") is False
        or str(data.get("code", 0)) not in {"0", "200"}
    ):
        raise LLMException("联网服务返回错误，无法核实结果。")
    return data


def _search_rows(data: Any, *path: str) -> list[dict]:
    """只有服务明确返回空列表时，才表示查询成功但没有匹配结果。"""
    for key in path:
        data = _response_object(data).get(key)
    if not isinstance(data, list) or any(
        not isinstance(row, dict) or not (row.get("url") or row.get("link"))
        for row in data
    ):
        raise ResponseParseException("搜索结果结构无效，无法核实结果。")
    return data


async def search_web(query: str, count: int | None = None) -> str:
    """调用搜索服务搜索网页

    参数:
        query: 搜索关键词
        count: 结果数量，为空时使用配置

    返回:
        str: 格式化的搜索结果
    """
    service = _search_service()
    if service is None:
        raise LLMException("尚未配置联网搜索服务 (AI.web_search)")
    vendor, keys, host = service
    count = count or get_llm_config().web_search.max_results
    logger.info(f"联网搜索 [{vendor}]")
    if vendor == "deepseek":
        from zhenxun.services.ai.llm.deepseek_tools import search

        data = await search(query, count, keys=keys)
        items = [
            (
                r.get("title"),
                r.get("url"),
                r.get("summary") or r.get("snippet"),
                r.get("date"),
            )
            for r in data["results"]
        ]
    elif vendor == "kimi":
        data = await _request(
            "POST",
            f"https://{host or 'api.moonshot.cn'}/v1/tools/search",
            keys,
            {"text_query": query, "limit": min(count, 20)},
        )
        items = [
            (r.get("title"), r.get("url"), r.get("snippet"), r.get("date"))
            for r in _search_rows(data, "search_results")
        ]
    elif vendor == "glm":
        data = await _request(
            "POST",
            "https://open.bigmodel.cn/api/paas/v4/web_search",
            keys,
            {
                "search_query": query[:70],
                "search_engine": "search_std",
                "search_intent": False,
                "count": count,
            },
        )
        items = [
            (r.get("title"), r.get("link"), r.get("content"), r.get("publish_date"))
            for r in _search_rows(data, "search_result")
        ]
    elif vendor == "jina":
        if not keys:
            raise LLMException("Jina 搜索需要 API Key")
        data = await _request("GET", f"https://s.jina.ai/?q={quote(query)}", keys)
        items = [
            (
                r.get("title"),
                r.get("url"),
                r.get("description") or r.get("content"),
                r.get("date"),
            )
            for r in _search_rows(data, "data")[:count]
        ]
    elif vendor == "tavily":
        data = await _request(
            "POST",
            "https://api.tavily.com/search",
            keys,
            {"query": query, "max_results": count, "search_depth": "basic"},
        )
        items = [
            (r.get("title"), r.get("url"), r.get("content"), r.get("published_date"))
            for r in _search_rows(data, "results")
        ]
    else:
        data = await _request(
            "POST",
            "https://api.bochaai.com/v1/web-search",
            keys,
            {"query": query, "count": count, "summary": False},
        )
        pages = _search_rows(data, "data", "webPages", "value")
        items = [
            (
                r.get("name") or r.get("title"),
                r.get("url"),
                r.get("snippet"),
                r.get("datePublished"),
            )
            for r in pages
        ]
    return _format_results(items)


async def _read_page(url: str) -> tuple[str, str]:
    """通过搜索服务读取网页，分别返回标题和未经截断的正文。"""
    if not url.startswith(("http://", "https://")):
        raise LLMException("只能读取 http/https 网页")
    service = _search_service()
    if service is None or service[0] not in _FETCH:
        service = _search_service("jina")
    vendor, keys, host = service or ("jina", [], None)
    logger.info(f"读取网页 [{vendor}]")
    if vendor == "deepseek":
        from zhenxun.services.ai.llm.deepseek_tools import fetch

        data = await fetch(url, keys=keys)
        title, content = data.get("title"), data.get("content")
    elif vendor == "kimi":
        data = await _request(
            "POST",
            f"https://{host or 'api.moonshot.cn'}/v1/tools/fetch",
            keys,
            {"url": url},
        )
        data = _response_object(data)
        title, content = data.get("title"), data.get("markdown")
    else:
        response = await _request("GET", f"https://r.jina.ai/{url}", keys)
        data = _response_object(response).get("data")
        if not isinstance(data, dict):
            raise ResponseParseException("网页响应结构无效，无法核实内容。")
        title, content = data.get("title"), data.get("content")
    if not isinstance(content, str):
        raise ResponseParseException("网页正文响应结构无效，无法核实内容。")
    return _clip(title or url, 200), content.strip()


async def _cached_page(context: RunContext, url: str) -> tuple[str, str]:
    """同轮内合并同一网址的并发读取，按获取顺序淘汰旧正文。"""
    pages = context.state.setdefault("_web_pages", {})
    locks = context.state.setdefault("_web_page_locks", {})
    async with locks.setdefault(url, asyncio.Lock()):
        if url in pages:
            return pages[url]
        page = await _read_page(url)
        size = len(page[1])
        if 0 < size <= _PAGE_CACHE_CHARS:
            used = sum(len(p[1]) for p in pages.values())
            while pages and used + size > _PAGE_CACHE_CHARS:
                used -= len(pages.pop(next(iter(pages)))[1])
            pages[url] = page
        return page


async def fetch_web(
    url: str,
    keyword: str = "",
    offset: int = 0,
    *,
    context: RunContext | None = None,
) -> str:
    """从正文字符偏移处续读或定位原文关键词，预留标题、页码与工具标签空间。"""
    if offset < 0:
        raise LLMException("offset 必须是非负字符位置。")
    if context is None:
        title, content = await _read_page(url)
    else:
        title, content = await _cached_page(context, url)
    total = len(content)
    if not total:
        return "网页没有可读取的正文。"
    if offset >= total:
        return f"正文共 {total} 字符，offset={offset} 已到达或超过末尾。"

    limit = context.tool_output_limit if context else 0
    head = f"# {title}\n\n"
    size = _FETCH_LIMIT
    if limit:
        # 按最长页码预留空间，不能让执行器二次截断导致续读时跳字。
        marker = (
            f"正文共 {total} 字符，当前 [{total}, {total})。"
            f"续读用 offset={total}。\n"
        )
        room = limit - len(wrap_untrusted("", "web_page")) - len(marker)
        if room < 12:
            return "本轮剩余空间不足，未展示网页。"
        head = f"# {_clip(title, room // 3)}\n\n"
        size = min(size, room - len(head))
    start = offset
    keyword = keyword.strip()
    if keyword:
        if len(keyword) > size:
            return "关键词超出可展示范围，请用更短的原文片段。"
        match = re.compile(re.escape(keyword), re.IGNORECASE).search(content, offset)
        if not match:
            return f"正文共 {total} 字符，从 offset={offset} 到末尾未找到该关键词。"
        start = max(offset, match.start() - min(size // 4, size - len(keyword)))
    end = min(start + size, total)
    if start or end < total:
        head += f"正文共 {total} 字符，当前 [{start}, {end})。"
        head += f"续读用 offset={end}。\n" if end < total else "已到末尾。\n"
    return head + content[start:end]


class WebSearchToolkit(BaseToolkit):
    """联网搜索工具箱：通过 AI.web_search 配置的搜索服务搜索网页、读取网页正文"""

    async def resolve(self, context: RunContext | None = None) -> ResolvedToolPayload:
        payload = await super().resolve(context)
        if _fetch_only(_search_service()):
            payload.tools = [t for t in payload.tools if t.name == "web_fetch"]
        payload.instruction_builders.append(_web_instructions)
        return payload

    @tool(name="web_search", rules=ToolOptions(metadata={"read_only": True}))
    async def web_search(self, context: RunContext, query: str) -> ToolResult:
        """
        搜索公开网页，返回标题、链接与摘要。

        Args:
            query: 搜索关键词，写具体名称加要查的内容；外文作品可用原文。
        """
        if hint := context.state.pop(SEARCH_HINT, None):
            if notify := getattr(context.run.reply_control, "search_hint", None):
                await notify(context, hint)
            elif not context.run.parent_run_id:
                await context.run.emit(UserCustomEvent(display=hint))
        try:
            output = wrap_untrusted(await search_web(query), "search_results")
            return ToolResult(output=output)
        except LLMException as e:
            logger.warning(f"联网搜索失败: {e}")
            return ToolResult(output=f"搜索失败: {e}").as_error(
                not isinstance(e, ResponseParseException)
            )
        except Exception as e:
            logger.warning(f"联网搜索失败: {type(e).__name__}")
            return ToolResult(output="搜索请求未完成，无法核实结果。").as_error()

    @tool(name="web_fetch", rules=ToolOptions(metadata={"read_only": True}))
    async def web_fetch(
        self, context: RunContext, url: str, keyword: str = "", offset: int = 0
    ) -> ToolResult:
        """
        读取指定网页正文。长文可按章节名或原文短词定位，也可按返回的位置续读。

        Args:
            url: 网页地址，以 http:// 或 https:// 开头。
            keyword: 从 offset 起定位首个匹配的原文片段，忽略大小写，续读时留空。
            offset: 正文起始字符位置，从 0 开始。
        """
        try:
            text = await fetch_web(url, keyword, offset, context=context)
            return ToolResult(output=wrap_untrusted(text, "web_page"))
        except LLMException as e:
            logger.warning(f"读取网页失败: {e}")
            return ToolResult(output=f"读取失败: {e}").as_error(
                not isinstance(e, ResponseParseException)
            )
        except Exception as e:
            logger.warning(f"读取网页失败: {type(e).__name__}")
            return ToolResult(output="网页请求未完成，无法核实正文。").as_error()


def web_tools(model: str | None = None) -> list[Any]:
    """按 AI.web_search 配置为模型选择联网搜索工具

    auto 时官方 DeepSeek Responses 线路优先用可用的搜索服务；
    其他情况在全部线路都支持原生网页搜索时优先原生搜索；
    不能混用内置工具与函数工具的 Gemini 线路按不支持原生搜索处理；
    native 只用原生搜索；api 只用搜索服务；off 不提供。

    参数:
        model: 模型全名或路由组名，为空时使用默认对话模型

    返回:
        list[Any]: 传给 tools 的工具列表，可能为空
    """
    from zhenxun.services.ai.llm.manager import resolve_routes
    from zhenxun.services.ai.llm.protocols import native_tool_allowed

    mode = get_llm_config().web_search.mode
    if mode == "off":
        return []
    if mode == "api":
        return [WebSearchToolkit()] if _search_service() is not None else []
    try:
        routes = resolve_routes(model)
        support = [
            native_tool_allowed(r, "web_search")
            and (r.protocol != "gemini" or r.profile.mixed_tools)
            for r in routes
        ]
    except LLMException:
        routes, support = [], []
    if mode == "native" and not any(support):
        return []
    if mode == "native" or (support and all(support)):
        if mode == "auto" and all(
            r.protocol == "openai_responses"
            and detect_preset(r.base_url) == "deepseek"
            and r.profile.tools
            for r in routes
        ):
            service = _search_service()
            if service and not _fetch_only(service):
                return [WebSearchToolkit()]
        tools: list[Any] = [Native.web_search()]
        if routes and all(
            (detect_preset(r.base_url) == "deepseek" or r.protocol == "gemini")
            and native_tool_allowed(r, "url_context")
            for r in routes
        ):
            tools.append(Native.url_context())
        return tools
    if _search_service():
        return [WebSearchToolkit()]
    if any(support):
        return [Native.web_search()]
    logger.debug(f"模型 {model or '默认对话模型'} 没有可用的联网搜索方式")
    return []


def dsh_search_source(allowed: bool, execution_mode: str) -> str:
    """为本轮 DSH 对话选择唯一的联网实现

    参数:
        allowed: 人设是否允许联网
        execution_mode: DSH 执行模式，原生搜索只在 chat 模式接入

    返回:
        str: api 为真寻搜索服务，native 为执行端原生搜索，off 为不联网
    """
    mode = get_llm_config().web_search.mode
    if not allowed or mode == "off":
        return "off"
    if mode in {"api", "auto"}:
        service = _search_service()
        if service and not (
            mode == "auto" and execution_mode == "chat" and _fetch_only(service)
        ):
            return "api"
    if execution_mode == "chat" and mode in {"auto", "native"}:
        return "native"
    return "off"


class WebTools:
    """每次运行时按当前 AI.web_search 配置提供联网工具，修改配置后立即生效"""

    def __init__(self, model: str | None = None):
        self.model = model

    async def resolve(self, context: Any = None) -> ResolvedToolPayload:
        """解析当前可用的联网工具

        参数:
            context: 运行上下文

        返回:
            ResolvedToolPayload: 工具载荷，联网关闭时为空
        """
        from zhenxun.services.ai.tools.engine.registry import resolve_tools

        model = context.run.current_model if context else None
        if context and context.state.get("_dsh_binding"):
            source = context.state.get("_dsh_search_source")
            mode = get_llm_config().web_search.mode
            service = _search_service() if mode in {"api", "auto"} else None
            reader = source == "native" and mode == "auto" and _fetch_only(service)
            tools = (
                [WebSearchToolkit()] if service and (source == "api" or reader) else []
            )
        else:
            tools = web_tools(model or self.model)
        payload = await resolve_tools(tools, context)
        if tools and not isinstance(tools[0], WebSearchToolkit):
            payload.instruction_builders.append(_web_instructions)
        return payload
