"""
LLM 请求执行

解析线路 -> 编码 -> 选择密钥 -> 发送 (重试 / 密钥轮换 / 线路故障转移) -> 解码。
"""

import asyncio
from collections.abc import Callable
from contextvars import ContextVar
from dataclasses import dataclass
import email.utils
import inspect
import json
import math
import re
import ssl
import time
from typing import Any

import httpx

from zhenxun.services.ai.config import PRESETS, ModelConfig, ProviderConfig
from zhenxun.services.ai.config.manager import get_llm_config
from zhenxun.services.ai.core.exceptions import (
    AuthenticationException,
    ConfigurationException,
    ContentFilteredException,
    ContextLengthExceededException,
    InvalidRequestException,
    LLMException,
    LocationNotSupportedException,
    NetworkTimeoutException,
    PermissionDeniedException,
    QuotaExceededException,
    RateLimitException,
    ResponseParseException,
    UpstreamServerException,
)
from zhenxun.services.ai.core.models import CancellationToken, ModelProfile
from zhenxun.services.ai.core.options import CommonLLMConfig, GenerationConfig
from zhenxun.services.ai.run.context import RunContext
from zhenxun.services.ai.utils.logger import log_llm as logger
from zhenxun.services.lifecycle.deadline import remaining_timeout
from zhenxun.services.network_proxy import ManagedAsyncClient, ProxyRequestError
from zhenxun.utils.pydantic_compat import model_copy
from zhenxun.utils.user_agent import get_user_agent

from .health import (
    credential_hint,
    effective_provider,
    health_manager,
    key_id,
    scope_id,
)
from .protocols import (
    HttpCall,
    get_task,
    native_tool_allowed,
    resolve_tool_choice,
)
from .stats import ModelStats

_COMMON_FIELDS = set(CommonLLMConfig.model_fields)
request_timeout: ContextVar[float | None] = ContextVar(
    "llm_request_timeout", default=None
)
"""设置后单次请求的超时取它与服务商超时中较小的一个（秒）"""


@dataclass
class Route:
    """一条可调用的线路：提供商 + 模型 + 能力档案"""

    provider: ProviderConfig
    model: ModelConfig
    profile: ModelProfile

    def __post_init__(self):
        self.model = model_copy(self.model)
        self.provider = effective_provider(self.provider, self.model)

    @property
    def health_id(self) -> str:
        return scope_id(self.provider, self.model.name)

    @property
    def name(self) -> str:
        return f"{self.provider.name}/{self.model.name}"

    @property
    def protocol(self) -> str:
        return self.model.protocol or self.provider.protocol

    @property
    def base_url(self) -> str:
        return self.provider.base_url

    @property
    def preset(self) -> dict[str, Any]:
        return PRESETS.get(self.provider.preset or "", {})

    def generation_config(self, override: GenerationConfig | None) -> GenerationConfig:
        """合并提供商参数、模型参数与请求配置，后者优先

        参数:
            override: 请求携带的生成配置

        返回:
            GenerationConfig: 合并后的配置
        """
        merged = GenerationConfig()
        for params in (self.provider.params, self.model.params):
            if not params:
                continue
            common = {k: v for k, v in params.items() if k in _COMMON_FIELDS}
            extra = {k: v for k, v in params.items() if k not in _COMMON_FIELDS}
            layer = GenerationConfig(common=CommonLLMConfig(**common), params=extra)
            merged = merged.merge_with(layer)
        config = merged.merge_with(override)
        # 模型身份由路由确定，不能由透传参数重新指定。
        config.params.pop("model", None)
        return config


def join_url(base_url: str, path: str) -> str:
    """拼接接口地址与路径"""
    return f"{base_url.rstrip('/')}/{path.lstrip('/')}" if path else base_url


def _is_tls_failure(error: BaseException) -> bool:
    """判断异常链中是否包含 TLS 错误

    参数:
        error: 异常

    返回:
        bool: 是否为 TLS 握手失败
    """
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        if isinstance(current, ssl.SSLError):
            return True
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    return False


class LLMHttpClient:
    """LLM 请求专用的 HTTP 客户端，连接尚未建立时允许重连一次"""

    def __init__(self, timeout: float = 120):
        self.timeout = timeout
        self._client: ManagedAsyncClient | None = None

    def _ensure_client(self) -> ManagedAsyncClient:
        if self._client is None or self._client.is_closed:

            async def discard_cookies(response: httpx.Response) -> None:
                # 连接可复用，但服务端设置的会话不能跟随下一把密钥。
                if "set-cookie" in response.headers:
                    client.cookies.clear()

            client = ManagedAsyncClient(
                headers=get_user_agent(),
                event_hooks={"response": [discard_cookies]},
                limits=httpx.Limits(max_connections=100, max_keepalive_connections=20),
                timeout=httpx.Timeout(self.timeout),
                follow_redirects=False,
            )
            self._client = client
        return self._client

    async def request(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        """发送请求，受当前生命周期剩余时间约束"""
        client = self._ensure_client()
        timeout = kwargs.get("timeout") or self.timeout
        if isinstance(timeout, httpx.Timeout):
            timeout = max(v or self.timeout for v in timeout.as_dict().values())
        limit = remaining_timeout(float(timeout))
        try:
            return await asyncio.wait_for(
                self._request_with_recovery(client, method, url, kwargs), limit
            )
        except asyncio.TimeoutError as error:
            raise httpx.ReadTimeout(f"超过 {limit:.0f} 秒未完成") from error

    async def _request_with_recovery(
        self, client, method: str, url: str, kwargs: dict
    ) -> httpx.Response:
        # httpx 只在连接建立阶段抛出 ConnectError / ConnectTimeout，此时请求
        # 尚未发出，可以安全重连一次；TLS 握手失败重连也无济于事。
        async with client.proxy_runtime.request_scope() as scope:
            try:
                return await client.request(method, url, **kwargs)
            except (ProxyRequestError, httpx.ConnectError, httpx.ConnectTimeout) as e:
                cause = e.__cause__ if isinstance(e, ProxyRequestError) else e
                if not isinstance(
                    cause, httpx.ConnectError | httpx.ConnectTimeout
                ) or _is_tls_failure(cause):
                    raise
                await asyncio.sleep(0.2)
                if (
                    client.proxy_runtime.stopping
                    or client.proxy_runtime.current is not scope.generation
                ):
                    raise
                logger.debug("AI 连接尚未建立，重新连接一次")
            return await client.request(method, url, **kwargs)

    async def close(self) -> None:
        """关闭连接池"""
        if self._client and not self._client.is_closed:
            await self._client.aclose()
        self._client = None


_clients: dict[tuple[str, int], LLMHttpClient] = {}


def get_http_client(provider: ProviderConfig) -> LLMHttpClient:
    """获取提供商共享的 HTTP 客户端"""
    key = (scope_id(provider), provider.timeout)
    if key not in _clients:
        _clients[key] = LLMHttpClient(provider.timeout)
    return _clients[key]


async def close_http_clients() -> None:
    """关闭全部 HTTP 客户端"""
    clients = list(_clients.values())
    _clients.clear()
    await asyncio.gather(*(c.close() for c in clients), return_exceptions=True)


def auth_headers(protocol: str, api_key: str) -> dict[str, str]:
    """生成协议对应的认证请求头"""
    if protocol == "anthropic":
        return {"x-api-key": api_key, "anthropic-version": "2023-06-01"}
    if protocol == "gemini":
        return {"x-goog-api-key": api_key}
    return {"Authorization": f"Bearer {api_key}"}


def _retry_after(response: httpx.Response, text: str) -> float | None:
    value = response.headers.get("retry-after")
    if value:
        try:
            seconds = float(value)
            return max(seconds, 0.0) if math.isfinite(seconds) else None
        except ValueError:
            try:
                parsed = email.utils.parsedate_to_datetime(value)
                return max(parsed.timestamp() - time.time(), 0.0)
            except (TypeError, ValueError, OverflowError, OSError):
                return None
    if match := re.search(r'"retryDelay"\s*:\s*"(\d+(?:\.\d+)?)s"', text):
        return float(match.group(1))
    return None


def _error_message(text: str) -> tuple[str, str]:
    try:
        data = json.loads(text)
    except ValueError:
        return text[:500], ""
    if isinstance(data, list) and data:
        data = data[0]
    if not isinstance(data, dict):
        return text[:500], ""
    error = data.get("error", data)
    if isinstance(error, dict):
        message = error.get("message") or error.get("msg") or text[:500]
        status = error.get("status") or error.get("code") or error.get("type") or ""
        return str(message), str(status)
    return str(error), ""


def map_http_error(response: httpx.Response, route_name: str) -> LLMException:
    """把 HTTP 错误响应映射为统一异常

    参数:
        response: 状态码 >= 300 的响应
        route_name: 脱敏线路标识

    返回:
        LLMException: 对应的异常
    """
    status = response.status_code
    text = response.content.decode("utf-8", errors="ignore")
    message, code = _error_message(text)
    lower = f"{message} {code} {text[:2000]}".lower()
    details: dict[str, Any] = {"status_code": status, "attempts": 1}
    if re.fullmatch(r"[0-9a-f]{32}", route_name):
        details["route"] = route_name[:10]
    prefix = f"模型服务请求失败（HTTP {status}）"
    if status in (400, 422, 500):
        from .capability import rejection_hints

        details.update(rejection_hints(lower))
    if 300 <= status < 400:
        return ConfigurationException("模型接口发生重定向，请配置最终地址。", details)
    if "location is not supported" in lower or (
        status in (400, 403) and "failed_precondition" in lower
    ):
        return LocationNotSupportedException(prefix, details)
    if status == 401 or "api_key_invalid" in lower or "api key not valid" in lower:
        details["hint"] = credential_hint(f"{code} {message}")
        details["retry_after"] = _retry_after(response, text)
        return AuthenticationException(prefix, details)
    if status == 403:
        if "country" in lower or "region" in lower or "unsupported" in lower:
            return LocationNotSupportedException(prefix, details)
        return PermissionDeniedException(prefix, details)
    if status == 404:
        return ConfigurationException(prefix, details)
    if status == 402:
        return QuotaExceededException(prefix, details)
    overflow = re.search(r"context.?length|maximum context|too many tokens", lower)
    if status == 413 or overflow or re.search(r"too long|exceeds max length", lower):
        details["input_overflow"] = status == 413 or (status == 400 and bool(overflow))
        return ContextLengthExceededException(prefix, details)
    if status == 429:
        details["retry_after"] = _retry_after(response, text)
        if re.search(r"per.?minute|perminute|rate", lower):
            return RateLimitException(prefix, details)
        if re.search(r"quota|insufficient|balance|billing|余额|欠费|exhausted", lower):
            return QuotaExceededException(prefix, details)
        return RateLimitException(prefix, details)
    if status >= 500:
        details["retry_after"] = _retry_after(response, text)
        return UpstreamServerException(prefix, details)
    if re.search(r"content.?filter|safety|sensitive|敏感|违规", lower):
        return ContentFilteredException(prefix, details)
    return InvalidRequestException(prefix, details)


def decode_response(parse, route, request, payload):
    """保留协议给出的业务错误，不向上转交含响应原文的解析异常。"""
    try:
        return parse(route, request, payload)
    except LLMException as error:
        error.details.update(route=route.health_id[:10], attempts=1)
        raise
    except (ValueError, TypeError, KeyError, AttributeError, IndexError, OverflowError):
        raise ResponseParseException(
            "模型响应结构无效", {"route": route.health_id[:10], "attempts": 1}
        ) from None


async def send(
    route: Route,
    call: HttpCall,
    api_key: str,
    token: CancellationToken | None = None,
) -> Any:
    """发送一次 HTTP 请求并返回 JSON 或二进制响应

    参数:
        route: 线路
        call: 编码后的请求
        api_key: 使用的密钥
        token: 取消令牌

    返回:
        Any: JSON 响应为 dict，raw 请求为 httpx.Response
    """
    if route.protocol != route.provider.protocol or (
        call.base_url and call.base_url.rstrip("/") != route.base_url
    ):
        raise ConfigurationException("请求目标与已确认的模型地址不一致。")
    for body in (call.json, call.data):
        if body and "model" in body and body["model"] != route.model.name:
            raise ConfigurationException(
                "请求模型与已确认的线路不一致，请移除 params.model。"
            )
    url = join_url(route.base_url, call.path)
    headers = httpx.Headers(route.provider.headers)
    headers.update(call.headers)
    headers.update(auth_headers(route.protocol, api_key))
    logger.debug(f"请求线路 {route.health_id[:10]} {route.protocol} {call.method}")
    timeout = route.provider.timeout
    if limit := request_timeout.get():
        timeout = min(timeout, limit)
    kwargs: dict[str, Any] = {"headers": headers, "timeout": timeout}
    if call.json is not None:
        kwargs["json"] = call.json
    if call.data is not None:
        kwargs["data"] = call.data
    if call.files is not None:
        kwargs["files"] = call.files
    request = asyncio.ensure_future(
        get_http_client(route.provider).request(call.method, url, **kwargs)
    )
    if token:
        token.link_future(request)
    try:
        response = await request
    except httpx.TimeoutException:
        raise NetworkTimeoutException("模型服务请求超时") from None
    except (httpx.HTTPError, ProxyRequestError):
        raise NetworkTimeoutException("模型服务网络请求失败") from None
    if response.status_code >= 300:
        raise map_http_error(response, route.health_id)
    if call.raw:
        if "json" in response.headers.get("content-type", "").lower():
            raise ResponseParseException("二进制接口返回了 JSON，未收到媒体数据")
        return response
    try:
        payload = response.json()
    except ValueError:
        raise ResponseParseException("模型响应不是有效的 JSON") from None
    if not isinstance(payload, dict):
        raise ResponseParseException("模型响应结构无效")
    return payload


def _no_key_error(route: Route) -> LLMException:
    provider = route.provider
    recovery = health_manager.key_recovery_time(provider)
    if recovery is None:
        return AuthenticationException(f"[{route.name}] 没有可用的 API 密钥")
    wait = max(int(recovery - time.time()), 1)
    return RateLimitException(
        f"[{route.name}] 所有密钥都在冷却中，约 {wait} 秒后恢复",
        details={"retry_after": wait},
    )


@dataclass
class _RequestBudget:
    """一次模型调用内共享额外发送次数与截止时间，切换线路不重置。"""

    remaining: int
    deadline: float
    backup: bool = False
    sent: int = 0
    resolve: Callable[[], list[Route]] | None = None
    prepare_media: Callable | None = None
    context: RunContext | None = None
    media_parent: "_RequestBudget | None" = None

    def charge_media(self):
        """转述只在即将发出时计费，并为主请求留一次机会。"""
        if self.remaining <= 1:
            raise LLMException("预算已不足以转述媒体。")
        self.remaining -= 1
        self.sent += 1

    async def check_access(self, token):
        """异步处理、退避或工具执行后，不能沿用先前的管理授权。"""
        if token:
            token.raise_if_cancelled()
        if self.context and (check := self.context.run.management_check):
            allowed = check()
            if inspect.isawaitable(allowed):
                allowed = await allowed
            if not allowed:
                raise LLMException("管理授权已失效，未继续请求。", {"local": True})
            if token:
                token.raise_if_cancelled()
        if self.context:
            from zhenxun.services.ai.utils.runtime import PermissionUtils

            PermissionUtils.ensure_current(self.context)
        if time.monotonic() >= self.deadline:
            raise NetworkTimeoutException("模型请求总时限已到", {"local": True})

    def check_target(self, route, api_key, request):
        """发送前按当前配置复核原目标，不能将已编码的载荷改投新地址。"""
        if self.resolve is None:
            return
        live = next(
            (item for item in self.resolve() if item.health_id == route.health_id), None
        )
        if live and live.profile != route.profile:
            needs = request_needs(request)
            if live.profile.context_window != route.profile.context_window or (
                unmet_needs(live, needs) - unmet_needs(route, needs)
            ):
                raise ConfigurationException("线路能力已变更，请重新请求。")
        if (
            not live
            or live.provider.headers != route.provider.headers
            or api_key not in health_manager.available_keys(live.provider, set())
        ):
            raise ConfigurationException(
                "模型线路或授权已变更，未继续向原目标发送。", {"local": True}
            )

    @classmethod
    def start(cls, request, retries: int):
        """在首次编码前合并请求、运行和停机时限。"""
        timeout = getattr(request, "timeout", None) or math.inf
        deadline = time.monotonic() + remaining_timeout(timeout)
        context = request.extra.get("run_context")
        if not isinstance(context, RunContext):
            context = None
        parent = request.extra.get("_media_budget")
        if parent:
            deadline = min(deadline, parent.deadline)
        if context and context.run.budget.get("deadline"):
            deadline = min(deadline, context.run.budget["deadline"])
        return cls(
            1 if request.extra.get("_single_attempt") else 1 + retries,
            deadline,
            context=context,
            media_parent=parent,
        )

    async def dispatch(self, route, call, api_key, token):
        """只给实际发送计次，换线后不超过原请求剩余时间。"""
        seconds = self.deadline - time.monotonic()
        if seconds <= 0:
            raise NetworkTimeoutException("模型请求总时限已到")
        if self.media_parent:
            self.media_parent.charge_media()
        self.remaining -= 1
        self.sent += 1
        limit = request_timeout.set(min(request_timeout.get() or math.inf, seconds))
        try:
            return await send(route, call, api_key, token)
        finally:
            request_timeout.reset(limit)


async def call_route(
    route: Route,
    task: str,
    request: Any,
    token: CancellationToken | None = None,
    *,
    budget: _RequestBudget | None = None,
) -> Any:
    """在单条线路上执行请求，处理同线路重试、能力降级与密钥轮换

    参数:
        route: 线路
        task: 任务类型
        request: 统一请求对象
        token: 取消令牌
        budget: 线路组共享的发送预算

    返回:
        Any: 统一响应对象
    """
    from .capability import adapt_route, observe_response

    settings = get_llm_config().client_settings
    budget = budget or _RequestBudget.start(request, settings.max_retries)
    build, parse = get_task(route.protocol, task)
    cooldowns = {"rate": settings.rate_limit_cooldown, "quota": settings.quota_cooldown}
    provider = route.provider
    tried: set[str] = set()
    context = request.extra.get("run_context") if task == "chat" else None
    affinity = None
    if isinstance(context, RunContext) and context.run.source:
        affinity = context.run.root_session_id or context.session_id
    api_key = health_manager.pick_key(provider, tried, affinity=affinity)
    if api_key is None:
        raise _no_key_error(route)

    async def prepare(current):
        if budget.prepare_media:
            current = await budget.prepare_media(current, [route], token, budget=budget)
        if fit := current.extra.get("_fit_route"):
            current = await fit(current, route)
        return current

    await budget.check_access(token)
    original = request
    request = await prepare(original)
    call = await build(route, request)
    attempt = 0
    adaptations = 0
    while True:
        await budget.check_access(token)
        budget.check_target(route, api_key, request)
        report = {"target": route.name, "status": "pending"}
        if task == "chat" and budget.context and not budget.media_parent:
            budget.context.run.model_request = report
        try:
            payload = await budget.dispatch(route, call, api_key, token)
            response = decode_response(parse, route, request, payload)
            report["status"] = "completed"
        except LLMException as e:
            report["status"] = "failed"
            if (
                isinstance(e, ContextLengthExceededException)
                and e.details.get("input_overflow")
                and task == "chat"
                and budget.remaining
                and not budget.backup
                and time.monotonic() < budget.deadline
                and (reduce_history := request.extra.pop("_reduce_history", None))
                and (shorter := reduce_history(request.messages))
            ):
                request = model_copy(request, update={"messages": shorter})
                call = await build(route, request)
                continue
            adapted = (
                adapt_route(route, request, call.json or {}, e)
                if budget.remaining and adaptations < 3
                else None
            )
            if adapted is not None:
                adaptations += 1
                lost_vision = route.profile.accepts_input(
                    "image"
                ) and not adapted.profile.accepts_input("image")
                route = adapted
                if lost_vision:
                    request = await prepare(original)
                call = await build(route, request)
                continue
            if budget.remaining and e.should_rotate_key:
                tried.add(key_id(api_key))
                other = health_manager.pick_key(provider, tried, affinity=affinity)
                if other:
                    health_manager.record_key_failure(provider, api_key, e, cooldowns)
                    api_key = other
                    logger.info(f"{route.health_id[:10]} 切换密钥: {type(e).__name__}")
                    continue
            if (
                budget.remaining
                and e.is_retryable
                and not (budget.backup and e.should_failover)
            ):
                delay = e.details.get("retry_after") or min(
                    settings.retry_delay * 2**attempt, 30
                )
                if delay <= 30 and time.monotonic() + delay < budget.deadline:
                    attempt += 1
                    wait = asyncio.create_task(asyncio.sleep(delay))
                    if token:
                        token.link_future(wait)
                    await wait
                    continue
            health_manager.record_key_failure(provider, api_key, e, cooldowns)
            raise
        health_manager.record_key_success(provider, api_key)
        observe_response(route, request, response)
        return response


def _check_tool_pairs(request) -> None:
    """工具结果必须紧跟对应调用；不能靠删除结果或重放工具补齐。"""
    pending: dict[str, str] = {}
    for message in request.messages:
        if message.role == "tool":
            for item in message.tool_returns:
                if pending.pop(item.tool_call_id, None) != item.tool_name:
                    raise LLMException("工具结果与调用不匹配，已停止续答。")
            continue
        if pending:
            break
        if message.role == "assistant":
            native = {item.tool_call_id for item in message.tool_returns}
            for call in message.tool_calls:
                if call.id in native:
                    continue
                if not call.id or call.id in pending:
                    raise LLMException("工具调用缺少唯一编号，已停止续答。")
                pending[call.id] = call.tool_name
    if pending:
        raise LLMException("工具结果不完整，已停止续答。")


def request_needs(request: Any) -> set[str]:
    """对话请求需要线路具备的能力

    参数:
        request: 统一请求对象

    返回:
        set[str]: image / audio / video / file (媒体输入)、tools (函数工具)、
            web_search (原生网页搜索)
    """
    from zhenxun.services.ai.core.messages import (
        AudioPart,
        ChatRequest,
        FilePart,
        ImagePart,
        VideoPart,
    )

    if not isinstance(request, ChatRequest):
        return set()
    modalities = {
        ImagePart: "image",
        AudioPart: "audio",
        VideoPart: "video",
        FilePart: "file",
    }
    needs = {
        modalities[type(part)]
        for message in request.messages
        for part in message.content
        if type(part) in modalities
    }
    if any(message.role == "tool" for message in request.messages):
        needs.add("tools")
    tools = request.tools or []
    items = tools.values() if isinstance(tools, dict) else tools
    for tool in items:
        if getattr(tool, "execution_side", "client") != "server":
            if resolve_tool_choice(request.tool_choice, "AUTO")[0] != "none":
                needs.add("tools")
        elif getattr(tool, "type_id", "") == "web_search":
            needs.add("web_search")
    return needs


def unmet_needs(route: Route, needs: set[str]) -> set[str]:
    """线路不具备的请求能力

    参数:
        route: 线路
        needs: 请求需要的能力

    返回:
        set[str]: 线路缺少的能力
    """
    from .protocols import encodable_inputs

    checks = {
        "tools": lambda: route.profile.tools,
        "web_search": lambda: native_tool_allowed(route, "web_search"),
    }
    media = encodable_inputs(route.protocol)
    return {
        need
        for need in needs
        if not (
            checks[need]()
            if need in checks
            else need in media and route.profile.accepts_input(need)
        )
    }


def _order_routes(routes: list[Route], order: list[int], request: Any) -> list[int]:
    """按请求需要的能力排列候选线路：能力齐全的优先，有其他线路可用时
    跳过不支持函数调用的线路"""
    needs = request_needs(request)
    if not needs:
        return order
    missing = {index: unmet_needs(routes[index], needs) for index in order}
    order = [index for index in order if "tools" not in missing[index]]
    if not order:
        raise ConfigurationException("没有支持本轮工具调用或结果回传的模型线路。")
    ranked = sorted(order, key=lambda index: len(missing[index]))
    if ranked[0] != order[0]:
        logger.debug(
            f"请求需要 {'、'.join(sorted(needs))}，优先使用 {routes[ranked[0]].name}"
        )
    return ranked


async def execute(
    task: str,
    routes: list[Route],
    request: Any,
    token: CancellationToken | None = None,
    *,
    target: str | None = None,
    resolve: Callable[[], list[Route]] | None = None,
    prepare_media: Callable | None = None,
) -> Any:
    """按顺序在多条线路上执行请求，失败时故障转移

    参数:
        task: 任务类型
        routes: 候选线路
        request: 统一请求对象
        token: 取消令牌
        target: 本次请求指定的模型或路由组
        resolve: 重新核验当前配置的解析函数
        prepare_media: 按实际线路转换媒体

    返回:
        Any: 统一响应对象
    """
    settings = get_llm_config().client_settings
    budget = _RequestBudget.start(request, settings.max_retries)
    budget.resolve = resolve
    budget.prepare_media = prepare_media
    if token:
        token.raise_if_cancelled()
    run = budget.context.run if budget.context else None
    conversion = budget.media_parent is not None
    key = (f"media:{task}", "") if conversion else (task, target or "")
    preferred = None
    grouped = len(routes) > 1
    if run:
        allowed = run.route_scopes.setdefault(
            key, frozenset(r.health_id for r in routes)
        )
        grouped = len(allowed) > 1
        routes = [r for r in routes if r.health_id in allowed]
        if not routes:
            raise ConfigurationException("本轮原有模型线路已撤销，请重新发起对话。")
        preferred = run.working_routes.get(key)
    order = list(range(len(routes)))
    if task == "chat":
        _check_tool_pairs(request)
        order = _order_routes(routes, order, request)
    if preferred:
        order.sort(key=lambda i: routes[i].health_id != preferred)
    errors: list[str] = []
    last_error: LLMException | None = None

    async def attempt(index: int) -> Any:
        route = routes[index]
        started = time.monotonic()
        try:
            response = await call_route(route, task, request, token, budget=budget)
        except LLMException as e:
            e.details.update(
                stage="request", route=route.health_id[:10], attempts=budget.sent
            )
            ModelStats.record(route.name, task, False, time.monotonic() - started)
            local = e.details.get("local") or (
                isinstance(e, ConfigurationException)
                and not e.details.get("status_code")
            )
            if (
                e.should_failover
                and not local
                and not isinstance(e, ContextLengthExceededException)
                and time.monotonic() < budget.deadline
            ):
                health_manager.record_route_failure(
                    route.health_id, e, settings.route_cooldown
                )
            raise
        latency = time.monotonic() - started
        health_manager.record_route_success(route.health_id)
        ModelStats.record(route.name, task, True, latency, response)
        request.extra["_working_route"] = route.health_id
        if run:
            run.working_routes[key] = route.health_id
            if task == "chat" and not conversion:
                run.actual_model = route.name
        return response

    # 仅考虑路由组内通过能力筛选的线路；预览不能消耗半开探测名额。
    fallback = None
    if grouped:
        keyed = [
            i for i in order if health_manager.available_keys(routes[i].provider, set())
        ]
        if not keyed:
            raise _no_key_error(routes[order[0]])
        order = [
            i
            for i in keyed
            if health_manager.route_available(routes[i].health_id, reserve=False)
        ]
        if not order:
            fallback = health_manager.best_fallback(
                [routes[i].health_id for i in keyed]
            )
            if not fallback:
                raise UpstreamServerException("所有可用线路均在探测中，请稍后重试")
            order = [next(i for i in keyed if routes[i].health_id == fallback)]
    for position, index in enumerate(order):
        route = routes[index]
        if token:
            token.raise_if_cancelled()
        if not budget.remaining or time.monotonic() >= budget.deadline:
            break
        if grouped and not health_manager.route_available(
            route.health_id, force=bool(fallback)
        ):
            errors.append(f"{route.health_id[:10]}(熔断中)")
            continue
        budget.backup = position + 1 < len(order)
        try:
            return await attempt(index)
        except LLMException as e:
            if (
                request.extra.get("_single_attempt")
                or not grouped
                or not e.should_failover
                or not budget.remaining
            ):
                raise
            errors.append(f"{route.health_id[:10]}({type(e).__name__})")
            last_error = e
        finally:
            if grouped:
                health_manager.release_probe(route.health_id)
    if time.monotonic() >= budget.deadline:
        raise NetworkTimeoutException("模型请求总时限已到")
    raise UpstreamServerException(
        f"所有线路均失败: {', '.join(errors)}",
        details=last_error.details if last_error else {},
        cause=last_error,
    ) from last_error
