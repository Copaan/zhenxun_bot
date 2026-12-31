"""AI 模型发现、能力库更新与模型测试、核验"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Literal

from fastapi import APIRouter, HTTPException
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
import httpx
from pydantic import BaseModel, Field

from zhenxun.services.ai.config import get_llm_config
from zhenxun.services.ai.config.models import ModelConfig, ProviderConfig
from zhenxun.services.ai.core.exceptions import (
    AuthenticationException,
    ConfigurationException,
    EmptyResponseException,
    InvalidRequestException,
    LLMException,
    LocationNotSupportedException,
    NetworkTimeoutException,
    NoImageException,
    QuotaExceededException,
    RateLimitException,
    ResponseParseException,
    error_summary,
)
from zhenxun.services.ai.llm.capability import (
    CHECK_ITEMS,
    DEFAULT_CHECK_ITEMS,
    check_status,
    minimal_request,
    probe_once,
    run_check,
)
from zhenxun.services.ai.llm.capability import (
    check_model as check_draft,
)
from zhenxun.services.ai.llm.client import Route
from zhenxun.services.ai.llm.discovery import discover_models as fetch_models
from zhenxun.services.ai.llm.discovery import save_snapshots
from zhenxun.services.ai.llm.health import effective_provider, health_manager, scope_id
from zhenxun.services.ai.llm.manager import clear_all_cache
from zhenxun.services.ai.llm.profile import refresh_catalog
from zhenxun.services.log import logger
from zhenxun.utils.pydantic_compat import model_dump, parse_as

from ....base_model import Result
from ....utils import authentication
from ._store import (
    clean_keys,
    config_revision,
    discovered_profile,
    draft_profile,
    load_config,
    read_config,
    validate_ai,
)

router = APIRouter()

_DISCOVERY_TIMEOUT = 12
_TEST_TIMEOUT = 60


class ProbeCredentials(BaseModel):
    expected_revision: str | None = Field(default=None, min_length=64, max_length=64)
    provider_name: str | None = Field(default=None, max_length=80)
    saved_provider_name: str | None = Field(default=None, max_length=80)
    preset: str | None = Field(default=None, max_length=64)
    protocol: str | None = Field(default=None, max_length=64)
    base_url: str | None = Field(default=None, max_length=500)
    api_key: str | None = None
    saved_key_slots: list[int] | None = None
    headers: dict[str, str] | None = None
    params: dict[str, Any] | None = None
    draft_only: bool = False


class ProviderDiscoveryRequest(ProbeCredentials):
    pass


class ModelTestRequest(ProbeCredentials):
    model: str
    task: Literal["chat", "embedding", "rerank", "image", "tts", "stt"] = "chat"
    confirmed_paid_request: bool = False
    timeout: int | None = Field(default=None, ge=1, le=1800)
    model_settings: dict[str, Any] | None = Field(default=None, alias="model_config")


class ModelCheckRequest(ModelTestRequest):
    items: list[str] = Field(default_factory=lambda: list(DEFAULT_CHECK_ITEMS))


def _probe_error(status_code: int, code: str, message: str) -> HTTPException:
    return HTTPException(
        status_code=status_code, detail={"code": code, "message": message}
    )


_PROBE_ERRORS: tuple[tuple[Any, int, str, str], ...] = (
    (
        LocationNotSupportedException,
        422,
        "provider_location_unsupported",
        "服务商不支持当前出口所在地区。",
    ),
    (
        AuthenticationException,
        422,
        "provider_credentials_invalid",
        "服务商拒绝了当前凭据。",
    ),
    (
        RateLimitException | QuotaExceededException,
        429,
        "provider_rate_limited",
        "服务商当前限流或额度不可用。",
    ),
    (
        asyncio.TimeoutError | httpx.TimeoutException | NetworkTimeoutException,
        504,
        "provider_timeout",
        "连接服务商超时。",
    ),
    (httpx.NetworkError, 502, "provider_unreachable", "无法连接到服务商。"),
    (EmptyResponseException, 502, "provider_empty_response", "模型返回了空回复。"),
    (NoImageException, 502, "provider_no_image", "模型没有生成图片。"),
    (
        ResponseParseException,
        502,
        "provider_response_parse_failed",
        "服务商响应与所选 API 协议不匹配。",
    ),
    (
        ConfigurationException,
        422,
        "provider_protocol_mismatch",
        "所选 API 协议、地址或模型配置不匹配。",
    ),
)


def _map_probe_error(error: Exception) -> HTTPException:
    """把服务商探测异常转换为前端可读的错误

    参数:
        error: 探测异常

    返回:
        HTTPException: 带错误码与说明的异常
    """
    from zhenxun.services.network_proxy import ProxyPolicyError, ProxyRequestError

    if isinstance(error, ProxyPolicyError | ProxyRequestError):
        return _probe_error(
            502, error.code, "代理配置、连接或认证失败，请检查网络代理设置。"
        )
    if isinstance(error, LLMException):
        status = error.details.get("status_code")
        if status == 404:
            return _probe_error(404, "model_not_found", "服务商未找到指定模型或接口。")
        if isinstance(status, int) and 300 <= status < 400:
            return _probe_error(
                422,
                "provider_redirect",
                "服务商返回重定向，未转发凭据，请填写最终接口地址。",
            )
    if isinstance(error, InvalidRequestException):
        fields = error.details.get("fields", [])
        return _probe_error(
            422,
            "provider_request_invalid",
            "服务商拒绝了请求参数，请检查模型参数及服务商限制。"
            + (f" 涉及字段：{', '.join(fields)}。" if fields else ""),
        )
    for types, status_code, code, message in _PROBE_ERRORS:
        if isinstance(error, types):
            return _probe_error(status_code, code, message)
    return _probe_error(
        502, "provider_request_failed", "服务商请求失败，请查看后台脱敏日志。"
    )


def _saved_provider(
    name: str | None, expected_revision: str | None
) -> ProviderConfig | None:
    """查找已保存的服务商，提供修订号时读取配置文件并校验修订号

    参数:
        name: 服务商名称
        expected_revision: 前端持有的配置修订号

    返回:
        ProviderConfig | None: 已保存的服务商
    """
    if expected_revision is None:
        config = get_llm_config()
    else:
        content = read_config()
        if config_revision(content) != expected_revision:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "configuration_revision_conflict",
                    "message": "AI 配置已变化，请重新加载后再测试。",
                },
            )
        config = validate_ai(load_config(content)["AI"], strict_references=False)
    if not name:
        return None
    return next(
        (item for item in config.providers if item.name.casefold() == name.casefold()),
        None,
    )


async def _probe_target(
    payload: ProbeCredentials,
    saved: ProviderConfig | None,
    *,
    model: ModelConfig | None = None,
    timeout: int | None = None,
) -> tuple[ProviderConfig, list[str], ProviderConfig | None]:
    """确定探测使用的服务商与候选密钥

    已保存的密钥只会发往该服务商保存的协议和地址；使用已保存密钥时
    可用密钥优先，否则只使用临时密钥。

    参数:
        payload: 草稿连接设置及当前保留的已存密钥槽位
        saved: 已核对配置修订的服务商
        model: 已合并的模型草稿，发现接口不使用模型覆盖
        timeout: 请求超时

    返回:
        tuple[ProviderConfig, list[str], ProviderConfig | None]: 服务商、候选密钥，
            以及使用已保存密钥时用于记录健康状态的已保存服务商
    """
    preset, base_url = payload.preset, payload.base_url
    if preset is None and saved is not None:
        preset = saved.preset
    if base_url is None:
        base_url = saved.base_url if saved else ""
    try:
        provider = ProviderConfig(
            name=str(
                payload.provider_name or (saved.name if saved else "draft-provider")
            ),
            preset=preset,
            protocol=payload.protocol or (saved.protocol if saved else ""),
            base_url=base_url,
            models=[model] if model else [],
            timeout=int(timeout or (saved.timeout if saved else _DISCOVERY_TIMEOUT)),
        )
    except ValueError:
        raise _probe_error(
            422, "provider_protocol_mismatch", "所选预设、协议或地址无效。"
        ) from None
    provider = effective_provider(provider, model)
    temporary_key = str(payload.api_key or "").strip()
    if saved:
        original = saved.get_model(model.name) if model else None
        saved = effective_provider(saved, original)
    if (
        saved
        and (provider.protocol, provider.base_url) != (saved.protocol, saved.base_url)
        and (not temporary_key or temporary_key in saved.api_keys)
    ):
        raise _probe_error(
            422,
            "provider_credentials_scope_mismatch",
            "修改协议或接口地址后，请填写临时 API Key 再测试。",
        )
    saved_keys = clean_keys(saved.api_keys) if saved else []
    if not temporary_key and payload.saved_key_slots is not None:
        slots = payload.saved_key_slots
        if not payload.expected_revision or any(
            i < 0 or i >= len(saved_keys) for i in slots
        ):
            raise _probe_error(409, "stale_key_slots", "密钥列表已变化，请重新加载。")
        saved_keys = list(dict.fromkeys(saved_keys[i] for i in slots))
    if not provider.base_url or not (temporary_key or saved_keys):
        raise _probe_error(
            422,
            "provider_credentials_incomplete",
            "请填写接口地址和有效 API Key。",
        )
    if temporary_key:
        return provider, [temporary_key], None
    assert saved is not None
    provider.headers = dict(
        saved.headers if payload.headers is None else payload.headers
    )
    provider.params = dict(saved.params if payload.params is None else payload.params)
    available = set(health_manager.available_keys(saved, set()))
    keys = sorted(saved_keys, key=lambda key: key not in available)
    draft = (
        payload.draft_only
        or provider.headers != saved.headers
        or provider.params != saved.params
    )
    return provider, keys, None if draft else saved


async def _try_keys(
    keys: list[str], health: ProviderConfig | None, call: Any
) -> tuple[str, Any]:
    """依次用候选密钥发起请求，凭据被拒绝时换下一个

    参数:
        keys: 候选密钥
        health: 记录密钥健康状态的已保存服务商，为空时不记录
        call: 接收密钥并发起请求的协程函数

    返回:
        tuple[str, Any]: 成功的密钥与请求结果
    """
    settings = get_llm_config().client_settings
    cooldowns = {"rate": settings.rate_limit_cooldown, "quota": settings.quota_cooldown}
    rejected: AuthenticationException | None = None
    for attempt, key in enumerate(keys, 1):
        try:
            return key, await call(key)
        except LLMException as error:
            error.details["attempts"] = attempt
            if health:
                error.details["route"] = scope_id(health)[:10]
                health_manager.record_key_failure(health, key, error, cooldowns)
            if not isinstance(error, AuthenticationException):
                raise
            rejected = error
    assert rejected is not None
    raise rejected


async def _model_target(
    payload: ModelTestRequest,
) -> tuple[Route, list[str], ProviderConfig | None]:
    """校验付费确认与模型名称，确定测试使用的线路与候选密钥

    参数:
        payload: 模型测试请求

    返回:
        tuple[Route, list[str], ProviderConfig | None]: 线路、候选密钥与
            记录健康状态的已保存服务商
    """
    if not payload.confirmed_paid_request:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "paid_test_confirmation_required",
                "message": "模型测试可能产生费用，请确认后重试。",
            },
        )
    if "/" not in payload.model:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "model_name_invalid",
                "message": "模型名称必须包含服务商前缀。",
            },
        )
    model_provider_name, model_name = payload.model.split("/", 1)
    name = payload.provider_name or model_provider_name
    saved = _saved_provider(
        payload.saved_provider_name or name, payload.expected_revision
    )
    model = None
    if saved and payload.model_settings is None:
        model = saved.get_model(model_name)
    if not model:
        try:
            model = parse_as(
                ModelConfig, {**(payload.model_settings or {}), "name": model_name}
            )
        except ValueError:
            raise _probe_error(422, "model_name_invalid", "模型设置无效。") from None
    provider, keys, health = await _probe_target(
        payload,
        saved,
        model=model,
        timeout=min(payload.timeout or _TEST_TIMEOUT, _TEST_TIMEOUT),
    )
    route = Route(provider, model, draft_profile(provider, model))
    if not route.profile.supports_task(payload.task):
        raise _probe_error(
            422,
            "model_task_unsupported",
            f"该模型的能力档案未包含 {payload.task} 任务，可在模型能力中调整。",
        )
    return route, keys, health


async def _run_model_probe(
    payload: ModelTestRequest, label: str, call: Any
) -> tuple[Route, Any, float]:
    """依次用候选密钥执行模型测试，记录密钥与线路健康状态

    参数:
        payload: 模型测试请求
        label: 日志中的操作名称
        call: 接收线路与密钥并发起请求的协程函数

    返回:
        tuple[Route, Any, float]: 线路、请求结果与耗时 (毫秒)
    """
    route, keys, health = await _model_target(payload)
    route_name = scope_id(health or route.provider, route.model.name)
    started = time.monotonic()
    try:
        key, result = await _try_keys(keys, health, lambda key: call(route, key))
    except HTTPException:
        raise
    except Exception as error:
        if isinstance(error, LLMException):
            error.details["route"] = route_name[:10]
        logger.warning(
            f"AI 模型{label}失败 | task={payload.task} | "
            f"{error_summary(error, label)}",
            "WebUi",
        )
        if health and (
            isinstance(error, httpx.HTTPError)
            or (isinstance(error, LLMException) and error.should_failover)
        ):
            health_manager.record_route_failure(
                route_name, error, get_llm_config().client_settings.route_cooldown
            )
        raise _map_probe_error(error) from None
    latency_ms = (time.monotonic() - started) * 1000
    if health:
        health_manager.record_key_success(health, key)
        health_manager.record_route_success(route_name)
    return route, result, latency_ms


@router.post(
    "/providers/discover",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def discover_models(payload: ProviderDiscoveryRequest) -> Result:
    provider, keys, health = await _probe_target(
        payload,
        _saved_provider(
            payload.saved_provider_name or payload.provider_name,
            payload.expected_revision,
        ),
    )
    started = time.monotonic()
    try:
        key, models = await _try_keys(
            keys, health, lambda key: fetch_models(provider, key)
        )
    except HTTPException:
        raise
    except Exception as error:
        logger.warning(
            error_summary(error, "模型发现"),
            "WebUi",
        )
        raise _map_probe_error(error) from None
    latency = round((time.monotonic() - started) * 1000)
    if health:
        health_manager.record_key_success(health, key)
    saved = _saved_provider(payload.saved_provider_name or payload.provider_name, None)
    if (
        health
        and saved
        and saved.name == provider.name
        and (saved.protocol, saved.base_url)
        == (
            provider.protocol,
            provider.base_url,
        )
    ):
        save_snapshots(provider, models)
        clear_all_cache()
    logger.info(
        "AI Provider 探测成功 | "
        f"protocol={provider.protocol} | models={len(models)} | latency={latency}ms",
        "WebUi",
    )
    return Result.ok(
        {
            "models": sorted(models),
            "profiles": {
                name: discovered_profile(provider, name, snapshot)
                for name, snapshot in models.items()
            },
            "latency_ms": latency,
        }
    )


@router.post(
    "/catalog/refresh",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def update_catalog() -> Result:
    try:
        status = await refresh_catalog()
    except Exception as error:
        logger.warning(error_summary(error, "模型能力库更新"), "WebUi")
        raise HTTPException(
            status_code=502,
            detail={
                "code": "catalog_refresh_failed",
                "message": "能力库下载失败，请检查网络代理或能力库地址。",
            },
        ) from None
    clear_all_cache()
    return Result.ok(status)


@router.post(
    "/models/test",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def test_model(payload: ModelTestRequest) -> Result:
    async def call(route: Route, key: str) -> None:
        await probe_once(
            route, payload.task, minimal_request(payload.task, route.protocol), key
        )

    _, _, latency_ms = await _run_model_probe(payload, "测试", call)
    return Result.ok(
        {"ok": True, "latency_ms": round(latency_ms), "task": payload.task}
    )


@router.post(
    "/models/check",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def check_model(payload: ModelCheckRequest) -> Result:
    items = [item for item in payload.items if item in CHECK_ITEMS]
    temporary = bool(
        (payload.api_key or "").strip()
        or payload.draft_only
        or payload.headers is not None
        or payload.params is not None
    )
    check = check_draft if temporary else run_check
    route, results, latency_ms = await _run_model_probe(
        payload, "核验", lambda route, key: check(route, key, items)
    )
    return Result.ok(
        {
            "latency_ms": round(latency_ms),
            "results": results,
            "check": {
                "status": "checked",
                "checked_at": time.time(),
                "results": results,
            }
            if temporary
            else check_status(route.provider, route.model),
            "resolved_profile": jsonable_encoder(
                model_dump(draft_profile(route.provider, route.model))
            ),
        }
    )
