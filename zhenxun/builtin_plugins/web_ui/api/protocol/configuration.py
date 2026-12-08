from __future__ import annotations

import asyncio
import hashlib
from io import StringIO
import json
import os
from pathlib import Path
import time
from typing import Annotated, Any, Literal
from urllib.parse import urlsplit, urlunsplit

from dotenv import dotenv_values
from fastapi import APIRouter, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse
import httpx
from pydantic import BaseModel, Field

from zhenxun.adapters.qq_official.config import (
    QQLauncherSettings,
    QQOfficialBotConfig,
    QQOfficialConfig,
    QQOfficialConfigError,
    QQOfficialIntent,
    merge_qq_bot_config,
    validate_builtin_ingress,
    validate_qq_config_data,
)
from zhenxun.adapters.qq_official.diagnostics import (
    public_error_from_exception,
    safe_avatar_url,
    update_public_identity,
)
from zhenxun.services.log import logger
from zhenxun.services.runtime_mutation import managed_mutation
from zhenxun.utils._restart_utils import issue_restart_ticket
from zhenxun.utils.pydantic_compat import model_dump

from ...apply_result import (
    APPLY_NO_CHANGE,
    APPLY_RESTART_PENDING,
    apply_result_data,
    env_change_impact,
    update_pending_restart,
)
from ...base_model import Result
from ...config_validation import (
    ConfigurationValidationError,
    validate_dotenv,
    validation_detail,
)
from ...restart_service import current_access_status
from ...utils import authentication
from ..configure.persistence import _write_transaction

router = APIRouter()
PROTOCOL_ENV_LOCK = asyncio.Lock()

_ENV_FILE = Path(".env.dev")
_ENV_TEMPLATE = Path(".env.example")
_AUTH_URL = "https://api.bot.qq.com/app/getAppAccessToken"
_ME_URL = "https://api.bot.qq.com/users/@me"
_TIMEOUT = httpx.Timeout(10.0, connect=5.0)
_PROTOCOL_ENV_KEYS = {
    "ONEBOT_REVERSE_WS_HOST",
    "ONEBOT_ACCESS_TOKEN",
    "QQ_ADAPTER_LOAD",
    "QQ_BOTS",
    "QQ_PROACTIVE_FALLBACK",
    "QQ_VERIFY_WEBHOOK",
    "QQ_WEBHOOK_MODE",
    "QQ_WEBHOOK_PUBLIC_BASE_URL",
    "QQ_WEBHOOK_LISTEN_HOST",
    "QQ_WEBHOOK_LISTEN_PORT",
    "QQ_WEBHOOK_TLS_CERTFILE",
    "QQ_WEBHOOK_TLS_KEYFILE",
    "TELEGRAM_ADAPTER_LOAD",
}
_PROTOCOL_DEFAULTS: dict[str, Any] = {
    "ONEBOT_REVERSE_WS_HOST": "",
    "ONEBOT_ACCESS_TOKEN": "",
    "QQ_ADAPTER_LOAD": False,
    "QQ_BOTS": [],
    "QQ_PROACTIVE_FALLBACK": True,
    "QQ_VERIFY_WEBHOOK": True,
    "QQ_WEBHOOK_MODE": "external",
    "QQ_WEBHOOK_PUBLIC_BASE_URL": "",
    "QQ_WEBHOOK_LISTEN_HOST": "0.0.0.0",
    "QQ_WEBHOOK_LISTEN_PORT": 443,
    "QQ_WEBHOOK_TLS_CERTFILE": "",
    "QQ_WEBHOOK_TLS_KEYFILE": "",
    "TELEGRAM_ADAPTER_LOAD": False,
}


class QQCredentialProbe(BaseModel):
    id: str = Field(min_length=1, max_length=128)
    secret: str | None = Field(default=None, max_length=512)


class QQBotForm(BaseModel):
    id: str = Field(min_length=1, max_length=128)
    secret: str | None = Field(default=None, max_length=512)
    use_websocket: bool = False
    intent: QQOfficialIntent | None = None
    shard: tuple[int, int] | None = None


class ProtocolConfigurationUpdate(BaseModel):
    expected_revision: str = Field(min_length=64, max_length=64)
    onebot_access_token: str | None = Field(default=None, max_length=1024)
    onebot_reverse_ws_host: str | None = Field(default=None, max_length=253)
    qq_enabled: bool
    qq_bots: list[QQBotForm] = Field(default_factory=list)
    qq_proactive_fallback: bool | None = None
    telegram_enabled: bool | None = None
    qq_webhook_mode: Literal["external", "builtin_https"] = "external"
    qq_webhook_public_base_url: str = ""
    qq_webhook_listen_host: str = "0.0.0.0"
    qq_webhook_listen_port: int = Field(default=443, ge=1, le=65535)
    qq_webhook_tls_certfile: str = ""
    qq_webhook_tls_keyfile: str = ""


def _source_path() -> Path:
    from zhenxun.configs.environment import environment_file

    source = environment_file(
        template=True, preferred=_ENV_FILE, template_path=_ENV_TEMPLATE
    )
    if source.exists():
        return source
    raise HTTPException(status_code=500, detail="环境配置文件不存在。")


def _target_path() -> Path:
    from zhenxun.configs.environment import environment_target

    return environment_target(_source_path())


def _revision(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def _validate_env(content: str) -> None:
    try:
        validate_dotenv(content)
    except ConfigurationValidationError as exc:
        raise HTTPException(
            status_code=422,
            detail=validation_detail(exc, message="dotenv 配置校验失败。"),
        ) from exc


def _env_value(value: Any) -> str:
    from ..tabs.system.configuration import _env_encode

    return _env_encode(value)


def _update_env(content: str, values: dict[str, Any]) -> str:
    from ..tabs.system.configuration import _update_env as update_environment

    _validate_env(content)
    result = update_environment(content, values)
    _validate_env(result)
    return result


def _parse_bots(raw: object) -> list[dict[str, Any]]:
    if not raw:
        return []
    try:
        value = json.loads(str(raw))
    except (TypeError, ValueError):
        return []
    return value if isinstance(value, list) else []


def _normalized_protocol_value(key: str, value: Any) -> Any:
    if key in {
        "QQ_ADAPTER_LOAD",
        "QQ_PROACTIVE_FALLBACK",
        "QQ_VERIFY_WEBHOOK",
        "TELEGRAM_ADAPTER_LOAD",
    }:
        if isinstance(value, bool):
            return value
        return str(value or "").strip().casefold() in {"1", "true", "yes", "on"}
    if key == "QQ_WEBHOOK_LISTEN_PORT":
        return int(value or _PROTOCOL_DEFAULTS[key])
    if key == "QQ_BOTS":
        return value if isinstance(value, list) else _parse_bots(value)
    return str(value or "").strip()


def _effective_protocol_changes(
    current: dict[str, Any], candidate: dict[str, Any]
) -> dict[str, Any]:
    return {
        key: value
        for key, value in candidate.items()
        if _normalized_protocol_value(
            key, current.get(key, _PROTOCOL_DEFAULTS.get(key, ""))
        )
        != _normalized_protocol_value(key, value)
    }


def _public_base_url(value: str, *, required: bool) -> str:
    value = value.strip().rstrip("/")
    if not value and not required:
        return ""
    parsed = urlsplit(value)
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.query
        or parsed.fragment
        or parsed.path not in {"", "/"}
        or parsed.username
        or parsed.password
    ):
        raise HTTPException(
            status_code=422,
            detail="公网基础地址必须是无路径、查询参数和账号信息的HTTPS地址。",
        )
    return urlunsplit(("https", parsed.netloc, "", "", ""))


def _callback_url(base_url: str) -> str | None:
    return f"{base_url.rstrip('/')}/qq/webhook" if base_url else None


def _public_configuration(content: str) -> dict[str, Any]:
    """读取协议配置，凭据按原值返回

    参数:
        content: 环境配置文件内容

    返回:
        dict[str, Any]: 页面展示用的协议配置
    """
    values = dotenv_values(stream=StringIO(content))
    raw_bots = _parse_bots(values.get("QQ_BOTS"))
    bots = []
    for item in raw_bots:
        if not isinstance(item, dict):
            continue
        bots.append(
            {
                "id": str(item.get("id") or ""),
                "secret": str(item.get("secret") or ""),
                "intent": item.get("intent", {}),
                "shard": item.get("shard"),
            }
        )
    bot_modes = {
        str(item.get("id") or ""): bool(item.get("use_websocket", False))
        for item in raw_bots
        if isinstance(item, dict) and str(item.get("id") or "")
    }
    base_url = str(values.get("QQ_WEBHOOK_PUBLIC_BASE_URL") or "").strip()
    return {
        "revision": _revision(content),
        "launcher_managed": bool(os.getenv("ZHENXUN_LAUNCHER_PID")),
        "onebot": {
            "reverse_ws_host": str(values.get("ONEBOT_REVERSE_WS_HOST") or ""),
            "access_token": str(values.get("ONEBOT_ACCESS_TOKEN") or ""),
        },
        "qq": {
            "enabled": str(values.get("QQ_ADAPTER_LOAD") or "").lower()
            in {"true", "1", "yes", "on"},
            "bots": bots,
            "bot_modes": bot_modes,
            "proactive_fallback": _normalized_protocol_value(
                "QQ_PROACTIVE_FALLBACK",
                values.get("QQ_PROACTIVE_FALLBACK", "true"),
            ),
            "webhook_mode": str(values.get("QQ_WEBHOOK_MODE") or "external"),
            "public_base_url": base_url,
            "callback_url": _callback_url(base_url),
            "listen_host": str(values.get("QQ_WEBHOOK_LISTEN_HOST") or "0.0.0.0"),
            "listen_port": int(values.get("QQ_WEBHOOK_LISTEN_PORT") or 443),
            "tls_certfile": str(values.get("QQ_WEBHOOK_TLS_CERTFILE") or ""),
            "tls_keyfile": str(values.get("QQ_WEBHOOK_TLS_KEYFILE") or ""),
        },
        "telegram": {
            "enabled": _normalized_protocol_value(
                "TELEGRAM_ADAPTER_LOAD", values.get("TELEGRAM_ADAPTER_LOAD")
            ),
        },
    }


def _resolve_bots(
    forms: list[QQBotForm], existing: list[dict[str, Any]]
) -> list[QQOfficialBotConfig]:
    existing_by_id = {
        str(item.get("id") or ""): item for item in existing if isinstance(item, dict)
    }
    result: list[QQOfficialBotConfig] = []
    for index, form in enumerate(forms):
        app_id = form.id.strip()
        old = existing_by_id.get(app_id, {})
        secret = (old.get("secret") or "") if form.secret is None else form.secret
        secret = str(secret).strip()
        if not secret:
            raise HTTPException(
                status_code=422,
                detail=f"QQ Bot第{index + 1}项缺少Secret。",
            )
        changes = model_dump(form, exclude_unset=True)
        changes.update(id=app_id, secret=secret)
        try:
            result.append(merge_qq_bot_config(old, changes))
        except ValueError as exc:
            raise HTTPException(
                status_code=422, detail=f"QQ Bot第{index + 1}项配置无效。"
            ) from exc
    return result


async def _credential_headers(
    client: httpx.AsyncClient, app_id: str, secret: str
) -> dict[str, str]:
    """使用已保存的账号凭据获取 QQ 接口请求头。"""
    auth = await client.post(_AUTH_URL, json={"appId": app_id, "clientSecret": secret})
    auth.raise_for_status()
    payload = auth.json()
    access_token = (
        str(payload.get("access_token") or "") if isinstance(payload, dict) else ""
    )
    if not access_token:
        raise httpx.HTTPStatusError(
            "QQ authorization response did not include an access token",
            request=auth.request,
            response=auth,
        )
    return {"Authorization": f"QQBot {access_token}", "X-Union-Appid": app_id}


async def _probe_credential(app_id: str, secret: str) -> dict[str, str]:
    started_at = time.perf_counter()
    try:
        async with httpx.AsyncClient(timeout=_TIMEOUT, follow_redirects=True) as client:
            headers = await _credential_headers(client, app_id, secret)
            me = await client.get(_ME_URL, headers=headers)
            me.raise_for_status()
            data = me.json()
    except Exception as exc:
        public_error = public_error_from_exception(exc, stage="credential")
        logger.warning(
            "QQ Bot凭据测试失败 "
            f"code={public_error.code} "
            f"provider_code={public_error.provider_code or '-'} "
            f"http_status={public_error.http_status or '-'} "
            f"trace_id={public_error.trace_id or '-'} "
            f"latency_ms={round((time.perf_counter() - started_at) * 1000)}",
            "QQOfficialProbe",
        )
        raise HTTPException(
            status_code=422,
            detail=public_error.to_dict(),
        ) from exc
    logger.info(
        "QQ Bot凭据测试成功 result=ready "
        f"latency_ms={round((time.perf_counter() - started_at) * 1000)}",
        "QQOfficialProbe",
    )
    update_public_identity(
        app_id,
        bot_id=data.get("id"),
        username=data.get("username"),
        avatar_url=data.get("avatar"),
    )
    return {
        "app_id": app_id,
        "bot_id": str(data.get("id") or ""),
        "username": str(data.get("username") or ""),
        "avatar_url": safe_avatar_url(data.get("avatar")) or "",
    }


@router.get(
    "/configuration",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def protocol_configuration(response: Response, request: Request) -> Result:
    content = _source_path().read_text(encoding="utf-8")
    _validate_env(content)
    response.headers["Cache-Control"] = "no-store"
    from zhenxun.services.onebot_endpoint import (
        configured_reverse_ws_endpoint,
        current_reverse_ws_diagnostic,
    )

    result = _public_configuration(content)
    result["onebot"]["endpoint"] = current_reverse_ws_diagnostic(
        request.url.hostname or ""
    )
    result["onebot"]["configured_endpoint"] = configured_reverse_ws_endpoint(
        dict(dotenv_values(stream=StringIO(content))), request.url.hostname or ""
    )
    return Result.ok(result)


@router.post(
    "/qq/probe",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def probe_qq_credential(payload: QQCredentialProbe) -> Result:
    content = _source_path().read_text(encoding="utf-8")
    values = dotenv_values(stream=StringIO(content))
    existing = {
        str(item.get("id") or ""): item
        for item in _parse_bots(values.get("QQ_BOTS"))
        if isinstance(item, dict)
    }
    app_id = payload.id.strip()
    saved = existing.get(app_id, {})
    secret = (payload.secret or "").strip() or str(saved.get("secret") or "").strip()
    if not secret:
        raise HTTPException(status_code=422, detail="QQ Bot缺少Secret。")
    result = await _probe_credential(app_id, secret)
    return Result.ok(result, info="QQ Bot凭据验证成功。")


@router.put(
    "/configuration",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
@managed_mutation("webui.configuration")
async def save_protocol_configuration(
    payload: ProtocolConfigurationUpdate,
    request: Request = None,  # type: ignore[assignment]
) -> Result:
    async with PROTOCOL_ENV_LOCK:
        return await _save_protocol_configuration_locked(payload, request)


async def _save_protocol_configuration_locked(
    payload: ProtocolConfigurationUpdate,
    request: Request = None,  # type: ignore[assignment]
) -> Result:
    source = _source_path()
    current = source.read_text(encoding="utf-8")
    if _revision(current) != payload.expected_revision:
        raise HTTPException(status_code=409, detail="配置已被外部修改，请重新加载。")
    values = dotenv_values(stream=StringIO(current))
    existing_bots = _parse_bots(values.get("QQ_BOTS"))
    changed: dict[str, Any] = {
        "QQ_ADAPTER_LOAD": payload.qq_enabled,
        "QQ_WEBHOOK_MODE": payload.qq_webhook_mode,
        "QQ_WEBHOOK_LISTEN_HOST": payload.qq_webhook_listen_host.strip(),
        "QQ_WEBHOOK_LISTEN_PORT": payload.qq_webhook_listen_port,
    }
    if payload.onebot_reverse_ws_host is not None:
        from zhenxun.services.onebot_endpoint import normalize_reverse_ws_host

        try:
            changed["ONEBOT_REVERSE_WS_HOST"] = normalize_reverse_ws_host(
                payload.onebot_reverse_ws_host
            )
        except ValueError as error:
            raise HTTPException(status_code=422, detail=str(error)) from error
    if payload.onebot_access_token is not None:
        changed["ONEBOT_ACCESS_TOKEN"] = payload.onebot_access_token.strip()
    if payload.qq_proactive_fallback is not None:
        changed["QQ_PROACTIVE_FALLBACK"] = payload.qq_proactive_fallback
    if payload.telegram_enabled is not None:
        changed["TELEGRAM_ADAPTER_LOAD"] = payload.telegram_enabled

    bots: list[QQOfficialBotConfig] = []
    base_url = ""
    if payload.qq_enabled:
        bots = _resolve_bots(payload.qq_bots, existing_bots)
        has_webhook_bots = any(not bot.use_websocket for bot in bots)
        base_url = _public_base_url(
            payload.qq_webhook_public_base_url,
            required=has_webhook_bots,
        )
        config = QQOfficialConfig(
            qq_bots=bots,
            qq_verify_webhook=True,
            qq_webhook_mode=payload.qq_webhook_mode,
            qq_webhook_listen_host=payload.qq_webhook_listen_host.strip(),
            qq_webhook_listen_port=payload.qq_webhook_listen_port,
            qq_webhook_tls_certfile=(
                payload.qq_webhook_tls_certfile.strip()
                or str(values.get("QQ_WEBHOOK_TLS_CERTFILE") or "")
            ),
            qq_webhook_tls_keyfile=(
                payload.qq_webhook_tls_keyfile.strip()
                or str(values.get("QQ_WEBHOOK_TLS_KEYFILE") or "")
            ),
            qq_webhook_public_base_url=base_url,
        )
        try:
            validate_qq_config_data(config)
            validate_builtin_ingress(
                QQLauncherSettings(
                    enabled=True,
                    config=config,
                    worker_host=str(values.get("HOST") or "127.0.0.1"),
                    worker_port=int(values.get("PORT") or 8080),
                ),
                check_port=False,
            )
        except QQOfficialConfigError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        for bot in bots:
            await _probe_credential(bot.id, bot.secret)
        changed.update(
            {
                "QQ_BOTS": [model_dump(bot) for bot in bots],
                "QQ_VERIFY_WEBHOOK": True,
                "QQ_WEBHOOK_TLS_CERTFILE": config.qq_webhook_tls_certfile,
                "QQ_WEBHOOK_TLS_KEYFILE": config.qq_webhook_tls_keyfile,
            }
        )
    else:
        base_url = str(values.get("QQ_WEBHOOK_PUBLIC_BASE_URL") or "").strip()
    changed["QQ_WEBHOOK_PUBLIC_BASE_URL"] = base_url

    changed = _effective_protocol_changes(values, changed)
    updated = _update_env(current, changed)
    if updated != current:
        _write_transaction([(_target_path(), updated.encode("utf-8"))])
    changed_keys, pending_keys = env_change_impact(current, updated, _PROTOCOL_ENV_KEYS)
    restart_required = bool(set(changed_keys) & set(pending_keys))
    reasons = [f"environment:{key}" for key in pending_keys]
    launcher_managed = update_pending_restart("webui.protocol", reasons)
    if restart_required and launcher_managed:
        issue_restart_ticket("webui.settings", ttl_seconds=10 * 60)
    status = await asyncio.to_thread(current_access_status)
    from zhenxun.services.onebot_endpoint import configured_reverse_ws_endpoint

    saved_values = dict(dotenv_values(stream=StringIO(updated)))
    return Result.ok(
        apply_result_data(
            restart_source="webui.protocol",
            apply_mode=(APPLY_RESTART_PENDING if restart_required else APPLY_NO_CHANGE),
            changed_keys=changed_keys,
            restart_required=restart_required,
            reason_codes=reasons,
            access_urls=status["access_urls"],
            access_targets=status["access_targets"],
            revision=_revision(updated),
            callback_url=_callback_url(base_url),
            onebot={
                "reverse_ws_host": str(
                    saved_values.get("ONEBOT_REVERSE_WS_HOST") or ""
                ),
                "configured_endpoint": configured_reverse_ws_endpoint(
                    saved_values,
                    request.url.hostname if request is not None else "",
                ),
            },
        ),
        info=(
            "协议配置已保存，需要重启后生效。"
            if restart_required
            else "协议配置已保存。"
            if changed_keys
            else "协议配置没有变化。"
        ),
    )


@router.delete(
    "/qq/bots/{app_id}",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
@managed_mutation("webui.configuration")
async def delete_qq_bot(
    app_id: str,
    expected_revision: Annotated[
        str,
        Query(min_length=64, max_length=64),
    ],
) -> Result:
    async with PROTOCOL_ENV_LOCK:
        return await _delete_qq_bot_locked(app_id, expected_revision)


async def _delete_qq_bot_locked(
    app_id: str,
    expected_revision: str,
) -> Result:
    source = _source_path()
    current = source.read_text(encoding="utf-8")
    if _revision(current) != expected_revision:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "configuration_revision_conflict",
                "message": "配置已被外部修改，请重新加载后再删除。",
            },
        )

    values = dotenv_values(stream=StringIO(current))
    bots = [
        item for item in _parse_bots(values.get("QQ_BOTS")) if isinstance(item, dict)
    ]
    normalized_app_id = app_id.strip()
    remaining = [
        item for item in bots if str(item.get("id") or "").strip() != normalized_app_id
    ]
    if len(remaining) == len(bots):
        raise HTTPException(
            status_code=404,
            detail={
                "code": "qq_bot_not_found",
                "message": "未找到要移除的QQ官方机器人。",
            },
        )

    was_enabled = str(values.get("QQ_ADAPTER_LOAD") or "").strip().lower() in {
        "true",
        "1",
        "yes",
        "on",
    }
    updated = _update_env(
        current,
        {
            "QQ_ADAPTER_LOAD": was_enabled and bool(remaining),
            "QQ_BOTS": remaining,
        },
    )
    try:
        _write_transaction([(_target_path(), updated.encode("utf-8"))])
    except Exception as exc:
        logger.error(
            "QQ Bot本地配置移除失败 code=qq_bot_delete_failed",
            "QQOfficialConfiguration",
        )
        raise HTTPException(
            status_code=500,
            detail={
                "code": "qq_bot_delete_failed",
                "message": "QQ机器人本地配置移除失败，请重试。",
            },
        ) from exc

    changed_keys, pending_keys = env_change_impact(current, updated, _PROTOCOL_ENV_KEYS)
    restart_required = bool(set(changed_keys) & set(pending_keys))
    reasons = [f"environment:{key}" for key in pending_keys]
    launcher_managed = update_pending_restart("webui.protocol", reasons)
    if restart_required and launcher_managed:
        issue_restart_ticket("webui.settings", ttl_seconds=10 * 60)
    restart = await asyncio.to_thread(current_access_status)
    logger.info(
        f"QQ Bot已从本地配置移除 remaining={len(remaining)}",
        "QQOfficialConfiguration",
    )
    return Result.ok(
        apply_result_data(
            restart_source="webui.protocol",
            apply_mode=(APPLY_RESTART_PENDING if restart_required else APPLY_NO_CHANGE),
            changed_keys=changed_keys,
            restart_required=restart_required,
            reason_codes=reasons,
            access_urls=restart["access_urls"],
            access_targets=restart["access_targets"],
            revision=_revision(updated),
            remaining=len(remaining),
            qq_enabled=was_enabled and bool(remaining),
        ),
        info="机器人已从真寻本地配置移除。",
    )


__all__ = ["router"]
