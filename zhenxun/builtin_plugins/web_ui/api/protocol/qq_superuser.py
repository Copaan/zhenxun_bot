"""用一次性验证码把私聊 QQ 官方机器人的用户登记为超级用户"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from io import StringIO
import json
import secrets
import time
from typing import Any

from dotenv import dotenv_values
from fastapi import APIRouter, HTTPException
from fastapi.responses import JSONResponse
from nonebot import on_message
from nonebot.adapters import Bot, Event
from nonebot.adapters.qq.event import C2CMessageCreateEvent
from nonebot.rule import is_type
from pydantic import BaseModel, Field

from zhenxun.configs.environment import environment_target
from zhenxun.services.log import logger
from zhenxun.services.runtime_config import runtime_environment_manager
from zhenxun.services.runtime_mutation import managed_mutation
from zhenxun.utils.platform import PlatformUtils

from ...base_model import Result
from ...utils import authentication
from ..configure.persistence import _write_transaction
from .configuration import PROTOCOL_ENV_LOCK, _revision, _source_path, _update_env

router = APIRouter()

CODE_LENGTH = 16
CODE_TTL_SECONDS = 10 * 60
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
"""去掉易混淆的 I、O、0、1"""
LOG_MODULE = "QQOfficialSuperuser"


def _same_code(code: str, text: str) -> bool:
    """以恒定时间比较验证码，忽略首尾空白与大小写，支持任意文字

    参数:
        code: 验证码
        text: 收到的文本

    返回:
        bool: 是否一致
    """
    return secrets.compare_digest(code.encode(), text.strip().upper().encode())


@dataclass(slots=True)
class _Claim:
    code: str
    expires_at: float
    app_id: str = ""
    openid: str = ""
    nickname: str = ""
    received_at: float = 0.0


class _ClaimStore:
    """保存当前唯一的验证码，第一条匹配的私聊消息锁定验证码"""

    def __init__(self) -> None:
        self.claim: _Claim | None = None
        self.lock = asyncio.Lock()

    def matches(self, text: str) -> bool:
        """消息是否为待用的验证码

        参数:
            text: 消息纯文本

        返回:
            bool: 验证码有效、尚未被使用且与消息一致
        """
        claim = self.claim
        return bool(
            claim
            and not claim.openid
            and claim.expires_at > time.monotonic()
            and _same_code(claim.code, text)
        )

    async def create(self) -> _Claim:
        """生成新验证码并作废旧验证码

        返回:
            _Claim: 新验证码
        """
        async with self.lock:
            code = "".join(secrets.choice(CODE_ALPHABET) for _ in range(CODE_LENGTH))
            self.claim = _Claim(code, time.monotonic() + CODE_TTL_SECONDS)
            return self.claim

    async def receive(self, text: str, app_id: str, openid: str, nickname: str) -> bool:
        """以第一条匹配的消息锁定验证码，确认期限从收到时重新计算

        参数:
            text: 消息纯文本
            app_id: 收到消息的官方机器人 AppID
            openid: 发送者 openid
            nickname: 发送者昵称

        返回:
            bool: 是否由这条消息锁定
        """
        async with self.lock:
            if not self.matches(text) or self.claim is None:
                return False
            claim = self.claim
            claim.app_id, claim.openid, claim.nickname = app_id, openid, nickname
            claim.received_at = time.time()
            claim.expires_at = time.monotonic() + CODE_TTL_SECONDS
            return True

    async def take(self, code: str) -> _Claim:
        """取出已收到且未过期的验证码，取出后不能再使用

        参数:
            code: WebUI 当前显示的验证码

        返回:
            _Claim: 验证码

        异常:
            HTTPException: 验证码不存在、已过期、尚未收到或已更换
        """
        async with self.lock:
            claim = self.claim
            if (
                claim is None
                or claim.expires_at <= time.monotonic()
                or not _same_code(claim.code, code)
            ):
                raise _error(
                    410, "superuser_code_expired", "验证码已失效，请重新生成。"
                )
            if not claim.openid:
                raise _error(409, "superuser_code_pending", "机器人还没有收到验证码。")
            self.claim = None
            return claim


_store = _ClaimStore()


class SuperuserConfirm(BaseModel):
    code: str = Field(min_length=CODE_LENGTH, max_length=CODE_LENGTH)


def _error(status: int, code: str, message: str) -> HTTPException:
    return HTTPException(status_code=status, detail={"code": code, "message": message})


def _superuser_entries(content: str) -> list[str]:
    """读取环境配置中的超级用户列表，忽略空项

    参数:
        content: dotenv 内容

    返回:
        list[str]: 超级用户列表

    异常:
        HTTPException: SUPERUSERS 不是字符串数组
    """
    values = {k.upper(): v for k, v in dotenv_values(stream=StringIO(content)).items()}
    try:
        entries = json.loads(values.get("SUPERUSERS") or "[]")
        if not isinstance(entries, list):
            raise ValueError
    except ValueError as exc:
        raise _error(
            422, "superusers_invalid", "环境配置中的 SUPERUSERS 不是数组，请先修正。"
        ) from exc
    return [str(item).strip() for item in entries if str(item).strip()]


def _is_superuser(entries: list[str], openid: str) -> bool:
    return f"qq:{openid}" in entries or openid in entries


def _claim_data(claim: _Claim | None) -> dict[str, Any]:
    if claim is None:
        return {"status": "idle"}
    remaining = round(claim.expires_at - time.monotonic())
    if remaining <= 0:
        return {"status": "expired"}
    data: dict[str, Any] = {
        "status": "received" if claim.openid else "pending",
        "code": claim.code,
        "expires_in": remaining,
    }
    if claim.openid:
        data.update(
            app_id=claim.app_id,
            openid=claim.openid,
            nickname=claim.nickname,
            received_at=claim.received_at,
        )
        try:
            entries = _superuser_entries(_source_path().read_text(encoding="utf-8"))
            data["already_superuser"] = _is_superuser(entries, claim.openid)
        except (HTTPException, OSError):
            data["already_superuser"] = False
    return data


async def _code_rule(bot: Bot, event: Event) -> bool:
    return (
        isinstance(event, C2CMessageCreateEvent)
        and PlatformUtils.get_platform_scope(bot) == "qq_api"
        and _store.matches(event.get_plaintext())
    )


_code_matcher = on_message(
    rule=is_type(C2CMessageCreateEvent) & _code_rule, priority=1, block=True
)


@_code_matcher.handle()
async def _(bot: Bot, event: C2CMessageCreateEvent):
    received = await _store.receive(
        event.get_plaintext(),
        str(bot.self_id),
        event.get_user_id(),
        str(getattr(event.author, "username", None) or ""),
    )
    if not received:
        await _code_matcher.finish("验证码已失效。")
    logger.info(f"QQ 官方机器人 {bot.self_id} 收到超级用户验证码", LOG_MODULE)
    await _code_matcher.finish("已收到验证码，请回到 WebUI 确认绑定。")


@router.post(
    "/qq/superuser/code",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def create_superuser_code() -> Result:
    """生成超级用户验证码，旧验证码随之作废"""
    claim = await _store.create()
    logger.info("WebUI 生成了超级用户验证码", LOG_MODULE)
    return Result.ok(_claim_data(claim))


@router.get(
    "/qq/superuser/code",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def superuser_code_status() -> Result:
    """查询验证码状态，收到后返回发送者信息"""
    return Result.ok(_claim_data(_store.claim))


@router.delete(
    "/qq/superuser/code",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def cancel_superuser_code() -> Result:
    """作废当前验证码"""
    async with _store.lock:
        _store.claim = None
    return Result.ok({"status": "idle"}, info="验证码已作废。")


@router.post(
    "/qq/superuser/confirm",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
@managed_mutation("webui.configuration")
async def confirm_superuser(payload: SuperuserConfirm) -> Result:
    """把收到验证码的 openid 以 qq:<openid> 写入 SUPERUSERS 并立即生效"""
    claim = await _store.take(payload.code)
    entry = f"qq:{claim.openid}"
    async with PROTOCOL_ENV_LOCK:
        source = _source_path()
        current = source.read_text(encoding="utf-8")
        entries = _superuser_entries(current)
        if _is_superuser(entries, claim.openid):
            return Result.ok(
                {"entry": entry, "changed": False, "revision": _revision(current)},
                info="该用户已是超级用户。",
            )
        updated = _update_env(current, {"SUPERUSERS": [*entries, entry]})
        target = environment_target(source)
        original = target.read_bytes() if target.exists() else None
        _write_transaction([(target, updated.encode("utf-8"))])
        try:
            await runtime_environment_manager.apply(
                current, updated, submit_restart=False
            )
        except (Exception, asyncio.CancelledError) as error:
            if original is None:
                target.unlink(missing_ok=True)
            else:
                _write_transaction([(target, original)])
            if isinstance(error, asyncio.CancelledError):
                raise
            logger.error("超级用户写入后应用失败，配置已恢复", LOG_MODULE, e=error)
            raise _error(
                500, "superuser_apply_failed", "超级用户未能生效，配置已恢复。"
            ) from error
    logger.info(f"WebUI 登记了 QQ 官方机器人 {claim.app_id} 的超级用户", LOG_MODULE)
    return Result.ok(
        {"entry": entry, "changed": True, "revision": _revision(updated)},
        info="已绑定为超级用户。",
    )


__all__ = ["router"]
