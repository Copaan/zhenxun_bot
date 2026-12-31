"""
密钥与线路健康状态

密钥以哈希标识持久化，不保存原始密钥。
"""

import asyncio
from contextvars import Token
import hashlib
import json
import os
import re
import time
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, Field

from zhenxun.configs.path_config import DATA_PATH
from zhenxun.services.ai.core.exceptions import (
    AuthenticationException,
    QuotaExceededException,
    RateLimitException,
)
from zhenxun.services.ai.utils.logger import log_llm as logger
from zhenxun.services.lifecycle.deadline import current_budget
from zhenxun.utils.pydantic_compat import model_copy, model_dump, parse_as

if TYPE_CHECKING:
    from zhenxun.services.ai.config.models import ModelConfig, ProviderConfig

HEALTH_FILE = DATA_PATH / "ai" / "api_key.json"


def effective_provider(provider: "ProviderConfig", model: "ModelConfig | None" = None):
    """固定请求实际使用的协议和地址，旧请求按原目标结算。"""
    return model_copy(
        provider,
        update={
            "api_keys": list(provider.api_keys),
            "auto_break_keys": list(provider.auto_break_keys),
            "headers": dict(provider.headers),
            "protocol": (model and model.protocol) or provider.protocol,
            "base_url": ((model and model.base_url) or provider.base_url).rstrip("/"),
        },
    )


def scope_id(provider: "ProviderConfig", model: str | None = None) -> str:
    """以最终目标区分密钥池；线路额外区分模型，不在状态中保存地址。"""
    parts = [provider.name, provider.protocol, provider.base_url.rstrip("/"), model]
    return hashlib.sha256(json.dumps(parts).encode()).hexdigest()[:32]


def credential_hint(message: str) -> str | None:
    """只将明确指向密钥的拒绝视为失效，不能仅凭 HTTP 401 永久停用。"""
    text = re.sub(r"[_-]+", " ", message.lower())
    if re.search(r"(?:key|token) (?:has |is )?expired|(?:令牌|密钥)已?过期", text):
        return "expired_key"
    if re.search(
        r"(?:invalid|incorrect|revoked|disabled) (?:api )?(?:key|token)\b"
        r"|\b(?:key|token) (?:is |was |has been )?"
        r"(?:invalid|not valid|revoked|disabled)"
        r"|无效的?(?:令牌|密钥)|(?:令牌|密钥)(?:已)?(?:无效|错误|撤销|禁用)",
        text,
    ):
        return "invalid_key"
    return None


def _error_label(error: Exception) -> str:
    """健康记录会持久化，不能包含上游正文、请求头或凭据。"""
    status = getattr(error, "details", {}).get("status_code")
    name = type(error).__name__
    return f"{name} (HTTP {status})" if type(status) is int else name


def key_id(api_key: str) -> str:
    """计算密钥的持久化标识

    参数:
        api_key: 原始密钥

    返回:
        str: 密钥的 SHA-256 摘要前 16 位
    """
    return hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:16]


def mask_key(api_key: str) -> str:
    """生成用于展示的脱敏密钥

    参数:
        api_key: 原始密钥

    返回:
        str: 仅保留首尾字符的密钥
    """
    if len(api_key) <= 8:
        return "*" * len(api_key)
    return f"{api_key[:4]}...{api_key[-4:]}"


class KeyState(BaseModel):
    """单个密钥的健康状态"""

    status: Literal["healthy", "cooldown", "invalid"] = "healthy"
    successes: int = 0
    failures: int = 0
    cooldown_until: float = 0.0
    last_error: str | None = None


ROUTE_FAILURE_THRESHOLD = 2
"""线路连续失败多少次后熔断"""


class RouteState(BaseModel):
    """单条线路 (提供商/模型) 的熔断状态"""

    state: Literal["closed", "open", "half_open"] = "closed"
    successes: int = 0
    failures: int = 0
    consecutive_failures: int = 0
    cooldown_until: float = 0.0
    last_error: str | None = None


class HealthState(BaseModel):
    """全部健康状态"""

    version: Literal[2] = 2
    keys: dict[str, dict[str, KeyState]] = Field(default_factory=dict)
    """凭据作用域 -> 密钥标识 -> 状态"""
    routes: dict[str, RouteState] = Field(default_factory=dict)
    """线路作用域 -> 状态"""


class HealthManager:
    """密钥轮询、冷却与线路熔断管理"""

    def __init__(self):
        self.state = HealthState()
        self._cursor: dict[str, int] = {}
        self._dirty = False
        self._save_lock = asyncio.Lock()
        self._task: asyncio.Task | None = None

    async def initialize(self) -> None:
        """加载持久化状态并启动后台保存"""
        if HEALTH_FILE.exists():
            try:
                data = json.loads(HEALTH_FILE.read_text(encoding="utf-8") or "{}")
                # 旧记录只有服务商名称，无法证明当时使用的协议和地址。
                self._dirty = data.get("version") != 2
                self.state = (
                    HealthState() if self._dirty else parse_as(HealthState, data)
                )
                for route in self.state.routes.values():
                    if route.state == "half_open":
                        route.state = "open"
                        self._dirty = True
            except Exception:
                self.state = HealthState()
                logger.warning("密钥状态文件无法解析，已重新开始记录")
                self._dirty = True
        if self._task is None or self._task.done():
            token: Token = current_budget.set(None)
            try:
                self._task = asyncio.create_task(self._save_loop())
            finally:
                current_budget.reset(token)

    async def shutdown(self) -> None:
        """停止后台保存并写入最新状态"""
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        await self.save()

    async def _save_loop(self) -> None:
        while True:
            await asyncio.sleep(5)
            await self.save()

    async def save(self) -> None:
        """把脏状态原子写入磁盘"""
        if not self._dirty:
            return
        async with self._save_lock:
            if not self._dirty:
                return
            self._dirty = False
            serialized = json.dumps(model_dump(self.state), ensure_ascii=False)
            temp_path = HEALTH_FILE.with_suffix(".json.tmp")

            def write() -> None:
                HEALTH_FILE.parent.mkdir(parents=True, exist_ok=True)
                try:
                    temp_path.write_text(serialized, encoding="utf-8")
                    os.replace(temp_path, HEALTH_FILE)
                finally:
                    temp_path.unlink(missing_ok=True)

            writer = asyncio.ensure_future(asyncio.to_thread(write))
            try:
                await asyncio.shield(writer)
            except asyncio.CancelledError:
                await asyncio.wait({writer})
                self._dirty = True
                raise
            except Exception as e:
                self._dirty = True
                logger.error(f"保存密钥状态失败: {e}", e=e)

    def _key_state(self, provider: "ProviderConfig", api_key: str) -> KeyState:
        return self.state.keys.setdefault(scope_id(provider), {}).setdefault(
            key_id(api_key), KeyState()
        )

    @staticmethod
    def _breaks(provider: "ProviderConfig", api_key: str) -> bool:
        return api_key in provider.auto_break_keys

    def available_keys(
        self, provider: "ProviderConfig", exclude: set[str]
    ) -> list[str]:
        """获取可用且不在排除集合中的密钥，只有开启自动熔断的密钥会被停用或冷却

        参数:
            provider: 提供商配置
            exclude: 本次调用已经失败的密钥标识

        返回:
            list[str]: 可用密钥
        """
        now = time.time()
        return [
            api_key
            for api_key in provider.api_keys
            if key_id(api_key) not in exclude
            and (
                not self._breaks(provider, api_key)
                or (
                    (state := self._key_state(provider, api_key)).status != "invalid"
                    and state.cooldown_until <= now
                )
            )
        ]

    def pick_key(
        self,
        provider: "ProviderConfig",
        exclude: set[str],
        *,
        affinity: str | None = None,
    ) -> str | None:
        """同一会话优先使用相同的健康密钥；无会话请求轮询。"""
        available = self.available_keys(provider, exclude)
        if not available:
            return None
        scope = scope_id(provider)
        if affinity:
            return max(
                available,
                key=lambda key: hashlib.sha256(
                    f"{scope}\0{affinity}\0{key_id(key)}".encode()
                ).digest(),
            )
        cursor = self._cursor.get(scope, 0)
        self._cursor[scope] = cursor + 1
        return available[cursor % len(available)]

    def key_recovery_time(self, provider: "ProviderConfig") -> float | None:
        """获取最早恢复可用的密钥时间戳，全部失效或没有密钥时为 None"""
        times: list[float] = []
        for api_key in provider.api_keys:
            if not self._breaks(provider, api_key):
                times.append(0.0)
            elif (state := self._key_state(provider, api_key)).status != "invalid":
                times.append(state.cooldown_until)
        return min(times) if times else None

    def record_key_success(self, provider: "ProviderConfig", api_key: str) -> None:
        """记录密钥调用成功"""
        state = self._key_state(provider, api_key)
        state.successes += 1
        state.status = "healthy"
        state.cooldown_until = 0.0
        state.last_error = None
        self._dirty = True

    def record_key_failure(
        self,
        provider: "ProviderConfig",
        api_key: str,
        error: Exception,
        cooldowns: dict[str, int],
    ) -> None:
        """记录密钥调用失败；开启自动熔断的密钥按错误类型设置冷却或失效

        参数:
            provider: 提供商配置
            api_key: 失败的密钥
            error: 失败原因
            cooldowns: rate_limit / quota 两类冷却秒数
        """
        state = self._key_state(provider, api_key)
        state.failures += 1
        state.last_error = _error_label(error)
        self._dirty = True
        logger.debug(f"密钥调用失败: {state.last_error}")
        if not self._breaks(provider, api_key):
            return
        retry_after = getattr(error, "details", {}).get("retry_after")
        if isinstance(error, AuthenticationException):
            hint = error.details.get("hint")
            if "hint" not in error.details:
                hint = credential_hint(error.message)
            if hint in {"invalid_key", "expired_key"}:
                state.status = "invalid"
                state.cooldown_until = 0
                logger.warning("当前密钥已失效，自动熔断")
                return
            seconds = retry_after or 10
        elif isinstance(error, QuotaExceededException | RateLimitException):
            kind = "quota" if isinstance(error, QuotaExceededException) else "rate"
            seconds = retry_after or cooldowns[kind]
        else:
            return
        if seconds and state.status != "invalid":
            state.status = "cooldown"
            state.cooldown_until = max(
                state.cooldown_until, time.time() + float(seconds)
            )

    def key_stats(self, provider: "ProviderConfig") -> dict[str, Any]:
        """获取提供商的密钥统计，以脱敏密钥为键；未开启自动熔断的密钥始终可用"""
        stats: dict[str, Any] = {}
        for api_key in provider.api_keys:
            data = model_dump(self._key_state(provider, api_key))
            data["auto_break"] = self._breaks(provider, api_key)
            if not data["auto_break"] or (
                data["status"] == "cooldown" and data["cooldown_until"] <= time.time()
            ):
                data.update(status="healthy", cooldown_until=0.0)
            stats[mask_key(api_key)] = data
        return stats

    def route_available(
        self, route: str, *, reserve: bool = True, force: bool = False
    ) -> bool:
        """查看备用线路时不占用半开探测，仅在实际尝试时预留。"""
        state = self.state.routes.get(route)
        if state is None or state.state == "closed":
            return True
        if state.state == "open" and (force or time.time() >= state.cooldown_until):
            if reserve:
                state.state = "half_open"
                logger.info(f"线路 {route} 放行一次探测请求")
            return True
        return False

    def release_probe(self, route: str) -> None:
        """取消或本地校验失败时，归还没有拿到服务端结论的探测机会。"""
        state = self.state.routes.get(route)
        if state and state.state == "half_open":
            state.state = "open"
            self._dirty = True

    def best_fallback(self, routes: list[str]) -> str | None:
        """全部熔断时选择最早恢复的线路，不重复占用正在探测的线路。"""
        states = self.state.routes
        return min(
            (name for name in routes if states[name].state == "open"),
            key=lambda name: states[name].cooldown_until,
            default=None,
        )

    def record_route_success(self, route: str) -> None:
        """记录线路成功并关闭熔断"""
        state = self.state.routes.setdefault(route, RouteState())
        state.successes += 1
        if state.state != "closed":
            logger.info(f"线路 {route} 已恢复")
        state.state = "closed"
        state.consecutive_failures = 0
        state.cooldown_until = 0.0
        state.last_error = None
        self._dirty = True

    def record_route_failure(self, route: str, error: Exception, cooldown: int) -> None:
        """记录线路失败，连续失败达到阈值或半开探测失败时打开熔断"""
        state = self.state.routes.setdefault(route, RouteState())
        state.failures += 1
        state.consecutive_failures += 1
        state.last_error = _error_label(error)
        self._dirty = True
        if cooldown and (
            state.state == "half_open"
            or state.consecutive_failures >= ROUTE_FAILURE_THRESHOLD
        ):
            state.state = "open"
            state.cooldown_until = time.time() + cooldown
            logger.warning(
                f"线路 {route} 请求失败，熔断 {cooldown} 秒: {state.last_error}"
            )
            return
        logger.warning(
            f"线路 {route} 请求失败 ({state.consecutive_failures}"
            f"/{ROUTE_FAILURE_THRESHOLD}): {state.last_error}"
        )


health_manager = HealthManager()
