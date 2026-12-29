from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
import time
from typing import Any, Protocol

from nonebot_plugin_uninfo import Uninfo

from zhenxun.models.user_console import GoldReservation
from zhenxun.services.log import logger
from zhenxun.utils.utils import EntityIDs

from .auth.config import LOGGER_COMMAND
from .auth.context import run_permission_write
from .auth.utils import send_message

AsyncAction = Callable[[], Awaitable[None]]


class SyncReservation(Protocol):
    def commit(self) -> None: ...

    def release(self) -> None: ...


class AsyncReservation(Protocol):
    async def commit(self) -> None: ...

    async def release(self) -> None: ...


ReservationLike = AsyncAction | SyncReservation | AsyncReservation
SideEffectKind = str
SideEffectState = str


@dataclass(slots=True)
class SideEffectReservation:
    kind: SideEffectKind
    reservation: ReservationLike
    amount: int = 0
    metadata: dict[str, Any] = field(default_factory=dict)
    state: SideEffectState = "reserved"
    reserved_at: float = field(default_factory=time.monotonic)
    committed_at: float | None = None
    released_at: float | None = None
    reason: str | None = None

    @property
    def should_auto_unblock(self) -> bool:
        return bool(getattr(self.reservation, "should_auto_unblock", False))


async def _maybe_await(value: Any) -> None:
    if hasattr(value, "__await__"):
        await value


async def _commit_reservation(reservation: ReservationLike) -> None:
    commit = getattr(reservation, "commit", None)
    if callable(commit):
        await _maybe_await(commit())
        return
    if callable(reservation):
        await reservation()


async def _release_reservation(reservation: ReservationLike) -> None:
    release = getattr(reservation, "release", None)
    if callable(release):
        await _maybe_await(release())


@dataclass(slots=True)
class SideEffectCommit:
    """按实际提交结果管理金币与限制预留。"""

    session: Uninfo
    module: str
    owner_matcher_id: int | None = None
    limit_entity: EntityIDs | None = None
    _reservations: dict[SideEffectKind, SideEffectReservation] = field(
        default_factory=dict
    )
    committed: bool = False
    participants: set[int] = field(default_factory=set, init=False)
    business_succeeded: bool = field(default=False, init=False)

    def __post_init__(self) -> None:
        if self.owner_matcher_id is not None:
            self.participants.add(self.owner_matcher_id)

    @property
    def limit_should_auto_unblock(self) -> bool:
        record = self._reservations.get("limit")
        return bool(record and record.should_auto_unblock)

    @property
    def has_pending(self) -> bool:
        return any(record.state == "reserved" for record in self._reservations.values())

    @property
    def pending_kinds(self) -> tuple[str, ...]:
        return tuple(
            kind
            for kind, record in self._reservations.items()
            if record.state == "reserved"
        )

    def snapshot(self) -> dict[str, Any]:
        return {
            "module": self.module,
            "committed": self.committed,
            "pending": list(self.pending_kinds),
            "reservations": {
                kind: {
                    "state": record.state,
                    "amount": record.amount,
                    "metadata": record.metadata,
                    "reason": record.reason,
                }
                for kind, record in self._reservations.items()
            },
        }

    async def send_permission_tip(
        self,
        message: list | str,
        check_tag: str | None = None,
        *,
        background: bool = False,
        timeout: float | None = None,
    ) -> None:
        try:
            tip_coro = send_message(
                self.session,
                message,
                check_tag,
                background=background,
            )
            if timeout and not background:
                await asyncio.wait_for(tip_coro, timeout=timeout)
            else:
                await tip_coro
        except asyncio.TimeoutError:
            logger.error("发送权限提示超时", LOGGER_COMMAND, session=self.session)

    async def reduce_gold(
        self,
        func: ReservationLike,
    ) -> None:
        await self.reserve_gold(func)
        await self.commit_gold()

    async def reserve(
        self,
        kind: SideEffectKind,
        reservation: ReservationLike,
        *,
        amount: int = 0,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        await self.release(kind, f"replace_{kind}_reservation")
        self._reservations[kind] = SideEffectReservation(
            kind=kind,
            reservation=reservation,
            amount=amount,
            metadata=metadata or {},
        )

    async def commit(self, kind: SideEffectKind) -> None:
        record = self._reservations.get(kind)
        if record is None or record.state != "reserved":
            return
        try:
            await _commit_reservation(record.reservation)
        except Exception:
            record.reason = "commit_failed"
            if isinstance(record.reservation, GoldReservation):
                # 幂等释放只退还仍处于预扣状态的款项，已提交则读回真实回执。
                await self.release(kind, "commit_failed")
                if record.state == "committed":
                    return
            raise
        if (
            isinstance(record.reservation, GoldReservation)
            and record.reservation.released
        ):
            record.state = "released"
            record.released_at = time.monotonic()
            raise RuntimeError("fee_reservation_already_released")
        record.state = "committed"
        record.committed_at = time.monotonic()

    async def release(
        self,
        kind: SideEffectKind,
        reason: str | None = None,
    ) -> None:
        record = self._reservations.get(kind)
        if record is None or record.state != "reserved":
            return
        try:
            await _release_reservation(record.reservation)
        except BaseException:
            record.reason = "release_unconfirmed"
            raise
        if (
            isinstance(record.reservation, GoldReservation)
            and record.reservation.committed
        ):
            record.state = "committed"
            record.committed_at = time.monotonic()
            record.reason = "already_committed"
            return
        record.state = "released"
        record.released_at = time.monotonic()
        record.reason = reason

    async def reserve_limit(self, reservation: ReservationLike) -> None:
        await self.reserve("limit", reservation)

    async def reserve_gold(
        self,
        reservation: ReservationLike,
        *,
        amount: int = 0,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        await self.reserve(
            "gold",
            reservation,
            amount=amount,
            metadata=metadata,
        )

    async def commit_gold(self) -> None:
        await self.commit("gold")

    async def rollback_all(self, reason: str | None = None) -> None:
        first_error = None
        for kind in list(self._reservations):
            try:
                await self.release(kind, reason)
            except BaseException as error:
                # Fee and rate-limit reservations own independent resources.
                # A failed refund remains pending while the others are released.
                if first_error is None:
                    first_error = error
        if first_error is not None:
            raise first_error

    async def commit_all(self, *, order: Sequence[str] = ("gold", "limit")) -> None:
        for name in order:
            await self.commit(name)
        self.committed = True

    async def finish(self, *, commit: bool, reason: str) -> bool:
        """提交或回滚全部预留，提交失败时回滚，最后解除限制的 block

        参数:
            commit: 是否提交
            reason: 回滚原因

        返回:
            bool: 是否已提交
        """
        if "gold" in self.pending_kinds:
            return await run_permission_write(self._finish(commit, reason))
        return await self._finish(commit, reason)

    async def _finish(self, commit: bool, reason: str) -> bool:
        from .auth.auth_limit import LimitManager

        try:
            if commit:
                try:
                    await self.commit_all()
                except Exception as exc:
                    logger.error(
                        "auth side effect commit failed", LOGGER_COMMAND, e=exc
                    )
                    await self.rollback_all("commit_failed")
            else:
                await self.rollback_all(reason)
        finally:
            # 回滚时 LimitReservation.release 已恢复原状态，不能再解除别人的锁。
            if (
                self.committed
                and self.limit_should_auto_unblock
                and (entity := self.limit_entity)
            ):
                LimitManager.unblock(
                    self.module, entity.user_id, entity.group_id, entity.channel_id
                )
        return self.committed
