from __future__ import annotations

import asyncio
import contextlib
import gc
import inspect
import os
import sys
import time
from typing import Any

import psutil

from zhenxun.services.cache.bounded_ttl import BoundedTTLCache
from zhenxun.services.cache.cache_containers import CacheDict
from zhenxun.services.log import logger
from zhenxun.services.message_load import idle_seconds

LOG_COMMAND = "MemoryGovernor"

IDLE_CHECK_INTERVAL_SECONDS = 60
IDLE_RECLAIM_SECONDS = 600
RECLAIM_COOLDOWN_SECONDS = 3 * 60 * 60
RECLAIM_TIMEOUT_SECONDS = 10
LIGHT_COOLDOWN_SECONDS = 3 * 60

_task: asyncio.Task | None = None
_reclaim_lock = asyncio.Lock()
_last_reclaim_at = float("-inf")


def _cooldown_left(now: float | None = None) -> float:
    now = time.monotonic() if now is None else now
    return max(0.0, _last_reclaim_at + RECLAIM_COOLDOWN_SECONDS - now)


async def start_memory_governor(context=None) -> None:
    global _task
    if _task is not None and not _task.done():
        return
    if IDLE_CHECK_INTERVAL_SECONDS <= 0 or IDLE_RECLAIM_SECONDS <= 0:
        logger.info("idle memory governor disabled", LOG_COMMAND)
        return
    _task = (
        context.spawn_task(_idle_reclaim_loop(), name="memory-governor")
        if context is not None
        else asyncio.create_task(_idle_reclaim_loop(), name="memory-governor")
    )


async def stop_memory_governor() -> None:
    global _task
    task = _task
    _task = None
    if task is not None:
        task.cancel()
        with contextlib.suppress(BaseException):
            await task


def freeze_heap() -> int:
    """全量回收后冻结存活对象，之后的分代回收不再扫描这些对象

    返回:
        int: 回收的对象数
    """
    gc.unfreeze()
    collected = gc.collect(2)
    gc.freeze()
    return collected


async def _idle_reclaim_loop() -> None:
    from zhenxun.services.startup import startup_coordinator

    await startup_coordinator.wait_final_available()
    freeze_heap()
    threshold = _light_threshold()
    low = _worker_rss() if threshold else None
    next_trim = 0.0
    while True:
        await asyncio.sleep(IDLE_CHECK_INTERVAL_SECONDS)
        if _reclaim_lock.locked():
            continue
        async with _reclaim_lock:
            try:
                if await _should_reclaim():
                    await asyncio.wait_for(
                        _run_reclaim(), timeout=max(RECLAIM_TIMEOUT_SECONDS, 1)
                    )
                elif threshold and await _should_reclaim(light=True):
                    rss = _worker_rss()
                    if rss is None:
                        continue
                    low = rss if low is None else min(low, rss)
                    if rss - low < threshold or time.monotonic() < next_trim:
                        continue
                    trimmed = await asyncio.to_thread(_malloc_trim)
                    logger.info(
                        f"light reclaim: malloc_trim={trimmed} "
                        f"worker_rss_before={_format_bytes(rss)} "
                        f"worker_rss_after={_format_bytes(_worker_rss())}",
                        LOG_COMMAND,
                    )
                else:
                    continue
                if threshold:
                    low = _worker_rss()
                    next_trim = time.monotonic() + LIGHT_COOLDOWN_SECONDS
            except asyncio.TimeoutError:
                logger.warning("idle memory reclaim timed out", LOG_COMMAND)
            except Exception as exc:
                logger.warning("idle memory reclaim failed", LOG_COMMAND, e=exc)


def _light_threshold() -> int:
    """Linux 轻量回收按 worker RSS 增量触发，未指定正阈值时不启用。"""
    if sys.platform == "linux":
        with contextlib.suppress(ValueError):
            mib = int(os.getenv("ZHENXUN_MALLOC_TRIM_GROWTH_MIB", "0"))
            return max(0, mib) * 1024**2
    return 0


async def _should_reclaim(*, light: bool = False) -> bool:
    if not light and (_cooldown_left() > 0 or idle_seconds() < IDLE_RECLAIM_SECONDS):
        return False
    if await _has_active_auth_work():
        return False
    return not await _has_active_render_work()


async def _has_active_auth_work() -> bool:
    module = sys.modules.get("zhenxun.builtin_plugins.hooks.auth_dispatch")
    return module is not None and module.has_active_dispatch()


async def _has_active_render_work() -> bool:
    module = sys.modules.get("zhenxun.services.renderer.engine")
    return module is not None and module.rendering_busy()


async def _run_reclaim() -> None:
    global _last_reclaim_at
    start = time.monotonic()
    before = await asyncio.to_thread(_memory_snapshot)
    if not await _should_reclaim():
        return
    cleared: dict[str, Any] = {}
    cache_stats_before = {
        "cache_dict": CacheDict.stats_all(),
        "bounded_ttl": await BoundedTTLCache.stats_all(),
    }

    cleared["statistics"] = await _flush_statistics_buffer()
    cleared["bounded_ttl_clear"] = await BoundedTTLCache.clear_all()
    cleared["cache_dict_clear"] = CacheDict.clear_all()
    cleared["avatar_l1"] = _clear_avatar_memory_cache()
    cleared["renderer_runtime"] = await _clear_renderer_runtime_caches()
    cleared["message_manager"] = _clear_message_manager_cache()

    collected = freeze_heap()
    malloc_trimmed = await asyncio.to_thread(_malloc_trim)
    _last_reclaim_at = time.monotonic()
    after = await asyncio.to_thread(_memory_snapshot)

    logger.info(
        "idle memory reclaim completed: "
        f"cost={time.monotonic() - start:.3f}s "
        f"memory_before={before} memory_after={after} "
        f"gc={collected} malloc_trim={malloc_trimmed} "
        f"cleared={cleared} cache_stats_before={cache_stats_before}",
        LOG_COMMAND,
    )


async def _flush_statistics_buffer() -> int:
    module = sys.modules.get("zhenxun.builtin_plugins.statistics.statistics_hook")
    if module is None:
        return 0
    flush = getattr(module, "_flush_statistics_buffer", None)
    if flush is None:
        return 0
    result = await flush("内存回收")
    return int(result or 0)


def _clear_avatar_memory_cache() -> int:
    module = sys.modules.get("zhenxun.services.avatar_service")
    if module is None:
        return 0
    service = getattr(module, "avatar_service", None)
    clear = getattr(service, "clear_memory_cache", None)
    if not callable(clear):
        return 0
    result = clear()
    return result if isinstance(result, int) and result > 0 else 0


async def _clear_renderer_runtime_caches() -> dict[str, int]:
    module = sys.modules.get("zhenxun.services.renderer")
    if module is None or await _has_active_render_work():
        return {}
    service = getattr(module, "renderer_service", None)
    clear = getattr(service, "clear_runtime_caches", None)
    if not callable(clear):
        return {}
    result = clear(keep_hot_images=True)
    if inspect.isawaitable(result):
        result = await result
    if not isinstance(result, dict):
        return {}
    return {
        str(key): int(value)
        for key, value in result.items()
        if isinstance(value, int) and value > 0
    }


def _clear_message_manager_cache() -> int:
    module = sys.modules.get("zhenxun.utils.manager.message_manager")
    if module is None:
        return 0
    manager_cls = getattr(module, "MessageManager", None)
    clear = getattr(manager_cls, "clear_all", None)
    if not callable(clear):
        return 0
    result = clear()
    return result if isinstance(result, int) and result > 0 else 0


def _worker_rss() -> int | None:
    with contextlib.suppress(psutil.Error, OSError):
        return psutil.Process().memory_info().rss
    return None


def _memory_snapshot() -> dict[str, str | int]:
    """分开报告本进程和进程树，子进程不可读时不把部分 PSS 当成总量。"""
    from zhenxun.utils.process_tree import verified_descendants

    stats: dict[str, str | int] = {"worker_rss": _format_bytes(_worker_rss())}
    with contextlib.suppress(psutil.Error, OSError, NotImplementedError):
        process = psutil.Process()
        children = verified_descendants(process)
        stats["children"] = len(children)
        info = process.memory_full_info()
        stats["worker_uss"] = _format_bytes(getattr(info, "uss", None))
        if hasattr(info, "pss"):
            total = info.pss + sum(child.memory_full_info().pss for child in children)
            stats["tree_pss"] = _format_bytes(total)
    return stats


def _malloc_trim() -> bool:
    if sys.platform.startswith(("win", "darwin")):
        return False
    try:
        import ctypes

        libc = ctypes.CDLL("libc.so.6")
        return bool(libc.malloc_trim(0))
    except Exception:
        return False


def _format_bytes(value: int | None) -> str:
    if value is None:
        return "unknown"
    return f"{value / 1024 / 1024:.2f}MiB"
