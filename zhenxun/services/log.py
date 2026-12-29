from __future__ import annotations

import asyncio
import atexit
import contextlib
from datetime import timedelta
import logging
import queue
import sys
import threading
from typing import TYPE_CHECKING, Any, TextIO, cast, overload

from loguru import logger as logger_
import nonebot
from nonebot import _log_patcher as _nonebot_log_patcher
from nonebot.log import LoguruHandler, default_filter, default_format
from nonebot.log import logger_id as nonebot_logger_id

if TYPE_CHECKING:
    from nonebot_plugin_session import Session
    from nonebot_plugin_uninfo import Session as uninfoSession
else:
    Session = Any
    uninfoSession = Any

from zhenxun.configs.path_config import LOG_PATH

driver = nonebot.get_driver()


def _normalize_log_level(level: str | int) -> str | int:
    """统一启动和热更新的等级，并在替换日志输出前校验。"""
    if isinstance(level, str):
        name = level.strip().upper() or "INFO"
        if not name.isdecimal():
            logger_.level(name)
            return name
        return int(name)
    if level < 0:
        raise ValueError("日志等级不能为负数")
    return level


log_level = _normalize_log_level(driver.config.log_level)


def install_asyncio_exception_handler(
    loop: asyncio.AbstractEventLoop | None = None,
) -> None:
    """Ensure unhandled task failures reach the dedicated error sink."""
    loop = loop or asyncio.get_running_loop()
    if getattr(loop, "_zhenxun_exception_handler", False):
        return
    previous = loop.get_exception_handler()

    def handle(current_loop: asyncio.AbstractEventLoop, context: dict) -> None:
        error = context.get("exception")
        message = str(context.get("message") or "未处理的 asyncio 任务异常")
        if error is not None:
            logger.error(message, "Asyncio", e=error)
        else:
            logger.error(message, "Asyncio")
        if previous:
            previous(current_loop, context)

    loop.set_exception_handler(handle)
    setattr(loop, "_zhenxun_exception_handler", True)


def _session_kind(value: Any) -> str | None:
    module = type(value).__module__
    if module.startswith("nonebot_plugin_session") and all(
        hasattr(value, name) for name in ("id1", "id2", "bot_type")
    ):
        return "session"
    if module.startswith("nonebot_plugin_uninfo") and all(
        hasattr(value, name) for name in ("user", "adapter", "basic")
    ):
        return "uninfo"
    return None


class ConsoleSink:
    """控制台日志：记录先放进有上限的队列，由后台线程写出；控制台卡住或写不过来时
    丢弃控制台副本（文件日志不受影响），恢复后补一行丢弃条数，不阻塞事件循环"""

    CAPACITY = 1024
    """等待写出的最大条数"""

    def __init__(self, stream: TextIO):
        self._original = stream
        self._stream = stream
        self._tty = _isatty(stream)
        if self._tty and sys.platform == "win32" and stream is sys.__stdout__:
            self._stream = _win_console(stream)
        self._queue: queue.Queue[str | None] = queue.Queue(self.CAPACITY)
        self.dropped = 0
        self._thread = threading.Thread(
            target=self._drain, name="zhenxun_console_log", daemon=True
        )
        self._thread.start()
        atexit.register(self.close)

    def isatty(self) -> bool:
        return self._tty

    def write(self, message: str) -> None:
        try:
            self._queue.put_nowait(message)
        except queue.Full:
            self.dropped += 1

    def _drain(self) -> None:
        reported = 0
        while (message := self._queue.get()) is not None:
            if (dropped := self.dropped) > reported:
                message += f"[控制台日志] 输出过慢，已丢弃 {dropped - reported} 条\n"
                reported = dropped
            try:
                self._stream.write(message)
                self._stream.flush()
            except Exception:
                pass

    def close(self) -> None:
        """退出时最多等待 0.2 秒写完剩余日志，控制台无人读取时不卡住退出"""
        with contextlib.suppress(queue.Full):
            self._queue.put(None, timeout=0.2)
        self._thread.join(0.2)
        if self._thread.is_alive() and sys.stdout is self._original:
            sys.stdout = None  # type: ignore


def _isatty(stream: TextIO) -> bool:
    try:
        return stream.isatty()
    except Exception:
        return False


def _win_console(stream: TextIO) -> TextIO:
    """Windows 控制台开启 ANSI 转义支持，不支持时由 colorama 转换颜色

    参数:
        stream: 标准输出

    返回:
        TextIO: 可直接写入带颜色日志的流
    """
    from colorama import AnsiToWin32
    from colorama.winterm import enable_vt_processing

    try:
        if enable_vt_processing(stream.fileno()):
            return stream
    except Exception:
        pass
    return cast(TextIO, AnsiToWin32(stream, convert=True, strip=True).stream)


def _add_console(level: str | int) -> int | None:
    """按等级注册控制台输出，复用原队列和写入线程。"""
    if _console is None:
        return None
    return logger_.add(
        _console,
        level=level,
        diagnose=False,
        colorize=_console.isatty(),
        filter=default_filter,
        format=default_format,
    )


def _add_file(filename: str, level: str | int) -> int:
    """注册按日轮转的文件日志。"""
    return logger_.add(
        LOG_PATH / filename,
        level=level,
        rotation="00:00",
        format=default_format,
        filter=default_filter,
        retention=timedelta(days=30),
    )


with contextlib.suppress(ValueError):
    logger_.remove(nonebot_logger_id)
_console = ConsoleSink(sys.stdout) if sys.stdout is not None else None
_CONSOLE_LOG_SINK_ID = _add_console(log_level)
_MAIN_LOG_SINK_ID = _add_file("{time:YYYY-MM-DD}.log", log_level)
_ERROR_LOG_SINK_ID = _add_file("error_{time:YYYY-MM-DD}.log", "ERROR")

# 更新服务同时运行在 launcher 中，使用标准日志；这里把它接入真寻日志
_update_logger = logging.getLogger("zhenxun.services.update")
_update_logger.addHandler(LoguruHandler())
_update_logger.setLevel(logging.INFO)
_update_logger.propagate = False

_DEBUG_LEVEL = logger_.level("DEBUG")
_INFO_LEVEL_NO = logger_.level("INFO").no


def _log_patcher(record: Any) -> None:
    """把 NoneBot 每次运行事件响应器时输出的提示日志降为 DEBUG，再交给 NoneBot 处理

    参数:
        record: loguru 日志记录
    """
    message = record["message"]
    if (
        record["level"].no == _INFO_LEVEL_NO
        and (record["name"] or "").startswith("nonebot.")
        and (
            message.startswith("Event will be handled by ")
            or message.endswith(" running complete")
        )
    ):
        record["level"] = type(record["level"])(
            _DEBUG_LEVEL.name, _DEBUG_LEVEL.no, _DEBUG_LEVEL.icon
        )
    _nonebot_log_patcher(record)


logger_.configure(patcher=_log_patcher)
if log_level != driver.config.log_level:
    logger_.configure(extra={"nonebot_log_level": log_level})


def reload_log_level(level: str | int) -> None:
    """热切换主日志和控制台等级，保留错误日志和独立订阅。"""
    global _CONSOLE_LOG_SINK_ID, _MAIN_LOG_SINK_ID, log_level

    normalized = _normalize_log_level(level)
    if normalized == log_level:
        return
    main_sink = _add_file("{time:YYYY-MM-DD}.log", normalized)
    logger_.remove(_MAIN_LOG_SINK_ID)
    _MAIN_LOG_SINK_ID = main_sink
    if _CONSOLE_LOG_SINK_ID is not None:
        logger_.remove(_CONSOLE_LOG_SINK_ID)
        _CONSOLE_LOG_SINK_ID = _add_console(normalized)
    logger_.configure(extra={"nonebot_log_level": normalized})
    log_level = normalized


def _level_enabled(level: str) -> bool:
    """Avoid building debug context when no sink can accept it."""
    try:
        configured = log_level
        minimum = (
            logger_.level(configured).no
            if isinstance(configured, str)
            else int(configured)
        )
        return logger_.level(level.upper()).no >= minimum
    except Exception:
        return True


class logger:
    """
    一个经过优化的、支持多种上下文和格式的日志记录器。
    """

    TEMPLATE_ADAPTER = "Adapter[<m>{}</m>]"
    TEMPLATE_USER = "用户[<u><e>{}</e></u>]"
    TEMPLATE_GROUP = "群聊[<u><e>{}</e></u>]"
    TEMPLATE_COMMAND = "CMD[<u><c>{}</c></u>]"
    TEMPLATE_PLATFORM = "平台[<u><m>{}</m></u>]"
    TEMPLATE_TARGET = "[Target]([<u><e>{}</e></u>])"
    SUCCESS_TEMPLATE = "[<u><c>{}</c></u>]: {} | 参数[{}] 返回: [<y>{}</y>]"

    @classmethod
    def is_enabled(cls, level: str) -> bool:
        return _level_enabled(level)

    @classmethod
    def __parser_template(
        cls,
        info: str,
        command: str | None = None,
        user_id: int | str | None = None,
        group_id: int | str | None = None,
        adapter: str | None = None,
        target: Any = None,
        platform: str | None = None,
    ) -> str:
        """
        优化后的模板解析器，构建并连接日志信息片段。
        """
        parts = []
        if adapter:
            parts.append(cls.TEMPLATE_ADAPTER.format(adapter))
        if platform:
            parts.append(cls.TEMPLATE_PLATFORM.format(platform))
        if group_id:
            parts.append(cls.TEMPLATE_GROUP.format(group_id))
        if user_id:
            parts.append(cls.TEMPLATE_USER.format(user_id))
        if command:
            parts.append(cls.TEMPLATE_COMMAND.format(command))
        if target:
            parts.append(cls.TEMPLATE_TARGET.format(target))

        parts.append(info)
        return " ".join(parts)

    @classmethod
    def _log(
        cls,
        level: str,
        info: str,
        command: str | None = None,
        session: int | str | Session | uninfoSession | None = None,
        group_id: int | str | None = None,
        adapter: str | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ):
        """
        核心日志处理方法，处理所有日志级别的通用逻辑。
        """
        if level in {"debug", "trace"} and not _level_enabled(level):
            return

        user_id: str | None = str(session) if isinstance(session, int | str) else None

        session_kind = _session_kind(session)
        if session_kind == "session":
            user_id = session.id1
            adapter = session.bot_type
            group_id = f"{session.id3}:{session.id2}" if session.id3 else session.id2
            platform = platform or session.platform
        elif session_kind == "uninfo":
            user_id = session.user.id
            adapter = session.adapter
            if session.group:
                group_id = session.group.id
            platform = session.basic.get("scope")

        template = cls.__parser_template(
            info, command, user_id, group_id, adapter, target, platform
        )

        if e:
            template += f" || 错误 <r>{type(e).__name__}: {e}</r>"

        try:
            options = {"colors": True}
            if e is not None:
                options["exception"] = e
            logger_.opt(**options).log(level.upper(), template)
        except Exception:
            logger_.opt(exception=e if e is not None else False).log(
                level.upper(), template
            )

    @overload
    @classmethod
    def info(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: int | str | None = None,
        group_id: int | str | None = None,
        adapter: str | None = None,
        target: Any = None,
        platform: str | None = None,
    ): ...
    @overload
    @classmethod
    def info(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: Session | None = None,
        target: Any = None,
        platform: str | None = None,
    ): ...
    @overload
    @classmethod
    def info(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: uninfoSession | None = None,
        target: Any = None,
        platform: str | None = None,
    ): ...

    @classmethod
    def info(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: int | str | Session | uninfoSession | None = None,
        group_id: int | str | None = None,
        adapter: str | None = None,
        target: Any = None,
        platform: str | None = None,
    ):
        cls._log(
            "info",
            info=info,
            command=command,
            session=session,
            group_id=group_id,
            adapter=adapter,
            target=target,
            platform=platform,
        )

    @classmethod
    def success(
        cls,
        info: str,
        command: str,
        param: dict[str, Any] | None = None,
        result: str = "",
    ):
        param_str = (
            ",".join([f"<m>{k}</m>:<g>{v}</g>" for k, v in param.items()])
            if param
            else ""
        )
        logger_.opt(colors=True).success(
            cls.SUCCESS_TEMPLATE.format(command, info, param_str, result)
        )

    @overload
    @classmethod
    def warning(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: int | str | None = None,
        group_id: int | str | None = None,
        adapter: str | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ): ...
    @overload
    @classmethod
    def warning(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: Session | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ): ...
    @overload
    @classmethod
    def warning(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: uninfoSession | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ): ...

    @classmethod
    def warning(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: int | str | Session | uninfoSession | None = None,
        group_id: int | str | None = None,
        adapter: str | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ):
        cls._log(
            "warning",
            info=info,
            command=command,
            session=session,
            group_id=group_id,
            adapter=adapter,
            target=target,
            platform=platform,
            e=e,
        )

    @overload
    @classmethod
    def error(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: int | str | None = None,
        group_id: int | str | None = None,
        adapter: str | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ): ...
    @overload
    @classmethod
    def error(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: Session | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ): ...
    @overload
    @classmethod
    def error(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: uninfoSession | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ): ...

    @classmethod
    def error(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: int | str | Session | uninfoSession | None = None,
        group_id: int | str | None = None,
        adapter: str | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ):
        cls._log(
            "error",
            info=info,
            command=command,
            session=session,
            group_id=group_id,
            adapter=adapter,
            target=target,
            platform=platform,
            e=e,
        )

    @overload
    @classmethod
    def debug(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: int | str | None = None,
        group_id: int | str | None = None,
        adapter: str | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ): ...
    @overload
    @classmethod
    def debug(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: Session | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ): ...
    @overload
    @classmethod
    def debug(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: uninfoSession | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ): ...

    @classmethod
    def debug(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: int | str | Session | uninfoSession | None = None,
        group_id: int | str | None = None,
        adapter: str | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ):
        cls._log(
            "debug",
            info=info,
            command=command,
            session=session,
            group_id=group_id,
            adapter=adapter,
            target=target,
            platform=platform,
            e=e,
        )

    @overload
    @classmethod
    def trace(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: int | str | None = None,
        group_id: int | str | None = None,
        adapter: str | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ): ...
    @overload
    @classmethod
    def trace(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: Session | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ): ...
    @overload
    @classmethod
    def trace(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: uninfoSession | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ): ...

    @classmethod
    def trace(
        cls,
        info: str,
        command: str | None = None,
        *,
        session: int | str | Session | uninfoSession | None = None,
        group_id: int | str | None = None,
        adapter: str | None = None,
        target: Any = None,
        platform: str | None = None,
        e: Exception | None = None,
    ):
        cls._log(
            "trace",
            info=info,
            command=command,
            session=session,
            group_id=group_id,
            adapter=adapter,
            target=target,
            platform=platform,
            e=e,
        )
