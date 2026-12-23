"""备份共用的本机运行状态边界与文件系统路径。"""

import os
from pathlib import Path
import stat

# 仅排除受本体管理的运行环境、进程控制文件和本机事务，不排除工作区或会话。
_LOCAL_DIRS = (
    "data/ai/dsh/sdk-install",
    "data/ai/dsh/leases",
    "data/ai/dsh/checks",
    "data/ai/dsh/sdk-host/zhenxun-control",
    "data/ai/dsh/sdk-host/agent/zhenxun-control",
    "data/ai/dsh/sdk-host/chat/zhenxun-control",
    "data/.db_script_hashes",
    "data/update",
    "data/runtime/instance",
    "data/runtime/nonebot-site-packages",
    "data/runtime/restore",
    "data/runtime/plugin-store-staging",
    "data/runtime/plugin-archive-staging",
    "data/runtime/plugin-store-transaction",
)
_LOCAL_PREFIXES = tuple(directory + "/" for directory in _LOCAL_DIRS)
_LOCAL_FILES = (
    "data/ai/dsh/forwarding-ready.json",
    "data/ai/dsh/sdk-host/host.lock",
    "data/.db_script_hash",
    "data/.restart_state.json",
)


def local_state(relative: str) -> bool:
    """按项目相对路径识别本机状态，目录名须完整匹配。"""
    path = relative.casefold()
    return (
        path in _LOCAL_DIRS
        or path.startswith(_LOCAL_PREFIXES)
        or path in _LOCAL_FILES
        or path.startswith("data/.db_script_hash.")
        or (
            path.startswith("data/")
            and path.endswith((".json.lock", ".yaml.lock"))
            and path.rsplit("/", 1)[-1].startswith(".")
        )
    )


def is_link(path: Path) -> bool:
    """备份遍历不跟随符号链接或 Windows 重解析点。"""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    return bool(
        stat.S_ISLNK(info.st_mode)
        or getattr(info, "st_file_attributes", 0)
        & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 1024)
    )


def io_path(path: Path) -> Path:
    """仅在 Windows 文件操作边界使用扩展路径，归档和事务仍记录相对路径。"""
    if os.name != "nt":
        return path
    value = os.path.abspath(path)
    if value.startswith(("\\\\?\\", "\\\\.\\")):
        return Path(value)
    if value.startswith("\\\\"):
        return Path("\\\\?\\UNC\\" + value[2:])
    return Path("\\\\?\\" + value)
