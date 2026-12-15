import os
from pathlib import Path
import re
from typing import Literal

RepoKey = Literal["bot", "resource", "plugin", "webui"]

ALIYUN_MIRROR_REPOS: dict[RepoKey, str] = {
    "bot": "Copaan/zhenxun_bot",
    "resource": "Copaan/zhenxun-bot-resources",
    "plugin": "Copaan/zhenxun_bot_plugins",
    "webui": "Copaan/zhenxun_bot_webui",
}
"""阿里云镜像同步自这些 GitHub 仓库"""

GITHUB_REPOS: dict[RepoKey, str] = {
    "bot": "Copaan/zhenxun_bot",
    "resource": "Copaan/zhenxun-bot-resources",
    "plugin": "Copaan/zhenxun_bot_plugins",
    "webui": "Copaan/zhenxun_bot_webui",
}
"""更新与插件商店使用的 GitHub 仓库（owner/repo）"""


def github_url(key: RepoKey, branch: str | None = None) -> str:
    """获取仓库的 GitHub 地址

    参数:
        key: 仓库标识
        branch: 分支，传入时返回 tree 地址

    返回:
        str: 仓库地址
    """
    url = f"https://github.com/{GITHUB_REPOS[key]}"
    return f"{url}/tree/{branch}" if branch else f"{url}.git"


def aliyun_mirrored(key: RepoKey) -> bool:
    """判断仓库是否可使用阿里云镜像，仅镜像来源仓库同步到阿里云

    参数:
        key: 仓库标识

    返回:
        bool: 是否可使用阿里云镜像
    """
    return GITHUB_REPOS[key] == ALIYUN_MIRROR_REPOS[key]


def version_numbers(value: object) -> tuple[int, ...] | None:
    """读取发布版本或 __version__ 文件开头的三段数字。"""
    version = str(value or "").removeprefix("__version__:").strip()
    match = re.match(r"v?(\d+)\.(\d+)\.(\d+)", version, re.IGNORECASE)
    return tuple(map(int, match.groups())) if match else None


def git_worktree_environment() -> dict[str, str]:
    """保留本机检出规则，不继承调用进程指定的其他工作区、索引或对象库。"""
    overrides = {
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_COMMON_DIR",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_SHALLOW_FILE",
        "GIT_NAMESPACE",
    }
    return {k: v for k, v in os.environ.items() if k.upper() not in overrides}


def safe_directory_args(directory: Path) -> list[str]:
    """仅对本次 Git 调用信任指定项目目录。"""
    return ["-c", f"safe.directory={directory.resolve().as_posix()}"]
