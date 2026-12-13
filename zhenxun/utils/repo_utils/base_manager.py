"""
仓库管理工具的基础管理器
"""

from abc import ABC, abstractmethod
import os
from pathlib import Path

import aiofiles

from zhenxun.configs.repo_config import version_numbers
from zhenxun.services.log import logger

from .config import LOG_COMMAND, RepoConfig
from .exceptions import RepoUpdateError
from .models import (
    FileDownloadResult,
    RepoCommitInfo,
    RepoFileInfo,
    RepoType,
    RepoUpdateResult,
)
from .utils import (
    check_git,
    ensure_git_origin,
    filter_files,
    git_worktree_environment,
    redact_git_output,
    run_git_command,
    safe_directory_args,
    update_git_transport,
)


class BaseRepoManager(ABC):
    """仓库管理工具基础类"""

    def __init__(self, config: RepoConfig | None = None):
        """
        初始化仓库管理工具

        参数:
            config: 配置，如果为None则使用默认配置
        """
        self.config = config or RepoConfig.get_instance()
        self.config.ensure_dirs()

    @abstractmethod
    async def update_repo(
        self,
        repo_url: str,
        local_path: Path,
        branch: str = "main",
        include_patterns: list[str] | None = None,
        exclude_patterns: list[str] | None = None,
    ) -> RepoUpdateResult:
        """
        更新仓库

        参数:
            repo_url: 仓库URL或名称
            local_path: 本地保存路径
            branch: 分支名称
            include_patterns: 包含的文件模式列表，如 ["*.py", "docs/*.md"]
            exclude_patterns: 排除的文件模式列表，如 ["__pycache__/*", "*.pyc"]

        返回:
            RepoUpdateResult: 更新结果
        """
        pass

    @abstractmethod
    async def download_file(
        self,
        repo_url: str,
        file_path: str,
        local_path: Path,
        branch: str = "main",
    ) -> FileDownloadResult:
        """
        下载单个文件

        参数:
            repo_url: 仓库URL或名称
            file_path: 文件在仓库中的路径
            local_path: 本地保存路径
            branch: 分支名称

        返回:
            FileDownloadResult: 下载结果
        """
        pass

    @abstractmethod
    async def get_file_list(
        self,
        repo_url: str,
        dir_path: str = "",
        branch: str = "main",
        recursive: bool = False,
    ) -> list[RepoFileInfo]:
        """
        获取仓库文件列表

        参数:
            repo_url: 仓库URL或名称
            dir_path: 目录路径，空字符串表示仓库根目录
            branch: 分支名称
            recursive: 是否递归获取子目录

        返回:
            List[RepoFileInfo]: 文件信息列表
        """
        pass

    @abstractmethod
    async def get_commit_info(
        self, repo_url: str, commit_id: str
    ) -> RepoCommitInfo | None:
        """
        获取提交信息

        参数:
            repo_url: 仓库URL或名称
            commit_id: 提交ID

        返回:
            Optional[RepoCommitInfo]: 提交信息，如果获取失败则返回None
        """
        pass

    async def save_file_content(self, content: bytes, local_path: Path) -> int:
        """
        保存文件内容

        参数:
            content: 文件内容
            local_path: 本地保存路径

        返回:
            int: 文件大小（字节）
        """
        # 确保目录存在
        local_path.parent.mkdir(parents=True, exist_ok=True)

        # 保存文件
        async with aiofiles.open(local_path, "wb") as f:
            await f.write(content)

        return len(content)

    async def read_version_file(self, local_dir: Path) -> str:
        """
        读取版本文件

        参数:
            local_dir: 本地目录

        返回:
            str: 版本号
        """
        version_file = local_dir / "__version__"
        if not version_file.exists():
            return ""

        try:
            async with aiofiles.open(version_file, encoding="utf-8") as f:
                return (await f.read()).strip()
        except Exception as e:
            logger.error(f"读取版本文件失败: {e}")
            return ""

    async def write_version_file(self, local_dir: Path, version: str) -> bool:
        """
        写入版本文件

        参数:
            local_dir: 本地目录
            version: 版本号

        返回:
            bool: 是否成功
        """
        version_file = local_dir / "__version__"

        try:
            version_bb = "vNone"
            async with aiofiles.open(version_file, encoding="utf-8") as rf:
                if text := await rf.read():
                    version_bb = text.strip().split("-")[0]
            async with aiofiles.open(version_file, "w", encoding="utf-8") as f:
                await f.write(f"{version_bb}-{version[:6]}")
            return True
        except Exception as e:
            logger.error(f"写入版本文件失败: {e}")
            return False

    def filter_files(
        self,
        files: list[str],
        include_patterns: list[str] | None = None,
        exclude_patterns: list[str] | None = None,
    ) -> list[str]:
        """
        过滤文件列表

        参数:
            files: 文件列表
            include_patterns: 包含的文件模式列表，如 ["*.py", "docs/*.md"]
            exclude_patterns: 排除的文件模式列表，如 ["__pycache__/*", "*.pyc"]

        返回:
            List[str]: 过滤后的文件列表
        """
        return filter_files(files, include_patterns, exclude_patterns)

    async def update_via_git(
        self,
        repo_url: str,
        local_path: Path,
        branch: str = "main",
        force: bool = False,
        *,
        repo_type: RepoType | None = None,
        owner="",
        prepare_repo_url=None,
        minimum_version: str | None = None,
    ) -> RepoUpdateResult:
        """
        通过Git命令直接更新仓库

        参数:
            repo_url: 仓库URL或名称
            local_path: 本地仓库路径
            branch: 分支名称
            force: 是否强制拉取
            repo_type: 仓库类型
            owner: 仓库拥有者
            prepare_repo_url: 预处理仓库URL的函数
            minimum_version: 本地已安装版本，拒绝切到更低版本的代码

        返回:
            RepoUpdateResult: 更新结果
        """
        repo_name = repo_url.split("/tree/")[0].rsplit("/", 1)[-1].removesuffix(".git")
        result = RepoUpdateResult(
            repo_type=repo_type or RepoType.GITHUB,
            repo_name=repo_name,
            owner=owner or "",
            old_version="",
            new_version="",
        )
        try:
            if not await check_git():
                raise RepoUpdateError("Git 命令不可用")
            url, env = update_git_transport(
                prepare_repo_url(repo_url) if prepare_repo_url else repo_url
            )
            worktree_env = git_worktree_environment()
            safe_args = safe_directory_args(local_path)

            async def try_git(*args: str) -> tuple[bool, str, str]:
                return await run_git_command(
                    [*safe_args, *args],
                    cwd=local_path,
                    env=worktree_env,
                    isolated_env=True,
                )

            async def git(*args: str) -> str:
                ok, value, error = await try_git(*args)
                if not ok:
                    raise RepoUpdateError(error or f"Git {args[0]} 失败")
                return value

            tag = (
                branch.removeprefix("refs/tags/")
                if branch.startswith("refs/tags/")
                else None
            )
            if not local_path.exists():
                logger.info(f"正在克隆仓库 {url}", LOG_COMMAND)
                ok, _, error = await run_git_command(
                    [
                        "clone",
                        "--progress",
                        "-b",
                        tag or branch,
                        "--",
                        url,
                        str(local_path),
                    ],
                    env=env,
                    isolated_env=True,
                )
                if not ok:
                    raise RepoUpdateError(f"克隆仓库失败: {error}")
                result.new_version = await git("rev-parse", "HEAD")
            else:
                if not os.path.lexists(local_path / ".git"):
                    await git("init")
                await ensure_git_origin(local_path, url)
                ok, old_version, _ = await try_git("rev-parse", "--verify", "HEAD")
                result.old_version = old_version if ok else ""

                # 使用本轮已核对的地址和显式引用；更新工作树时不再次解析 origin。
                refspec = (
                    branch
                    if tag
                    else f"+refs/heads/{branch}:refs/remotes/origin/{branch}"
                )
                ok, _, error = await run_git_command(
                    [
                        *safe_args,
                        "fetch",
                        "--no-tags",
                        "--no-recurse-submodules",
                        "--",
                        url,
                        refspec,
                    ],
                    cwd=local_path,
                    env=env,
                    isolated_env=True,
                )
                if not ok:
                    raise RepoUpdateError(f"获取远程更新失败: {error}")
                target = await git("rev-parse", "--verify", "FETCH_HEAD^{commit}")
                if minimum_version is not None:
                    candidate = version_numbers(
                        await git("show", f"{target}:__version__")
                    )
                    installed = version_numbers(minimum_version)
                    if not candidate or (installed and candidate < installed):
                        raise RepoUpdateError(
                            "所选源的代码版本无效或低于本地，未覆盖；请换源或等待镜像同步"
                        )
                if tag:
                    await git(
                        "checkout", *(["--force"] if force else []), "--detach", target
                    )
                else:
                    _, current, _ = await try_git("symbolic-ref", "--short", "HEAD")
                    if current != branch:
                        exists, _, _ = await try_git(
                            "show-ref", "--verify", "--quiet", f"refs/heads/{branch}"
                        )
                        if exists:
                            await git("checkout", branch)
                        else:
                            await git("checkout", "-b", branch, target)
                    if force:
                        await git("reset", "--hard", target)
                    else:
                        await git("merge", "--ff-only", target)
                result.new_version = await git("rev-parse", "HEAD")
                if result.old_version != result.new_version:
                    files = (
                        await git(
                            "diff",
                            "--name-only",
                            result.old_version,
                            result.new_version,
                        )
                        if result.old_version
                        else await git("ls-files")
                    )
                    result.changed_files = files.splitlines()
            result.success = True
        except Exception as error:
            result.error_message = redact_git_output(error)
            logger.error(f"Git 更新失败: {result.error_message}", LOG_COMMAND)
        return result
