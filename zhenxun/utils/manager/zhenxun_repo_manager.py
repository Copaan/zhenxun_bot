"""
真寻仓库管理器
负责真寻主仓库的更新、版本检查、文件处理等功能
"""

import asyncio
import os
from pathlib import Path
import shutil
from typing import ClassVar, Literal
from uuid import uuid4
import zipfile

import aiofiles

from zhenxun.configs.path_config import DATA_PATH, TEMP_PATH
from zhenxun.configs.repo_config import GITHUB_REPOS, aliyun_mirrored, github_url
from zhenxun.services.log import logger
from zhenxun.services.network_proxy import core_network_operation
from zhenxun.services.resource_install import (
    RESOURCE_UPDATE_LOCK,
    ResourceTransaction,
    extract_resources_zip,
    resource_updates_disabled,
    resources_ready,
)
from zhenxun.utils.github_utils import GithubUtils
from zhenxun.utils.http_utils import AsyncHttpx
from zhenxun.utils.repo_utils import AliyunRepoManager, GithubRepoManager
from zhenxun.utils.repo_utils.models import RepoType, RepoUpdateResult
from zhenxun.utils.repo_utils.utils import (
    aliyun_git_url,
    check_git,
    ensure_git_origin,
    redact_git_output,
)

LOG_COMMAND = "ZhenxunRepoManager"


class ZhenxunUpdateException(Exception):
    """资源下载异常"""

    pass


class ZhenxunRepoConfig:
    """真寻仓库配置"""

    # Zhenxun Bot 相关配置
    ZHENXUN_BOT_GIT = github_url("bot")
    ZHENXUN_BOT_GITHUB_URL = github_url("bot", "main")
    ZHENXUN_BOT_DOWNLOAD_FILE_STRING = "zhenxun_bot.zip"
    ZHENXUN_BOT_DOWNLOAD_FILE = TEMP_PATH / ZHENXUN_BOT_DOWNLOAD_FILE_STRING
    ZHENXUN_BOT_UNZIP_PATH = TEMP_PATH / "zhenxun_bot"
    ZHENXUN_BOT_CODE_PATH = Path() / "zhenxun"
    ZHENXUN_BOT_RELEASES_API_URL = (
        f"https://api.github.com/repos/{GITHUB_REPOS['bot']}/releases/latest"
    )
    ZHENXUN_BOT_BACKUP_PATH = Path() / "backup"
    ZHENXUN_BOT_VERSION_FILE_STRING = "__version__"
    ZHENXUN_BOT_VERSION_FILE = Path() / ZHENXUN_BOT_VERSION_FILE_STRING

    # 备份杂项
    BACKUP_FILES: ClassVar[list[str]] = [
        "pyproject.toml",
        "uv.lock",
        "requirements.txt",
        ".env.dev",
        ".env.example",
        "resources.spec",
    ]

    # WEB UI 相关配置
    WEBUI_GIT = github_url("webui")
    WEBUI_DIST_GITHUB_URL = github_url("webui", "dist")
    WEBUI_DOWNLOAD_FILE_STRING = "webui_assets.zip"
    WEBUI_DOWNLOAD_FILE = TEMP_PATH / WEBUI_DOWNLOAD_FILE_STRING
    WEBUI_UNZIP_PATH = TEMP_PATH / "web_ui"
    WEBUI_PATH = DATA_PATH / "web_ui" / "public"
    WEBUI_BACKUP_PATH = DATA_PATH / "web_ui" / "backup_public"

    # 资源管理相关配置
    RESOURCE_GIT = github_url("resource")
    RESOURCE_GITHUB_URL = github_url("resource", "main")
    RESOURCE_ZIP_FILE_STRING = "resources.zip"
    RESOURCE_ZIP_FILE = TEMP_PATH / RESOURCE_ZIP_FILE_STRING
    RESOURCE_UNZIP_PATH = TEMP_PATH / "resources"
    RESOURCE_PATH = Path() / "resources"

    REQUIREMENTS_FILE_STRING = "requirements.txt"
    REQUIREMENTS_FILE = Path() / REQUIREMENTS_FILE_STRING

    PYPROJECT_FILE_STRING = "pyproject.toml"
    PYPROJECT_FILE = Path() / PYPROJECT_FILE_STRING

    PYPROJECT_LOCK_FILE_STRING = "uv.lock"
    PYPROJECT_LOCK_FILE = Path() / PYPROJECT_LOCK_FILE_STRING


class ZhenxunRepoManagerClass:
    """真寻仓库管理器"""

    def __init__(self):
        self.config = ZhenxunRepoConfig()

    def __clear_folder(self, folder_path: Path):
        """
        清空文件夹

        参数:
            folder_path: 文件夹路径
        """
        if not folder_path.exists():
            return
        for filename in os.listdir(folder_path):
            file_path = folder_path / filename
            try:
                if file_path.is_file():
                    os.unlink(file_path)
                elif file_path.is_dir() and not filename.startswith("."):
                    shutil.rmtree(file_path)
            except Exception as e:
                logger.warning(f"无法删除 {file_path}", LOG_COMMAND, e=e)

    def __copy_files(self, src_path: Path, dest_path: Path, incremental: bool = False):
        """
        复制文件或文件夹

        参数:
            src_path: 源文件或文件夹路径
            dest_path: 目标文件或文件夹路径
            incremental: 是否增量复制
        """
        if src_path.is_file():
            shutil.copy(src_path, dest_path)
            logger.debug(f"复制文件 {src_path} -> {dest_path}", LOG_COMMAND)
        elif src_path.is_dir():
            for filename in os.listdir(src_path):
                file_path = src_path / filename
                dest_file = dest_path / filename
                dest_file.parent.mkdir(exist_ok=True, parents=True)
                if file_path.is_file():
                    if dest_file.exists():
                        dest_file.unlink()
                    shutil.copy(file_path, dest_file)
                    logger.debug(f"复制文件 {file_path} -> {dest_file}", LOG_COMMAND)
                elif file_path.is_dir():
                    if incremental:
                        self.__copy_files(file_path, dest_file, incremental=True)
                    else:
                        if dest_file.exists():
                            shutil.rmtree(dest_file, True)
                        shutil.copytree(file_path, dest_file)
                        logger.debug(
                            f"复制文件夹 {file_path} -> {dest_file}",
                            LOG_COMMAND,
                        )

    # ==================== Zhenxun Bot 相关方法 ====================

    async def zhenxun_get_version_from_repo(self) -> str:
        """从指定分支获取版本号


        返回:
            str: 版本号
        """
        repo_info = GithubUtils.parse_github_url(self.config.ZHENXUN_BOT_GITHUB_URL)
        version_url = await repo_info.get_raw_download_urls(
            path=self.config.ZHENXUN_BOT_VERSION_FILE_STRING
        )
        try:
            res = await AsyncHttpx.get(version_url)
            if res.status_code == 200:
                return res.text.strip()
        except Exception as e:
            logger.error(f"获取 {repo_info.branch} 分支版本失败", LOG_COMMAND, e=e)
        return "未知版本"

    async def zhenxun_write_version_file(self, version: str):
        """写入版本文件"""
        async with aiofiles.open(
            self.config.ZHENXUN_BOT_VERSION_FILE, "w", encoding="utf8"
        ) as f:
            await f.write(f"__version__: {version}")

    def __backup_zhenxun(self):
        """备份真寻文件"""
        self.config.ZHENXUN_BOT_BACKUP_PATH.mkdir(parents=True, exist_ok=True)
        for filename in os.listdir(self.config.ZHENXUN_BOT_CODE_PATH):
            file_path = self.config.ZHENXUN_BOT_CODE_PATH / filename
            if file_path.exists():
                self.__copy_files(
                    file_path,
                    self.config.ZHENXUN_BOT_BACKUP_PATH / filename,
                    True,
                )
        for filename in self.config.BACKUP_FILES:
            file_path = Path() / filename
            if file_path.exists():
                self.__copy_files(
                    file_path,
                    self.config.ZHENXUN_BOT_BACKUP_PATH / filename,
                )

    async def zhenxun_get_latest_releases_data(self) -> dict:
        """获取真寻releases最新版本信息

        返回:
            dict: 最新版本数据
        """
        try:
            res = await AsyncHttpx.get(self.config.ZHENXUN_BOT_RELEASES_API_URL)
            if res.status_code == 200:
                return res.json()
        except Exception as e:
            logger.error("检查更新真寻获取版本失败", LOG_COMMAND, e=e)
        return {}

    async def zhenxun_download_zip(self, ver_type: Literal["main", "release"]) -> None:
        """从配置的 GitHub 分支或发布标签下载本体 ZIP。"""
        from zhenxun.services.update.update_service import (
            _download_archive,
            _latest_ref,
        )

        ref = await _latest_ref("bot", ver_type, "github")
        await _download_archive("bot", ref, self.config.ZHENXUN_BOT_DOWNLOAD_FILE)

    async def zhenxun_unzip(self) -> str:
        """校验并安装本体 ZIP，返回包内的实际版本。"""
        from zhenxun.services.update.update_service import (
            _read_version_file,
            _replace_package,
            _safe_extract,
            _validate_staging,
        )

        if not self.config.ZHENXUN_BOT_DOWNLOAD_FILE.exists():
            raise FileNotFoundError("真寻最新版文件不存在")
        if self.config.ZHENXUN_BOT_UNZIP_PATH.exists():
            shutil.rmtree(self.config.ZHENXUN_BOT_UNZIP_PATH)
        try:
            unzip_dir = _safe_extract(
                self.config.ZHENXUN_BOT_DOWNLOAD_FILE,
                self.config.ZHENXUN_BOT_UNZIP_PATH,
            )
            _validate_staging("bot", unzip_dir)
            version = _read_version_file(unzip_dir / "__version__")
            logger.debug("解压Zhenxun Bot文件压缩包完成!", LOG_COMMAND)
            self.__backup_zhenxun()
            for filename in self.config.BACKUP_FILES:
                if filename != ".env.dev" and (unzip_dir / filename).is_file():
                    self.__copy_files(unzip_dir / filename, Path() / filename)
            logger.debug("备份真寻更新文件完成!", LOG_COMMAND)
            _replace_package(unzip_dir / "zhenxun", self.config.ZHENXUN_BOT_CODE_PATH)
            logger.debug("移动真寻更新文件完成!", LOG_COMMAND)
            if self.config.ZHENXUN_BOT_UNZIP_PATH.exists():
                shutil.rmtree(self.config.ZHENXUN_BOT_UNZIP_PATH)
            return version
        except Exception as e:
            logger.error("解压真寻最新版文件失败...", LOG_COMMAND, e=e)
            raise

    async def zhenxun_zip_update(self, ver_type: Literal["main", "release"]) -> str:
        """使用zip更新真寻

        参数:
            ver_type: 版本类型，main 为最新版，release 为最新release版

        返回:
            str: 版本号
        """
        await ensure_git_origin(Path(), self.config.ZHENXUN_BOT_GIT)
        await self.zhenxun_download_zip(ver_type)
        new_version = await self.zhenxun_unzip()
        await self.zhenxun_write_version_file(new_version)
        return new_version

    async def zhenxun_git_update(
        self, source: Literal["git", "ali"], branch: str = "main", force: bool = False
    ) -> RepoUpdateResult:
        """使用git或阿里云更新真寻

        参数:
            source: 更新源，git 为 git 更新，ali 为阿里云更新
            branch: 分支名称
            force: 是否强制更新
        """
        use_aliyun = source == "ali" and aliyun_mirrored("bot")
        manager = AliyunRepoManager if use_aliyun else GithubRepoManager
        url = self.config.ZHENXUN_BOT_GIT
        if branch == "release":
            from zhenxun.services.update.update_service import _latest_ref

            await ensure_git_origin(Path(), aliyun_git_url(url) if use_aliyun else url)
            tag = await _latest_ref(
                "bot", "release", "aliyun" if use_aliyun else "github"
            )
            branch = f"refs/tags/{tag}"
        installed = self.config.ZHENXUN_BOT_VERSION_FILE
        return await manager.update_via_git(
            url,
            Path(),
            branch=branch,
            force=force,
            minimum_version=installed.read_text(encoding="utf-8")
            if installed.is_file()
            else None,
        )

    async def zhenxun_update(
        self,
        source: Literal["git", "ali"] = "ali",
        branch: str = "main",
        force: bool = False,
        ver_type: Literal["main", "release"] = "main",
    ):
        """更新真寻

        参数:
            source: 更新源，git 为 git 更新，ali 为阿里云更新
            branch: 分支名称
            force: 是否强制更新
            ver_type: 版本类型，main 为最新版，release 为最新release版
        """
        if await check_git():
            result = await self.zhenxun_git_update(source, branch, force)
            if not result.success:
                raise ZhenxunUpdateException(result.error_message)
            logger.debug("使用git更新真寻!", LOG_COMMAND)
        else:
            await self.zhenxun_zip_update(ver_type)
            logger.debug("使用zip更新真寻!", LOG_COMMAND)

    # ==================== 资源管理相关方法 ====================

    def check_resources_exists(self) -> bool:
        return resources_ready(self.config.RESOURCE_PATH, Path("resources.spec"))

    async def resources_download_zip(self, destination: Path | None = None):
        download_url = await GithubUtils.parse_github_url(
            self.config.RESOURCE_GITHUB_URL
        ).get_archive_download_urls()
        destination = destination or self.config.RESOURCE_ZIP_FILE
        destination.parent.mkdir(parents=True, exist_ok=True)
        if not await AsyncHttpx.download_file(
            download_url, destination, stream=True, show_progress=True
        ):
            raise ZhenxunUpdateException("下载资源压缩包失败")

    def _apply_resource_candidate(self, staged: Path, work: Path, force: bool):
        target = self.config.RESOURCE_PATH
        repair = not resources_ready(target) and not force
        transaction = ResourceTransaction(
            staged,
            target,
            work / "transaction",
            fill_only=repair,
            spec=Path("resources.spec"),
            protect_modified=not force,
        )
        changed = transaction.apply()
        transaction.commit()
        return changed, transaction.version, repair

    async def resources_unzip(self, force: bool = False):
        async with RESOURCE_UPDATE_LOCK:
            if resource_updates_disabled():
                raise ZhenxunUpdateException("已在 WebUI 高级设置中关闭资源更新")
            work = self.config.RESOURCE_ZIP_FILE.parent / ("resource-" + uuid4().hex)
            work.mkdir(parents=True)
            staged = await asyncio.to_thread(
                extract_resources_zip, self.config.RESOURCE_ZIP_FILE, work / "source"
            )
            return await asyncio.to_thread(
                self._apply_resource_candidate, staged, work, force
            )

    async def resources_zip_update(self, force: bool = False) -> RepoUpdateResult:
        return await self._resources_install(None, "main", force)

    async def resources_git_update(
        self, source: Literal["git", "ali"], branch: str = "main", force: bool = False
    ) -> RepoUpdateResult:
        return await self._resources_install(source, branch, force)

    @core_network_operation
    async def _resources_install(
        self,
        source: Literal["git", "ali"] | None,
        branch: str,
        force: bool,
        *,
        fallback: bool = False,
    ) -> RepoUpdateResult:
        use_aliyun = source == "ali" and aliyun_mirrored("resource")
        async with RESOURCE_UPDATE_LOCK:
            result = RepoUpdateResult(
                repo_type=RepoType.ALIYUN if use_aliyun else RepoType.GITHUB,
                repo_name="zhenxun-bot-resources",
                owner=GITHUB_REPOS["resource"].split("/")[0],
                old_version="",
                new_version="",
            )
            if resource_updates_disabled():
                result.error_message = "已在 WebUI 高级设置中关闭资源更新"
                return result
            work = self.config.RESOURCE_ZIP_FILE.parent / ("resource-" + uuid4().hex)
            work.mkdir(parents=True)
            try:
                url = self.config.RESOURCE_GIT
                await ensure_git_origin(
                    self.config.RESOURCE_PATH,
                    aliyun_git_url(url) if use_aliyun else url,
                )
                if source is not None:
                    manager = AliyunRepoManager if use_aliyun else GithubRepoManager
                    result = await manager.update_via_git(
                        self.config.RESOURCE_GIT,
                        work / "git",
                        branch=branch,
                    )
                    if not result.success and not fallback:
                        return result
                    staged = work / "git"
                if source is None or not result.success:
                    await self.resources_download_zip(work / "resources.zip")
                    staged = await asyncio.to_thread(
                        extract_resources_zip, work / "resources.zip", work / "zip"
                    )
                result.success = False
                changed, version, repair = await asyncio.to_thread(
                    self._apply_resource_candidate, staged, work, force
                )
                result.changed_files = changed
                result.new_version = version
                result.success = True
                result.error_message = ""
                mode = "补齐缺失资源" if repair else "更新资源"
                logger.info(
                    f"{mode}完成，实际写入 {len(changed)} 个文件，资源校验通过。",
                    LOG_COMMAND,
                )
                for path in (
                    work / "git",
                    work / "zip",
                    work / "resources.zip",
                    work / "transaction" / "candidate",
                ):
                    try:
                        if path.is_dir():
                            shutil.rmtree(path)
                        elif path.exists():
                            path.unlink()
                    except OSError:
                        logger.warning(
                            f"资源已安装，暂存清理未完成: {path}", LOG_COMMAND
                        )
            except Exception as error:
                result.success = False
                result.error_message = redact_git_output(error)
                logger.error(
                    f"资源安装失败: {result.error_message}；诊断与撤销记录: {work}",
                    LOG_COMMAND,
                )
            return result

    async def resources_update(
        self,
        source: Literal["git", "ali"] = "ali",
        branch: str = "main",
        force: bool = False,
    ) -> RepoUpdateResult:
        return await self._resources_install(
            source if await check_git() else None, branch, force, fallback=True
        )

    # ==================== Web UI 管理相关方法 ====================

    def check_webui_exists(self) -> bool:
        """检查 Web UI 资源是否存在"""
        return bool(
            self.config.WEBUI_PATH.exists() and os.listdir(self.config.WEBUI_PATH)
        )

    async def webui_download_zip(self):
        """下载 WEBUI_ASSETS 资源"""
        download_url = await GithubUtils.parse_github_url(
            self.config.WEBUI_DIST_GITHUB_URL
        ).get_archive_download_urls()
        logger.info("开始下载 WEBUI_ASSETS 资源...", LOG_COMMAND)
        if await AsyncHttpx.download_file(
            download_url, self.config.WEBUI_DOWNLOAD_FILE, follow_redirects=True
        ):
            logger.info("下载 WEBUI_ASSETS 成功!", LOG_COMMAND)
        else:
            raise ZhenxunUpdateException("下载 WEBUI_ASSETS 失败", LOG_COMMAND)

    def __backup_webui(self):
        """备份 WEBUI_ASSERT 资源"""
        if self.config.WEBUI_PATH.exists():
            if self.config.WEBUI_BACKUP_PATH.exists():
                logger.debug(
                    f"删除旧的备份webui文件夹 {self.config.WEBUI_BACKUP_PATH}",
                    LOG_COMMAND,
                )
                shutil.rmtree(self.config.WEBUI_BACKUP_PATH)
            shutil.copytree(self.config.WEBUI_PATH, self.config.WEBUI_BACKUP_PATH)

    async def webui_unzip(self):
        """解压 WEBUI_ASSETS 资源

        返回:
            str: 更新结果
        """
        if not self.config.WEBUI_DOWNLOAD_FILE.exists():
            raise FileNotFoundError("webui文件压缩包不存在")
        tf = None
        try:
            self.__backup_webui()
            self.__clear_folder(self.config.WEBUI_PATH)
            tf = zipfile.ZipFile(self.config.WEBUI_DOWNLOAD_FILE)
            tf.extractall(self.config.WEBUI_UNZIP_PATH)
            logger.debug("Web UI 解压文件压缩包完成...", LOG_COMMAND)
            unzip_dir = next(self.config.WEBUI_UNZIP_PATH.iterdir())
            self.__copy_files(unzip_dir, self.config.WEBUI_PATH)
            logger.debug("Web UI 复制 WEBUI_ASSETS 成功!", LOG_COMMAND)
            shutil.rmtree(self.config.WEBUI_UNZIP_PATH, ignore_errors=True)
        except Exception as e:
            if self.config.WEBUI_BACKUP_PATH.exists():
                self.__copy_files(self.config.WEBUI_BACKUP_PATH, self.config.WEBUI_PATH)
                logger.debug("恢复备份 WEBUI_ASSETS 成功!", LOG_COMMAND)
                shutil.rmtree(self.config.WEBUI_BACKUP_PATH, ignore_errors=True)
            logger.error("Web UI 更新失败", LOG_COMMAND, e=e)
            raise
        finally:
            if tf:
                tf.close()

    async def webui_zip_update(self):
        """使用zip更新 Web UI"""
        await ensure_git_origin(self.config.WEBUI_PATH, self.config.WEBUI_GIT)
        await self.webui_download_zip()
        await self.webui_unzip()

    async def webui_git_update(
        self, source: Literal["git", "ali"], branch: str = "dist", force: bool = False
    ) -> RepoUpdateResult:
        """使用git或阿里云更新 Web UI

        参数:
            source: 更新源，git 为 git 更新，ali 为阿里云更新
            branch: 分支名称
            force: 是否强制更新
        """
        if source == "git" or not aliyun_mirrored("webui"):
            return await GithubRepoManager.update_via_git(
                self.config.WEBUI_GIT,
                self.config.WEBUI_PATH,
                branch=branch,
                force=force,
            )
        else:
            return await AliyunRepoManager.update_via_git(
                self.config.WEBUI_GIT,
                self.config.WEBUI_PATH,
                branch=branch,
                force=force,
            )

    async def webui_update(
        self,
        source: Literal["git", "ali"] = "ali",
        branch: str = "dist",
        force: bool = False,
    ):
        """更新 Web UI

        参数:
            source: 更新源，git 为 git 更新，ali 为阿里云更新
        """
        if await check_git():
            result = await self.webui_git_update(source, branch, force)
            if not result.success:
                raise ZhenxunUpdateException(result.error_message)
            logger.debug("使用git更新Web UI!", LOG_COMMAND)
        else:
            await self.webui_zip_update()
            logger.debug("使用zip更新Web UI!", LOG_COMMAND)


ZhenxunRepoManager = ZhenxunRepoManagerClass()
