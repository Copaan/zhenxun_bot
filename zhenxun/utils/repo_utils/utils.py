"""
仓库管理工具的工具函数
"""

import asyncio
from collections.abc import Mapping
import contextlib
import os
from pathlib import Path
import re
import shutil
import tempfile
from typing import TYPE_CHECKING
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

import psutil

from zhenxun.services.log import logger
from zhenxun.utils.github_utils.const import get_aliyun_token

from .config import LOG_COMMAND, RepoConfig
from .exceptions import GitUnavailableError, RepoUpdateError

if TYPE_CHECKING:
    from zhenxun.services.network_proxy import ProxyPolicy

_SENSITIVE_QUERY_KEYS = {
    "access_token",
    "api_key",
    "apikey",
    "auth",
    "key",
    "password",
    "private_token",
    "secret",
    "token",
}


def redact_git_output(value: object) -> str:
    text = str(value or "")

    def redact_url(match: re.Match[str]) -> str:
        raw = match.group(0)
        try:
            parsed = urlsplit(raw)
            port = parsed.port
        except ValueError:
            return "[redacted-url]"
        hostname = parsed.hostname or ""
        if ":" in hostname:
            hostname = f"[{hostname}]"
        netloc = hostname
        if port:
            netloc += f":{port}"
        if parsed.username is not None or parsed.password is not None:
            netloc = f"[credentials]@{netloc}"
        query = urlencode(
            [
                (key, "[redacted]" if key.casefold() in _SENSITIVE_QUERY_KEYS else val)
                for key, val in parse_qsl(parsed.query, keep_blank_values=True)
            ]
        )
        return urlunsplit((parsed.scheme, netloc, parsed.path, query, parsed.fragment))

    text = re.sub(r"(?:https?|socks5h?)://[^\s'\"<>]+", redact_url, text)
    text = re.sub(
        r"(?i)(authorization\s*[:=]\s*)(?:bearer|basic)\s+[^\s,;]+",
        r"\1[redacted]",
        text,
    )
    return text


def canonicalize_git_url(value: str) -> str:
    """Remove transport credentials while preserving a usable repository URL."""
    try:
        parsed = urlsplit(value)
        if parsed.scheme not in {"http", "https"}:
            return value
        hostname = parsed.hostname or ""
        if ":" in hostname:
            hostname = f"[{hostname}]"
        netloc = hostname
        if parsed.port:
            netloc += f":{parsed.port}"
        query = urlencode(
            [
                (key, item)
                for key, item in parse_qsl(parsed.query, keep_blank_values=True)
                if key.casefold() not in _SENSITIVE_QUERY_KEYS
            ]
        )
        return urlunsplit((parsed.scheme, netloc, parsed.path, query, parsed.fragment))
    except ValueError:
        return value


def git_auth_environment(
    authenticated_url: str, canonical_url: str
) -> dict[str, str] | None:
    """Build an ephemeral Git URL rewrite without persisting credentials."""
    if authenticated_url == canonical_url:
        return None
    return {
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": f"url.{authenticated_url}.insteadOf",
        "GIT_CONFIG_VALUE_0": canonical_url,
    }


async def check_git() -> bool:
    """
    检查环境变量中是否存在 git

    返回:
        bool: 是否存在git命令
    """
    try:
        process = await asyncio.create_subprocess_exec(
            "git",
            "--version",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, _ = await process.communicate()
        return bool(stdout)
    except Exception as e:
        logger.error("检查git命令失败", LOG_COMMAND, e=e)
        return False


async def clean_git(cwd: Path):
    """
    清理git仓库

    参数:
        cwd: 工作目录
    """
    await run_git_command("reset --hard", cwd)
    await run_git_command("clean -xdf", cwd)


async def run_git_command(
    command: str | list[str],
    cwd: Path | None = None,
    timeout_seconds: float | None = None,
    env: Mapping[str, str] | None = None,
    isolated_env: bool = False,
) -> tuple[bool, str, str]:
    """
    运行git命令，实时输出 stderr 进度信息（如 git clone --progress）。

    参数:
        command: 命令字符串或参数列表
        cwd: 工作目录
        timeout_seconds: 硬超时时间，None 表示不限制
        env: 仅传给 Git 子进程的临时环境

    返回:
        tuple[bool, str, str]: (是否成功, 标准输出, 标准错误)
    """
    try:
        args = command.split() if isinstance(command, str) else list(command)
        process_env = None
        if env:
            process_env = dict(env) if isolated_env else {**os.environ, **env}
        process = await asyncio.create_subprocess_exec(
            "git",
            *args,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=cwd,
            env=process_env,
        )
        owned_parent = None
        with contextlib.suppress(psutil.Error):
            owned_parent = psutil.Process(process.pid)
            owned_parent.create_time()

        stderr_lines: list[str] = []

        async def _read_stderr():
            assert process.stderr is not None
            buf = b""
            while True:
                chunk = await process.stderr.read(256)
                if not chunk:
                    if buf:
                        text = redact_git_output(
                            buf.decode("utf-8", errors="replace").strip()
                        )
                        if text:
                            stderr_lines.append(text)
                            logger.debug(text, LOG_COMMAND)
                    break
                buf += chunk
                while b"\n" in buf or b"\r" in buf:
                    idx_r = buf.find(b"\r")
                    idx_n = buf.find(b"\n")
                    if idx_r == -1:
                        idx = idx_n
                    elif idx_n == -1:
                        idx = idx_r
                    else:
                        idx = min(idx_r, idx_n)
                    line_bytes = buf[:idx]
                    if buf[idx : idx + 2] == b"\r\n":
                        buf = buf[idx + 2 :]
                    else:
                        buf = buf[idx + 1 :]
                    text = redact_git_output(
                        line_bytes.decode("utf-8", errors="replace").strip()
                    )
                    if text:
                        stderr_lines.append(text)
                        logger.debug(text, LOG_COMMAND)

        output_tasks = asyncio.gather(_collect_stdout(process), _read_stderr())
        try:
            if timeout_seconds is None:
                stdout_bytes, _ = await output_tasks
            else:
                stdout_bytes, _ = await asyncio.wait_for(
                    output_tasks,
                    timeout=timeout_seconds,
                )
        except (TimeoutError, asyncio.TimeoutError):
            await _kill_process_tree(process, owned_parent)
            return False, "", f"命令执行超时（{timeout_seconds:g} 秒）"
        except asyncio.CancelledError:
            await _kill_process_tree(process, owned_parent)
            raise

        await process.wait()
        stdout = redact_git_output(
            (stdout_bytes or b"").decode("utf-8", errors="replace").strip()
        )
        stderr = "\n".join(stderr_lines)

        return process.returncode == 0, stdout, stderr
    except Exception as e:
        safe_command = redact_git_output(command)
        safe_error = redact_git_output(e)
        logger.error(f"运行git命令失败: {safe_command}, 错误: {safe_error}")
        return False, "", safe_error


async def _kill_process_tree(
    process: asyncio.subprocess.Process, owned_parent: psutil.Process | None = None
) -> None:
    """终止超时的 Git 进程及其派生的认证、网络辅助进程。"""
    from zhenxun.utils.process_tree import verified_descendants

    errors: list[psutil.Error] = []
    if owned_parent is not None:
        children = []
        try:
            children = verified_descendants(owned_parent)
        except psutil.NoSuchProcess:
            pass
        except psutil.Error as error:
            errors.append(error)
        for child in [*reversed(children), owned_parent]:
            try:
                child.kill()
            except psutil.NoSuchProcess:
                pass
            except psutil.Error as error:
                errors.append(error)

    if process.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            process.kill()
    with contextlib.suppress(TimeoutError, asyncio.TimeoutError):
        await asyncio.wait_for(process.wait(), timeout=5)
    if errors:
        raise errors[0]


async def _collect_stdout(process: asyncio.subprocess.Process) -> bytes:
    """收集子进程的全部 stdout 输出。"""
    assert process.stdout is not None
    chunks: list[bytes] = []
    while True:
        chunk = await process.stdout.read(4096)
        if not chunk:
            break
        chunks.append(chunk)
    return b"".join(chunks)


def glob_to_regex(pattern: str) -> str:
    """
    将glob模式转换为正则表达式

    参数:
        pattern: glob模式，如 "*.py"

    返回:
        str: 正则表达式
    """
    # 转义特殊字符
    regex = re.escape(pattern)

    # 替换glob通配符
    regex = regex.replace(r"\*\*", ".*")  # ** -> .*
    regex = regex.replace(r"\*", "[^/]*")  # * -> [^/]*
    regex = regex.replace(r"\?", "[^/]")  # ? -> [^/]

    # 添加开始和结束标记
    regex = f"^{regex}$"

    return regex


def filter_files(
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
        list[str]: 过滤后的文件列表
    """
    result = files.copy()

    # 应用包含模式
    if include_patterns:
        included = []
        for pattern in include_patterns:
            regex_pattern = glob_to_regex(pattern)
            included.extend(file for file in result if re.match(regex_pattern, file))
        result = included

    # 应用排除模式
    if exclude_patterns:
        for pattern in exclude_patterns:
            regex_pattern = glob_to_regex(pattern)
            result = [file for file in result if not re.match(regex_pattern, file)]

    return result


async def sparse_checkout_clone(
    repo_url: str,
    branch: str,
    sparse_path: str | list[str],
    target_dir: Path,
) -> list[str]:
    """
    使用 git 稀疏检出克隆指定路径到目标目录（在临时目录中操作）。

    关键保障:
    - 在临时目录中执行所有 git 操作，避免影响 target_dir 中的现有内容
    - 只操作 target_dir/sparse_path 路径，不影响 target_dir 其他内容

    返回:
        list[str]: 成功检出的路径
    """
    target_dir.mkdir(parents=True, exist_ok=True)
    sparse_paths = [sparse_path] if isinstance(sparse_path, str) else list(sparse_path)
    authenticated_url = repo_url
    repo_url = canonicalize_git_url(repo_url)
    git_env = git_auth_environment(authenticated_url, repo_url)
    from zhenxun.services.network_proxy import proxy_runtime

    policy = proxy_runtime.policy_snapshot()
    git_env, git_route = git_download_environment(policy, repo_url, git_env)

    if not await check_git():
        raise GitUnavailableError()

    # 在临时目录中进行 git 操作
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_path = Path(temp_dir)

        # 初始化临时目录为 git 仓库
        success, out, err = await run_git_command("init", temp_path)
        if not success:
            raise RuntimeError(f"git init 失败: {err or out}")
        success, out, err = await run_git_command(
            ["remote", "add", "origin", repo_url], temp_path
        )
        if not success:
            raise RuntimeError(f"添加远程失败: {err or out}")

        # 启用稀疏检出（使用 --no-cone 模式以获得更精确的控制）
        await run_git_command("config core.sparseCheckout true", temp_path)
        await run_git_command("sparse-checkout init --no-cone", temp_path)

        # 设置需要检出的路径（每次都覆盖配置）
        if not sparse_paths or any(not path for path in sparse_paths):
            raise RuntimeError("sparse-checkout 路径不能为空")

        # 使用 --no-cone 模式，直接指定要检出的具体路径
        success, out, err = await run_git_command(
            ["sparse-checkout", "set", "--", *sparse_paths], temp_path
        )
        if not success:
            raise RuntimeError(f"配置稀疏路径失败: {err or out}")

        # 强制拉取并同步到远端。弱网或远端连接卡住时有限重试，
        # 防止一次下载永久占住插件商店任务。
        fetch_error = ""
        for attempt in range(3):
            fetch_options = {"env": git_env, "isolated_env": True}
            proxy_runtime.counts[f"git_{git_route}"] += 1
            success, out, err = await run_git_command(
                [
                    "-c",
                    "http.lowSpeedLimit=1024",
                    "-c",
                    "http.lowSpeedTime=30",
                    "fetch",
                    "--force",
                    "--depth",
                    "1",
                    "origin",
                    branch,
                ],
                temp_path,
                timeout_seconds=60,
                **fetch_options,
            )
            if success:
                break
            fetch_error = err or out
            if attempt < 2:
                for lock_name in ("shallow.lock", "index.lock"):
                    with contextlib.suppress(FileNotFoundError, PermissionError):
                        (temp_path / ".git" / lock_name).unlink()
                logger.warning(
                    f"git fetch 失败，将重试（{attempt + 1}/3）: {fetch_error}",
                    LOG_COMMAND,
                )
                await asyncio.sleep(2)
        else:
            raise RuntimeError(f"fetch 失败: {fetch_error}")

        # 使用远端强制更新本地分支并覆盖工作区
        success, out, err = await run_git_command(
            ["checkout", "-B", branch, f"origin/{branch}"], temp_path
        )
        if not success:
            # 回退方案
            success2, out2, err2 = await run_git_command(
                ["checkout", branch], temp_path
            )
            if not success2:
                raise RuntimeError(f"checkout 失败: {(err or out) or (err2 or out2)}")

        # 强制对齐工作区
        await run_git_command(["reset", "--hard", f"origin/{branch}"], temp_path)
        await run_git_command("clean -xdf", temp_path)

        # 将成功检出的文件复制到 staging，缺失路径由调用方决定是否忽略
        downloaded_paths = []
        for path in sparse_paths:
            source_path = temp_path / path
            if not source_path.exists():
                continue

            target_path = target_dir / path
            target_path.parent.mkdir(parents=True, exist_ok=True)
            if target_path.exists():
                if target_path.is_dir():
                    shutil.rmtree(target_path)
                else:
                    target_path.unlink()
            if source_path.is_dir():
                shutil.copytree(source_path, target_path)
            else:
                shutil.copy2(source_path, target_path)
            downloaded_paths.append(path)
        return downloaded_paths


def aliyun_git_url(repo_url: str, group_name: str | None = None) -> str:
    """按云效组织和分组生成不含凭据的仓库地址。"""
    config = RepoConfig.get_instance().aliyun_codeup
    repo_name = repo_url.split("/tree/")[0].rsplit("/", 1)[-1].removesuffix(".git")
    group = group_name or config.organization_name
    return f"https://codeup.aliyun.com/{config.organization_id}/{group}/{repo_name}.git"


def prepare_aliyun_url(repo_url: str, group_name: str | None = None) -> str:
    """生成仅用于本次 Git 传输认证的云效地址。"""
    url = aliyun_git_url(repo_url, group_name)
    token = get_aliyun_token(
        RepoConfig.get_instance().aliyun_codeup.rdc_access_token_encrypted
    )
    return url.replace("https://", f"https://oauth2:{quote(token, safe='')}@", 1)


async def get_aliyun_group_for_repo(repo_name: str) -> str | None:
    """获取仓库所属的阿里云分组名

    参数:
        repo_name: 仓库名称

    返回:
        str | None: 分组名称，如果在核心映射中则返回None（使用默认组织名）
    """
    from zhenxun.utils.github_utils.const import (
        ALIYUN_EXTERNAL_PLUGIN_GROUPS,
        ALIYUN_REPO_MAPPING,
    )
    from zhenxun.utils.github_utils.models import AliyunFileInfo

    # 如果在核心映射中，使用默认组织名
    if repo_name in ALIYUN_REPO_MAPPING:
        return None

    # 尝试从外部插件分组中查找
    for group_path in ALIYUN_EXTERNAL_PLUGIN_GROUPS:
        try:
            repos = await AliyunFileInfo.list_group_repositories(group_path)
            for repo in repos:
                if repo.get("name") == repo_name:
                    return group_path
        except Exception:
            continue

    return None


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


def git_download_environment(
    policy: "ProxyPolicy", url: str, authentication: dict[str, str] | None = None
) -> tuple[dict[str, str], str]:
    """生成插件商店受管 HTTP Git 下载的隔离环境与代理设置

    参数:
        policy: 代理策略快照
        url: 仓库地址
        authentication: 认证用的 Git 配置环境变量

    返回:
        tuple[dict[str, str], str]: Git 子进程环境, 代理路线
    """
    from zhenxun.services.network_proxy import ProxyPolicyError

    parsed = urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ProxyPolicyError("proxy_git_protocol_unmanaged")
    bypass = policy.bypasses(parsed.hostname)
    forced = policy.selected(None) and not bypass
    proxy = policy.proxy if (forced or policy.mode == "legacy") and not bypass else None
    if forced and not proxy:
        raise ProxyPolicyError("proxy_configuration_unavailable")
    if proxy and proxy.startswith("socks5://"):
        proxy = "socks5h://" + proxy[len("socks5://") :]
    # Neither user-wide Git settings nor inherited NO_PROXY may defeat a forced route.
    environment = {
        key: value
        for key, value in git_worktree_environment().items()
        if not (
            key.upper().endswith("_PROXY")
            or key.upper().startswith(("GIT_CONFIG", "GIT_TRACE"))
            or key.upper()
            in {
                "GIT_SSL_NO_VERIFY",
                "GIT_PROXY_COMMAND",
                "GIT_ASKPASS",
                "SSH_ASKPASS",
                "GIT_CURL_VERBOSE",
            }
        )
    }
    environment.update(
        {
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_TERMINAL_PROMPT": "0",
            "GCM_INTERACTIVE": "Never",
        }
    )
    config = []
    if authentication:
        for i in range(int(authentication.get("GIT_CONFIG_COUNT", "0"))):
            config.append(
                (
                    authentication[f"GIT_CONFIG_KEY_{i}"],
                    authentication[f"GIT_CONFIG_VALUE_{i}"],
                )
            )
    config.extend(
        [
            ("http.proxy", proxy or ""),
            ("remote.origin.proxy", proxy or ""),
            ("http.sslVerify", "true"),
            ("http.followRedirects", "false"),
            ("credential.helper", ""),
            ("protocol.allow", "never"),
            ("protocol.http.allow", "always"),
            ("protocol.https.allow", "always"),
        ]
    )
    environment["GIT_CONFIG_COUNT"] = str(len(config))
    for i, (key, value) in enumerate(config):
        environment[f"GIT_CONFIG_KEY_{i}"] = key
        environment[f"GIT_CONFIG_VALUE_{i}"] = value
    route = (
        "local_direct"
        if bypass
        else "forced_proxy"
        if forced
        else "legacy_proxy"
        if proxy
        else "direct"
    )
    return environment, route


def update_git_transport(authenticated_url: str) -> tuple[str, dict[str, str]]:
    """返回可持久化的更新地址，以及仅对子进程生效的网络和认证配置。"""
    from zhenxun.services.network_proxy import proxy_runtime

    url = canonicalize_git_url(authenticated_url)
    env, _ = git_download_environment(
        proxy_runtime.policy_snapshot(),
        url,
        git_auth_environment(authenticated_url, url),
    )
    return url, env


async def ensure_git_origin(directory: Path, repo_url: str) -> None:
    """核对现有工作区的拉取地址；只修正 origin，不初始化非 Git 安装。"""
    if not os.path.lexists(directory / ".git"):
        return
    url, env = update_git_transport(canonicalize_git_url(repo_url))

    async def git(*args: str) -> tuple[bool, str, str]:
        return await run_git_command(
            list(args), cwd=directory, env=env, isolated_env=True, timeout_seconds=10
        )

    error = "无法核对或修正本地 origin，已停止更新；请检查 Git 配置及写入权限"
    ok, remotes, _ = await git("remote")
    if not ok:
        raise RepoUpdateError(error)
    if "origin" not in remotes.splitlines():
        ok, _, _ = await git("remote", "add", "origin", url)
        changed = True
    else:
        ok, configured, _ = await git("config", "--get-all", "remote.origin.url")
        changed = not ok or configured != url
        if changed:
            ok, _, _ = await git(
                "config", "--local", "--replace-all", "remote.origin.url", url
            )
    if not ok:
        raise RepoUpdateError(error)
    ok, effective, _ = await git("remote", "get-url", "--all", "origin")
    if not ok or effective != url:
        raise RepoUpdateError(error)
    if changed:
        logger.info("已将本地 origin 拉取地址修正为配置的更新源", LOG_COMMAND)
