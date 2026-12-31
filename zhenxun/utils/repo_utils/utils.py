"""
仓库管理工具的工具函数
"""

import asyncio
from collections.abc import Mapping
import contextlib
from datetime import datetime, timezone
import functools
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
from typing import TYPE_CHECKING
from urllib.parse import parse_qsl, quote, unquote, urlencode, urlsplit, urlunsplit

import psutil

from zhenxun.configs.repo_config import git_worktree_environment, safe_directory_args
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


_GIT_CONFIG_COUNT_MIN_VERSION = (2, 31)
_EPHEMERAL_CREDENTIAL_HELPER = (
    "!f() { "
    'test "$1" = get && '
    "printf 'username=%s\\npassword=%s\\n' "
    '"$_ZX_GIT_USER" "$_ZX_GIT_PASS"; '
    "}; f"
)


@functools.lru_cache(maxsize=1)
def git_version() -> tuple[int, ...]:
    """读取当前环境安装的 Git 主次修订版本号，不可用时返回空元组。"""
    try:
        output = subprocess.check_output(
            ["git", "--version"],
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return ()
    match = re.search(r"(\d+)\.(\d+)(?:\.(\d+))?", output)
    if not match:
        return ()
    return tuple(int(part) for part in match.groups() if part is not None)


def _parse_auth_insteadof(key: str, value: str) -> tuple[str, str, str] | None:
    """从 url.<authenticated_url>.insteadOf 解析目标站点与用户名/令牌。"""
    if not (key.startswith("url.") and key.endswith(".insteadOf")):
        return None
    auth_url = key[len("url.") : -len(".insteadOf")]
    parsed = urlsplit(auth_url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        return None
    if parsed.username is None and parsed.password is None:
        return None
    origin_parsed = urlsplit(value)
    scheme = origin_parsed.scheme or parsed.scheme
    hostname = origin_parsed.hostname or parsed.hostname
    port = origin_parsed.port or parsed.port
    if ":" in hostname:
        hostname = f"[{hostname}]"
    netloc = f"{hostname}:{port}" if port else hostname
    return (
        f"{scheme}://{netloc}",
        unquote(parsed.username or ""),
        unquote(parsed.password or ""),
    )


def git_command_args(
    args: list[str],
    env: Mapping[str, str] | None,
) -> tuple[list[str], dict[str, str] | None]:
    """兼容 Git < 2.31：当环境不支持 GIT_CONFIG_COUNT 时改用 -c 与临时凭据助手

    参数:
        args: 传给 git 的参数列表（不含 git 本身）
        env: 子进程环境变量

    返回:
        tuple[list[str], dict[str, str] | None]: 适配后的参数列表与环境变量
    """
    if env is None:
        return list(args), None
    process_env = dict(env)
    raw_count = process_env.get("GIT_CONFIG_COUNT")
    if not raw_count or git_version() >= _GIT_CONFIG_COUNT_MIN_VERSION:
        return list(args), process_env
    try:
        count = int(raw_count)
    except ValueError:
        return list(args), process_env

    config_args: list[str] = []
    auth_helpers: list[tuple[str, str, str]] = []
    for i in range(count):
        key = process_env.pop(f"GIT_CONFIG_KEY_{i}", None)
        value = process_env.pop(f"GIT_CONFIG_VALUE_{i}", None)
        if key is None or value is None:
            continue
        if auth := _parse_auth_insteadof(key, value):
            auth_helpers.append(auth)
        else:
            config_args.extend(["-c", f"{key}={value}"])
    process_env.pop("GIT_CONFIG_COUNT", None)

    if auth_helpers:
        origin, username, password = auth_helpers[-1]
        process_env["_ZX_GIT_USER"] = username
        process_env["_ZX_GIT_PASS"] = password
        config_args.extend(
            ["-c", f"credential.{origin}.helper={_EPHEMERAL_CREDENTIAL_HELPER}"]
        )
    return [*config_args, *args], process_env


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


def _pack_bytes(root: Path) -> int:
    """只看私有检出目录中最大的对象包；临时包改名、重读和日志不累加。"""
    directory = root / ".git" / "objects" / "pack"
    size = 0
    with contextlib.suppress(OSError):
        for entry in directory.iterdir():
            if entry.name.startswith("tmp_pack_") or entry.suffix == ".pack":
                with contextlib.suppress(OSError):
                    size = max(size, entry.stat().st_size)
    return size


async def run_git_command(
    command: str | list[str],
    cwd: Path | None = None,
    timeout_seconds: float | None = None,
    env: Mapping[str, str] | None = None,
    isolated_env: bool = False,
    pack_root: Path | None = None,
) -> tuple[bool, str, str]:
    """
    运行git命令，实时输出 stderr 进度信息（如 git clone --progress）。

    参数:
        command: 命令字符串或参数列表
        cwd: 工作目录
        timeout_seconds: 超时秒数，None 表示不限制
        pack_root: 仅专属暂存仓库可按对象包增长重新计时
        env: 仅传给 Git 子进程的临时环境

    返回:
        tuple[bool, str, str]: (是否成功, 标准输出, 标准错误)
    """
    try:
        from zhenxun.services.lifecycle.deadline import wait_for_artifacts

        args = command.split() if isinstance(command, str) else list(command)
        measure = None
        if pack_root is not None:
            baseline = _pack_bytes(pack_root)

            def measure():
                return _pack_bytes(pack_root) - baseline

            args[:0] = ["-c", "fetch.unpackLimit=1"]
        process_env = None
        if env:
            process_env = dict(env) if isolated_env else {**os.environ, **env}
        args, process_env = git_command_args(args, process_env)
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

        stdout_task = asyncio.create_task(_collect_stdout(process))
        tasks = (
            stdout_task,
            asyncio.create_task(_read_stderr()),
            asyncio.create_task(process.wait()),
        )
        try:
            await wait_for_artifacts(tasks, timeout_seconds, measure)
        except (Exception, asyncio.CancelledError) as exc:
            # 先终止进程树，期间继续排空管道，最后收取所有任务的结果。
            try:
                await _kill_process_tree(process, owned_parent)
            except (psutil.Error, OSError) as error:
                if not isinstance(exc, asyncio.CancelledError):
                    raise
                logger.warning(f"取消 Git 时进程清理异常: {type(error).__name__}")
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
            if timeout_seconds is not None and isinstance(
                exc, TimeoutError | asyncio.TimeoutError
            ):
                return False, "", f"命令执行超时（{timeout_seconds:g} 秒）"
            raise

        stdout_bytes = stdout_task.result()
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
                pack_root=temp_path,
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


def _resolve_git_dir(directory: Path) -> Path | None:
    """解析目录对应的真实 .git 元数据目录（支持普通目录与 gitdir 指针文件）。"""
    dot_git = directory / ".git"
    if not os.path.lexists(dot_git):
        return None
    if dot_git.is_dir():
        return dot_git
    if dot_git.is_file():
        try:
            lines = dot_git.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            return None
        if lines and lines[0].strip().lower().startswith("gitdir:"):
            target = lines[0].split(":", 1)[1].strip()
            if target:
                path = Path(target)
                return path if path.is_absolute() else (directory / path).resolve()
    return None


def _is_valid_git_dir(git_dir: Path) -> bool:
    """检查元数据目录是否具备基本 Git 仓库结构（HEAD 与 objects 目录）。"""
    return (git_dir / "HEAD").is_file() and (git_dir / "objects").is_dir()


def _current_head_branch(git_dir: Path) -> str | None:
    """从 HEAD 文件读取当前检出的本地分支名（游离 HEAD 返回 None）。"""
    try:
        head = (git_dir / "HEAD").read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return None
    prefix = "ref: refs/heads/"
    if head.startswith(prefix):
        branch = head[len(prefix) :].strip()
        if branch and "\n" not in branch and "\r" not in branch:
            return branch
    return None


def _rebuild_clean_git_config(git_dir: Path, url: str) -> Path | None:
    """备份损坏或冲突的 .git/config 并生成最小标准配置，不触碰提交对象与分支引用。

    参数:
        git_dir: .git 元数据目录
        url: 规范化的远端 origin 地址

    返回:
        Path | None: 备份文件路径（原文件不存在时为 None）
    """
    config_file = git_dir / "config"
    backup_file: Path | None = None
    if config_file.exists():
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        backup_file = git_dir / f"config.broken.{stamp}.bak"
        suffix = 1
        while backup_file.exists():
            backup_file = git_dir / f"config.broken.{stamp}.{suffix}.bak"
            suffix += 1
        shutil.copy2(config_file, backup_file)

    lines = [
        "[core]",
        "\trepositoryformatversion = 0",
        f"\tfilemode = {'false' if os.name == 'nt' else 'true'}",
        "\tbare = false",
        "\tlogallrefupdates = true",
    ]
    if os.name == "nt":
        lines.extend(["\tsymlinks = false", "\tignorecase = true"])
    lines.extend(
        [
            '[remote "origin"]',
            f"\turl = {url}",
            "\tfetch = +refs/heads/*:refs/remotes/origin/*",
        ]
    )
    if branch := _current_head_branch(git_dir):
        lines.extend(
            [
                f'[branch "{branch}"]',
                "\tremote = origin",
                f"\tmerge = refs/heads/{branch}",
            ]
        )
    content = "\n".join(lines) + "\n"
    temp_file = git_dir / "config.zx_repair.tmp"
    temp_file.write_text(content, encoding="utf-8", newline="\n")
    os.replace(temp_file, config_file)
    return backup_file


async def ensure_git_origin(
    directory: Path, repo_url: str, *, allow_invalid_git: bool = False
) -> None:
    """核对并修复现有工作区的本地 Git 配置与 origin 地址；不初始化非 Git 安装。

    参数:
        directory: 工作区目录
        repo_url: 目标更新源地址
        allow_invalid_git: True 时若 .git 残缺无效仅记录警告并跳过，不阻断覆盖式更新
    """
    if not os.path.lexists(directory / ".git"):
        return
    git_dir = _resolve_git_dir(directory)
    if git_dir is None or not _is_valid_git_dir(git_dir):
        if allow_invalid_git:
            logger.warning(
                f"检测到残缺的 .git 目录（{directory}），跳过本地 origin 校验继续更新",
                LOG_COMMAND,
            )
            return
        raise RepoUpdateError("本地 .git 目录已损坏或不完整，无法执行原地 Git 更新")

    url, env = update_git_transport(canonicalize_git_url(repo_url))
    safe_args = safe_directory_args(directory)
    lock_file = git_dir / "config.lock"

    async def git(*args: str) -> tuple[bool, str, str]:
        return await run_git_command(
            [*safe_args, *args],
            cwd=directory,
            env=env,
            isolated_env=True,
            timeout_seconds=10,
        )

    async def git_write(*args: str) -> tuple[bool, str, str]:
        ok, out, err = await git(*args)
        if (
            not ok
            and lock_file.exists()
            and ("lock" in err.lower() or "file exists" in err.lower())
        ):
            await asyncio.sleep(0.2)
            with contextlib.suppress(OSError):
                lock_file.unlink()
            logger.warning("已清理残留的 .git/config.lock 并重试修复配置", LOG_COMMAND)
            ok, out, err = await git(*args)
        return ok, out, err

    error = "无法核对或修正本地 origin，已停止更新；请检查 Git 配置及写入权限"
    repaired_config = False

    # 阶段 1：检测 .git/config 是否语法损坏，损坏则先备份并重建最小标准配置
    ok_list, _, list_err = await git("config", "--local", "--list")
    if not ok_list:
        try:
            backup = _rebuild_clean_git_config(git_dir, url)
        except OSError as exc:
            raise RepoUpdateError(f"{error}（{exc}）") from exc
        repaired_config = True
        detail = redact_git_output(list_err).strip()[:160]
        logger.warning(
            f"检测到本地 .git/config 损坏（{detail}），"
            f"已重建标准配置（原配置备份：{backup.name if backup else '无'}）",
            LOG_COMMAND,
        )

    # 阶段 2：修剪脏乱的 remote.origin.* 配置与干扰性的 url.*.insteadOf 改写
    ok, remotes, _ = await git("remote")
    if not ok:
        raise RepoUpdateError(error)
    changed = repaired_config
    if "origin" not in remotes.splitlines():
        ok, _, _ = await git_write("remote", "add", "origin", url)
        changed = True
    else:
        ok_cfg, configured_raw, _ = await git(
            "config", "--local", "--get-all", "remote.origin.url"
        )
        configured_urls = [
            line.strip() for line in configured_raw.splitlines() if line.strip()
        ]
        if not ok_cfg or configured_urls != [url]:
            ok, _, _ = await git_write(
                "config", "--local", "--replace-all", "remote.origin.url", url
            )
            changed = True
        else:
            ok = True
        if ok:
            # 清理可能遗留的多余 pushurl / 独立代理，并确保标准 fetch refspec 存在
            for stale_key in ("remote.origin.pushurl", "remote.origin.proxy"):
                has_stale, _, _ = await git("config", "--local", "--get-all", stale_key)
                if has_stale:
                    await git_write("config", "--local", "--unset-all", stale_key)
                    changed = True
            has_fetch, fetch_val, _ = await git(
                "config", "--local", "--get-all", "remote.origin.fetch"
            )
            if not has_fetch or not fetch_val.strip():
                await git_write(
                    "config",
                    "--local",
                    "remote.origin.fetch",
                    "+refs/heads/*:refs/remotes/origin/*",
                )
                changed = True
    if not ok:
        raise RepoUpdateError(error)

    # 阶段 3：核对实际生效地址；若被本地 url.*.insteadOf 劫持则精准移除冲突规则
    ok, effective, _ = await git("remote", "get-url", "--all", "origin")
    if not ok or effective != url:
        ok_rewrites, rewrites, _ = await git(
            "config", "--local", "--get-regexp", r"^url\..*\.(insteadOf|pushInsteadOf)$"
        )
        removed_rewrite = False
        if ok_rewrites and rewrites.strip():
            for line in rewrites.splitlines():
                parts = line.split(None, 1)
                if len(parts) != 2:
                    continue
                rewrite_key, rewrite_prefix = parts[0].strip(), parts[1].strip()
                if not rewrite_prefix or url.startswith(rewrite_prefix):
                    unset_ok, _, _ = await git_write(
                        "config", "--local", "--unset-all", rewrite_key
                    )
                    if unset_ok:
                        removed_rewrite = True
                        changed = True
        if removed_rewrite:
            logger.warning(
                "已清理本地 .git/config 中干扰更新源的 url.*.insteadOf 规则",
                LOG_COMMAND,
            )
            ok, effective, _ = await git("remote", "get-url", "--all", "origin")

    # 阶段 4：若仍异常（如深层损坏或 include.path 干扰），备份并重建配置后最终复核
    if (not ok or effective != url) and not repaired_config:
        try:
            backup = _rebuild_clean_git_config(git_dir, url)
        except OSError as exc:
            raise RepoUpdateError(f"{error}（{exc}）") from exc
        changed = True
        logger.warning(
            f"本地 Git 配置仍无法解析目标更新源，已备份原配置（"
            f"{backup.name if backup else '无'}）并重建标准配置",
            LOG_COMMAND,
        )
        ok, effective, _ = await git("remote", "get-url", "--all", "origin")

    if not ok or effective != url:
        raise RepoUpdateError(error)
    if changed:
        logger.info("已将本地 origin 拉取地址修正为配置的更新源", LOG_COMMAND)
