"""Target-owned package sources and child-only network policy for installers."""

from collections.abc import Callable
import contextlib
import errno
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit

from .network_proxy import ProxyPolicyError, proxy_runtime

UV_BINARY_POLICY_VERSION = 1


def uv_binary_options(
    *, wheels_only: bool, restricted_packages: tuple[str, ...] = ()
) -> list[str]:
    """Return mutually compatible uv binary/source policy arguments."""
    if wheels_only:
        # --only-binary already disables source builds. Combining it with
        # --no-build is rejected by current uv releases.
        return ["--only-binary=:all:"]
    return [
        argument
        for package in sorted(set(restricted_packages))
        for argument in ("--only-binary", package)
    ]


_uv_path: str | None = None
_uv_versions: dict[str, str] = {}


def uv_executable() -> str | None:
    """查找 uv 可执行文件，并重新定位已失效的缓存路径

    返回:
        str | None: uv 路径，未安装时为 None
    """
    global _uv_path
    if _uv_path is not None and (
        not Path(_uv_path).is_file() or not os.access(_uv_path, os.X_OK)
    ):
        _uv_versions.pop(_uv_path, None)
        _uv_path = None
    if _uv_path is None:
        _uv_path = shutil.which("uv")
    return _uv_path


def uv_command(*arguments: str) -> list[str]:
    """构造 uv 命令，未找到 uv 时保留命令名由启动子进程时报错

    参数:
        arguments: uv 子命令及参数

    返回:
        list[str]: 完整命令
    """
    return [uv_executable() or "uv", *arguments]


def uv_compile_command(
    source: Path, output: Path, constraints: Path, *options: str
) -> list[str]:
    """构造针对当前解释器的 uv pip compile 命令

    参数:
        source: 依赖声明文件
        output: 解析结果输出文件
        constraints: 约束文件
        options: 额外参数

    返回:
        list[str]: 完整命令
    """
    return uv_command(
        "pip",
        "compile",
        str(source),
        "--output-file",
        str(output),
        "--constraints",
        str(constraints),
        "--no-header",
        "--no-annotate",
        "--python",
        sys.executable,
        *options,
    )


def uv_version() -> str:
    executable = uv_executable()
    if executable is None:
        return "unavailable"
    if executable in _uv_versions:
        return _uv_versions[executable]
    try:
        result = subprocess.run(
            [executable, "--version"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return "unknown"
    version = " ".join((result.stdout or result.stderr).split()) or "unknown"
    if result.returncode == 0:
        _uv_versions[executable] = version
    return version


def resolver_configuration_error(text: str) -> bool:
    lowered = text.casefold()
    return any(
        marker in lowered
        for marker in (
            "cannot be used with",
            "unexpected argument",
            "unrecognized option",
            "unknown option",
        )
    )


def _configured_sources(environment, project: Path) -> tuple[str, str]:
    # Ignore configuration from uploaded/staging trees. Only the target's
    # configured default index and explicit index environment are authoritative.
    index = (
        environment.get("UV_DEFAULT_INDEX")
        or environment.get("UV_INDEX_URL")
        or environment.get("PIP_INDEX_URL")
    )
    try:
        import tomllib
    except ImportError:
        import tomli as tomllib
    uv = {}
    for path in (project / "uv.toml", project / "pyproject.toml"):
        if path.is_file():
            values = tomllib.loads(path.read_text("utf-8"))
            uv = (
                values
                if path.name == "uv.toml"
                else values.get("tool", {}).get("uv", {})
            )
            break
    indexes = uv.get("index", [])
    index = (
        index
        or uv.get("index-url")
        or next((item.get("url") for item in indexes if item.get("default")), None)
    )
    extra = (
        environment.get("UV_INDEX")
        or environment.get("UV_EXTRA_INDEX_URL")
        or environment.get("PIP_EXTRA_INDEX_URL")
    )
    if extra is None:
        extra = " ".join(
            (item.get("name", "") + "=" if item.get("name") else "") + item["url"]
            for item in indexes
            if not item.get("default") and not item.get("explicit")
        )
        legacy = uv.get("extra-index-url", [])
        extra = " ".join(
            filter(None, [extra, *(legacy if isinstance(legacy, list) else [legacy])])
        )
    index = index or "https://pypi.org/simple"
    for value in [index, *extra.split()]:
        validate_index(re.sub(r"^[A-Za-z0-9_-]+=", "", value))
    return index, extra


def default_index(project: Path = Path()) -> str:
    """解析项目配置的默认包索引

    参数:
        project: 项目根目录

    返回:
        str: 默认索引地址
    """
    return _configured_sources(os.environ, project)[0]


def source_environment():
    environment = dict(os.environ)
    index, extra = _configured_sources(environment, Path())
    authentication = {
        key: value
        for key, value in environment.items()
        if re.fullmatch(r"UV_INDEX_[A-Z0-9_]+_(USERNAME|PASSWORD)", key)
    }
    for key in list(environment):
        if key.startswith(("UV_", "PIP_")) and key not in {
            "UV_CACHE_DIR",
            "UV_PYTHON",
            "UV_PYTHON_INSTALL_DIR",
        }:
            environment.pop(key)
    environment.update(authentication)
    environment.update(UV_DEFAULT_INDEX=index, UV_NO_CONFIG="1", UV_NO_PROGRESS="1")
    # 缓存锁等待须短于单轮求解；网络重试交给 uv。
    for key, default in (
        ("UV_LOCK_TIMEOUT", 60),
        ("UV_HTTP_TIMEOUT", 30),
        ("UV_HTTP_CONNECT_TIMEOUT", 10),
        ("UV_HTTP_RETRIES", 3),
    ):
        value = os.getenv(key, "")
        environment[key] = value if re.fullmatch(r"[0-9]{1,5}", value) else str(default)
    if extra:
        environment["UV_INDEX"] = extra
    return environment


def validate_index(index):
    parsed = urlsplit(index)
    try:
        local = (
            parsed.hostname == "localhost"
            or ipaddress.ip_address(parsed.hostname or "").is_loopback
        )
    except ValueError:
        local = False
    if parsed.scheme != "https" and not (parsed.scheme == "http" and local):
        raise ProxyPolicyError("installer_trusted_index_invalid")
    if not parsed.hostname or parsed.fragment:
        raise ProxyPolicyError("installer_trusted_index_invalid")


def source_revision():
    environment = source_environment()
    return hashlib.sha256(
        json.dumps(
            {
                key: value
                for key, value in environment.items()
                if key in {"UV_DEFAULT_INDEX", "UV_INDEX"}
                or re.fullmatch(r"UV_INDEX_[A-Z0-9_]+_(USERNAME|PASSWORD)", key)
            },
            sort_keys=True,
        ).encode()
    ).hexdigest()


def installer_environment():
    return _apply_proxy(source_environment())


def project_environment():
    """构造 uv 项目命令（sync/lock）的子进程环境

    项目命令按 pyproject.toml 和 uv.lock 解析索引，这里只附加代理策略，
    并在虚拟环境中运行时把目标环境固定为当前解释器所在的环境。

    返回:
        dict[str, str]: 子进程环境变量
    """
    environment = {"UV_LOCK_TIMEOUT": "60", **os.environ, "UV_NO_PROGRESS": "1"}
    if sys.prefix != sys.base_prefix:
        environment["UV_PROJECT_ENVIRONMENT"] = sys.prefix
    return _apply_proxy(environment)


def _apply_proxy(environment):
    policy = proxy_runtime.policy_snapshot()
    if policy.selected(None):
        if not policy.proxy:
            raise ProxyPolicyError("proxy_configuration_unavailable")
        if urlsplit(policy.proxy).scheme not in {"http", "https", "socks5", "socks5h"}:
            raise ProxyPolicyError("proxy_installer_protocol_unsupported")
        for key in list(environment):
            if key.casefold() in {"http_proxy", "https_proxy", "all_proxy", "no_proxy"}:
                environment.pop(key)
        environment.update(
            HTTP_PROXY=policy.proxy,
            HTTPS_PROXY=policy.proxy,
            ALL_PROXY=policy.proxy,
            NO_PROXY="localhost,127.0.0.1,::1," + ",".join(policy.bypass),
        )
    return environment


_ENVIRONMENT_FAILURES = tuple(
    (re.compile(pattern), code)
    for pattern, code in (
        (
            r"cannot be used with|unexpected argument|unrecognized option"
            r"|unknown option",
            "dependency_resolver_configuration",
        ),
        (r"no space left|disk full|os error 112\b", "dependency_disk_full"),
        (
            r"uv_lock_timeout|timed out .*?\block\b"
            r"|timeout .*?(?:acquir|waiting for).*?\block\b",
            "dependency_lock_timeout",
        ),
        (
            r"os error (?:32|33)\b|being used by another process|sharing violation",
            "dependency_file_locked",
        ),
        (r"os error 5\b|access is denied|permission denied", "dependency_permission"),
        (
            r"proxy authentication|\b407 proxy|\bstatus(?: code)?:? 407\b",
            "dependency_proxy_auth",
        ),
        (
            r"\bunauthorized\b|\bforbidden\b|\bstatus(?: code)?:? 40[13]\b",
            "dependency_index_auth",
        ),
        (r"\bcertificate\b|\btls\b|\bssl\b", "dependency_tls"),
        (
            r"failed to connect|tcp connect error|failed to fetch"
            r"|connection (?:was )?(?:forcibly )?(?:refused|reset|aborted|closed)"
            r"|\btimed out\b|\bdns error\b|failed to lookup address"
            r"|error sending request|request failed after"
            r"|network (?:is )?unreachable",
            "dependency_network",
        ),
    )
)
_RESOLUTION_FAILURES = tuple(
    (re.compile(pattern), code)
    for pattern, code in (
        (r"requires-python|python version|requires python", "dependency_python"),
        (
            r"no wheels|no usable wheels|source distribution"
            r"|building (?:source distributions )?is disabled",
            "dependency_source_required",
        ),
        (r"no solution|incompatible|conflict|unsatisfiable", "dependency_conflict"),
    )
)


def installation_progress(target: Path) -> Callable[[], int]:
    """只统计私有安装目录中新落地的发行包清单，不读取缓存或扫描包内容。"""

    def records():
        try:
            return {
                p.parent.name
                for p in target.glob("*.dist-info/RECORD")
                if p.stat().st_size > 0
            }
        except OSError:
            return None

    existing = records()

    def measure():
        if existing is None:
            return 0
        return len((records() or set()) - existing)

    return measure


def run_dependency_tool(
    command: list[str],
    *,
    stage: str,
    env: dict[str, str],
    cwd: Path | None = None,
    timeout: float,
    install_target: Path | None = None,
    cancel_requested: Callable[[], bool] | None = None,
) -> subprocess.CompletedProcess[str]:
    """限时运行依赖工具，回收已确认归属的子进程，只读取诊断末尾。"""
    import psutil

    from zhenxun.services.launcher.maintenance import report_install_progress
    from zhenxun.services.launcher.supervisor import launcher_log
    from zhenxun.services.lifecycle.deadline import ProgressWindow
    from zhenxun.services.nonebot_store.dependencies import (
        DependencyAnalysisError,
        safe_process_error,
    )
    from zhenxun.utils.process_tree import kill_tree, verified_descendants

    def failure(code: str) -> DependencyAnalysisError:
        return DependencyAnalysisError(
            code, details={"stage": stage, "timeout": timeout}
        )

    def tail(stream) -> str:
        stream.seek(max(0, os.fstat(stream.fileno()).st_size - 16384))
        return stream.read(16384).decode("utf-8", errors="replace")

    measure = installation_progress(install_target) if install_target else None
    # Windows 的 PIPE 读取线程会等到所有继承写端的后代退出，超时关闭也可能阻塞。
    with contextlib.ExitStack() as streams:
        if cancel_requested and cancel_requested():
            raise failure("dependency_operation_interrupted")
        try:
            stdout = streams.enter_context(tempfile.TemporaryFile())
            stderr = streams.enter_context(tempfile.TemporaryFile())
        except OSError as error:
            code = {
                errno.ENOSPC: "dependency_disk_full",
                errno.EACCES: "dependency_permission",
            }.get(error.errno, "dependency_process_start_failed")
            raise failure(code) from None
        try:
            process = subprocess.Popen(
                command,
                cwd=cwd,
                env=env,
                stdout=stdout,
                stderr=stderr,
                stdin=subprocess.DEVNULL,
            )
        except OSError as error:
            if cwd is not None and not cwd.is_dir():
                code = "dependency_working_directory_missing"
            elif isinstance(error, PermissionError):
                code = "dependency_permission"
            elif isinstance(error, FileNotFoundError):
                code = "dependency_tool_unavailable"
            else:
                code = "dependency_process_start_failed"
            raise DependencyAnalysisError(
                code,
                details={
                    "stage": stage,
                    "errno": error.errno,
                    "executable": safe_process_error(command[0]),
                },
            ) from None

        owned: dict[int, psutil.Process] = {}
        started = time.monotonic()
        next_notice = started + 30
        window = ProgressWindow((stage, str(process.pid)))
        next_sample = started
        try:
            with contextlib.suppress(psutil.NoSuchProcess):
                owned[process.pid] = psutil.Process(process.pid)
            parent = owned.get(process.pid)
            while process.poll() is None:
                if parent:
                    with contextlib.suppress(psutil.NoSuchProcess):
                        owned.update((p.pid, p) for p in verified_descendants(parent))
                if cancel_requested and cancel_requested():
                    raise failure("dependency_operation_interrupted")
                now = time.monotonic()
                if measure and (now >= next_sample or window.idle >= timeout):
                    count = measure()
                    if count and window.advance(window.identity, (0, 0, count)):
                        report_install_progress(count)
                    next_sample = now + 2
                remaining = timeout - window.idle
                if remaining <= 0:
                    raise failure(f"{stage}_timeout")
                if now >= next_notice:
                    activity = ""
                    if parent:
                        with contextlib.suppress(psutil.Error, AttributeError, OSError):
                            io = parent.io_counters()
                            activity = (
                                f"，累计读取 {io.read_bytes / 1048576:.1f} MiB"
                                f"，写入 {io.write_bytes / 1048576:.1f} MiB"
                            )
                    launcher_log(
                        f"依赖工具 {stage}：已运行 {now - started:.0f} 秒{activity}"
                    )
                    next_notice = now + 30
                with contextlib.suppress(subprocess.TimeoutExpired):
                    process.wait(timeout=min(0.2, remaining))
        finally:
            children = [p for pid, p in owned.items() if pid != process.pid]
            if children and process.returncode == 0:
                _, children = psutil.wait_procs(children, timeout=5)
            try:
                alive = kill_tree(list(owned.values()))
            except psutil.Error:
                raise failure("dependency_tool_cleanup_unconfirmed") from None
            finally:
                if process.poll() is None:
                    with contextlib.suppress(ProcessLookupError):
                        process.kill()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        raise failure("dependency_tool_cleanup_unconfirmed") from None
            if alive:
                raise failure("dependency_tool_cleanup_unconfirmed")
        if children and process.returncode == 0:
            raise failure("dependency_tool_child_incomplete")
        return subprocess.CompletedProcess(
            command, process.returncode, tail(stdout), tail(stderr)
        )


def installer_failure_code(text: str) -> str | None:
    """提取安装和预构建共用的环境错误，不把求解冲突当作网络错误。"""
    lowered = text.lower()
    if re.search(r"no solution found|unsatisfiable", lowered):
        return None
    return next(
        (code for pattern, code in _ENVIRONMENT_FAILURES if pattern.search(lowered)),
        None,
    )


def resolver_failure(text):
    """对 uv 解析失败输出分类并脱敏

    输出包含解析结论（No solution found / unsatisfiable）时只按 Python 版本、
    缺少 wheel、依赖冲突分类，其中出现的包名不会被当作网络或证书错误；
    否则先匹配配置、磁盘、代理、索引认证、TLS、网络错误。

    参数:
        text: uv 输出

    返回:
        dict: code 错误码、detail 脱敏后的输出、
            source_build_available 是否可尝试源码构建
    """
    lowered = text.lower()
    code = installer_failure_code(text) or next(
        (code for pattern, code in _RESOLUTION_FAILURES if pattern.search(lowered)),
        "dependency_resolution_failed",
    )
    from zhenxun.services.nonebot_store.dependencies import safe_process_error

    detail = re.sub(r"https?://[^\s<>]+", "<package-source>", text)
    return {
        "code": code,
        "detail": safe_process_error(detail),
        "source_build_available": code
        in {
            "dependency_source_required",
            "dependency_resolution_failed",
        },
    }
