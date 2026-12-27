"""DSH 桌面回环连接、内存鉴权与单次请求传输。"""

import asyncio
import base64
from collections.abc import Callable
from dataclasses import dataclass
import hashlib
import hmac
import ipaddress
import json
import os
from pathlib import Path
import re
import struct
import time
from typing import Any
from urllib.parse import urlsplit
import uuid

import httpx
import psutil
from websockets.legacy.client import connect
import yaml

from zhenxun.services.ai.core.exceptions import LLMException, RunInterrupted


class DshUnavailable(LLMException):
    """桌面连接或专用能力尚未就绪。"""


class DesktopSessionMissing(DshUnavailable):
    """桌面已明确拒绝读取不存在的会话。"""


MIN_CONTROLLER_VERSION = "0.2.2-rc.3"
LEGACY_EXECUTOR = {
    "id": "native-executor",
    "name": "@deepseek-ai/dsh-tool-executor-native",
}
_NUMBER = r"(0|[1-9][0-9]*)"
_LABELS = r"[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*"
_PACKAGE_VERSION = re.compile(
    rf"v?{_NUMBER}\.{_NUMBER}\.{_NUMBER}(?:-({_LABELS}))?(?:\+{_LABELS})?"
)


def _controller_version_key(version: str | None):
    """按 npm SemVer 比较正式版和预发布标识，不计构建元数据。"""
    match = _PACKAGE_VERSION.fullmatch(version) if isinstance(version, str) else None
    if not match:
        raise ValueError
    major, minor, patch, preview = match.groups()
    parts = preview.split(".") if preview else []
    if any(p.isdigit() and len(p) > 1 and p.startswith("0") for p in parts):
        raise ValueError
    labels = tuple((0, int(p)) if p.isdigit() else (1, p) for p in parts)
    return int(major), int(minor), int(patch), not parts, labels


_MIN_CONTROLLER_KEY = _controller_version_key(MIN_CONTROLLER_VERSION)


def controller_series(version: str) -> tuple[int, int]:
    """按会话控制器的主次版本选择预设，RC 与正式版使用同一组成。"""
    return _controller_version_key(version)[:2]


def desktop_version_issue(version: str | None) -> str | None:
    """检查桌面会话控制器的最低版本；具体能力仍以本次握手为准。"""
    try:
        if _controller_version_key(version) >= _MIN_CONTROLLER_KEY:
            return None
    except ValueError:
        return "无法识别桌面会话控制器版本，请确认 DSH 桌面安装完整。"
    return (
        f"桌面会话控制器版本过低（{version}），"
        f"请更新至 {MIN_CONTROLLER_VERSION} 或以上。"
    )


def loopback_url(value: str) -> str:
    """校验仅包含回环 IP 与显式端口的桌面 HTTP 地址。"""
    try:
        parsed = urlsplit(value)
        host = parsed.hostname or ""
        if host == "localhost":
            host = "127.0.0.1"
        if (
            parsed.scheme != "http"
            or not ipaddress.ip_address(host).is_loopback
            or not parsed.port
            or parsed.username is not None
            or parsed.password is not None
            or parsed.path not in {"", "/"}
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError
        authority = f"[{host}]" if ":" in host else host
        return f"http://{authority}:{parsed.port}"
    except ValueError as exc:
        raise DshUnavailable("桌面地址必须是本机回环 HTTP 地址和端口。") from exc


_DESKTOP_EXE = "DeepSeek Harness.exe"


def _installed(exe: Path) -> bool:
    return (
        exe.name.casefold() == _DESKTOP_EXE.casefold()
        and exe.is_file()
        and (exe.parent / "resources" / "app.asar").is_file()
    )


def _local_path(value: str) -> Path:
    if value.startswith(("\\\\", "//")):
        raise DshUnavailable("请填写 Bot 所在机器上的本地路径，不支持网络路径。")
    return Path(value).expanduser()


def _install_path(value: str) -> Path:
    path = _local_path(value)
    if not path.is_absolute():
        raise DshUnavailable("请填写 DSH 桌面的绝对安装路径。")
    exe = path / _DESKTOP_EXE if path.is_dir() else path
    if not _installed(exe):
        raise DshUnavailable(
            "指定位置未找到完整的 DSH 桌面，请选择安装目录或桌面 EXE。"
        )
    return exe.resolve()


def _default_installs() -> list[Path]:
    bases = (
        (os.getenv("LOCALAPPDATA"), "Programs"),
        (os.getenv("ProgramFiles"), ""),
        (os.getenv("ProgramFiles(x86)"), ""),
    )
    return [
        exe
        for base, sub in bases
        if base
        if _installed(exe := Path(base) / sub / "DeepSeek Harness" / _DESKTOP_EXE)
    ]


@dataclass(frozen=True)
class DesktopEndpoint:
    url: str
    executable: Path
    identity: tuple[int, float]


def _desktop_executable(process: psutil.Process) -> Path | None:
    """识别桌面主进程及其直接拉起的本地服务子进程对应的桌面安装。"""
    exe = Path(process.info.get("exe") or "")
    if (process.info.get("name") or "").casefold() == _DESKTOP_EXE.casefold():
        return exe.resolve() if _installed(exe) else None
    try:
        parent = process.parent()
        if parent is None:
            return None
        parent_name = (parent.name() or "").casefold()
        if parent_name != _DESKTOP_EXE.casefold():
            return None
        parent_exe = Path(parent.exe() or "")
        return parent_exe.resolve() if _installed(parent_exe) else None
    except (psutil.Error, OSError):
        return None


def desktop_endpoints() -> list[DesktopEndpoint]:
    """从实际监听的桌面进程及直接子进程发现回环地址、安装位置与启动身份。"""
    endpoints = []
    for process in psutil.process_iter(["name", "exe", "create_time"]):
        try:
            executable = _desktop_executable(process)
            if executable is None:
                continue
            for connection in process.net_connections(kind="tcp"):
                if connection.status != psutil.CONN_LISTEN or not connection.laddr:
                    continue
                ip = ipaddress.ip_address(connection.laddr.ip)
                if not (ip.is_loopback or ip.is_unspecified):
                    continue
                host = (
                    ("127.0.0.1" if ip.version == 4 else "::1")
                    if ip.is_unspecified
                    else connection.laddr.ip
                )
                port = connection.laddr.port
                authority = f"[{host}]" if ":" in host else host
                endpoints.append(
                    DesktopEndpoint(
                        f"http://{authority}:{port}",
                        executable,
                        (process.pid, process.info["create_time"]),
                    )
                )
        except (psutil.Error, OSError, ValueError):
            continue
    return endpoints


def _desktop_main(process: psutil.Process) -> psutil.Process:
    """从监听进程向上找到桌面主进程（同名进程链最顶端的 Electron 主进程）。"""
    current = process
    for _ in range(4):
        parent = current.parent()
        if parent is None or parent.name().casefold() != _DESKTOP_EXE.casefold():
            break
        current = parent
    if (
        current.name().casefold() != _DESKTOP_EXE.casefold()
        or any(arg.startswith("--type=") for arg in current.cmdline()[1:])
        or current.environ().get("ELECTRON_RUN_AS_NODE")
    ):
        raise DshUnavailable("未找到 DSH 桌面主进程，未自动重启。")
    return current


def _relaunch(
    identity: tuple[int, float], before_stop: Callable[[], None] | None = None
) -> tuple[Path, set[int]]:
    """结束桌面进程树，再以原命令行、工作目录与环境变量重新打开桌面

    参数:
        identity: 当前监听进程的 PID 与创建时间
        before_stop: 结束进程前的最后确认，抛出异常即放弃重启

    返回:
        tuple[Path, set[int]]: 桌面可执行文件与已结束的进程 PID
    """
    import subprocess

    try:
        process = psutil.Process(identity[0])
        if abs(process.create_time() - identity[1]) > 1:
            raise DshUnavailable("桌面进程已变化，未自动重启。")
        main = _desktop_main(process)
        command, cwd, env = main.cmdline(), main.cwd(), main.environ()
        executable = Path(main.exe()).resolve()
        tree = [main, *main.children(recursive=True)]
    except psutil.AccessDenied as exc:
        raise DshUnavailable(
            "无权读取 DSH 桌面的启动信息（Bot 与桌面可能不是同一用户运行），"
            "请手动重启桌面。"
        ) from exc
    except psutil.Error as exc:
        raise DshUnavailable("桌面进程已退出，请重新打开桌面。") from exc
    if not command or not _installed(executable):
        raise DshUnavailable("无法确认 DSH 桌面的安装位置，未自动重启。")
    if os.getpid() in {item.pid for item in tree}:
        raise DshUnavailable("Bot 运行在 DSH 桌面进程内，未自动重启，请手动重启。")
    if before_stop:
        before_stop()
    for item in tree:
        try:
            item.terminate()
        except psutil.Error:
            pass
    _, alive = psutil.wait_procs(tree, timeout=10)
    for item in alive:
        try:
            item.kill()
        except psutil.Error:
            pass
    _, alive = psutil.wait_procs(alive, timeout=5)
    if alive:
        raise DshUnavailable("DSH 桌面进程未能退出，请手动重启桌面。")
    options: dict[str, Any] = {
        "cwd": cwd,
        "env": env,
        "stdin": subprocess.DEVNULL,
        "stdout": subprocess.DEVNULL,
        "stderr": subprocess.DEVNULL,
        "close_fds": True,
    }
    stopped: set[tuple[int, float]] = set()
    for item in tree:
        try:
            stopped.add((item.pid, item.create_time()))
        except psutil.Error:
            stopped.add((item.pid, 0.0))
    if os.name == "nt":
        flags = subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP
        try:
            try:
                subprocess.Popen(
                    command,
                    creationflags=flags | subprocess.CREATE_BREAKAWAY_FROM_JOB,
                    **options,
                )
            except OSError:
                subprocess.Popen(command, creationflags=flags, **options)
        except OSError as error:
            raise DshUnavailable(
                f"DSH 桌面已退出但重新启动失败：{error}，请手动打开桌面。"
            ) from error
    else:
        try:
            subprocess.Popen(command, start_new_session=True, **options)
        except OSError as error:
            raise DshUnavailable(
                f"DSH 桌面已退出但重新启动失败：{error}，请手动打开桌面。"
            ) from error
    return executable, stopped


async def restart_desktop(
    identity: tuple[int, float],
    timeout: float = 90,
    before_stop: Callable[[], None] | None = None,
) -> None:
    """重启桌面并等待同一安装重新提供桌面协议；调用方须先确认桌面空闲

    参数:
        identity: 当前监听进程的 PID 与创建时间
        timeout: 等待新桌面就绪的秒数
        before_stop: 结束进程前的最后确认，抛出异常即放弃重启
    """
    executable, stopped = await asyncio.to_thread(_relaunch, identity, before_stop)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        await asyncio.sleep(1)
        endpoints = [
            e
            for e in await asyncio.to_thread(desktop_endpoints)
            if e.executable == executable
            and not any(
                e.identity[0] == pid
                and (not ctime or abs(e.identity[1] - ctime) <= 1.0)
                for pid, ctime in stopped
            )
        ]
        for endpoint in endpoints:
            if await asyncio.to_thread(_probe_dsh_http, endpoint.url):
                return
    raise DshUnavailable("DSH 桌面重启后未在限定时间内就绪，请检查桌面窗口。")


def _probe_dsh_http(url: str) -> bool:
    """探测候选端口是否提供 DSH 桌面 HTTP 协议。"""
    try:
        with httpx.Client(
            trust_env=False, follow_redirects=False, timeout=1.5
        ) as probe:
            response = probe.post(
                url + "/api/settings/describe",
                json={
                    "type": "client-request",
                    "rpcId": uuid.uuid4().hex,
                    "method": "settings/describe",
                    "payload": {"args": {}},
                },
            )
            if response.status_code in {401, 403}:
                return True
            if response.status_code == 200:
                return response.json().get("type") == "server-response"
    except (httpx.HTTPError, ValueError, AttributeError):
        return False
    return False


def _desktop_home(target: DesktopEndpoint, home: str) -> Path:
    """按桌面进程的 DSH_HOME 或用户目录定位数据，不从安装目录推算。"""
    explicit = _local_path(home) if home else None
    try:
        proc = psutil.Process(target.identity[0])
        if proc.create_time() != target.identity[1]:
            raise DshUnavailable("桌面进程已变化，请刷新。")
        env = proc.environ()
        user = env.get("USERPROFILE") or env.get("HOME")
        configured = (env.get("DSH_HOME") or "").strip()
        if configured and Path(configured).parts[:1] == ("~",) and user:
            actual = _local_path(user).joinpath(*Path(configured).parts[1:])
        elif configured:
            actual = _local_path(configured)
            if not actual.is_absolute():
                actual = Path(proc.cwd()) / actual
        else:
            actual = _local_path(user) / ".dsh" if user else None
    except psutil.AccessDenied:
        fallback = Path.home() / ".dsh"
        actual = (
            fallback
            if (fallback / ".credentials.yaml").is_file()
            or (fallback / "profiles" / "desktop" / "package.json").is_file()
            else None
        )
    except psutil.Error as exc:
        raise DshUnavailable("桌面进程已退出，请重新打开桌面。") from exc
    if explicit and actual and explicit.resolve() != actual.resolve():
        raise DshUnavailable("所填数据目录与运行中的桌面不一致；可留空自动发现。")
    if explicit:
        return explicit
    if not actual:
        raise DshUnavailable("无法识别桌面的数据目录，请在高级设置填写实际 DSH home。")
    return actual


def discover_desktop(
    address: str, home: str, install: str
) -> tuple[DesktopEndpoint, Path]:
    """选择唯一匹配的运行中桌面；未运行时只检查安装，不猜测数据归属。"""
    exe = _install_path(install.strip()) if install.strip() else None
    url = loopback_url(address.strip()) if address.strip() else None
    running = desktop_endpoints()
    matches = [e for e in running if not exe or e.executable == exe]
    if not matches:
        installed = [exe] if exe else _default_installs()
        if len(installed) == 1:
            raise DshUnavailable(
                "已找到 DSH 桌面，但该安装没有就绪的监听端口。请打开桌面后重新连接。",
                details={"executable": str(installed[0])},
            )
        if installed:
            raise DshUnavailable("找到多个桌面安装，请填写要连接的安装路径并启动桌面。")
        raise DshUnavailable(
            "未发现运行中的 DSH 桌面。请先启动，或填写非默认安装路径。"
        )
    if url:
        raw_host = urlsplit(address.strip()).hostname or ""
        parsed_url = urlsplit(url)
        matched = [e for e in matches if e.url == url]
        if not matched and raw_host == "localhost":
            matched = [
                e
                for e in matches
                if urlsplit(e.url).port == parsed_url.port
                and urlsplit(e.url).hostname in {"127.0.0.1", "::1"}
            ]
        matches = matched
        if not matches:
            raise DshUnavailable(
                "该回环地址不属于所选 DSH 桌面，请留空自动发现或核对地址。"
            )
    if len({(e.identity, urlsplit(e.url).port) for e in matches}) > 1:
        probed = [e for e in matches if _probe_dsh_http(e.url)]
        if probed:
            matches = probed
            if len({(e.identity, urlsplit(e.url).port) for e in matches}) > 1:
                from .dsh import DSH_PATH, INTEGRATION, DshRuntime

                revision = hashlib.sha256(INTEGRATION.read_bytes()).hexdigest()
                owned = [
                    e for e in matches if DshRuntime._forwarding_ready(e, revision)
                ]
                if not owned:
                    marker_path = DSH_PATH / "forwarding-ready.json"
                    try:
                        mtime = marker_path.stat().st_mtime
                        marker = json.loads(marker_path.read_bytes())
                        marker_pid = (
                            marker.get("pid") if isinstance(marker, dict) else None
                        )
                    except (ValueError, OSError):
                        mtime, marker_pid = 0.0, None
                    if type(marker_pid) is int:
                        owned = [
                            e
                            for e in matches
                            if e.identity[0] == marker_pid and mtime >= e.identity[1]
                        ]
                if owned:
                    matches = owned
    if len({(e.identity, urlsplit(e.url).port) for e in matches}) != 1:
        raise DshUnavailable("发现多个桌面监听地址，请指定安装路径或桌面回环地址。")
    target = next(
        (e for e in matches if urlsplit(e.url).hostname == "127.0.0.1"), matches[0]
    )
    return target, _desktop_home(target, home.strip())


def _b64(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")


def desktop_version(
    identity: tuple[int, float], executable: Path | None = None
) -> str | None:
    """从已确认的桌面进程安装包读取会话控制器的包版本。"""
    try:
        process = psutil.Process(identity[0])
        if process.create_time() != identity[1]:
            return None
        base = executable or Path(process.exe())
        archive = base.parent / "resources" / "app.asar"
        with archive.open("rb") as stream:
            header = struct.unpack("<4I", stream.read(16))
            if header[3] > 32 * 1024 * 1024:
                return None
            index = json.loads(stream.read(header[3]))
            node = index
            for key in (
                "dsh",
                "node_modules",
                "@deepseek-ai",
                "dsh-api-session-controller",
                "package.json",
            ):
                node = node["files"][key]
            stream.seek(8 + header[1] + int(node["offset"]))
            package = json.loads(stream.read(node["size"]))
            version = package.get("version") if isinstance(package, dict) else None
            return version if isinstance(version, str) else None
    except (OSError, psutil.Error, ValueError, KeyError, TypeError, struct.error):
        return None


def browser_cookie(home: Path, endpoint: str) -> str:
    """仅使用桌面浏览器签名授权记录生成短期内存 Cookie。"""
    try:
        records = yaml.safe_load((home / ".credentials.yaml").read_text("utf-8"))
        grant = records["records"]["client-connection/browser-session"]
        payload = grant["payload"]
        secret = payload["secret"]
        key = base64.urlsafe_b64decode(secret + "=" * (-len(secret) % 4))
        if grant["kind"] != "grant" or payload["version"] != 1 or len(key) != 32:
            raise ValueError
    except (OSError, ValueError, TypeError, KeyError) as exc:
        raise DshUnavailable("桌面本机授权不可用，请先启动并登录 DSH。") from exc
    authority = urlsplit(endpoint).netloc
    now = int(time.time() * 1000)
    body = _b64(
        json.dumps(
            {
                "version": 1,
                "authority": authority,
                "issuedAt": now,
                "expiresAt": now + 60 * 60 * 1000,
            },
            separators=(",", ":"),
        ).encode()
    )
    signature = _b64(hmac.new(key, body.encode(), hashlib.sha256).digest())
    name = "dsh-auth-" + _b64(hashlib.sha256(authority.encode()).digest())
    return f"{name}=v1.{body}.{signature}"


_IDEMPOTENT_RPCS = frozenset(
    {
        "settings/describe",
        "session/list",
        "session/state",
        "session/projections",
        "agentPresets/read",
        "auth/status",
    }
)


class DesktopClient:
    """桌面回环连接；幂等只读 RPC 允许短重试，写操作不重放。"""

    def __init__(
        self,
        endpoint: str,
        home: Path,
        identity: tuple[int, float],
        executable: Path | None = None,
    ):
        self.endpoint, self.home, self.identity = endpoint, home, identity
        self.executable = executable
        self.version = desktop_version(identity, executable)
        self.cookie = browser_cookie(home, endpoint)
        self._verified_at = time.monotonic()
        self.http = httpx.AsyncClient(
            base_url=endpoint,
            timeout=10,
            follow_redirects=False,
            trust_env=False,
            transport=httpx.AsyncHTTPTransport(retries=0),
            headers={"Cookie": self.cookie},
        )

    @classmethod
    async def open(cls, address: str, home: str, install: str = "") -> "DesktopClient":
        target, directory = await asyncio.to_thread(
            discover_desktop, address, home, install
        )
        return await cls.connect(target, directory)

    @classmethod
    async def connect(cls, target: DesktopEndpoint, directory: Path) -> "DesktopClient":
        """验证已发现的监听进程及本机授权，不启动桌面。"""
        endpoint = target.url
        async with httpx.AsyncClient(
            trust_env=False, follow_redirects=False, timeout=5
        ) as probe:
            response = await probe.post(
                endpoint + "/api/settings/describe",
                json={
                    "type": "client-request",
                    "rpcId": uuid.uuid4().hex,
                    "method": "settings/describe",
                    "payload": {"args": {}},
                },
            )
            if response.status_code not in {200, 401, 403}:
                raise DshUnavailable("监听端口没有返回 DSH 桌面协议。")
            if response.status_code == 200:
                try:
                    if response.json().get("type") != "server-response":
                        raise ValueError
                except (ValueError, AttributeError) as exc:
                    raise DshUnavailable("监听端口没有返回 DSH 桌面协议。") from exc
        client = await asyncio.to_thread(
            cls, endpoint, directory, target.identity, target.executable
        )
        try:
            await client.rpc("settings/describe", args={})
        except BaseException:
            await client.close()
            raise
        return client

    async def rpc(self, method: str, request=None, *, args=None, timeout=10) -> Any:
        """发送一次 RPC，校验请求关联与协议结果；幂等只读接口支持短暂重试。"""
        await self.verify_process()
        if args is None:
            args = {
                "_request" if method == "session/list" else "request": request or {}
            }
        max_attempts = 3 if method in _IDEMPOTENT_RPCS else 1
        last_exc: Exception | None = None
        for attempt in range(max_attempts):
            request_id = uuid.uuid4().hex
            try:
                response = await self.http.post(
                    "/api/" + method,
                    timeout=timeout,
                    json={
                        "type": "client-request",
                        "rpcId": request_id,
                        "method": method,
                        "payload": {"args": args},
                    },
                )
                if response.status_code != 200:
                    raise DshUnavailable(
                        f"桌面接口不可用（HTTP {response.status_code}）。"
                    )
                envelope = response.json()
                if (
                    envelope.get("type") != "server-response"
                    or envelope.get("rpcId") != request_id
                ):
                    raise ValueError
                result = envelope["result"]
                if result.get("ok") is not True:
                    code = str((result.get("error") or {}).get("code", "unknown"))
                    if (
                        result.get("ok") is False
                        and method == "session/state"
                        and code == "session/not-found"
                    ):
                        raise DesktopSessionMissing("桌面会话不存在。")
                    # 远端原文可能包含用户内容、路径或凭据，只记录固定类别。
                    message = str((result.get("error") or {}).get("message", ""))
                    categories = {
                        "Unowned Zhenxun session": (
                            "session_owner",
                            "桌面没有按真寻指定的会话创建，目标会话已存在且不可复用",
                        ),
                        "Expired or mismatched Zhenxun run": (
                            "run_mismatch",
                            "本轮授权已过期或与会话不匹配",
                        ),
                        "Invalid authorization target": (
                            "callback_target",
                            "守卫回调地址无效",
                        ),
                        "Zhenxun authorization unavailable": (
                            "callback_failed",
                            "守卫无法向真寻确认本轮授权",
                        ),
                        "Unverified Zhenxun model transport": (
                            "model_provider",
                            "桌面模型提供方未通过校验",
                        ),
                        "Zhenxun tool manifest mismatch": (
                            "tool_manifest",
                            "桌面工具清单与真寻不一致",
                        ),
                    }
                    category, reason = next(
                        (v for k, v in categories.items() if k in message),
                        ("rpc_rejected", "桌面拒绝了请求"),
                    )
                    safe_code = (
                        code
                        if re.fullmatch(r"[a-z-]+/[a-z-]+", code) and len(code) < 64
                        else "unknown"
                    )
                    raise DshUnavailable(
                        f"桌面拒绝 {method}：{reason}（{safe_code}，{category}）。",
                        {"method": method, "category": category, "stage": "rpc"},
                    )
                if method == "session/projections" and "value" not in result:
                    raise ValueError
                return result.get("value")
            except (httpx.TransportError, asyncio.TimeoutError) as exc:
                last_exc = exc
                if attempt + 1 < max_attempts:
                    await asyncio.sleep(0.2 * (attempt + 1))
                    await self.verify_process()
                    continue
                raise RunInterrupted("DSH 桌面通信中断，操作结果待核验。") from exc
            except (ValueError, KeyError, AttributeError, TypeError) as exc:
                raise RunInterrupted("DSH 返回不可确认的协议结果。") from exc
        raise RunInterrupted("DSH 桌面通信中断，操作结果待核验。") from last_exc

    def mux(self):
        """创建无自动重连的事件连接。"""
        return connect(
            self.endpoint.replace("http://", "ws://", 1) + "/api/remote.mux",
            extra_headers={"Cookie": self.cookie},
            open_timeout=10,
            close_timeout=2,
            ping_interval=15,
            ping_timeout=10,
            max_size=16 * 1024 * 1024,
            max_queue=128,
        )

    async def verify_process(self, *, force: bool = False):
        """核验目标桌面进程身份存活；仅在强制校验时扫描监听端口表。"""

        def check():
            try:
                process = psutil.Process(self.identity[0])
                if (
                    not process.is_running()
                    or process.create_time() != self.identity[1]
                ):
                    return False
                if not force:
                    return True
                endpoint = urlsplit(self.endpoint)
                allowed_ips = {endpoint.hostname}
                if endpoint.hostname == "127.0.0.1":
                    allowed_ips.add("0.0.0.0")
                elif endpoint.hostname == "::1":
                    allowed_ips.add("::")
                return any(
                    item.status == psutil.CONN_LISTEN
                    and item.laddr
                    and item.laddr.port == endpoint.port
                    and item.laddr.ip in allowed_ips
                    for item in process.net_connections(kind="tcp")
                )
            except psutil.Error:
                return False

        if not await asyncio.to_thread(check):
            raise RunInterrupted("DSH 桌面进程已变化")
        self._verified_at = time.monotonic()

    async def stop(
        self, session_id: str, request_id: str, *, force_cancel: bool = False
    ) -> str:
        """移除待执行输入，必要时取消当前运行并等待会话回到空闲

        参数:
            session_id: 远端会话 ID
            request_id: 本轮请求 ID
            force_cancel: 远端运行中时是否主动发送取消请求

        返回:
            str: confirmed 或 unknown
        """

        async def drain():
            from .dsh_control import Foreground

            snapshot = await self.rpc("session/state", {"sessionId": session_id})
            Foreground.read("desktop", snapshot)
            for item in snapshot.get("queue") or []:
                if item.get("rpcId") == request_id:
                    await self.rpc(
                        "session/updateQueue",
                        {
                            "sessionId": session_id,
                            "itemId": item["id"],
                            "action": {"kind": "remove"},
                        },
                    )
            if snapshot.get("running") or snapshot.get("pendingInput"):
                if not force_cancel:
                    return "unknown"
                try:
                    await self.rpc("session/cancel", {"sessionId": session_id})
                except DshUnavailable:
                    return "unknown"
            while True:
                state = await self.rpc("session/state", {"sessionId": session_id})
                if Foreground.read("desktop", state) is Foreground.IDLE:
                    return "confirmed"
                await asyncio.sleep(0.2)

        try:
            return await asyncio.wait_for(drain(), 9)
        except (Exception, RunInterrupted):
            return "unknown"

    async def close(self):
        await self.http.aclose()
        self.cookie = ""

    async def workspace_snapshot(self) -> dict:
        """读取工作区事件流的首个快照，不激活会话。"""
        stream_id = uuid.uuid4().hex
        async with self.mux() as ws:
            await ws.send(
                json.dumps(
                    {
                        "type": "open",
                        "streamId": stream_id,
                        "endpoint": "workspace/follow",
                        "payload": {"args": {}},
                    }
                )
            )
            while True:
                frame = json.loads(await asyncio.wait_for(ws.recv(), 10))
                if frame.get("streamId") != stream_id:
                    continue
                if frame.get("type") in {"error", "end"}:
                    raise DshUnavailable("工作区快照暂不可读取。")
                value = frame.get("value") or {}
                if value.get("type") == "baseline":
                    return value["value"]
