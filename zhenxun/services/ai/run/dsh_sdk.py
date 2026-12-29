"""Bot 到独立 SDK 宿主的本机连接、单轮转发与结果确认。"""

import asyncio
import contextlib
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from typing import ClassVar
from urllib.parse import urlsplit
import uuid

import psutil

from zhenxun.services.ai.core.exceptions import RunInterrupted
from zhenxun.services.ai.run.dsh_desktop import DshUnavailable
from zhenxun.services.ai.run.dsh_session import (
    PERMISSION_PRESETS,
    PRESET_PERMISSIONS,
    DshBindings,
)
from zhenxun.services.launcher.lease import (
    registered_sdk_host,
    same_birth,
    sdk_project,
    sdk_registration,
)
from zhenxun.services.log import logger

SANDBOX_HINT = (
    "请在运行 Bot 的机器上安装 bubblewrap（Debian/Ubuntu：apt install bubblewrap；"
    "CentOS/RHEL/Fedora：dnf install bubblewrap；Arch：pacman -S bubblewrap），"
    "在容器中运行时还需允许创建用户命名空间；"
    "也可以在 WebUI 的「DSH 设置 → 回复与连接 → 高级设置」中将 Agent 权限改为完全权限"
)
BWRAP_PROBE = [
    "--ro-bind",
    "/",
    "/",
    "--dev",
    "/dev",
    "--unshare-pid",
    "--proc",
    "/proc",
    "--die-with-parent",
    "--",
    "true",
]


_IDEMPOTENT_SDK_METHODS = frozenset({"status", "poll", "run_status"})
_IDEMPOTENT_CONTROL_METHODS = frozenset(
    {"list", "state", "describe", "historyState", "checkConnection", "capabilities"}
)


def sdk_api_base(base_url: str) -> str:
    """将提供商地址转换为 SDK 可用的 Anthropic 兼容接口地址

    参数:
        base_url: 提供商配置的基础地址

    返回:
        str: SDK 使用的 DEEPSEEK_BASE_URL
    """
    from .dsh_sdk_host import SDK_API_BASE

    cleaned = (base_url or "").strip().rstrip("/")
    try:
        address = urlsplit(cleaned)
    except ValueError:
        return SDK_API_BASE
    if address.hostname == "api.deepseek.com" and address.path in {"", "/v1"}:
        return SDK_API_BASE
    return cleaned or SDK_API_BASE


def eligible_providers():
    """返回可供独立 SDK 使用的模型提供商，官方 DeepSeek 排在前面。"""
    from zhenxun.services.ai.llm.manager import get_configured_providers

    official = []
    custom = []
    for provider in get_configured_providers():
        try:
            address = urlsplit(provider.base_url)
        except ValueError:
            continue
        if (
            provider.api_keys
            and address.scheme in {"http", "https"}
            and bool(address.hostname)
            and any(model.enabled for model in provider.models)
        ):
            if address.hostname == "api.deepseek.com":
                official.append(provider)
            else:
                custom.append(provider)
    return [*official, *custom]


class SdkClient:
    closing = False
    _epoch = 0
    _drains: ClassVar[dict[tuple, asyncio.Task]] = {}
    _launches: ClassVar[dict[Path, asyncio.Task]] = {}
    _owned: ClassVar[dict[Path, tuple[str, int, float]]] = {}
    _starting = asyncio.Lock()
    _sandbox: tuple[float, dict] | None = None

    def __init__(self, home: Path, endpoint: dict, mode: str):
        self.home, self.endpoint, self.mode = home, endpoint, mode
        self.run_id = None
        self.generation = None
        self.message_id = None
        self.context = None
        self.closed = False

    @staticmethod
    def home_for(settings) -> Path:
        from .dsh import DSH_PATH

        return Path(settings.sdk_home or DSH_PATH / "sdk-host").expanduser().resolve()

    @classmethod
    async def open(cls, settings, mode="agent"):
        home = cls.home_for(settings)
        return await cls._open_home(home, mode)

    @classmethod
    async def _open_home(cls, home, mode):
        try:
            endpoint = json.loads(
                (home / "zhenxun-control" / "host.json").read_text(encoding="utf8")
            )
            if (
                endpoint.get("contract") != 1
                or not 0 < int(endpoint["port"]) < 65536
                or not isinstance(endpoint.get("token"), str)
            ):
                raise ValueError
            process = psutil.Process(endpoint["pid"])
            argv = process.cmdline()
            if not any(Path(arg).name == "dsh_sdk_host.py" for arg in argv):
                raise ValueError
            index = argv.index("--home")
            if Path(argv[index + 1]).resolve() != home:
                raise ValueError
            client = cls(home, endpoint, mode)
            status = await client.call("status")
            if status.get("pid") != process.pid or not process.is_running():
                raise ValueError
            client.identity = (endpoint["boot"], process.pid, process.create_time())
            client.project_owned = registered_sdk_host(
                process, boot=endpoint["boot"], home=home
            )
            if client.project_owned:
                cls._owned[home] = client.identity
            return client
        except (
            OSError,
            ValueError,
            KeyError,
            IndexError,
            psutil.Error,
            asyncio.TimeoutError,
            RunInterrupted,
        ) as exc:
            raise DshUnavailable(
                "SDK 宿主未连接；请在 DSH 页显式启动或检查配置。"
            ) from exc

    async def call(self, method, params=None, timeout=40):
        from .dsh_sdk_host import LIMIT

        idempotent = method in _IDEMPOTENT_SDK_METHODS or (
            method == "control"
            and (params or {}).get("method") in _IDEMPOTENT_CONTROL_METHODS
        )
        max_attempts = 3 if idempotent else 1
        last_exc: Exception | None = None
        for attempt in range(max_attempts):
            writer = None
            try:

                async def request():
                    nonlocal writer
                    frame = (
                        json.dumps(
                            {
                                "token": self.endpoint["token"],
                                "method": method,
                                "params": {
                                    "mode": self.mode,
                                    "generation": self.generation,
                                    **(params or {}),
                                },
                            },
                            ensure_ascii=False,
                        )
                        + "\n"
                    ).encode()
                    if len(frame) > LIMIT:
                        raise DshUnavailable(
                            "SDK 请求过大，未提交；请缩小图片或减少附件。"
                        )
                    reader, writer = await asyncio.open_connection(
                        "127.0.0.1", int(self.endpoint["port"]), limit=LIMIT
                    )
                    writer.write(frame)
                    await writer.drain()
                    line = await reader.readline()
                    if not line:
                        raise ConnectionError
                    result = json.loads(line)
                    if not isinstance(result, dict) or not isinstance(
                        result.get("boot"), str
                    ):
                        raise ValueError
                    if result["boot"] != self.endpoint["boot"]:
                        raise DshUnavailable("SDK 宿主已重启或变更，不会恢复原运行。")
                    if "error" in result:
                        error = result["error"]
                        if (
                            not isinstance(error, str)
                            or not error
                            or "result" in result
                        ):
                            raise ValueError
                        rpc = result.get("rpc_method")
                        known = {
                            "initialize",
                            "session/resume",
                            "session/prompt",
                            "session/working-directory/set",
                        }
                        raise DshUnavailable(
                            error,
                            {
                                "stage": "sdk_worker"
                                if isinstance(rpc, str) and rpc in known
                                else "sdk_host",
                                "method": rpc
                                if isinstance(rpc, str) and rpc in known
                                else (params or {}).get("method", method),
                                "category": "rpc_rejected"
                                if isinstance(rpc, str) and rpc in known
                                else "host_rejected",
                            },
                        )
                    return result["result"]

                return await asyncio.wait_for(request(), timeout)
            except (OSError, asyncio.TimeoutError) as exc:
                last_exc = exc
                if attempt + 1 < max_attempts:
                    await asyncio.sleep(0.25 * (attempt + 1))
                    continue
                raise RunInterrupted("SDK 宿主通信中断") from exc
            except (ValueError, KeyError) as exc:
                raise RunInterrupted("SDK 宿主返回的协议字段无效") from exc
            finally:
                if writer:
                    writer.close()
                    with contextlib.suppress(OSError):
                        await writer.wait_closed()
        raise RunInterrupted("SDK 宿主通信中断") from last_exc

    @classmethod
    def credentials(cls, settings) -> dict:
        """从已配置的提供商取密钥与接口地址，支持官方 DeepSeek 与自定义兼容代理。"""
        from zhenxun.services.ai.llm.manager import get_profile

        from .dsh_install import sdk_installer
        from .dsh_sdk_host import SDK_API_BASE, VISION_ALIAS

        eligible = [
            p
            for p in eligible_providers()
            if not settings.sdk_provider or p.name == settings.sdk_provider
        ]
        if not settings.sdk_provider and len(eligible) > 1:
            official = [
                p
                for p in eligible
                if urlsplit(p.base_url).hostname == "api.deepseek.com"
            ]
            if len(official) == 1:
                eligible = official
        if len(eligible) != 1:
            raise DshUnavailable("请在「DSH 设置」中选择一个已配置的模型服务商。")
        provider = eligible[0]
        models = [m.name for m in provider.models if m.enabled]
        model = settings.sdk_model or (models[0] if models else "")
        if not model or model not in models:
            raise DshUnavailable("SDK 模型必须来自该模型服务商已启用的模型列表。")
        if settings.sdk_thinking and not re.fullmatch(
            r"[a-zA-Z0-9_-]{1,32}", settings.sdk_thinking
        ):
            raise DshUnavailable("新会话思考等级只能是字母、数字、下划线或连字符。")
        executable = sdk_installer.executable(settings.sdk_bin)
        if not executable or not Path(executable).expanduser().is_file():
            raise DshUnavailable(
                "未找到 SDK 程序，请在「DSH 设置」中安装 SDK 或填写自定义程序路径"
                "（不会自动退回桌面端）。"
            )
        api_base = sdk_api_base(provider.base_url)
        return {
            "bin": str(Path(executable).expanduser().resolve()),
            "api_key": provider.api_keys[0],
            "api_base": api_base,
            "vision_alias": api_base == SDK_API_BASE
            and any(
                m.enabled
                and m.name == VISION_ALIAS
                and get_profile(provider, m).accepts_input("image")
                for m in provider.models
            ),
            "model": model,
            "thinking": settings.sdk_thinking,
            "permission": settings.permission,
        }

    @classmethod
    def _recover_owned_hosts(cls) -> int:
        """扫描项目登记目录，接管跨重启残留的本项目 SDK 宿主并清理失效登记文件

        返回:
            int: 纳管的存活宿主数量
        """
        from zhenxun.services.launcher.lease import LEASE_DIR

        lease_dir = sdk_project() / LEASE_DIR
        if not lease_dir.is_dir():
            return 0
        recovered = 0
        for path in list(lease_dir.glob("sdk-*.json")):
            try:
                record = json.loads(path.read_text(encoding="utf8"))
                if not isinstance(record, dict):
                    path.unlink(missing_ok=True)
                    continue
                boot = record.get("boot")
                home_raw = record.get("home")
                spawn = record.get("spawn")
                if (
                    not isinstance(boot, str)
                    or not isinstance(home_raw, str)
                    or not isinstance(spawn, list)
                    or len(spawn) != 2
                    or type(spawn[0]) is not int
                ):
                    continue
                home = Path(home_raw).expanduser().resolve()
                proc = psutil.Process(spawn[0])
                if (
                    proc.is_running()
                    and same_birth(proc, spawn[1])
                    and registered_sdk_host(proc, boot=boot, home=home)
                ):
                    cls._owned[home] = (boot, proc.pid, proc.create_time())
                    recovered += 1
                else:
                    path.unlink(missing_ok=True)
            except (psutil.NoSuchProcess, ValueError, KeyError):
                with contextlib.suppress(OSError):
                    path.unlink(missing_ok=True)
            except (OSError, psutil.Error):
                continue
        return recovered

    @classmethod
    def begin_shutdown(cls):
        """标记宿主进入关闭阶段并推进生命周期代次，阻止在途启动继续复用。"""
        if not cls.closing:
            cls._epoch += 1
            cls.closing = True

    @classmethod
    def start_lifecycle(cls):
        """开启新一轮宿主管理，丢弃已结束的关闭收据并接管跨重启遗留宿主。"""
        cls._drains = {k: v for k, v in cls._drains.items() if not v.done()}
        cls._epoch += 1
        cls.closing = False
        cls._recover_owned_hosts()

    @classmethod
    async def _launch_host(cls, settings, mode):
        from zhenxun.services.lifecycle import lifecycle_kernel

        if cls.closing or lifecycle_kernel.shutdown_requested:
            raise DshUnavailable("Bot 正在关闭，未创建 SDK 宿主。")
        home = cls.home_for(settings)
        if existing := cls._launches.get(home):
            await asyncio.shield(existing)
            return await cls.open(settings, mode)
        task = asyncio.create_task(cls._spawn_host(settings, mode, cls._epoch))
        cls._launches[home] = task

        def finished(done):
            if cls._launches.get(home) is done:
                cls._launches.pop(home)
            if not done.cancelled():
                done.exception()

        task.add_done_callback(finished)
        return await asyncio.shield(task)

    def legacy_process(self, status):
        """核验旧协议宿主的启动身份及项目专属默认目录。"""
        project = sdk_project()
        try:
            process = psutil.Process(self.identity[1])
            home = project / "data/ai/dsh/sdk-host"
            script = project / "zhenxun/services/ai/run/dsh_sdk_host.py"
            if (
                not self.project_owned
                and status.get("connection_revision") == 10
                and (status.get("boot"), status.get("pid")) == self.identity[:2]
                and same_birth(process, self.identity[2])
                and self.home == home == home.resolve()
                and Path(process.cwd()).resolve() == home
                and script == Path(__file__).resolve().with_name("dsh_sdk_host.py")
                and process.cmdline()[1:] == [str(script), "--home", str(home)]
                and Path(process.exe()).resolve() == Path(sys.executable).resolve()
                and process.username() == psutil.Process().username()
            ):
                return process
        except (OSError, psutil.Error):
            pass
        return None

    @classmethod
    async def stop_legacy(cls, settings, boot):
        """按管理端确认的代际停止旧宿主及其直接 SDK 执行端。"""
        async with cls._starting:
            client = await cls.open(settings)
            if not boot or boot != client.identity[0]:
                raise DshUnavailable("宿主已变化，请刷新后重新确认。")
            host = client.legacy_process(await client.call("status"))
            if host is None:
                raise DshUnavailable("无法确认旧宿主归属，未执行强停。")

            def stop():
                workers = host.children()
                for worker in workers:
                    cwd = Path(worker.cwd()).resolve()
                    if cwd not in {client.home / "chat", client.home / "agent"} or (
                        worker.cmdline()[-4:]
                        != [
                            "--profile",
                            "sdk",
                            "--patch",
                            str(cwd / "zhenxun-control/profile.patch.yml"),
                        ]
                    ):
                        raise DshUnavailable("存在身份未确认的子进程，未执行强停。")
                host.terminate()
                host.wait(timeout=5)
                for worker in workers:
                    with contextlib.suppress(psutil.NoSuchProcess):
                        worker.terminate()
                if psutil.wait_procs(workers, timeout=5)[1]:
                    raise DshUnavailable("旧执行端退出待核验，请检查后台任务。")

            try:
                await asyncio.to_thread(stop)
            except psutil.Error as exc:
                raise DshUnavailable("旧宿主退出待核验，请刷新后检查。") from exc

    @classmethod
    async def _spawn_host(cls, settings, mode, epoch):
        from .dsh_sdk_host import atomic

        home = cls.home_for(settings)
        home.mkdir(parents=True, exist_ok=True)
        options = (
            {"start_new_session": True}
            if os.name != "nt"
            else {
                "creationflags": subprocess.CREATE_NEW_PROCESS_GROUP
                | subprocess.DETACHED_PROCESS
            }
        )
        project = sdk_project()
        boot = uuid.uuid4().hex
        receipt = sdk_registration(project, boot)
        receipt.parent.mkdir(parents=True, exist_ok=True)
        record = {
            "boot": boot,
            "home": str(home),
            "issuer": [os.getpid(), psutil.Process().create_time()],
        }
        atomic(receipt, record)
        try:
            child = await asyncio.to_thread(
                subprocess.Popen,
                [
                    sys.executable,
                    str(Path(__file__).with_name("dsh_sdk_host.py")),
                    "--home",
                    str(home),
                    "--owner",
                    str(project),
                    "--boot",
                    boot,
                ],
                cwd=home,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                **options,
            )
            process = psutil.Process(child.pid)
            atomic(receipt, {**record, "spawn": [child.pid, process.create_time()]})
        except OSError:
            receipt.unlink(missing_ok=True)
            raise
        deadline = time.monotonic() + 10
        while True:
            try:
                client = await cls.open(settings, mode)
                if client.endpoint["boot"] != boot or not client.project_owned:
                    raise DshUnavailable("SDK 宿主启动归属未确认，未提交工作。")
                cls._owned[home] = client.identity
                break
            except DshUnavailable:
                if time.monotonic() >= deadline:
                    raise
                await asyncio.sleep(0.15)
        if cls.closing or epoch != cls._epoch:
            await asyncio.shield(cls._settle_host(home, client.identity))
            raise DshUnavailable("SDK 启动所属的运行周期已结束。")
        return client

    @staticmethod
    def _host_record_alive(home: Path, record: dict) -> bool:
        """核验 host.json 记录的进程是否仍是当前目录的 SDK 宿主，避免 PID 复用死锁。"""
        pid = record.get("pid")
        if type(pid) is not int or pid <= 0:
            return True
        try:
            proc = psutil.Process(pid)
            if not proc.is_running():
                return False
            created = record.get("create_time")
            if (
                isinstance(created, int | float)
                and abs(proc.create_time() - created) > 1.0
            ):
                return False
            argv = proc.cmdline()
            if not any(Path(arg).name == "dsh_sdk_host.py" for arg in argv):
                return False
            index = argv.index("--home")
            return Path(argv[index + 1]).resolve() == home
        except (psutil.NoSuchProcess, ValueError, IndexError, OSError):
            return False
        except psutil.AccessDenied:
            return True

    @classmethod
    async def ensure(cls, settings, mode, *, deadline=None):
        from zhenxun.services.lifecycle import lifecycle_kernel

        epoch = cls._epoch

        def closed():
            return (
                cls.closing
                or epoch != cls._epoch
                or lifecycle_kernel.shutdown_requested
            )

        async with cls._starting:
            if closed():
                raise DshUnavailable("Bot 正在关闭，未接纳新运行。")
            parameters = cls.credentials(settings)
            if mode != "chat":
                parameters.pop("vision_alias", None)
            try:
                client = await cls.open(settings, mode)
            except DshUnavailable:
                home = cls.home_for(settings)
                endpoint = home / "zhenxun-control" / "host.json"
                if endpoint.exists():
                    try:
                        record = json.loads(endpoint.read_text("utf8"))
                        if not isinstance(record, dict) or cls._host_record_alive(
                            home, record
                        ):
                            raise DshUnavailable(
                                "SDK 原宿主身份或连接待核验，未并行启动。"
                            )
                        endpoint.unlink(missing_ok=True)
                    except (OSError, KeyError, ValueError) as exc:
                        raise DshUnavailable(
                            "SDK 宿主记录不可读，未并行启动。"
                        ) from exc
                if closed():
                    raise DshUnavailable("Bot 正在关闭，未创建 SDK 宿主。")
                client = await cls._launch_host(settings, mode)
            status = await client.call("status")
            if cls.needs_restart(status):
                if not client.project_owned:
                    if client.legacy_process(status) is not None:
                        raise DshUnavailable(
                            "请在 DSH 设置的宿主操作中确认停止旧宿主一次。"
                        )
                    raise DshUnavailable(
                        "宿主不属于当前项目或缺少归属登记，不能自动替换。"
                    )
                if not cls.supports_drain(status):
                    raise DshUnavailable(
                        "旧 SDK 不支持安全交接；请确认任务结束后手动退出旧宿主一次。"
                    )
                process = psutil.Process(client.endpoint["pid"])
                if deadline is None:
                    deadline = time.monotonic() + 60
                while True:
                    if closed():
                        raise DshUnavailable("Bot 正在关闭，已停止 SDK 交接。")
                    result = await client.call(
                        "drain", {"expected_boot": client.endpoint["boot"]}
                    )
                    if result.get("stopping") is True:
                        break
                    if time.monotonic() >= deadline:
                        raise DshUnavailable("SDK 仍有活动任务，暂未交接；本轮未提交。")
                    await asyncio.sleep(0.5)
                try:
                    await asyncio.to_thread(process.wait, timeout=15)
                except psutil.TimeoutExpired as exc:
                    raise DshUnavailable("SDK 原宿主退出未确认，未并行启动。") from exc
                if closed():
                    raise DshUnavailable("Bot 正在关闭，未创建 SDK 宿主。")
                client = await cls._launch_host(settings, mode)
                if cls.needs_restart(await client.call("status")):
                    raise DshUnavailable("新宿主能力仍不兼容，已停止交接。")
            if client.project_owned:
                cls._owned[client.home] = client.identity
            if closed():
                raise DshUnavailable("Bot 正在关闭，未启动执行端。")
            if not client.project_owned:
                if (
                    type(status.get("safe_reuse")) is not int
                    or status["safe_reuse"] != 1
                ):
                    raise DshUnavailable(
                        "旧 SDK 无法核验执行配置；请确认空闲后手动退出一次。"
                    )
                digest = hashlib.sha256(parameters.pop("api_key").encode()).digest()
                parameters["credential_proof"] = hmac.digest(
                    digest, client.endpoint["boot"].encode(), "sha256"
                ).hex()
            started = await client.call(
                "start" if client.project_owned else "reuse", parameters, timeout=65
            )
            if closed():
                raise DshUnavailable("SDK 请求所属的运行周期已结束。")
            client.generation = started["workers"][mode]["generation"]
            return client

    @classmethod
    def _settle_host(cls, home, identity):
        """同一代宿主共享一次有界的退出核验。"""
        key = (home, identity)
        if task := cls._drains.get(key):
            return task
        from zhenxun.services.lifecycle.deadline import remaining_timeout

        async def drain(home, identity):
            client = await cls._open_home(home, "agent")
            if not client.project_owned or client.identity != identity:
                return "归属或代际已变，未操作"
            if not cls.supports_drain(await client.call("status")):
                return "旧协议，保留"
            process = psutil.Process(identity[1])
            result = await client.call("drain", {"expected_boot": identity[0]})
            if result.get("stopping") is not True:
                return "因忙保留"
            await asyncio.to_thread(process.wait, timeout=remaining_timeout(4))
            return "已退出"

        async def settle(home, identity):
            try:
                outcome = await asyncio.wait_for(
                    drain(home, identity), remaining_timeout(5)
                )
            except (Exception, RunInterrupted):
                outcome = "退出待核验"
            logger.info(f"SDK 宿主 {identity[0][:8]}：{outcome}", "ai_chat")

        task = cls._drains[key] = asyncio.create_task(settle(home, identity))
        return task

    @classmethod
    async def shutdown(cls):
        """封闭准入并排空所有归属当前项目的空闲 SDK 宿主。"""
        from zhenxun.services.lifecycle.deadline import remaining_timeout

        cls.begin_shutdown()
        if cls._launches:
            await asyncio.wait(
                tuple(cls._launches.values()), timeout=remaining_timeout(2)
            )
        cls._recover_owned_hosts()
        await asyncio.gather(
            *(
                asyncio.shield(cls._settle_host(h, i))
                for h, i in list(cls._owned.items())
            )
        )

    @staticmethod
    def supports_drain(status):
        """核对宿主的安全交接协议版本。"""
        version = status.get("safe_drain")
        return type(version) is int and version == 1

    @staticmethod
    def needs_restart(status):
        """核对当前宿主的连接协议版本。"""
        from .dsh_sdk_host import SDK_CONNECTION_REVISION

        return status.get("connection_revision") != SDK_CONNECTION_REVISION

    @classmethod
    async def status(cls, settings):
        from zhenxun.services.ai.llm.api import text_media_capabilities

        from .dsh_install import sdk_installer

        media = text_media_capabilities()
        result = {
            "transport": "sdk",
            "connected": False,
            "version": None,
            "native_ready": False,
            "standard_ready": False,
            "presets": {},
            "mapping_trusted": True,
            "login_state": "api-key",
            "capabilities": {
                "memory": True,
                "knowledge": True,
                "native_agent": True,
                "images": True,
                "image_input": "native",
                "media_to_text": media,
            },
            "retry_policy": {
                "scope": "run",
                "max_retries": 4,
                "max_attempts": 5,
                "delays": [2, 5, 10, 20],
            },
            "restart_required": False,
            "permission": settings.permission,
            "sandbox": await cls.sandbox(),
        }
        try:
            client = await cls.open(settings)
            data = await client.call("status")
            workers = data["workers"]
            target = (
                Path(sdk_installer.executable(settings.sdk_bin)).expanduser().resolve()
            )
            pending = [
                mode
                for mode, worker in workers.items()
                if worker.get("ready")
                and worker.get("runtime_identity")
                and (
                    Path(worker["runtime_identity"]) != target
                    or worker.get("runtime_changed")
                )
            ]
            host_changed = cls.needs_restart(data)
            restart_required = host_changed or bool(pending)
            result["capabilities"]["chat_tool_bridge"] = (
                "restart_required" if host_changed or "chat" in pending else "per_turn"
            )
            automatic = client.project_owned and cls.supports_drain(data)
            legacy = restart_required and client.legacy_process(data) is not None
            result.update(
                handoff_phase="waiting"
                if data.get("draining")
                else "automatic"
                if restart_required and automatic
                else "manual"
                if restart_required
                else "ready",
                connected=True,
                running_versions={
                    mode: worker.get("runtime_version")
                    for mode, worker in workers.items()
                    if worker.get("ready")
                },
                host_boot=data["boot"],
                project_owned=client.project_owned,
                legacy_stop_available=legacy,
                native_ready=workers.get("agent", {}).get("ready", False),
                standard_ready=workers.get("agent", {}).get("ready", False),
                presets={"chat": workers.get("chat", {}).get("ready", False)},
                version="SDK 协议 "
                + str(
                    workers.get("agent", workers.get("chat", {})).get("version")
                    or "待启动"
                ),
                reason="本项目宿主：退出时空闲则关闭，仍忙则保留。"
                if client.project_owned
                else "外部或旧版宿主：不随本项目关闭。",
                restart_required=restart_required,
                worker_pending=[] if host_changed else pending,
                worker_permission=workers.get("agent", {}).get("permission"),
                permission_pending=bool(
                    workers.get("agent", {}).get("ready")
                    and workers["agent"].get("permission") != settings.permission
                ),
                restart_reason=(
                    (
                        "、".join(
                            "普通聊天" if m == "chat" else "共享 Agent" for m in pending
                        )
                        + "仍在使用原程序，空闲后下次连接自动切换。"
                        if automatic and pending and not host_changed
                        else "下次运行将在空闲时自动更新 SDK 宿主。"
                        if automatic
                        else "本项目旧宿主：请在宿主操作中确认停止，下次使用自动启动。"
                        if legacy
                        else "无法自动交接，请在宿主所属实例确认任务并停止。"
                    )
                    if restart_required
                    else ""
                ),
            )
        except (DshUnavailable, RunInterrupted) as exc:
            result["reason"] = str(exc)
        return result

    @classmethod
    async def sandbox(cls) -> dict:
        """探测 Linux 上 SDK 沙箱能否运行，只认 bubblewrap，可用结果缓存五分钟

        返回:
            dict: available 是否可用，runner 选中的执行器，detail 不可用原因
        """
        if sys.platform != "linux":
            return {
                "available": None,
                "runner": None,
                "detail": "当前平台未验证 SDK 命令沙箱",
            }
        if (
            cls._sandbox
            and cls._sandbox[1]["available"]
            and time.monotonic() - cls._sandbox[0] < 300
        ):
            return cls._sandbox[1]

        def probe() -> dict:
            if not (bwrap := shutil.which("bwrap")):
                return {
                    "available": False,
                    "runner": None,
                    "detail": "未安装 bubblewrap",
                }
            try:
                done = subprocess.run(
                    [bwrap, *BWRAP_PROBE], capture_output=True, text=True, timeout=5
                )
            except (OSError, subprocess.TimeoutExpired):
                return {
                    "available": False,
                    "runner": None,
                    "detail": "bubblewrap 探测失败",
                }
            if done.returncode == 0:
                return {"available": True, "runner": "bwrap", "detail": ""}
            error = (done.stderr.strip().splitlines() or ["未知错误"])[-1][:160]
            return {
                "available": False,
                "runner": None,
                "detail": f"bubblewrap 无法创建命名空间：{error}",
            }

        result = await asyncio.to_thread(probe)
        previous = cls._sandbox[1] if cls._sandbox else None
        cls._sandbox = (time.monotonic(), result)
        if not result["available"] and (previous or {}).get("available", True):
            logger.warning(f"DSH 沙箱不可用：{result['detail']}。{SANDBOX_HINT}")
        return result

    async def rpc(self, method, args=None):
        args = args or {}
        if method == "session/list":
            return await self.call("control", {"method": "list"})
        if method == "session/state":
            return await self.call("control", {"method": "state", "args": args})
        raise DshUnavailable("当前 SDK 不提供此桌面接口，未当作普通 prompt 执行。")

    @classmethod
    async def start_turn(cls, context, binding, settings, approve, ask):
        from .dsh import ROTATE_QUARANTINES, DshRuntime, _Turn
        from .dsh_control import DshControl, Foreground

        home = str(cls.home_for(settings))
        if binding.get("sdk_home") not in {None, home}:
            raise DshUnavailable("SDK 数据目录已变化，未操作原会话。")
        agent = binding["mode"] == "agent"
        client = await cls.ensure(
            settings, binding["mode"], deadline=context.run.budget.get("deadline")
        )
        DshControl.verify_home(binding, client)
        turn = _Turn(context, binding, client, approve, ask)
        turn.proof = {"transport": "sdk", "contract": 1}
        state = await client.rpc("session/state", {"sessionId": binding["remote_id"]})
        activity = Foreground.read("sdk", state)
        if activity is Foreground.BUSY:
            raise DshUnavailable("此 SDK 会话仍在运行，请等待或显式停止。")
        reason = None
        quarantine = binding.get("quarantined")
        if not agent and quarantine in ROTATE_QUARANTINES:
            reason = quarantine

        def check_history(history, expected):
            if history == "unsupported":
                raise DshUnavailable(
                    "当前 SDK 不支持此会话格式，已保留原绑定。请切回兼容版本后重试。"
                )
            if history == "migration-required":
                raise DshUnavailable(
                    "SDK 会话需要迁移，已保留原绑定。请使用兼容版本完成迁移后重试。"
                )
            if history not in (expected, "missing", "unreadable"):
                raise DshUnavailable("SDK 未确认历史状态，已保留原绑定。")

        if not reason and binding["created"]:
            receipt = await client.call(
                "resume",
                {
                    "session_id": binding["remote_id"],
                    "search": context.state.get("_dsh_search_source") == "native",
                    "unloaded": activity is Foreground.UNLOADED,
                },
            )
            if (
                not isinstance(receipt, dict)
                or receipt.get("session_id") != binding["remote_id"]
            ):
                raise DshUnavailable("SDK 返回的会话恢复信息不匹配，未继续执行。")
            history = receipt.get("history")
            check_history(history, "ready")
            if history != "ready":
                reason = history
        elif activity is Foreground.UNLOADED:
            history_state = await client.call(
                "control",
                {
                    "method": "historyState",
                    "args": {"sessionId": binding["remote_id"]},
                },
            )
            if (
                not isinstance(history_state, dict)
                or history_state.get("sessionId") != binding["remote_id"]
            ):
                raise DshUnavailable("SDK 历史状态回执不匹配，已保留原绑定。")
            history = history_state.get("history")
            check_history(history, "readable")
            if not reason and history != "missing":
                reason = "partial_create"
        elif not reason:
            reason = "partial_create"
        if reason:
            if binding["created"] and not binding.get("sdk_home"):
                raise DshUnavailable("无法确认原 SDK 数据目录，未自动更换。")
            await DshBindings.replace(binding, reason)
            context.run.operations.setdefault("dsh", {})["recovered"] = reason
        elif activity is Foreground.IDLE:
            turn.note_pressure(state.get("pressure"))
        if not reason and (
            binding.get("inflight") or binding.get("unresolved_run") or quarantine
        ):
            await turn.update_binding(
                inflight=None, unresolved_run=None, quarantined=None
            )
        changes = {}
        if agent and binding["created"]:
            preset = await cls.align_permission(client, binding, settings)
            changes["remote_permission"] = preset
            if binding.get("inherited") and preset in PRESET_PERMISSIONS:
                changes["permission"] = PRESET_PERMISSIONS[preset]
        if agent and not binding.get("inherited"):
            changes["permission"] = settings.permission
        await turn.update_binding(
            sdk_home=home,
            home_identity=DshControl.home_identity(client),
            quarantined=None,
            inflight=turn.inflight(),
            **changes,
        )
        client.context = context
        client.run_id = context.run.run_id
        DshRuntime._turns[context.run.run_id] = turn
        return turn

    @staticmethod
    async def align_permission(client, binding, settings) -> str | None:
        """真寻创建的 Agent 会话按真寻权限设置切换权限预设，接入的已有会话只读取

        参数:
            client: SDK 连接
            binding: 绑定视图
            settings: DSH 设置

        返回:
            str | None: 会话当前的权限预设
        """
        params = {"session_id": binding["remote_id"]}
        if not binding.get("inherited"):
            params["preset"] = PERMISSION_PRESETS[settings.permission]
        result = await client.call("permission", params)
        preset = result.get("preset") if isinstance(result, dict) else None
        if "preset" in params and preset != params["preset"]:
            raise DshUnavailable("SDK 未确认 Agent 权限切换，未提交问题。")
        return preset

    async def prompt(self, turn, content):
        from .dsh import DshRuntime
        from .dsh_tools import bridge_lease

        if any(block.get("type") not in {"text", "image"} for block in content):
            raise DshUnavailable("SDK 不支持本次输入的附件类型。")
        ids = {"run_id": self.run_id, "session_id": turn.binding["remote_id"]}
        reservation = await self.call("reserve", ids)
        if not isinstance(reservation, dict) or reservation.get("reserved") is not True:
            raise DshUnavailable("SDK 未接纳本轮输入。")
        await turn.mark_submission("unknown")
        receipt = await self.call(
            "prompt",
            {
                "run_id": self.run_id,
                "session_id": turn.binding["remote_id"],
                "inherited": turn.binding["created"],
                "content": content,
                "bridge": bridge_lease(turn),
                "model": turn.binding.get("model")
                if not turn.binding.get("created") and not turn.binding.get("inherited")
                else None,
            },
        )
        if isinstance(receipt, dict) and receipt == {
            **ids,
            "submission": "not_submitted",
        }:
            await turn.mark_submission("not_submitted")
            raise DshUnavailable("SDK 本轮提交窗口已关闭，未发送输入。")
        if (
            not isinstance(receipt, dict)
            or receipt.get("session_id") != turn.binding["remote_id"]
            or receipt.get("run_id") != self.run_id
            or not isinstance(receipt.get("message_id"), str)
            or not receipt["message_id"]
        ):
            raise RunInterrupted("未能确认 SDK 是否已收到输入，为避免重复执行未重发")
        self.message_id = receipt["message_id"]
        await turn.mark_submission("accepted")
        if not turn.binding["created"]:
            await turn.update_binding(created=True)
        cursor = receipt["cursor"]
        answered = set()
        while True:
            batch = await self.call(
                "poll", {"run_id": self.run_id, "cursor": cursor}, timeout=20
            )
            cursor = batch["cursor"]
            await turn.verify_authorization()
            for question in batch["questions"]:
                if question["id"] in answered:
                    continue
                answered.add(question["id"])
                task = asyncio.create_task(self.answer(turn, question))
                turn.pending.add(task)
            for task in list(turn.pending):
                if task.done():
                    turn.pending.remove(task)
                    task.result()
            for envelope in batch["events"]:
                params = envelope["params"]
                if (
                    envelope["method"] != "session.event"
                    or params.get("sessionId") != turn.binding["remote_id"]
                ):
                    continue
                event = params.get("event") or {}
                outcome = DshRuntime.consume(turn, event, message_id=self.message_id)
                if outcome is not None:
                    return turn.finish(outcome)

    async def answer(self, turn, question):
        from zhenxun.services.ai.utils.runtime import PermissionUtils

        PermissionUtils.ensure_current(turn.context)
        params = question["params"]
        if question["method"] == "approval/request":
            allowed = await turn.approve(
                str(params.get("toolName", "")), str(params.get("reason", ""))
            )
            result = {"outcome": "allowed-once" if allowed else "rejected"}
        else:
            result = {
                "answers": await turn.answer_questions(params.get("questions") or [])
            }
        PermissionUtils.ensure_current(turn.context)
        await self.call(
            "answer", {"run_id": self.run_id, "id": question["id"], "answer": result}
        )

    async def stop(self, session_id, request_id, *, force_cancel: bool = False):
        del request_id, force_cancel
        if self.message_id is None and self.run_id:
            stopped = await self.call(
                "stop_run", {"run_id": self.run_id, "session_id": session_id}
            )
            if isinstance(stopped, dict) and stopped.get("state") in {
                "foreground_confirmed",
                "target_removed",
                "confirmed",
            }:
                return stopped["state"]
            return "unknown"
        state = await self.call(
            "control",
            {
                "method": "cancel",
                "args": {"sessionId": session_id, "messageId": self.message_id},
            },
        )
        if state.get("confirmed") is not True:
            return "unknown"
        return (
            "target_removed"
            if state.get("reason") == "another_activity"
            else "confirmed"
        )

    async def close(self):
        if self.closed:
            return
        self.closed = True
        if self.run_id:
            with contextlib.suppress(Exception):
                await self.call(
                    "detach",
                    {
                        "run_id": self.run_id,
                        "outcome": self.context.run.outcome or "unknown",
                    },
                    timeout=3,
                )
