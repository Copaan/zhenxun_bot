"""独立 SDK stdio 宿主；不导入 Bot，不随转发客户端退出。"""

import argparse
import asyncio
from collections import deque
import contextlib
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import time
import uuid

import httpx
import psutil
import yaml

LIMIT = 8 * 1024 * 1024
SDK_API_BASE = "https://api.deepseek.com/anthropic"
SDK_CONNECTION_REVISION = 33
# 两次流式调用共享守卫的 90 秒预算，外层逐级留出回执时间。
PROBE_CONTROL_TIMEOUT = 95
VISION_ALIAS = "deepseek-v4-flash-vision-exp"


class RpcRejected(ValueError):
    """SDK 对匹配的 JSON-RPC 请求返回了明确错误。"""


def _file_stamp(path: Path):
    """记录启动文件身份，识别同路径重装和就地更新。"""
    try:
        info = path.stat()
        return info.st_ino, info.st_size, info.st_mtime_ns
    except OSError:
        return None


def _runtime_version(binary: Path) -> str | None:
    """只识别控制进程实际所在的官方运行时包，不执行用户提供的版本命令。"""
    if binary.parent.parent.name != "deepseek_harness_runtime":
        return None
    try:
        packages = binary.parent.parent.parent.glob(
            "deepseek_harness_runtime_bin-*.dist-info"
        )
        versions = [
            p.name.removeprefix("deepseek_harness_runtime_bin-").removesuffix(
                ".dist-info"
            )
            for p in packages
            if (p / "METADATA").is_file()
        ]
    except OSError:
        return None
    return versions[0] if len(versions) == 1 else None


SHELL_TIMEOUT = {"timeoutMs": 300_000, "maxTimeoutMs": 1_800_000}


def sdk_foreground(state) -> str:
    """读取 SDK 前台状态；未加载不等于空闲或历史丢失。"""
    if not isinstance(state, dict) or any(
        type(state.get(key)) is not bool for key in ("loaded", "running")
    ):
        raise ValueError("SDK 未提供有效的加载或运行状态。")
    pending = state.get("pendingInput", [])
    queue = state.get("queue", [] if not state["loaded"] else None)
    if not isinstance(queue, list) or not isinstance(pending, list):
        raise ValueError("SDK 未提供有效的队列状态。")
    busy = bool(state["running"] or queue or pending)
    if not state["loaded"]:
        if busy or state.get("confirmed") is not False:
            raise ValueError("SDK 前台状态不一致。")
        return "unloaded"
    return "busy" if busy else "idle"


def private_directory(path: Path) -> None:
    """仅保护本集成的凭据目录，不调整用户工作目录或系统权限。"""
    path.mkdir(parents=True, exist_ok=True)
    if os.name == "nt":
        user = psutil.Process().username()
        subprocess.run(
            [
                "icacls",
                str(path),
                "/inheritance:r",
                "/grant:r",
                f"{user}:(OI)(CI)F",
                "*S-1-5-18:(OI)(CI)F",
                "/remove:g",
                "*S-1-1-0",
                "*S-1-5-11",
                "*S-1-5-32-545",
            ],
            check=True,
            capture_output=True,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
    else:
        path.chmod(0o700)


def atomic(path: Path, value: dict) -> None:
    """原子保存无模型密钥的宿主状态。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + "." + uuid.uuid4().hex)
    descriptor = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf8") as stream:
        json.dump(value, stream, ensure_ascii=False)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temp, path)


class SessionFeed:
    """暂存指定运行的 SDK 会话事件，游标仅在本订阅内有效。"""

    def __init__(self, run_id):
        self.run_id = run_id
        self.events = deque(maxlen=4000)
        self.sequence = 0
        self.changed = asyncio.Event()
        self.expiry = None

    def publish(self, method, params):
        self.sequence += 1
        self.events.append(
            {"sequence": self.sequence, "method": method, "params": params}
        )
        self.changed.set()


def same_birth(process: psutil.Process, created) -> bool:
    """按创建时间核对进程身份，容忍系统时钟校准带来的一秒内偏差"""
    return isinstance(created, int | float) and (
        abs(process.create_time() - created) <= 1
    )


RECEIPT_KEEP = 200
"""已结束运行的转发收据保留条数"""


class Worker:
    def __init__(self, home: Path, mode: str, permission: str = "sandbox"):
        self.home, self.mode = home, mode
        self.generation = uuid.uuid4().hex
        self.permission = permission if mode == "agent" else "sandbox"
        self.process = None
        self.tasks = set()
        self.pending = {}
        self.reservations = {}
        self.probing = False
        self.questions = {}
        self.feeds = {}
        self.lock = asyncio.Lock()
        receipt_path = home / "forwarding-receipts.json"
        previous = (
            json.loads(receipt_path.read_text(encoding="utf8"))
            if receipt_path.exists()
            else {"runs": []}
        )
        if not isinstance(previous, dict) or not isinstance(previous.get("runs"), list):
            raise ValueError("SDK 转发收据损坏，不能当作空记录。")
        # 新执行端进程中没有旧桥接，载入时清除遗留的待清理标记。
        self.runs = {
            row["run_id"]: {
                **{k: v for k, v in row.items() if k != "bridge_pending"},
                "attached": False,
            }
            for row in previous["runs"]
        }
        self.children = {}
        self.loaded = set()
        self.control_token = secrets.token_urlsafe(32)
        self.control_port = None
        self.control_identity = None
        self.version = None
        self.runtime_identity = None
        self.runtime_files = {}
        self.runtime_version = None
        self.transport_closed = False
        self.credential_hash = None
        self.defaults = None
        self.api_base = None
        self.vision_alias = False
        self._http: httpx.AsyncClient | None = None

    def runtime_changed(self):
        """判断启动器或其实际运行时是否已被替换。"""
        return any(
            _file_stamp(path) != stamp for path, stamp in self.runtime_files.items()
        )

    def outdated(self, params, permission):
        """权限、运行文件、接口地址或凭据变化后，工具组合需要重新启动

        参数:
            params: 本次启动参数
            permission: 本次权限模式

        返回:
            bool: 是否需要重新启动
        """
        target_api_base = params.get("api_base") or SDK_API_BASE
        return (
            (self.mode == "agent" and self.permission != permission)
            or self.runtime_identity not in {None, str(Path(params["bin"]).resolve())}
            or self.runtime_changed()
            or self.api_base not in {None, target_api_base}
            or self.vision_alias != bool(params.get("vision_alias"))
            or self.credential_hash
            not in {None, hashlib.sha256(params["api_key"].encode()).hexdigest()}
        )

    def control_exited(self):
        """核验启动进程和已绑定的控制进程都已退出。"""
        if (
            not self.process
            or self.process.returncode is None
            or not self.control_identity
        ):
            return False
        pid, created = self.control_identity
        try:
            if same_birth(psutil.Process(pid), created):
                return False
        except psutil.NoSuchProcess:
            pass
        except psutil.Error:
            return False
        return True

    def exited_cleanly(self):
        """判断退出的聊天执行端能否在不重放旧运行的情况下替换。"""
        # 原生 Agent 可派生脱离控制通道的作业，异常退出无法证明它们已停止。
        return (
            self.mode == "chat"
            and self.control_exited()
            and not self.questions
            and not any(row.get("attached") for row in self.runs.values())
        )

    async def idle(self):
        """核验本地转发、审批、远端队列与全部后台作业。"""
        now = time.monotonic()
        self.reservations = {k: v for k, v in self.reservations.items() if v > now}
        if self.process is not None and self.process.returncode is not None:
            return self.exited_cleanly()
        if (
            self.probing
            or self.reservations
            or self.questions
            or any(
                r.get("attached") or r.get("bridge_pending") for r in self.runs.values()
            )
        ):
            return False
        if self.process is None:
            return True
        if self.transport_closed:
            return False
        return (await self.control("workerIdle")).get("idle") is True

    def _ensure_http(self) -> httpx.AsyncClient:
        if self._http is None or self._http.is_closed:
            self._http = httpx.AsyncClient(
                timeout=10, trust_env=False, follow_redirects=False
            )
        return self._http

    async def control(self, method, args=None):
        if self.process is None or self.process.returncode is not None:
            raise ValueError("SDK 进程已退出；不会重放原输入。")
        if self.control_identity:
            try:
                process = psutil.Process(self.control_identity[0])
                if not same_birth(process, self.control_identity[1]):
                    raise ValueError("SDK 控制进程已变化。")
            except psutil.Error as error:
                raise ValueError("SDK 控制进程已退出。") from error
        readonly = method in {
            "state",
            "list",
            "describe",
            "historyState",
            "workerIdle",
            "capabilities",
            "inspect",
        }
        client = self._ensure_http()
        response = None
        for attempt in range(2 if readonly else 1):
            try:
                response = await client.post(
                    f"http://127.0.0.1:{self.control_port}/control",
                    headers={"Authorization": "Bearer " + self.control_token},
                    json={"method": method, "args": args or {}},
                    timeout=PROBE_CONTROL_TIMEOUT if method == "probeModel" else 10,
                )
                break
            except httpx.TransportError as exc:
                if attempt == 0 and readonly:
                    await asyncio.sleep(0.15)
                    continue
                raise ValueError(f"SDK 控制通道未响应（{method}）。") from exc
        assert response is not None
        if response.status_code != 200:
            detail = {}
            with contextlib.suppress(ValueError):
                detail = response.json()
            raw = str(detail.get("error") or "")
            mapped = {
                "Callback unavailable": (
                    "SDK 守卫无法连回真寻本机回调端口，请检查本机回环连接。"
                ),
                "Invalid callback challenge": "SDK 守卫回调校验参数无效。",
                "Invalid callback receipt": "SDK 守卫未收到有效本机回执。",
                "Session not idle": (
                    "SDK 会话正在执行或未空闲，请等待本轮结束后再试。"
                ),
                "Session is running": "SDK 会话正在执行中，无法修改设置。",
                "Session not found": "SDK 会话不存在，请刷新列表。",
                "Session changed": "SDK 会话在读取期间已变化，请刷新重试。",
                "Another session is being restored": (
                    "SDK 正在恢复其他会话，请稍后重试。"
                ),
                "Missing model selection": "SDK 缺少有效的模型选择。",
                "fetch failed": (
                    "SDK 守卫无法连回真寻本机回调端口，请检查本机回环连接。"
                ),
                "The operation was aborted due to timeout": (
                    "SDK 守卫连接真寻本机回调超时，请检查本机回环连接。"
                ),
            }.get(raw)
            reason = raw.splitlines()[0][:160] if raw else ""
            status = response.status_code
            raise ValueError(
                mapped
                or (
                    f"SDK 控制操作 {method} 未完成：{reason}"
                    if reason
                    else f"SDK 控制操作 {method} 未完成（HTTP {status}）。"
                )
            )
        return response.json()["result"]

    def _stale_control_alive(self, root: Path, previous: dict) -> bool:
        """核验残留 control.json 中的进程是否仍属于当前 SDK 目录，防止 PID 复用死锁。"""
        pid = previous.get("pid")
        if type(pid) is not int or pid <= 0:
            return True
        try:
            proc = psutil.Process(pid)
            if not proc.is_running():
                return False
            home = self.home.resolve()
            patch = (root / "profile.patch.yml").resolve()
            for candidate in (proc, proc.parent()):
                if candidate is None:
                    continue
                with contextlib.suppress(psutil.Error, OSError):
                    if Path(candidate.cwd()).resolve() == home:
                        return True
                with contextlib.suppress(psutil.Error, OSError):
                    for arg in candidate.cmdline():
                        if arg and (
                            "dsh_sdk_guard.mjs" in arg or Path(arg).resolve() == patch
                        ):
                            return True
            return False
        except psutil.NoSuchProcess:
            return False
        except psutil.AccessDenied:
            return True

    async def launch(self, params):
        """启动独立工具组合，握手和控制契约通过后才允许提交输入。"""
        executable = Path(params["bin"]).resolve(strict=True)
        if self.process and self.process.returncode is None:
            if self.transport_closed:
                raise ValueError("SDK 通道已关闭，请核验后显式停止宿主。")
            if self.defaults != (params["model"], params.get("thinking") or ""):
                await self.initialize(params)
            return
        if self.process is not None:
            # 控制进程已结束的执行端由宿主整体替换，到这里说明控制进程仍在。
            raise ValueError("原 SDK 控制进程仍在运行，未启动替代进程。")
        self.home.mkdir(parents=True, exist_ok=True)
        root = self.home / "zhenxun-control"
        root.mkdir(exist_ok=True)
        endpoint_file = root / "control.json"
        if endpoint_file.exists():
            try:
                previous = json.loads(endpoint_file.read_text("utf8"))
            except (OSError, ValueError):
                previous = None
            if isinstance(previous, dict) and self._stale_control_alive(root, previous):
                raise ValueError("原 SDK 控制进程仍在或身份待核验，未启动替代进程。")
            endpoint_file.unlink(missing_ok=True)
        if any(r.get("bridge_pending") for r in self.runs.values()):
            for row in self.runs.values():
                row.pop("bridge_pending", None)
            self.save_receipts()
        patch = [
            {
                "insert": [
                    {
                        "id": "zhenxun-sdk-control",
                        "name": str(Path(__file__).with_name("dsh_sdk_guard.mjs")),
                        "config": {"root": str(root), "mode": self.mode},
                    }
                ]
            },
            {"id": "bash-sandbox", "config": SHELL_TIMEOUT},
            {"id": "pwsh-sandbox", "config": SHELL_TIMEOUT},
        ]
        self.vision_alias = bool(params.get("vision_alias"))
        if self.vision_alias:
            # SDK 对目录外名称只发占位文本。显式目录会替换默认项，保留两款内置模型。
            models = [
                {
                    "id": "deepseek-flash",
                    "contextWindow": 1_048_576,
                    "inputModalities": ["text", "image"],
                    "systemPromptUpdate": "in-history",
                    "toolUpdate": "addition-only",
                },
                {"id": "deepseek-v4-pro", "contextWindow": 1_048_576},
                {"id": VISION_ALIAS, "inputModalities": ["text", "image"]},
            ]
            patch.append({"id": "llm-deepseek", "config": {"models": models}})
        patch_path = root / "profile.patch.yml"
        patch_path.write_text(
            yaml.safe_dump(patch, allow_unicode=True), encoding="utf8"
        )
        api_base = params.get("api_base") or SDK_API_BASE
        env = {
            **os.environ,
            "DSH_HOME": str(self.home),
            "DEEPSEEK_API_KEY": params["api_key"],
            "DEEPSEEK_BASE_URL": api_base,
            "ZHENXUN_SDK_CONTROL_TOKEN": self.control_token,
            "DSH_PERMISSION_MODE": "danger-full-access"
            if self.permission == "full"
            else "workspace-write",
        }
        command = [str(executable), "--profile", "sdk", "--patch", str(patch_path)]
        if executable.suffix == ".py":
            command.insert(0, sys.executable)
        self.runtime_files = {executable: _file_stamp(executable)}
        self.process = await asyncio.create_subprocess_exec(
            *command,
            cwd=self.home,
            env=env,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            limit=LIMIT,
        )
        self.runtime_identity = str(executable)
        self.api_base = api_base
        self.credential_hash = hashlib.sha256(params["api_key"].encode()).hexdigest()
        self.tasks = {
            asyncio.create_task(self.read()),
            asyncio.create_task(self.drain_stderr()),
        }
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if self.process.returncode is not None:
                    raise ValueError("SDK 启动失败。")
                try:
                    endpoint = json.loads(
                        (root / "control.json").read_text(encoding="utf8")
                    )
                    owned = {
                        self.process.pid,
                        *(
                            p.pid
                            for p in psutil.Process(self.process.pid).children(
                                recursive=True
                            )
                        ),
                    }
                    if endpoint["pid"] in owned and endpoint["contract"] == 1:
                        runtime = psutil.Process(endpoint["pid"])
                        with contextlib.suppress(psutil.Error, OSError):
                            binary = Path(runtime.exe())
                            self.runtime_files.setdefault(binary, _file_stamp(binary))
                            self.runtime_version = _runtime_version(binary)
                        self.control_port = int(endpoint["port"])
                        self.control_identity = (
                            endpoint["pid"],
                            runtime.create_time(),
                        )
                        break
                except (OSError, ValueError, KeyError, psutil.Error):
                    pass
                await asyncio.sleep(0.1)
            if self.control_port is None:
                raise ValueError("当前 SDK 未提供所需控制契约，未发送模型请求。")
            capabilities = await self.control("capabilities")
            if (
                capabilities.get("contract") != 1
                or not capabilities.get("preserveSelection")
                or (self.mode == "chat" and not capabilities.get("toolsRestricted"))
            ):
                raise ValueError("SDK 会话或权限能力不满足要求。")
            await self.initialize(params)
        except BaseException:
            await self.close()
            raise

    async def initialize(self, params, *, temporary=False):
        """更新新会话的默认路由，已有会话保留各自的持久化选择。"""
        info = await self.rpc(
            "initialize",
            {
                "cwd": str(self.home / "workspace"),
                "provider": "deepseek-official",
                "model": params["model"],
                **(
                    {"reasoningEffort": params["thinking"]}
                    if params.get("thinking")
                    else {}
                ),
                "approvalRequests": True,
                "capabilities": {"userQuestions": True},
            },
        )
        if info.get("serverInfo", {}).get("name") != "deepseek-harness-sdk-runtime":
            raise ValueError("SDK 握手身份不匹配。")
        self.version = info["serverInfo"]["version"]
        if not temporary:
            self.defaults = (params["model"], params.get("thinking") or "")

    async def history_state(self, args):
        """核验按会话标识返回的持久历史状态。"""
        state = await self.control("historyState", args)
        if (
            not isinstance(state, dict)
            or state.get("sessionId") != args["sessionId"]
            or state.get("history")
            not in (
                "readable",
                "missing",
                "unreadable",
                "unsupported",
                "migration-required",
            )
        ):
            raise ValueError("SDK 历史状态回执无效，未更换会话。")
        return state

    async def resume_session(self, args, enabled_models=None):
        """在本 Worker 的串行恢复窗口内，让 SDK 按原生投影恢复模型。"""
        try:
            detail = await self.control("describe", args)
        except ValueError:
            state = await self.history_state(args)
            if state["history"] != "readable":
                return state
            raise
        if isinstance(detail, dict) and detail.get("format") == "migration-required":
            return {"history": "migration-required"}
        if (
            not isinstance(detail, dict)
            or detail.get("remote_id") != args["sessionId"]
            or detail.get("detail_readable") is not True
            or type(detail.get("loaded")) is not bool
        ):
            raise ValueError("SDK 会话详情回执无效，未恢复会话。")
        model = detail.get("model") or {}
        route = (model.get("model"), model.get("reasoningEffort") or "")
        defaults = self.defaults
        if route[0] and model.get("provider") != "deepseek-official":
            raise ValueError("该 SDK 不能保留原服务商选择，未恢复会话。")
        if (
            not route[0]
            or detail.get("loaded")
            or route == defaults
            or (enabled_models is not None and route[0] not in enabled_models)
        ):
            await self.rpc("session/resume", args)
        else:
            if not defaults:
                raise ValueError("无法在该 SDK 保留原模型选择，未恢复会话。")
            await self.control("restoreBegin", args)
            try:
                await self.initialize(
                    {"model": route[0], "thinking": route[1]}, temporary=True
                )
                await self.rpc("session/resume", args)
            finally:
                restore_error = None
                try:
                    await self.initialize(
                        {"model": defaults[0], "thinking": defaults[1]}
                    )
                except BaseException as exc:
                    restore_error = exc
                    self.transport_closed = True
                try:
                    await self.control("restoreEnd", args)
                except BaseException as exc:
                    self.transport_closed = True
                    if restore_error is None:
                        restore_error = exc
                if restore_error is not None:
                    raise restore_error
        return {"history": "ready"}

    async def align_model(self, args, enabled_models):
        """在恢复锁内核验实际选择，仅当原模型不再启用时应用当前默认值。"""
        state = await self.control("state", args)
        if sdk_foreground(state) != "idle":
            raise ValueError("SDK 会话未就绪，未切换模型或提交问题。")
        model = state.get("model") or {}
        if model.get("provider") != "deepseek-official" or not model.get("model"):
            raise ValueError("无法确认 SDK 当前模型，未提交问题。")
        if model["model"] in enabled_models:
            return model
        if not self.defaults or self.defaults[0] not in enabled_models:
            raise ValueError("SDK 默认模型已变化或未启用，请重新选择。")
        name, thinking = self.defaults
        target = {"provider": model["provider"], "model": name}
        if thinking:
            target["reasoningEffort"] = thinking
        await self.control("prepare", {**args, "model": target})
        confirmed = await self.control("state", args)
        if sdk_foreground(confirmed) != "idle" or confirmed.get("model") != target:
            raise ValueError("SDK 模型切换回读不一致，未提交问题。")
        return target

    async def drain_stderr(self):
        # 运行时可能输出用户提示或凭据，宿主不持久化原始诊断。
        while await self.process.stderr.read(8192):
            pass

    async def send(self, value):
        if (
            not self.process
            or self.process.returncode is not None
            or self.transport_closed
        ):
            raise ValueError("SDK 已断开。")
        self.process.stdin.write(
            (json.dumps(value, ensure_ascii=False) + "\n").encode()
        )
        await self.process.stdin.drain()

    async def rpc(self, method, params):
        ident = uuid.uuid4().hex
        future = asyncio.get_running_loop().create_future()
        self.pending[ident] = future
        try:
            await self.send(
                {"jsonrpc": "2.0", "id": ident, "method": method, "params": params}
            )
            return await asyncio.wait_for(future, 30)
        except RpcRejected as exc:
            exc.rpc_method = method
            raise
        finally:
            self.pending.pop(ident, None)

    async def read(self):
        try:
            while line := await self.process.stdout.readline():
                try:
                    value = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(value, dict):
                    continue
                if not value.get("method"):
                    future = self.pending.get(value.get("id"))
                    if future and not future.done():
                        if "error" in value:
                            future.set_exception(
                                RpcRejected("SDK 拒绝请求；未自动重复提交。")
                            )
                        else:
                            future.set_result(value.get("result") or {})
                    continue
                method, params = value["method"], value.get("params") or {}
                if "id" in value:
                    task = asyncio.create_task(self.question(value))
                    self.tasks.add(task)
                    task.add_done_callback(self.tasks.discard)
                    continue
                if method == "subagent.started":
                    self.children[params.get("childSessionId")] = params.get(
                        "parentSessionId"
                    )
                if method == "user-question.cancelled":
                    for request in self.questions.values():
                        if request["params"].get("requestId") == params.get(
                            "requestId"
                        ):
                            request["answer"].cancel()
                if method == "session.event" and (
                    feed := self.feeds.get(params.get("sessionId"))
                ):
                    feed.publish(method, params)
        except (OSError, ValueError, asyncio.LimitOverrunError):
            pass
        finally:
            self.transport_closed = True
            for future in self.pending.values():
                if not future.done():
                    future.set_exception(ValueError("SDK 通信中断，执行结果待核验。"))
            for feed in self.feeds.values():
                feed.changed.set()

    async def question(self, value):
        ident = str(value["id"])
        params, method = value.get("params") or {}, value["method"]
        session = params.get("sessionId")
        visited = set()
        while session in self.children and session not in visited:
            visited.add(session)
            session = self.children[session]
        run = next(
            (
                r
                for r in self.runs.values()
                if r["session_id"] == session
                and r.get("attached")
                and r.get("expires", 0) > time.time()
            ),
            None,
        )
        answer = asyncio.get_running_loop().create_future()
        self.questions[ident] = {
            "params": params,
            "method": method,
            "answer": answer,
            "run_id": run["run_id"] if run else None,
        }
        if feed := self.feeds.get(session):
            feed.changed.set()
        try:
            if not run or method not in {"approval/request", "user-question/ask"}:
                raise ValueError("No active recipient")
            response = await asyncio.wait_for(answer, 1800)
            await self.send({"jsonrpc": "2.0", "id": value["id"], "result": response})
        except (ValueError, asyncio.TimeoutError, asyncio.CancelledError):
            with contextlib.suppress(Exception):
                await self.send(
                    {
                        "jsonrpc": "2.0",
                        "id": value["id"],
                        **(
                            {"result": {"outcome": "rejected"}}
                            if method == "approval/request"
                            else {
                                "error": {
                                    "code": -32000,
                                    "message": "Question recipient unavailable",
                                }
                            }
                        ),
                    }
                )
        finally:
            self.questions.pop(ident, None)

    async def prompt(self, params):
        async with self.lock:
            run_id = params["run_id"]
            bridge = params.get("bridge") or {}
            signature = hashlib.sha256(
                json.dumps(
                    {
                        "search": bridge.get("searchMode", "off"),
                        "session_id": params["session_id"],
                        "content": params["content"],
                        "model": params.get("model"),
                    },
                    sort_keys=True,
                ).encode()
            ).hexdigest()
            if run_id in self.runs:
                if self.runs[run_id].get("signature") not in {None, signature}:
                    raise ValueError("同一运行标识不能提交不同输入。")
                return self.runs[run_id]
            session_id = params["session_id"]
            state = await self.control("state", {"sessionId": session_id})
            if sdk_foreground(state) == "busy":
                raise ValueError("SDK 会话仍有任务；不会追加或重放输入。")
            if self.mode == "chat":
                await self.control(
                    "chatSearch",
                    {
                        "sessionId": session_id,
                        "enabled": bridge.get("searchMode") == "native",
                    },
                )
            if params.get("inherited") and session_id not in self.loaded:
                raise ValueError("会话尚未完成恢复，未提交输入。")
            if params.get("model"):
                await self.control(
                    "prepare", {"sessionId": session_id, "model": params["model"]}
                )
            if not params.get("inherited") and session_id not in self.loaded:
                await self.create_managed(session_id)
            if session_id in self.feeds:
                raise ValueError("SDK 会话仍有转发订阅。")
            self.feeds[session_id] = SessionFeed(run_id)
            run = {
                "signature": signature,
                "run_id": run_id,
                "session_id": session_id,
                "cursor": 0,
                "attached": True,
                "expires": time.time() + 15,
                "message_id": None,
                "outcome": "unknown",
            }
            self.runs[run_id] = run
            self.renew_feed(run, self.feeds[session_id], 60)
            self.save_receipts()
            if bridge:
                await self.control(
                    "bridgeArm",
                    {"sessionId": session_id, "runId": run_id, "lease": bridge},
                )
            receipt = await self.rpc(
                "session/prompt",
                {"sessionId": session_id, "contentBlocks": params["content"]},
            )
            if not receipt.get("messageId"):
                raise ValueError("SDK 输入收据缺失，禁止自动重发。")
            run["message_id"] = receipt["messageId"]
            self.save_receipts()
            if bridge:
                await self.control(
                    "bridgeReceipt",
                    {
                        "sessionId": session_id,
                        "runId": run_id,
                        "messageId": run["message_id"],
                    },
                )
            return dict(run)

    async def create_managed(self, session_id):
        """创建 SDK 托管会话并核验其独立工作区，不提交用户输入。"""
        if not re.fullmatch(r"zx-[0-9a-f]{32}", session_id):
            raise ValueError("无效的托管会话标识。")
        workspace = self.home / "workspace" / session_id
        workspace.mkdir(parents=True, exist_ok=True)
        result = await self.rpc(
            "session/working-directory/set",
            {"sessionId": session_id, "path": str(workspace)},
        )
        if (
            not isinstance(result, dict)
            or not result.get("cwd")
            or Path(result["cwd"]).resolve() != workspace.resolve()
        ):
            raise ValueError("SDK 未确认候选工作区，未提交输入。")
        self.loaded.add(session_id)

    def save_receipts(self):
        finished = [
            key
            for key, row in self.runs.items()
            if not row.get("attached") and not row.get("bridge_pending")
        ]
        for key in finished[:-RECEIPT_KEEP]:
            self.runs.pop(key)
        atomic(
            self.home / "forwarding-receipts.json",
            {
                "runs": [
                    {k: v for k, v in row.items() if k not in {"expires", "attached"}}
                    for row in self.runs.values()
                ]
            },
        )

    async def detach(self, run, outcome):
        """释放指定运行的订阅和桥接，不取消会话或推断远端执行结果。"""
        feed = self.feeds.get(run["session_id"])
        if feed and feed.run_id == run["run_id"]:
            self.feeds.pop(run["session_id"])
            if feed.expiry:
                feed.expiry.cancel()
            feed.changed.set()
        run["attached"] = False
        run["bridge_pending"] = True
        run["outcome"] = outcome
        self.save_receipts()
        for question in self.questions.values():
            if question["run_id"] == run["run_id"]:
                question["answer"].cancel()
        if not self.control_exited():
            await self.control(
                "bridgeClear",
                {"sessionId": run["session_id"], "runId": run["run_id"]},
            )
        run.pop("bridge_pending", None)
        self.save_receipts()

    def renew_feed(self, run, feed, seconds):
        """心跳断开后释放转发窗口，保留原输入收据。"""
        if feed.expiry:
            feed.expiry.cancel()
        run["expires"] = time.time() + seconds

        async def expire():
            if self.feeds.get(run["session_id"]) is feed and feed.expiry is timer:
                with contextlib.suppress(ValueError, OSError, httpx.HTTPError):
                    await self.detach(run, "unknown")

        def schedule():
            task = asyncio.create_task(expire())
            self.tasks.add(task)
            task.add_done_callback(self.tasks.discard)

        feed.expiry = timer = asyncio.get_running_loop().call_later(seconds, schedule)

    async def poll(self, params):
        run = self.runs.get(params["run_id"])
        if not run or not run.get("attached"):
            raise ValueError("原转发已结束，不会重新投递旧消息。")
        cursor = int(params["cursor"])
        feed = self.feeds.get(run["session_id"])
        if not feed or feed.run_id != run["run_id"]:
            raise ValueError("转发订阅已结束。")
        self.renew_feed(run, feed, 30)
        feed.changed.clear()
        if feed.sequence <= cursor and not any(
            q["run_id"] == feed.run_id and not q["answer"].done()
            for q in self.questions.values()
        ):
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(feed.changed.wait(), 15)
        if not run["attached"]:
            raise ValueError("转发订阅已结束。")
        if feed.events and cursor < feed.events[0]["sequence"] - 1:
            raise ValueError("事件缓冲已淘汰，送达结果待核验；不会补发。")
        if self.process.returncode is not None or self.transport_closed:
            raise ValueError("SDK 进程已退出，结果待核验。")
        events = [e for e in feed.events if e["sequence"] > cursor][:200]
        questions = [
            {"id": ident, "method": q["method"], "params": q["params"]}
            for ident, q in self.questions.items()
            if q["run_id"] == run["run_id"] and not q["answer"].done()
        ]
        return {
            "events": events,
            "cursor": events[-1]["sequence"] if events else feed.sequence,
            "questions": questions,
        }

    async def close(self):
        for feed in self.feeds.values():
            if feed.expiry:
                feed.expiry.cancel()
            feed.changed.set()
        self.feeds.clear()
        if self.process and self.process.returncode is None:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self.rpc("shutdown", {}), 7)
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self.process.wait(), 2)
            if self.process.returncode is None:
                try:
                    children = psutil.Process(self.process.pid).children(recursive=True)
                except psutil.Error:
                    children = []
                for child in reversed(children):
                    with contextlib.suppress(psutil.Error):
                        child.terminate()
                self.process.terminate()
                _, alive = await asyncio.to_thread(
                    psutil.wait_procs, children, timeout=2
                )
                try:
                    await asyncio.wait_for(self.process.wait(), 5)
                except asyncio.TimeoutError:
                    self.process.kill()
                for child in alive:
                    with contextlib.suppress(psutil.Error):
                        child.kill()
            await asyncio.wait_for(self.process.wait(), 10)
        for task in list(self.tasks):
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        self.tasks.clear()
        if self._http and not self._http.is_closed:
            await self._http.aclose()
        self._http = None


class Host:
    def __init__(self, home: Path):
        self.home = home
        self.token = secrets.token_urlsafe(32)
        self.boot = uuid.uuid4().hex
        self.workers = {}
        self.closed = asyncio.Event()
        self.admissions = 0
        self.drain_until = 0.0
        self.drain_lock = asyncio.Lock()
        self.start_lock = asyncio.Lock()

    async def dispatch(self, method, params):
        if method in {
            "start",
            "probe_model",
            "reserve",
            "prompt",
            "resume",
            "create_managed",
            "permission",
        } or (method == "control" and params.get("method") == "prepare"):
            worker = self.workers.get(params.get("mode"))
            reserved = bool(
                method == "prompt"
                and worker
                and worker.reservations.pop(
                    (
                        params.get("generation"),
                        params.get("session_id"),
                        params.get("run_id"),
                    ),
                    0,
                )
                > time.monotonic()
            )
            if method == "prompt" and not reserved:
                return {
                    "session_id": params.get("session_id"),
                    "run_id": params.get("run_id"),
                    "submission": "not_submitted",
                }
            if self.closed.is_set() or (
                not reserved and time.monotonic() < self.drain_until
            ):
                raise ValueError("SDK 正在交接，未接纳新运行。")
            self.admissions += 1
            try:
                if method in {"start", "reserve"}:
                    async with self.start_lock:
                        return await self._dispatch(method, params)
                return await self._dispatch(method, params)
            finally:
                self.admissions -= 1
        if method == "control" and params.get("method") not in {
            "checkConnection",
            "list",
            "describe",
            "historyState",
            "targetCurrent",
            "cancel",
            "state",
        }:
            raise ValueError("不支持的控制操作。")
        return await self._dispatch(method, params)

    async def _dispatch(self, method, params):
        if method == "status":
            return {
                "safe_drain": 1,
                "safe_reuse": 1,
                "draining": self.closed.is_set() or time.monotonic() < self.drain_until,
                "boot": self.boot,
                "pid": os.getpid(),
                "contract": 1,
                "connection_revision": SDK_CONNECTION_REVISION,
                "workers": {
                    mode: {
                        "ready": not w.transport_closed
                        and w.process is not None
                        and w.process.returncode is None
                        and bool(w.version),
                        "version": w.version,
                        "runtime_identity": w.runtime_identity,
                        "runtime_version": w.runtime_version,
                        "runtime_changed": w.runtime_changed(),
                        "api_base": w.api_base,
                        "permission": w.permission,
                        "generation": w.generation,
                        "default_model": w.defaults[0] if w.defaults else None,
                        "thinking": w.defaults[1] if w.defaults else None,
                        **(
                            {
                                "credential_proof": hmac.digest(
                                    bytes.fromhex(w.credential_hash),
                                    self.boot.encode(),
                                    "sha256",
                                ).hex()
                            }
                            if params.get("inspect_routes") and w.credential_hash
                            else {}
                        ),
                    }
                    for mode, w in self.workers.items()
                },
            }
        if method in {"drain", "shutdown"}:
            if method == "drain" and params.get("expected_boot") != self.boot:
                raise ValueError("SDK 宿主代际已变化。")
            async with self.drain_lock:
                if self.closed.is_set():
                    return {"stopping": True}
                self.drain_until = float("inf")
                try:
                    if not self.admissions and all(
                        [await w.idle() for w in self.workers.values()]
                    ):
                        self.closed.set()
                        return {"stopping": True}
                    if method == "shutdown":
                        raise ValueError("SDK 仍有活动或结果待核验，未关闭。")
                    return {"stopping": False}
                finally:
                    self.drain_until = time.monotonic() + (
                        3 if method == "drain" else 0
                    )
        mode = params.get("mode")
        if mode not in {"chat", "agent"}:
            raise ValueError("无效的 SDK 模式。")
        if method == "start":
            permission = params.get("permission") or "sandbox"
            worker = self.workers.get(mode)
            if worker and (
                worker.exited_cleanly()
                or (
                    worker.process is not None
                    and worker.process.returncode is not None
                    and (not worker.control_identity or worker.control_exited())
                )
            ):
                await worker.close()
                worker = None
            if worker and worker.outdated(params, permission):
                async with worker.lock:
                    if worker.process and worker.process.returncode is None:
                        for row in worker.runs.copy().values():
                            if row.get("bridge_pending"):
                                await worker.control(
                                    "bridgeClear",
                                    {
                                        "sessionId": row["session_id"],
                                        "runId": row["run_id"],
                                    },
                                )
                                row.pop("bridge_pending", None)
                        worker.save_receipts()
                        if not await worker.idle():
                            raise ValueError(
                                "SDK 权限、运行文件或凭据已修改，但仍有任务在运行；"
                                "请等待任务结束后再试。"
                            )
                        await worker.close()
                    elif not await worker.idle():
                        raise ValueError("旧 SDK 执行端状态待核验，未替换。")
                worker = None
            if worker is None:
                worker = self.workers[mode] = Worker(self.home / mode, mode, permission)
            async with worker.lock:
                await worker.launch(params)
            return await self.dispatch("status", {})
        worker = self.workers.get(mode)
        if worker is None:
            raise ValueError("此 SDK 工具组合尚未启动。")
        if method == "reuse":
            if (
                self.closed.is_set()
                or time.monotonic() < self.drain_until
                or worker.process is None
                or worker.process.returncode is not None
                or worker.transport_closed
                or not worker.version
                or worker.runtime_identity != str(Path(params["bin"]).resolve())
                or worker.runtime_changed()
                or worker.vision_alias != bool(params.get("vision_alias"))
                or worker.api_base != (params.get("api_base") or SDK_API_BASE)
                or (mode == "agent" and worker.permission != params.get("permission"))
                or not worker.credential_hash
                or not hmac.compare_digest(
                    hmac.digest(
                        bytes.fromhex(worker.credential_hash),
                        self.boot.encode(),
                        "sha256",
                    ).hex(),
                    params.get("credential_proof", ""),
                )
                or worker.defaults != (params["model"], params.get("thinking") or "")
            ):
                raise ValueError("外部 SDK 执行端未就绪或配置不同，未修改。")
            return await self.dispatch("status", {})
        if (
            params.get("generation") is not None
            and params["generation"] != worker.generation
        ):
            raise ValueError("SDK 工作进程已切换；旧请求未转交新进程。")
        if worker.transport_closed and method in {
            "prompt",
            "probe_model",
            "resume",
            "reserve",
            "create_managed",
        }:
            raise ValueError("SDK 通道状态不可核验，不再接纳新输入。")
        if method == "probe_model":
            if (
                worker.probing
                or worker.lock.locked()
                or params.get("generation") != worker.generation
                or worker.defaults != (params.get("model"), params.get("thinking"))
            ):
                raise ValueError("SDK 正在切换或探测中，请刷新后确认。")
            model, thinking = worker.defaults
            worker.probing = True
            try:
                return await worker.control(
                    "probeModel",
                    {
                        "provider": "deepseek-official",
                        "model": model,
                        **({"reasoningEffort": thinking} if thinking else {}),
                    },
                )
            finally:
                worker.probing = False
        if method == "prompt":
            return await worker.prompt(params)
        if method == "create_managed":
            async with worker.lock:
                ident = params["session_id"]
                args = {"sessionId": ident}
                if (
                    ident in worker.loaded
                    or (await worker.history_state(args))["history"] != "missing"
                ):
                    raise ValueError("SDK 候选标识已占用，未创建。")
                await worker.create_managed(ident)
                if sdk_foreground(await worker.control("state", args)) != "idle":
                    raise ValueError("SDK 候选会话未就绪。")
                return {"session_id": ident, "ready": True}
        if method == "permission":
            if mode != "agent":
                raise ValueError("只有 Agent 会话有权限预设。")
            async with worker.lock:
                args = {"sessionId": params["session_id"]}
                if params.get("preset"):
                    state = await worker.control("state", args)
                    if sdk_foreground(state) != "idle":
                        raise ValueError("SDK 会话仍有任务，未修改权限。")
                    args["preset"] = params["preset"]
                return await worker.control("permission", args)
        if method == "reserve":
            key = (worker.generation, params["session_id"], params["run_id"])
            worker.reservations[key] = time.monotonic() + 45
            return {"reserved": True}
        if method == "resume":
            async with worker.lock:
                ident = params["session_id"]
                args = {"sessionId": ident}
                if params.get("unloaded") is True:
                    worker.loaded.discard(ident)
                if ident not in worker.loaded:
                    if mode == "chat":
                        await worker.control(
                            "chatSearch",
                            {**args, "enabled": params.get("search") is True},
                        )
                    try:
                        state = await worker.resume_session(
                            args, params["enabled_models"]
                        )
                        if state["history"] != "ready":
                            return {"session_id": ident, "history": state["history"]}
                    except RpcRejected:
                        state = await worker.history_state(args)
                        if state["history"] == "readable":
                            raise
                        return {"session_id": ident, "history": state["history"]}
                    worker.loaded.add(ident)
                model = await worker.align_model(args, params["enabled_models"])
                return {"session_id": ident, "history": "ready", "model": model}
        if method == "poll":
            return await worker.poll(params)
        if method in {"run_status", "stop_run"}:
            run = worker.runs.get(params.get("run_id"))
            if (
                not run
                or run["session_id"] != params.get("session_id")
                or not run.get("message_id")
            ):
                return {"state": "unknown", "reason": "原运行的可信收据不可用"}
            args = {"sessionId": run["session_id"], "messageId": run["message_id"]}
            state = await worker.control("inspect", args)
            if method == "run_status":
                return state
            if state.get("known") is not True:
                return {"state": "unknown", "reason": "无法在当前执行端确认原输入"}
            stopped = await worker.control("cancel", args)
            outcome = (
                (
                    "target_removed"
                    if stopped.get("reason") == "another_activity"
                    else "foreground_confirmed"
                )
                if stopped.get("confirmed") is True
                else "unknown"
            )
            return {
                "state": outcome,
                "foreground_only": True,
                "reason": stopped.get("reason"),
            }
        if method == "answer":
            question = worker.questions.get(params["id"])
            run = worker.runs.get(params["run_id"])
            if (
                not question
                or question["run_id"] != params["run_id"]
                or question["answer"].done()
                or not run
                or not run["attached"]
            ):
                raise ValueError("问题已失效。")
            question["answer"].set_result(params["answer"])
            return {"accepted": True}
        if method == "detach":
            worker.reservations = {
                key: expires
                for key, expires in worker.reservations.items()
                if key[2] != params["run_id"]
            }
            if run := worker.runs.get(params["run_id"]):
                await worker.detach(run, params.get("outcome", "detached"))
            return {"detached": True}
        if method == "control":
            return await worker.control(params["method"], params.get("args"))
        raise ValueError("不支持的宿主请求。")

    async def connection(self, reader, writer):
        try:
            value = json.loads(await asyncio.wait_for(reader.readline(), 10))
            if not hmac.compare_digest(str(value.get("token", "")), self.token):
                raise ValueError("宿主认证失败。")
            result = await self.dispatch(value["method"], value.get("params") or {})
            response = {"result": result, "boot": self.boot}
        except Exception as error:
            # 上游请求原文和安装诊断不发给聊天客户端。
            message = (
                str(error)
                if isinstance(error, ValueError)
                else "SDK 宿主请求未完成，结果待核验。"
            )
            response = {"error": message[:250], "boot": self.boot}
            if isinstance(error, RpcRejected):
                response["rpc_method"] = getattr(error, "rpc_method", None)
        try:
            writer.write((json.dumps(response, ensure_ascii=False) + "\n").encode())
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    async def serve(self):
        self.home.mkdir(parents=True, exist_ok=True)
        secure = self.home / "zhenxun-control"
        await asyncio.to_thread(private_directory, secure)
        lock = (self.home / "host.lock").open("a+b")
        try:
            if os.name == "nt":
                import msvcrt

                lock.seek(0)
                lock.write(b"0")
                lock.flush()
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            server = await asyncio.start_server(
                self.connection, "127.0.0.1", 0, limit=LIMIT
            )
            atomic(
                secure / "host.json",
                {
                    "port": server.sockets[0].getsockname()[1],
                    "pid": os.getpid(),
                    "create_time": psutil.Process().create_time(),
                    "token": self.token,
                    "boot": self.boot,
                    "contract": 1,
                },
            )
            async with server:
                await self.closed.wait()
        finally:
            await asyncio.gather(
                *(worker.close() for worker in self.workers.values()),
                return_exceptions=True,
            )
            lock.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--home", required=True)
    parser.add_argument("--owner", type=Path)
    parser.add_argument("--boot", type=uuid.UUID)
    args = parser.parse_args()
    if bool(args.owner) != bool(args.boot):
        parser.error("--owner and --boot must be supplied together")
    host = Host(Path(args.home).resolve())
    if args.owner and args.boot:
        host.boot = args.boot.hex
    try:
        asyncio.run(host.serve())
    finally:
        if args.owner and args.boot:
            path = args.owner / "data/runtime/instance" / f"sdk-{host.boot}.json"
            with contextlib.suppress(OSError, ValueError, psutil.Error):
                record = json.loads(path.read_text("utf8"))
                this = psutil.Process()
                if (
                    isinstance(record, dict)
                    and record.get("boot") == host.boot
                    and any(
                        p
                        and isinstance(spawn := record.get("spawn"), list)
                        and len(spawn) == 2
                        and p.pid == spawn[0]
                        and same_birth(p, spawn[1])
                        for p in (this, this.parent())
                    )
                ):
                    path.unlink(missing_ok=True)
