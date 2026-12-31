"""实例锁：同一项目目录只允许一个 launcher 运行，子进程须由持锁的 launcher 启动"""

from __future__ import annotations

from contextlib import AbstractContextManager
import os
from pathlib import Path
import sys
from typing_extensions import Self
import uuid

from filelock import BaseFileLock, FileLock, Timeout
import psutil

from zhenxun.utils.atomic_json import read_json_locked, write_json_locked

LEASE_DIR = Path("data/runtime/instance")


def sdk_project() -> Path:
    """取得当前实例所属的项目目录。"""
    return Path(os.environ.get("ZHENXUN_PROJECT_ROOT") or Path.cwd()).resolve()


def sdk_registration(project: Path, boot: str) -> Path:
    """按宿主启动标识定位项目授权记录。"""
    return project / LEASE_DIR / ("sdk-" + uuid.UUID(hex=boot).hex + ".json")


def same_birth(process: psutil.Process, created) -> bool:
    """按创建时间核对进程身份，容忍系统时钟校准带来的一秒内偏差"""
    return isinstance(created, int | float) and (
        abs(process.create_time() - created) <= 1
    )


def _matches(process: psutil.Process | None, record) -> bool:
    """核对进程与登记的 [PID, 创建时间] 是否一致"""
    return (
        process is not None
        and isinstance(record, list)
        and len(record) == 2
        and process.pid == record[0]
        and same_birth(process, record[1])
    )


def registered_sdk_host(process, *, boot=None, home=None) -> bool:
    """校验真实解释器、宿主脚本、项目和启动前登记的代际。"""
    import json

    project = sdk_project()
    script = Path(__file__).resolve().parents[1] / "ai/run/dsh_sdk_host.py"
    try:
        interpreters = (
            Path(sys.executable),
            Path(getattr(sys, "_base_executable", sys.executable)),
        )
        if os.name == "nt" and process.name().lower() not in {
            p.name.lower() for p in interpreters
        }:
            return False
        argv = process.cmdline()
        if (
            len(argv) != 8
            or argv[2::2] != ["--home", "--owner", "--boot"]
            or Path(argv[1]) != script
            or Path(argv[5]) != project
            or (boot is not None and argv[7] != boot)
            or (home is not None and Path(argv[3]) != home)
            or Path(process.exe()).resolve() not in {p.resolve() for p in interpreters}
        ):
            return False
        receipt = json.loads(sdk_registration(project, argv[7]).read_text("utf8"))
        if not isinstance(receipt, dict) or (
            receipt.get("boot"),
            receipt.get("home"),
        ) != (argv[7], argv[3]):
            return False
        spawn = receipt.get("spawn")
        if spawn is None:
            # 创建进程和写入其出生时间之间只允许 launcher 暂缓回收。
            if boot is not None:
                return False
            return any(_matches(p, receipt.get("issuer")) for p in process.parents())
        return _matches(process, spawn) or _matches(process.parent(), spawn)
    except (FileNotFoundError, ValueError, psutil.NoSuchProcess):
        return False


class LeaseError(RuntimeError):
    """实例锁校验失败"""


class InstanceLease(AbstractContextManager):
    """持有项目目录的实例锁，并记录持有者进程"""

    def __init__(self, project: Path, *, role: str):
        self.root = project.absolute() / LEASE_DIR
        self.role = role
        self.lock: BaseFileLock | None = None
        self.identity = uuid.uuid4().hex

    def __enter__(self) -> Self:
        self.root.mkdir(parents=True, exist_ok=True)
        lock = FileLock(str(self.root / "instance.lock"), timeout=0, thread_local=False)
        try:
            lock.acquire()
        except Timeout:
            raise LeaseError("该目录下已有真寻实例在运行") from None
        try:
            write_json_locked(
                self.root / "owner.json",
                {
                    "pid": os.getpid(),
                    "created_at": psutil.Process().create_time(),
                    "role": self.role,
                    "identity": self.identity,
                },
            )
        except BaseException:
            lock.release()
            raise
        self.lock = lock
        return self

    def __exit__(self, *args) -> None:
        if self.lock is None:
            return
        try:
            owner = read_json_locked(self.root / "owner.json", None)
            if owner and owner.get("identity") == self.identity:
                write_json_locked(self.root / "owner.json", None)
        finally:
            self.lock.release()
            self.lock = None


def validate_delegation(project: Path, launcher_pid: int, identity: str) -> None:
    """校验当前进程由持有实例锁的 launcher 启动

    参数:
        project: 项目目录
        launcher_pid: launcher 进程号
        identity: launcher 持锁时生成的标识
    """
    root = project.absolute() / LEASE_DIR
    owner = read_json_locked(root / "owner.json", None) if root.exists() else None
    if (
        not owner
        or owner.get("pid") != launcher_pid
        or owner.get("role") != "launcher"
        or owner.get("identity") != identity
    ):
        raise LeaseError("launcher_identity_mismatch")
    try:
        ancestors = {parent.pid: parent for parent in psutil.Process().parents()}
        parent = ancestors.get(launcher_pid)
        matched = parent is not None and same_birth(parent, owner["created_at"])
    except psutil.Error:
        raise LeaseError("launcher_identity_unconfirmed") from None
    if not matched:
        raise LeaseError("launcher_identity_mismatch")
    require_locked(project)


def require_locked(project: Path) -> None:
    """核对登记的启动器仍然持有实例锁。"""
    lock = FileLock(str(project.absolute() / LEASE_DIR / "instance.lock"), timeout=0)
    try:
        lock.acquire()
    except Timeout:
        return
    lock.release()
    raise LeaseError("launcher_lease_missing")
