"""zx CLI — 绪山真寻 Bot 命令行工具

用法:
    zx run          启动 launcher
    zx run-worker   启动 worker（由 launcher 调用）
    zx recover-restore  停机后检查迁移文件回滚冲突
    zx version      显示版本信息

进程环境变量:
    ZHENXUN_STARTUP_BANNER=0  禁用启动图案
    NO_COLOR                 禁用启动图案颜色
"""

from __future__ import annotations

import os
from pathlib import Path
import sys


def _print_version() -> None:
    from zhenxun.services.startup_banner import bot_version

    sys.stdout.write(f"zhenxun-bot {bot_version()}\n")


def _ensure_project_root() -> Path:
    cwd = Path.cwd()
    if not (cwd / "zhenxun").is_dir():
        sys.stderr.write("错误: 当前目录不是 zhenxun_bot 项目目录。\n")
        sys.stderr.write("请在项目根目录（包含 zhenxun/ 目录的位置）执行 zx run。\n")
        sys.exit(1)

    cwd_str = str(cwd)
    os.environ["ZHENXUN_PROJECT_ROOT"] = str(cwd.resolve())
    if cwd_str not in sys.path:
        sys.path.insert(0, cwd_str)
    return cwd


def _run_ingress(args: list[str]) -> None:
    if len(args) != 5 or os.environ.get("ZHENXUN_INGRESS_CHILD") != "1":
        raise RuntimeError("run-ingress 参数无效；该命令只能由 zx launcher 调用")
    from zhenxun.adapters.qq_official.ingress import IngressSettings, run_ingress

    run_ingress(
        IngressSettings(
            listen_host=args[0],
            listen_port=int(args[1]),
            certfile=args[2],
            keyfile=args[3],
            upstream_url=args[4],
        )
    )


def _reexec_launcher() -> None:
    """用更新后的代码重新运行 launcher

    POSIX 下直接替换当前进程，进程号不变；Windows 下替换进程会让终端和上级进程
    认为程序已退出，改为启动新的 launcher 并等待它结束。
    """
    command = [sys.executable, "-m", "zhenxun.cli", "run"]
    if os.name != "nt":
        os.execv(sys.executable, command)
    import signal
    import subprocess

    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), lambda *_: None)
    sys.exit(subprocess.call(command))


def main() -> None:
    args = sys.argv[1:]

    if not args or args[0] == "run":
        from zhenxun.services.launcher.lease import InstanceLease, LeaseError
        from zhenxun.services.launcher.main import LauncherReexec, run_launcher
        from zhenxun.services.startup_banner import show_startup_banner

        project = _ensure_project_root()
        show_startup_banner()
        try:
            with InstanceLease(project, role="launcher") as lease:
                previous = os.environ.get("ZHENXUN_INSTANCE_LEASE_ID")
                os.environ["ZHENXUN_INSTANCE_LEASE_ID"] = lease.identity
                try:
                    run_launcher(project)
                finally:
                    if previous is None:
                        os.environ.pop("ZHENXUN_INSTANCE_LEASE_ID", None)
                    else:
                        os.environ["ZHENXUN_INSTANCE_LEASE_ID"] = previous
        except LeaseError as error:
            sys.stderr.write(f"错误: {error}\n")
            sys.exit(1)
        except LauncherReexec:
            _reexec_launcher()
    elif args[0] == "recover-restore":
        import argparse
        import sqlite3

        parser = argparse.ArgumentParser(prog="zx recover-restore")
        parser.add_argument("--apply", action="store_true", help="重试文件和数据库回滚")
        parser.add_argument(
            "--archive-config",
            action="store_true",
            help="另存冲突的真寻配置后恢复迁移前的文件",
        )
        options = parser.parse_args(args[1:])
        project = _ensure_project_root()
        from zhenxun.services.launcher.lease import InstanceLease
        from zhenxun.services.migration.restore import recover_restore

        try:
            with InstanceLease(project, role="launcher") as lease:
                previous = os.environ.get("ZHENXUN_INSTANCE_LEASE_ID")
                os.environ["ZHENXUN_INSTANCE_LEASE_ID"] = lease.identity
                try:
                    message = recover_restore(
                        apply=options.apply, archive_config=options.archive_config
                    )
                finally:
                    if previous is None:
                        os.environ.pop("ZHENXUN_INSTANCE_LEASE_ID", None)
                    else:
                        os.environ["ZHENXUN_INSTANCE_LEASE_ID"] = previous
            sys.stdout.write(message + "\n")
        except (OSError, RuntimeError, ValueError, KeyError, sqlite3.Error) as error:
            sys.exit(f"迁移恢复中止：{error}")
    elif args[0] == "run-worker":
        from zhenxun.utils.pythonpath import (
            activate_dependency_layer,
            startup_dependency_layer,
        )

        project = _ensure_project_root()
        activate_dependency_layer(startup_dependency_layer())

        from zhenxun.services.launcher.lease import (
            InstanceLease,
            LeaseError,
            validate_delegation,
        )
        from zhenxun.worker import WorkerReexec, record_process_crash, run_worker

        launcher = os.environ.get("ZHENXUN_LAUNCHER_PID")
        if launcher:
            identity = os.environ.get("ZHENXUN_INSTANCE_LEASE_ID")
            if not launcher.isdecimal() or not identity:
                raise LeaseError("launcher_identity_mismatch")
            validate_delegation(project, int(launcher), identity)
            try:
                run_worker(project)
            except Exception as error:
                record_process_crash(error, role="worker")
                raise
        else:
            from zhenxun.services.startup_banner import show_startup_banner

            show_startup_banner(role="worker")
            try:
                with InstanceLease(project, role="worker"):
                    try:
                        run_worker(project)
                    except Exception as error:
                        record_process_crash(error, role="worker")
                        raise
            except WorkerReexec:
                # Release the old process lease before the Windows exec handoff.
                # The replacement must acquire it anew before touching runtime.
                os.execv(
                    sys.executable, [sys.executable, "-m", "zhenxun.cli", "run-worker"]
                )
    elif args[0] == "run-ingress":
        _run_ingress(args[1:])
    elif args[0] == "run-maintenance" and len(args) == 2:
        from zhenxun.services.launcher.maintenance import execute

        execute(args[1])
    elif args[0] == "version":
        _print_version()
    elif args[0] in ("-h", "--help", "help"):
        sys.stdout.write((__doc__ or "") + "\n")
    else:
        sys.stderr.write(f"未知命令: {args[0]}\n")
        sys.stderr.write((__doc__ or "") + "\n")
        sys.exit(1)


if __name__ == "__main__":
    main()
