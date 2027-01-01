"""Environment file selection shared by runtime and configuration editors."""

from contextlib import closing
from pathlib import Path
import shutil
import sqlite3
import sys


def environment_file(
    *,
    template: bool = False,
    preferred: Path = Path(".env.dev"),
    template_path: Path = Path(".env.example"),
    root: Path | None = None,
) -> Path:
    if root is not None:
        preferred = root / preferred
        template_path = root / template_path
    # Launcher and editors prefer .env.dev and share the same .env fallback.
    target = (
        preferred
        if preferred.exists() or preferred != (root or Path()) / ".env.dev"
        else (root or Path()) / ".env"
    )
    if template and not target.exists():
        return template_path
    return target


def environment_target(source: Path) -> Path:
    return Path(".env.dev") if source.name == ".env.example" else source


def _log(message: str) -> None:
    sys.stderr.write(f"[zx] {message}\n")
    sys.stderr.flush()


def sync_env_missing_items(project_root: Path) -> None:
    """补齐当前环境文件的缺失项；仅在没有环境文件时初始化 .env.dev

    参数:
        project_root: 项目目录
    """
    from zhenxun.services.migration.state import configuration_guard
    from zhenxun.services.runtime_mutation import (
        INSTANCE_ROOT,
        RuntimeMutationBusyError,
    )

    example_path = project_root / ".env.example"
    if not example_path.exists():
        return
    if project_root.resolve() != INSTANCE_ROOT:
        _log("实例目录不一致，已推迟环境配置补齐")
        return
    try:
        with configuration_guard() as migration:
            if not migration:
                target = environment_file(root=project_root)
                if not target.exists():
                    target = project_root / ".env.dev"
                _sync_environment(target, example_path)
    except RuntimeMutationBusyError as error:
        _log(f"无法确认配置写入条件，已推迟环境配置补齐：{error}")


def _sync_environment(env_path: Path, example_path: Path) -> None:
    example = example_path.read_text(encoding="utf-8")
    if not env_path.exists():
        env_path.write_text(example, encoding="utf-8")
        _log("已根据 .env.example 生成 .env.dev")
        return
    result, added_keys = complete_environment(
        env_path.read_text(encoding="utf-8"), example
    )
    if added_keys:
        env_path.write_text(result, encoding="utf-8")
        _log(f"已补齐 {env_path.name} 缺失配置: {', '.join(added_keys)}")


def complete_environment(content: str, example: str) -> tuple[str, list[str]]:
    """按启动时的文本读取语义计算补齐结果和新增键，不展开变量或写文件。"""
    from io import StringIO

    from dotenv.parser import parse_stream

    existing_keys = {
        item.key.upper() for item in parse_stream(StringIO(content)) if item.key
    }
    additions: list[str] = []
    added_keys: list[str] = []
    comments: list[str] = []
    for item in parse_stream(StringIO(example)):
        if item.error:
            raise ValueError("env_example_parse_failed")
        if item.key is None:
            comments.append(item.original.string)
            continue
        if item.key.upper() not in existing_keys:
            additions.append("".join(comments) + item.original.string)
            existing_keys.add(item.key.upper())
            added_keys.append(item.key)
        comments.clear()
    if not additions:
        return content, []
    return content.rstrip("\r\n") + "\n\n" + "".join(additions), added_keys


def migrate_orm_data_dir(root: Path | None = None) -> None:
    """首次使用 .env 指定的 nonebot-plugin-orm 数据目录时复制旧数据

    目录由 LOCALSTORE_PLUGIN_DATA_DIR 中的 nonebot_plugin_orm 指定；未指定、目录已存在
    或与 localstore 默认目录相同时不做处理。旧数据只复制不移动，复制失败时本进程继续
    使用默认目录。需在 nonebot.init 之后、localstore 导入之前调用。

    参数:
        root: 项目根目录
    """
    import nonebot

    try:
        from nonestorage import user_data_dir
    except ImportError:
        return
    root = root or Path.cwd()
    config = nonebot.get_driver().config
    plugin_dirs = dict(getattr(config, "localstore_plugin_data_dir", None) or {})
    if "nonebot_plugin_orm" not in plugin_dirs:
        return
    target = Path(plugin_dirs["nonebot_plugin_orm"])
    target = (target if target.is_absolute() else root / target).resolve()
    if custom := getattr(config, "localstore_data_dir", None):
        base = Path(custom)
    elif getattr(config, "localstore_use_cwd", False):
        base = root / "data"
    else:
        base = user_data_dir("nonebot2")
    legacy = (base if base.is_absolute() else root / base).resolve()
    legacy /= "nonebot_plugin_orm"
    if target.exists() or target == legacy or not legacy.is_dir():
        return
    staging = target.with_name(f"{target.name}.part")
    try:
        shutil.rmtree(staging, ignore_errors=True)
        shutil.copytree(
            legacy,
            staging,
            ignore=shutil.ignore_patterns("__pycache__", "db.sqlite3*"),
        )
        if (legacy / "db.sqlite3").is_file():
            with (
                closing(sqlite3.connect(legacy / "db.sqlite3")) as source,
                closing(sqlite3.connect(staging / "db.sqlite3")) as copy,
            ):
                source.backup(copy)
        staging.rename(target)
    except Exception as error:
        shutil.rmtree(staging, ignore_errors=True)
        plugin_dirs["nonebot_plugin_orm"] = legacy
        config.localstore_plugin_data_dir = plugin_dirs
        _log(f"复制 nonebot-plugin-orm 旧数据失败，本次继续使用 {legacy}: {error}")
        return
    _log(f"已将 nonebot-plugin-orm 数据从 {legacy} 复制到 {target}")
