from __future__ import annotations

import ast
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from typing import Any

from zhenxun.utils.atomic_json import (
    AtomicJsonRecordError,
    mutate_json_locked,
    read_json_locked,
    write_json_locked,
)

RECEIPT_FILE = Path("data/runtime/plugin-store-receipts-v1.json")


def source_digest(path: Path, *, python_only: bool = False) -> str | None:
    """计算插件源码摘要

    参数:
        path: 插件目录或文件
        python_only: 只计入 .py/.pyi 文件

    返回:
        str | None: 摘要，路径不存在或无法读取时为 None
    """
    if not path.exists():
        return None
    files = (
        [path]
        if path.is_file()
        else sorted(item for item in path.rglob("*") if item.is_file())
    )
    digest = sha256()
    root = path.parent if path.is_file() else path
    try:
        for item in files:
            if "__pycache__" in item.parts or item.suffix in {".pyc", ".pyo"}:
                continue
            if python_only and item.suffix not in {".py", ".pyi"}:
                continue
            digest.update(item.relative_to(root).as_posix().encode("utf-8"))
            digest.update(b"\0")
            digest.update(item.read_bytes())
            digest.update(b"\0")
    except OSError:
        return None
    return digest.hexdigest()


def receipt_module(receipt: dict) -> str:
    """以登记的运行入口识别源码插件，不根据依赖包名推断。"""
    module = str(receipt.get("runtime_module") or "")
    if module.startswith("zhenxun.plugins."):
        return module.removeprefix("zhenxun.plugins.")
    if path := receipt.get("local_path"):
        return Path(path).stem
    return str(receipt.get("module") or "")


class StoreReceiptStore:
    @staticmethod
    def load(*, strict: bool = False) -> dict[str, dict[str, Any]]:
        data = read_json_locked(RECEIPT_FILE, {}, strict=strict)
        if strict and not isinstance(data, dict):
            raise AtomicJsonRecordError("plugin_store_receipts_invalid")
        return data if isinstance(data, dict) else {}

    @staticmethod
    def save(data: dict[str, dict[str, Any]]) -> None:
        write_json_locked(RECEIPT_FILE, data)

    @classmethod
    def set(cls, store_key: str, receipt: dict[str, Any]) -> None:
        def update(data: dict[str, dict[str, Any]]) -> None:
            # 压缩包和源码商店可能先后接管同一入口，旧约束随收据一起退出。
            if module := receipt_module(receipt):
                for key, previous in list(data.items()):
                    if (
                        isinstance(previous, dict)
                        and receipt_module(previous) == module
                    ):
                        del data[key]
            data[store_key] = receipt

        mutate_json_locked(RECEIPT_FILE, {}, update)

    @classmethod
    def delete(cls, store_key: str) -> None:
        mutate_json_locked(
            RECEIPT_FILE,
            {},
            lambda data: data.pop(store_key, None),
        )


def active_receipts() -> dict[str, dict]:
    """新收据按部署相对路径判断是否仍在，旧收据没有路径时保留。"""
    return {
        key: item
        for key, item in StoreReceiptStore.load().items()
        if isinstance(item, dict)
        and (not item.get("local_path") or Path(item["local_path"]).exists())
    }


def receipt_owners(receipts: dict) -> dict[str, set[str]]:
    """同一源码入口已经由收据认领的声明不再记到目录或文件名下。"""
    result: dict[str, set[str]] = {}
    for item in receipts.values():
        if isinstance(item, dict) and (module := receipt_module(item)):
            result.setdefault(module, set()).update(item.get("dependency_inputs") or [])
    return result


def receipt_dependency_inputs(
    overrides: dict[str, list[str] | None] | None = None,
    *,
    replaced_modules: set[str] | None = None,
    receipts: dict[str, dict] | None = None,
) -> dict[str, list[str]]:
    """读取商店插件回执中记录的依赖声明，源码目录已被删除的本地回执不再计入

    参数:
        overrides: 按 store_key 覆盖的依赖声明，None 表示移除
        replaced_modules: 本次源码事务接管的实际插件入口
        receipts: 规划快照中的有效回执，省略时读取当前回执

    返回:
        dict[str, list[str]]: store_key 到依赖声明的映射
    """
    result = {
        key: [str(value) for value in receipt["dependency_inputs"]]
        for key, receipt in (
            active_receipts() if receipts is None else receipts
        ).items()
        if isinstance(receipt.get("dependency_inputs"), list)
        and not (replaced_modules and receipt_module(receipt) in replaced_modules)
    }
    for key, values in (overrides or {}).items():
        if values is None:
            result.pop(key, None)
        else:
            result[key] = [str(value) for value in values]
    return result


def _version_text(node: ast.expr, constants: dict[str, str]) -> str | None:
    """解析版本表达式，支持字符串字面量与模块级字符串常量

    参数:
        node: 版本表达式
        constants: 模块级字符串常量

    返回:
        str | None: 版本文本
    """
    if isinstance(node, ast.Name):
        return constants.get(node.id)
    try:
        value = ast.literal_eval(node)
    except (ValueError, TypeError, SyntaxError):
        return None
    return value.strip() if isinstance(value, str) and value.strip() else None


def artifact_version(path: Path) -> str | None:
    """从插件元数据中静态读取插件版本

    支持 PluginExtraData(version=...) 与 PluginMetadata(extra={"version": ...})。

    参数:
        path: 插件源码路径

    返回:
        str | None: 插件版本
    """
    entrypoint = path / "__init__.py" if path.is_dir() else path
    try:
        tree = ast.parse(entrypoint.read_text(encoding="utf-8"))
    except (OSError, SyntaxError, UnicodeError):
        return None
    constants: dict[str, str] = {}
    metadata_values = []
    for node in tree.body:
        if isinstance(node, ast.Assign):
            names = [t.id for t in node.targets if isinstance(t, ast.Name)]
            if "__plugin_meta__" in names:
                metadata_values.append(node.value)
            elif text := _version_text(node.value, {}):
                constants.update(dict.fromkeys(names, text))
        elif (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id == "__plugin_meta__"
            and node.value is not None
        ):
            metadata_values.append(node.value)
    for metadata in metadata_values:
        for node in ast.walk(metadata):
            if not isinstance(node, ast.Call):
                continue
            name = (
                node.func.id
                if isinstance(node.func, ast.Name)
                else node.func.attr
                if isinstance(node.func, ast.Attribute)
                else ""
            )
            keywords = {item.arg: item.value for item in node.keywords}
            if name == "PluginExtraData" and "version" in keywords:
                candidates = [keywords["version"]]
            elif name == "PluginMetadata" and isinstance(
                extra := keywords.get("extra"), ast.Dict
            ):
                candidates = [
                    value
                    for key, value in zip(extra.keys, extra.values)
                    if isinstance(key, ast.Constant) and key.value == "version"
                ]
            else:
                continue
            for candidate in candidates:
                if version := _version_text(candidate, constants):
                    return version
    return None


def store_receipt(
    *,
    source: str,
    plugin_info: Any,
    runtime_module: str,
    path: Path,
    dependency_inputs: list[str] | None = None,
) -> dict[str, Any]:
    """生成商店插件安装回执

    参数:
        source: 插件来源
        plugin_info: 插件信息
        runtime_module: 运行时模块名
        path: 插件源码路径
        dependency_inputs: 插件声明的依赖

    返回:
        dict[str, Any]: 安装回执
    """
    receipt = {
        "source": source,
        "module": plugin_info.module,
        "module_path": plugin_info.module_path,
        "runtime_module": runtime_module,
        "installed_version": artifact_version(path),
        "source_digest": source_digest(path),
        "installed_at": datetime.now(timezone.utc).isoformat(),
    }
    if dependency_inputs is not None:
        receipt["dependency_inputs"] = sorted(set(dependency_inputs))
    return receipt


__all__ = [
    "StoreReceiptStore",
    "active_receipts",
    "artifact_version",
    "receipt_dependency_inputs",
    "receipt_module",
    "receipt_owners",
    "source_digest",
    "store_receipt",
]
