"""Typed environment values and presentation metadata without plugin activation."""

import ast
from copy import deepcopy
from datetime import timedelta
from enum import Enum
from functools import lru_cache
import inspect
import json
import re
import textwrap
from typing import Any, get_args, get_origin

from nonebot.config import Config as NoneBotConfig
from nonebot.config import DotEnvSettingsSource
from nonebot.utils import deep_update
from pydantic import BaseModel

from zhenxun.services.runtime_config import environment_field_names
from zhenxun.utils.pydantic_compat import parse_as

from .config_schema import configuration_value, schema_for_type

CORE_FIELDS = {
    "ALCONNA_USE_COMMAND_START": (bool, False, "bot"),
    "IMAGE_TO_BYTES": (bool, False, "bot"),
    "WEBUI_HTTPS_ENABLED": (bool, False, "access"),
    "WEBUI_HTTP_REDIRECT_ENABLED": (bool, False, "legacy"),
    "WEBUI_HTTP_MODE": (str, None, "access"),
    "WEBUI_HTTP_REDIRECT_PORT": (int, 80, "access"),
    "WEBUI_TLS_CERTFILE": (str, "", "access"),
    "WEBUI_TLS_KEYFILE": (str, "", "access"),
    "ONEBOT_ACCESS_TOKEN": (str, "", "adapters"),
    "ONEBOT_REVERSE_WS_HOST": (str, "", "adapters"),
}

NONEBOT_USER_FIELDS = {
    "HOST",
    "PORT",
    "LOG_LEVEL",
    "API_TIMEOUT",
    "SUPERUSERS",
    "NICKNAME",
    "COMMAND_START",
    "COMMAND_SEP",
    "SESSION_EXPIRE_TIMEOUT",
}
_INTERNAL_MODELS = {
    "nonebot_plugin_alconna",
    "nonebot_plugin_orm",
    "nonebot_plugin_uninfo",
    "nonebot_plugin_apscheduler",
}


def visible_environment_fields(
    descriptors: dict[str, dict[str, Any]],
    *,
    library_sources: set[str],
    core_keys: set[str],
    proxy_keys: set[str] | frozenset[str],
) -> dict[str, dict[str, Any]]:
    """Select user settings without changing the registry used to preserve files."""
    result = {}
    for key, field in descriptors.items():
        if key in proxy_keys or key in {"DRIVER", "ENVIRONMENT"}:
            continue
        sources = field.get("schema_sources", [])
        public_sources = [
            source
            for source in sources
            if source not in library_sources
            and source.split(".", 1)[0] not in _INTERNAL_MODELS
            and not source.startswith("nonebot.config.")
        ]
        if key in NONEBOT_USER_FIELDS or key in core_keys or public_sources:
            result[key] = field
    return result


def typed_environment_value(value: Any, annotation: Any) -> Any:
    """Decode dotenv values with the declared type, preserving significant text."""
    if annotation is str:
        return parse_as(annotation, value)
    decoded = value
    if isinstance(value, str):
        try:
            decoded = json.loads(value)
        except (TypeError, ValueError):
            decoded = value
    if annotation is timedelta and isinstance(decoded, int | float):
        return timedelta(seconds=float(decoded))
    return parse_as(annotation, decoded)


class _CandidateSource(DotEnvSettingsSource):
    """用候选内容代替磁盘文件，不修改进程环境或正在运行的 Driver。"""

    def __init__(
        self, model: type[BaseModel], values: dict[str, Any], external_names: set[str]
    ) -> None:
        super().__init__(model, None, "utf-8", env_nested_delimiter="__")
        self.values = values
        self.external_names = external_names

    def _read_env_files(self):
        return {key.lower(): value for key, value in self.values.items()}

    def _parse_env_vars(self, env_vars):
        if not self.external_names:
            return {}
        return {
            key.lower(): value
            for key, value in env_vars.items()
            if key.upper().partition("__")[0] in self.external_names
        }


def plugin_env_inputs(
    model: type, values: dict[str, Any], *, external: bool = False
) -> dict[str, Any]:
    """按 NoneBot 加载顺序合并插件配置与 Driver 的 JSON、嵌套变量。"""
    fields = getattr(model, "model_fields", None) or getattr(model, "__fields__", {})
    names = {
        key
        for name, field in fields.items()
        for key in environment_field_names(name, field)
    }
    selected = {
        key: value
        for key, value in values.items()
        if key.upper().partition("__")[0] in names
    }
    if not selected and not external:
        return {}
    external_names = names if external else set()
    driver = _CandidateSource(NoneBotConfig, selected, external_names)()
    if external:
        core = {name for name in NoneBotConfig.model_fields if name.upper() in names}
        if core:
            config = NoneBotConfig(
                _env_file=None, **{k: driver[k] for k in core & driver.keys()}
            )
            driver.update(config.model_dump(include=core))
    if not hasattr(model, "model_fields"):
        return driver
    direct = _CandidateSource(model, selected, external_names)()
    return deep_update(direct, driver)


def plugin_env_issues(
    model: type, values: dict[str, Any], changed: set[str] | None, file: str
) -> list[dict[str, Any]]:
    """按完整模型校验受影响的插件，只返回错误位置和类型，不回传校验输入。"""
    fields = getattr(model, "model_fields", None) or getattr(model, "__fields__", {})
    names = {}
    for name, field in fields.items():
        keys = environment_field_names(name, field)
        names.update(dict.fromkeys(keys, keys[0]))
    touched = names.keys() & (changed if changed is not None else names.keys())
    if not touched:
        return []
    try:
        inputs = plugin_env_inputs(model, values, external=True)
        validate = getattr(model, "model_validate", None) or model.parse_obj
        validate(inputs)
    except Exception as error:
        from zhenxun.services.nonebot_store.runtime import plugin_config_errors

        issues = []
        for path, required in plugin_config_errors(error) or [("", False)]:
            key, sep, suffix = path.partition(".")
            key = key.upper() if key and key != "__root__" else min(touched)
            issues.append(
                {
                    "code": "env_value_required" if required else "env_value_invalid",
                    "file": file,
                    "path": names.get(key, key) + sep + suffix,
                    "message": "必填配置项不能删除"
                    if required
                    else "值不符合插件配置声明或关联校验",
                    "severity": "error",
                }
            )
        return issues
    return []


ENV_KEY_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _encode_plugin_value(value: Any) -> Any:
    """让能被解析成 JSON 的文本经 Driver 二次解码后仍为字符串。"""
    if isinstance(value, str):
        try:
            json.loads(value.strip())
        except ValueError:
            return value
        return json.dumps(value, ensure_ascii=False)
    return value


def plugin_value_bindings(
    field: dict[str, Any], value: Any, alias: str
) -> dict[str, Any]:
    """生成写入 dotenv 的键值映射，结构未变时沿用已有的双下划线绑定。"""
    key = field["key"]
    sources = set(field["source_keys"])
    if sources and key not in sources and isinstance(value, dict):
        nested = {}
        stack = [(key, value)]
        while stack:
            prefix, item = stack.pop()
            if prefix in sources or not isinstance(item, dict) or not item:
                nested[prefix] = _encode_plugin_value(item)
            else:
                stack.extend(
                    (f"{prefix}__{str(k).upper()}", v) for k, v in item.items()
                )
        if nested.keys() == sources:
            return nested
    # Driver 只会覆盖小写键；大小写不同的别名直接使用 dotenv 的原文。
    return {key: _encode_plugin_value(value) if alias == alias.lower() else value}


_CVAR_RE = re.compile(r"^\s*:cvar\s+([A-Za-z_][A-Za-z0-9_]*)\s*:\s*(.+?)\s*$")


@lru_cache(maxsize=256)
def _class_attr_docstrings(cls: type) -> dict[str, str]:
    """用 AST 提取类定义中属性紧邻的三引号 docstring（PEP 258），按类缓存。

    参数:
        cls: 目标类（Pydantic 模型或 Enum）

    返回:
        dict[str, str]: 属性名 -> 清理后的说明文本
    """
    docs: dict[str, str] = {}
    for base in reversed(cls.__mro__):
        if base in (object, BaseModel, Enum):
            continue
        try:
            source = textwrap.dedent(inspect.getsource(base))
            tree = ast.parse(source)
        except (OSError, TypeError, SyntaxError, IndentationError):
            continue
        class_node = next(
            (
                node
                for node in tree.body
                if isinstance(node, ast.ClassDef) and node.name == base.__name__
            ),
            None,
        )
        if class_node is None:
            continue
        body = class_node.body
        for index, stmt in enumerate(body[:-1]):
            next_stmt = body[index + 1]
            if not (
                isinstance(next_stmt, ast.Expr)
                and isinstance(next_stmt.value, ast.Constant)
                and isinstance(next_stmt.value.value, str)
            ):
                continue
            attr_name: str | None = None
            if isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
                attr_name = stmt.target.id
            elif (
                isinstance(stmt, ast.Assign)
                and len(stmt.targets) == 1
                and isinstance(stmt.targets[0], ast.Name)
            ):
                attr_name = stmt.targets[0].id
            if attr_name:
                cleaned = inspect.cleandoc(next_stmt.value.value).strip()
                if cleaned:
                    docs[attr_name] = cleaned
    return docs


def _clean_enum_description(text: Any) -> str | None:
    """移除枚举 docstring 中的 Sphinx :cvar 指令行，只保留摘要句。"""
    if not isinstance(text, str) or not text.strip():
        return None
    if ":cvar " not in text:
        return text.strip()
    summary_lines = [
        line.strip()
        for line in text.splitlines()
        if line.strip() and not _CVAR_RE.match(line)
    ]
    return " ".join(summary_lines).strip() or None


def _enum_options(enum_cls: type[Enum]) -> list[dict[str, Any]]:
    """为 Enum 类型生成前端下拉友好选项（保留实际枚举值与可读标签）。

    参数:
        enum_cls: Enum 子类

    返回:
        list[dict[str, Any]]: [{"value": 实际值, "label": 可读标签}, ...]
    """
    cvar_labels: dict[str, str] = {}
    if isinstance(enum_cls.__doc__, str):
        for line in enum_cls.__doc__.splitlines():
            if match := _CVAR_RE.match(line):
                cvar_labels[match.group(1)] = match.group(2).strip()
    attr_docs = _class_attr_docstrings(enum_cls)
    options: list[dict[str, Any]] = []
    for member in enum_cls:
        value = comparable_value(member.value)
        note = cvar_labels.get(member.name) or attr_docs.get(member.name) or ""
        if isinstance(member.value, int) and not isinstance(member.value, bool):
            readable = note or member.name.lstrip("_") or str(value)
            label = f"{readable} ({value})" if str(value) not in readable else readable
        elif note and note.lower() != str(value).lower():
            label = f"{note} ({value})" if str(value) not in note else note
        else:
            label = str(value)
        options.append({"value": value, "label": label})
    return options


def _collect_enum_types(annotation: Any, found: dict[str, type[Enum]]) -> None:
    """递归收集类型注解中引用的 Enum 子类。"""
    if annotation is None:
        return
    if isinstance(annotation, type) and issubclass(annotation, Enum):
        found.setdefault(annotation.__name__, annotation)
        return
    origin = get_origin(annotation)
    if origin is not None:
        for arg in get_args(annotation):
            _collect_enum_types(arg, found)


def _enrich_enum_definitions(
    definitions: dict[str, Any], enum_types: dict[str, type[Enum]]
) -> dict[str, Any]:
    """为 JSON Schema 的 $defs/definitions 注入枚举友好选项并清理原始 :cvar 文档。"""
    if not definitions or not enum_types:
        return definitions
    enriched = deepcopy(definitions)
    for container_key in ("$defs", "definitions"):
        bucket = enriched.get(container_key)
        if not isinstance(bucket, dict):
            continue
        for name, item in bucket.items():
            if not isinstance(item, dict) or name not in enum_types:
                continue
            item["x-enum-options"] = _enum_options(enum_types[name])
            if "description" in item:
                cleaned = _clean_enum_description(item["description"])
                if cleaned:
                    item["description"] = cleaned
                else:
                    item.pop("description", None)
    return enriched


def _plugin_schema(model: type, fields: dict) -> dict:
    """为插件表单构造可序列化的字段定义，兼容没有完整 JSON Schema 的模型。"""
    try:
        method = getattr(model, "model_json_schema", None) or model.schema
        return method(by_alias=True)
    except Exception:
        return {
            "properties": {
                name: schema_for_type(getattr(field, "annotation", Any))
                for name, field in fields.items()
            }
        }


def _plugin_fields(model, owners, values, reserved, manager, aliases):
    fields = getattr(model, "model_fields", None) or getattr(model, "__fields__", {})
    root = _plugin_schema(model, fields)
    enum_types: dict[str, type[Enum]] = {}
    for field in fields.values():
        _collect_enum_types(
            getattr(field, "outer_type_", None) or getattr(field, "annotation", None),
            enum_types,
        )
    definitions = _enrich_enum_definitions(
        {k: root[k] for k in ("$defs", "definitions") if k in root},
        enum_types,
    )
    attr_docs = _class_attr_docstrings(model)
    source = f"{model.__module__}.{model.__name__}"
    missing = object()
    startup_upper = {k.upper(): v for k, v in manager.startup_values.items()}
    external_upper = {k.upper(): v for k, v in manager.external_values.items()}
    pending = {key.upper().partition("__")[0] for key in manager.pending_keys}
    try:
        inputs = plugin_env_inputs(model, values)
    except (ValueError, TypeError, AttributeError):
        # 一个字段的 JSON 无效时，仍独立解析其余字段。
        inputs = None
    for name, field in fields.items():
        names = environment_field_names(name, field)
        key = names[0]
        if any(
            not ENV_KEY_PATTERN.fullmatch(k) or k.partition("__")[0] in reserved
            for k in names
        ):
            continue
        alias = getattr(field, "alias", None) or name
        props = root.get("properties", {})
        schema = dict(props.get(alias, props.get(name, {})))
        if not schema.get("description") and name in attr_docs:
            schema["description"] = attr_docs[name]
        annotation = getattr(field, "outer_type_", None) or field.annotation
        if (
            "enum" in schema
            and "x-enum-options" not in schema
            and isinstance(annotation, type)
            and issubclass(annotation, Enum)
        ):
            schema["x-enum-options"] = _enum_options(annotation)
        required = (
            field.is_required()
            if hasattr(field, "is_required")
            else bool(getattr(field, "required", False))
        )
        sources = [k for k in values if k.partition("__")[0] in names]
        default = schema.get("default")
        parsed = default
        valid = True
        if sources:
            try:
                selected = (
                    inputs
                    if inputs is not None
                    else plugin_env_inputs(model, {k: values[k] for k in sources})
                )
                raw = selected.get(alias, selected.get(name.lower(), missing))
                if raw is missing:
                    raise ValueError("env_value_unreadable")
                annotation = getattr(field, "outer_type_", None) or field.annotation
                parsed = parse_as(annotation, raw)
            except Exception:
                valid = False
                parsed = None
        if aliases is not None:
            aliases.setdefault(key, alias)

        external_values = {
            k: v for k, v in external_upper.items() if k.partition("__")[0] in names
        }
        external_present = bool(external_values)
        if not external_present:
            overridden = False
        elif sources:
            overridden = any(
                str(values.get(k, "")) != str(v) for k, v in external_values.items()
            )
        else:
            overridden = any(str(v) != "" for v in external_values.values())

        startup_sources = [k for k in startup_upper if k.partition("__")[0] in names]
        matches_startup = set(sources) == set(startup_sources) and all(
            values.get(k) == startup_upper.get(k) for k in sources
        )
        state = "unknown"
        if not pending.isdisjoint(names):
            state = "restart_pending"
        elif valid and not overridden and matches_startup:
            state = "applied"
        public = comparable_value(parsed) if sources else None
        yield {
            "key": key,
            "input_names": list(names),
            "source_keys": sources,
            "required": required,
            "schema": {**schema, "x-root-schema": definitions},
            "schema_sources": [source],
            "source_labels": [p.metadata.name or p.id_ for p in owners],
            "consumers": [p.id_ for p in owners],
            "readonly_reason": None,
            "value": public,
            "default_value": comparable_value(default),
            "configured": bool(sources),
            "effective_value": public if state == "applied" else None,
            "runtime_available": valid,
            "apply_state": state,
            "category": "plugins",
            "registered": True,
            "overridden": overridden,
            "external_environment_present": external_present,
            "apply_effect": "worker_restart",
        }


def plugin_environment_fields(
    models: dict[type, list[Any]],
    values: dict[str, Any],
    reserved: set[str],
    manager: Any,
    aliases: dict[str, str] | None = None,
) -> dict[str, dict[str, Any]]:
    """按实际环境变量合并同名声明，保留所有消费者并阻止冲突写入。"""
    result: dict[str, dict[str, Any]] = {}
    by_name = {}
    for model, owners in models.items():
        for field in _plugin_fields(model, owners, values, reserved, manager, aliases):
            prior = result.setdefault(field["key"], field)
            for name in field["input_names"]:
                other = by_name.setdefault(name, prior)
                if other is not prior:
                    prior["readonly_reason"] = other["readonly_reason"] = (
                        f"配置别名冲突：{name}"
                    )
            if prior is field:
                continue
            for key in ("schema_sources", "source_labels", "consumers"):
                prior[key].extend(field[key])
            prior["required"] |= field["required"]
            if prior["apply_state"] != field["apply_state"]:
                prior["apply_state"] = "unknown"
            prior["runtime_available"] &= field["runtime_available"]
            if prior["input_names"] != field["input_names"] or schema_type(
                prior["schema"]
            ) != schema_type(field["schema"]):
                prior["readonly_reason"] = "字段类型声明冲突：" + "、".join(
                    prior["schema_sources"]
                )
                prior["schema"] = {}
    return dict(sorted(result.items()))


def schema_type(schema: dict[str, Any]) -> dict[str, Any]:
    """比较声明类型而非标题、说明、展示选项或默认值。"""
    ignored = {
        "x-root-schema",
        "x-enum-options",
        "title",
        "description",
        "default",
        "examples",
    }
    result = {k: v for k, v in schema.items() if k not in ignored}
    if "$ref" in json.dumps(result):
        root = schema.get("x-root-schema", {})
        raw_defs = root.get("$defs", root.get("definitions", {}))
        result["definitions"] = {
            name: (
                {k: v for k, v in item.items() if k not in ignored}
                if isinstance(item, dict)
                else item
            )
            for name, item in raw_defs.items()
        }
    return result


def comparable_value(value: Any) -> Any:
    """Use order-independent sets and second-based durations in public values."""
    if isinstance(value, timedelta):
        return value.total_seconds()
    if isinstance(value, set | frozenset):
        return sorted(
            (comparable_value(item) for item in value),
            key=lambda item: json.dumps(item, sort_keys=True),
        )
    if isinstance(value, dict):
        return {key: comparable_value(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [comparable_value(item) for item in value]
    return configuration_value(value)


def environment_category(key: str, sources: list[str]) -> str:
    if key in {"DB_URL", "CACHE_MODE"} or key.startswith("REDIS_"):
        return "storage"
    if key.startswith(("QQ_", "ONEBOT_", "TELEGRAM_")) or key == "QBOT_ID_DATA":
        return "adapters"
    if key in CORE_FIELDS:
        return CORE_FIELDS[key][2]
    if any(
        source.startswith(("nonebot.config.", "zhenxun.configs.", "zhenxun.services."))
        for source in sources
    ):
        return "runtime"
    return "plugins"
