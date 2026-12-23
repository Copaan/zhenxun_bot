from collections.abc import Callable
import inspect
import re
from typing import Annotated, Any, get_args, get_origin, get_type_hints

from pydantic import BaseModel, Field, create_model
from pydantic.fields import FieldInfo

from zhenxun.services.ai.run.di import DependencyInjector
from zhenxun.utils.pydantic_compat import model_json_schema


def _parse_docstring(docstring: str | None) -> tuple[str, dict[str, str]]:
    """解析文档字符串，解耦提取主描述和参数描述"""
    if not docstring:
        return "", {}

    lines = docstring.strip().splitlines()
    main_desc_lines = []
    params: dict[str, str] = {}

    section_header = re.compile(r"^\s*(?:Args|Arguments|Parameters|参数)\s*[:：]\s*$")
    return_header = re.compile(r"^\s*(?:Returns|Return|返回)\s*[:：]\s*$")
    param_pattern = re.compile(r"^\s*(\**\w+)(?:\s*\(.*?\))?\s*[:：]\s*(.*)")

    current_section = "main"
    last_param = None

    for line in lines:
        stripped = line.strip()
        if not stripped:
            if current_section == "main":
                main_desc_lines.append("")
            continue

        if section_header.match(line):
            current_section = "params"
            continue
        elif return_header.match(line):
            current_section = "returns"
            continue

        if current_section == "main":
            main_desc_lines.append(line.strip())
        elif current_section == "params":
            match = param_pattern.match(line)
            if match:
                param_name = match.group(1).lstrip("*")
                param_desc = match.group(2).strip()
                params[param_name] = param_desc
                last_param = param_name
            elif last_param and line.startswith(" ") and stripped:
                params[last_param] += f" {stripped}"

    main_desc = "\n".join(main_desc_lines).strip()
    return main_desc, params


def build_tool_model(func: Callable) -> tuple[dict, type[BaseModel]]:
    """利用 pydantic.create_model 从函数签名动态构建绝对严谨的 JSON Schema 及验证模型"""
    sig = inspect.signature(func)
    type_hints = get_type_hints(func, include_extras=True)
    _, doc_params = _parse_docstring(func.__doc__)

    field_definitions = {}

    for name, param in sig.parameters.items():
        if name in ("self", "cls", "args", "kwargs"):
            continue

        if DependencyInjector.can_resolve_statically(param):
            continue

        anno = type_hints.get(name, Any)
        desc = doc_params.get(name, "")
        default_val = param.default

        user_desc = None
        if isinstance(default_val, FieldInfo) and default_val.description:
            user_desc = default_val.description
        elif get_origin(anno) is Annotated:
            for arg in get_args(anno)[1:]:
                if isinstance(arg, FieldInfo) and arg.description:
                    user_desc = arg.description
                    break

        final_desc = user_desc or desc

        if isinstance(default_val, FieldInfo):
            field_info = default_val
            if not field_info.description and final_desc:
                field_info.description = final_desc
            field_definitions[name] = (anno, field_info)
        else:
            if default_val is inspect.Parameter.empty:
                field_info = Field(..., description=final_desc)
            else:
                field_info = Field(default=default_val, description=final_desc)
            field_definitions[name] = (anno, field_info)

    try:
        DynamicModel = create_model(
            f"DynamicToolModel_{func.__name__}", **field_definitions
        )
        schema_def = model_json_schema(DynamicModel, mode="serialization")
    except Exception as e:
        error_msg = str(e)
        raise ValueError(
            f"无法为工具 '{func.__name__}' 生成合法的 JSON Schema。\n"
            "原因：函数的参数中包含了大模型无法解析的复杂类型"
            "（如 Bot, Event, 自定义类等）。\n"
            "💡 修复建议：需要 Bot、Event 等框架对象时，"
            "请声明 `context: RunContext` 参数并通过 context.get_bot() 等方法获取，"
            "该参数会自动注入，不会发给大模型。\n"
            f"底层报错：{error_msg}"
        ) from e

    schema_def.pop("title", None)

    return schema_def, DynamicModel


_TYPES = {
    "integer": "整数",
    "number": "数字",
    "string": "字符串",
    "boolean": "布尔值",
    "array": "数组",
    "object": "对象",
    "int": "整数",
    "float": "数字",
    "bool": "布尔值",
    "list": "数组",
    "dict": "对象",
}
_BOUNDS = {"gt": ">", "ge": ">=", "lt": "<", "le": "<="}


def validation_hint(errors: list, schema: dict | None) -> str:
    """只反馈出错的字段和约束，不回显实参、校验器异常或整份 Schema。"""
    properties = (schema or {}).get("properties", {})
    issues = []
    for error in errors[:3]:
        loc = error.get("loc") or ()
        field = ".".join(map(str, loc))[:64] or "参数"
        spec = properties.get(loc[0], {}) if len(loc) == 1 else {}
        kind = error["type"]
        ctx = error.get("ctx") or {}
        expected = _TYPES.get(spec.get("type"))
        if kind == "missing":
            issue = f"缺少 {field}" + (f"（{expected}）" if expected else "")
        elif kind in {"literal_error", "enum"} and "expected" in ctx:
            choices = "、".join(map(str, spec.get("enum", []))) or str(ctx["expected"])
            issue = f"{field} 可选值：{choices[:80]}"
        elif bound := next((key for key in _BOUNDS if key in ctx), None):
            issue = f"{field} 应 {_BOUNDS[bound]} {ctx[bound]}"
        elif "max_length" in ctx or "min_length" in ctx:
            limit = "max_length" if "max_length" in ctx else "min_length"
            bound = "最多" if limit == "max_length" else "至少"
            issue = f"{field} 长度{bound} {ctx[limit]}"
        else:
            expected = expected or _TYPES.get(kind.split("_")[0])
            issue = f"{field} 应为{expected}" if expected else f"{field} 格式不符"
        issues.append(issue)
    if len(errors) > 3:
        issues.append(f"另有 {len(errors) - 3} 项错误")
    return "；".join(issues) + "。"
