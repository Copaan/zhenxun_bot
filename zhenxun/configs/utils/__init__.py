from collections.abc import Callable, Iterator
from contextlib import nullcontext
import copy
from io import StringIO
from pathlib import Path
import re
import sys
from typing import Any, TypeVar

import cattrs
from nonebot.log import logger as _nonebot_logger
from nonebot.plugin import (
    Plugin,
    _current_plugin,
    get_plugin,
    get_plugin_by_module_name,
)
from pydantic import BaseModel, Field
from ruamel.yaml import YAML
from ruamel.yaml.comments import CommentedBase
from ruamel.yaml.scanner import ScannerError
import yaml

from zhenxun.configs.path_config import DATA_PATH
from zhenxun.utils.pydantic_compat import (
    _dump_pydantic_obj,
    _is_pydantic_type,
    model_dump,
    parse_as,
)

from .models import (
    AICallableParam,
    AICallableProperties,
    AICallableTag,
    BaseBlock,
    Command,
    ConfigModel,
    ConfigUIModel,
    Example,
    PluginCdBlock,
    PluginCountBlock,
    PluginExtraData,
    PluginSetting,
    RegisterConfig,
    Task,
)

_yaml = YAML(pure=True)
_yaml.indent = 2
_yaml.allow_unicode = True

try:
    from yaml import CSafeDumper as _BaseYAMLDumper
    from yaml import CSafeLoader as _BaseYAMLLoader
except ImportError:  # pragma: no cover
    from yaml import SafeDumper as _BaseYAMLDumper
    from yaml import SafeLoader as _BaseYAMLLoader


class _FastYAMLLoader(_BaseYAMLLoader):  # pyright: ignore[reportGeneralTypeIssues]
    """兼容 YAML 1.2 布尔/整数/浮点与 !!omap 的快速加载器"""


def _construct_omap(loader: _FastYAMLLoader, node: Any) -> dict[Any, Any]:
    result: dict[Any, Any] = {}
    for sub in node.value:
        for key_node, value_node in sub.value:
            result[loader.construct_object(key_node, deep=True)] = (
                loader.construct_object(value_node, deep=True)
            )
    return result


def _construct_yaml12_int(loader: _FastYAMLLoader, node: Any) -> int:
    value = str(loader.construct_scalar(node)).replace("_", "")
    if value.startswith(("0o", "0O")):
        return int(value[2:], 8)
    if value.startswith(("0x", "0X")):
        return int(value[2:], 16)
    return int(value, 10)


_FastYAMLLoader.add_constructor("tag:yaml.org,2002:omap", _construct_omap)
_FastYAMLLoader.add_constructor("tag:yaml.org,2002:int", _construct_yaml12_int)
_FastYAMLLoader.yaml_implicit_resolvers = {
    first: [
        item
        for item in resolvers
        if item[0]
        not in (
            "tag:yaml.org,2002:bool",
            "tag:yaml.org,2002:int",
            "tag:yaml.org,2002:float",
        )
    ]
    for first, resolvers in _FastYAMLLoader.yaml_implicit_resolvers.items()
}
_FastYAMLLoader.add_implicit_resolver(
    "tag:yaml.org,2002:bool",
    re.compile(r"^(?:true|True|TRUE|false|False|FALSE)$"),
    list("tTfF"),
)
_FastYAMLLoader.add_implicit_resolver(
    "tag:yaml.org,2002:int",
    re.compile(r"^(?:[-+]?[0-9]+|0o[0-7]+|0x[0-9a-fA-F]+)$"),
    list("-+0123456789"),
)
_FastYAMLLoader.add_implicit_resolver(
    "tag:yaml.org,2002:float",
    re.compile(
        r"^(?:[-+]?(?:[0-9][0-9_]*)\.[0-9_]*(?:[eE][-+]?[0-9]+)?"
        r"|[-+]?\.[0-9_]+(?:[eE][-+]?[0-9]+)?"
        r"|[-+]?[0-9][0-9_]*[eE][-+]?[0-9]+"
        r"|[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN))$"
    ),
    list("-+0123456789."),
)


def fast_load_yaml(text: str) -> Any:
    """使用 C 加速加载器按 YAML 1.2 规则解析配置文本"""
    return yaml.load(text, Loader=_FastYAMLLoader)


def fast_dump_yaml(data: Any) -> str:
    """使用 C 加速序列化器输出 YAML 文本"""
    return yaml.dump(
        data,
        Dumper=_BaseYAMLDumper,
        allow_unicode=True,
        sort_keys=False,
        indent=2,
        width=4096,
    )


T = TypeVar("T")
_MISSING = object()


class _ConfigLogger:
    @staticmethod
    def _emit(level: str, info: str, *, e: Exception | None = None) -> None:
        logger = _nonebot_logger.opt(exception=e) if e else _nonebot_logger
        getattr(logger, level)(info)

    @classmethod
    def debug(cls, info: str, *_, e: Exception | None = None, **__) -> None:
        cls._emit("debug", info, e=e)

    @classmethod
    def info(cls, info: str, *_, e: Exception | None = None, **__) -> None:
        cls._emit("info", info, e=e)

    @classmethod
    def warning(cls, info: str, *_, e: Exception | None = None, **__) -> None:
        cls._emit("warning", info, e=e)

    @classmethod
    def error(cls, info: str, *_, e: Exception | None = None, **__) -> None:
        cls._emit("error", info, e=e)


logger = _ConfigLogger()


class NoSuchConfig(Exception):
    pass


class SimpleConfigValidationError(ValueError):
    """Validation error for one registered config.yaml field."""

    def __init__(
        self,
        message: str,
        *,
        path: str | None = None,
        line: int | None = None,
        column: int | None = None,
    ) -> None:
        super().__init__(message)
        self.path = path
        self.line = line
        self.column = column


import_readers: dict[tuple[str, str], set[str]] = {}
"""导入期读取过的配置项 (模块, 键) 到读取它的插件 id"""


def plugin_config_items(plugin: Plugin) -> Iterator[tuple[str, RegisterConfig]]:
    """按注册顺序读取插件声明，导入期间从正在执行的模块取元数据。"""
    meta = plugin.metadata or getattr(plugin.module, "__plugin_meta__", None)
    extra = getattr(meta, "extra", None)
    if not isinstance(extra, dict) or not extra.get("configs"):
        return
    data = PluginExtraData.from_extra({"configs": extra["configs"]}, plugin.name)
    for config in data.configs or ():
        yield config.module or plugin.name, config


def _config_for_read(
    module: str,
    key: str,
    registered: ConfigModel | None,
    manager: "ConfigsManager | None" = None,
) -> ConfigModel | None:
    """在插件注册前按 YAML 和当前声明解析读值，不提交未加载成功的声明。"""
    importing = _current_plugin.get()
    if importing is not None:
        import_readers.setdefault((module, key), set()).add(importing.id_)
        owner = importing
    elif registered is not None:
        return registered
    else:
        if manager is None:
            from zhenxun.configs.config import Config

            manager = Config
        if getattr(manager, "_reconciled", False):
            return registered
        # 原生启动钩子可能先于统一的配置登记运行。
        owner = get_plugin(module) or sys._getframe(2).f_globals.get("__plugin__")
    if not isinstance(owner, Plugin):
        return registered

    if manager is None:
        from zhenxun.configs.config import Config

        manager = Config
    value = manager._get_simple_config_value(module, key)
    while owner is not None:
        for group, field in plugin_config_items(owner):
            if group != module or field.key.upper() != key:
                continue
            if value is _MISSING:
                value = registered.value if registered else field.value
            return ConfigModel(
                value=copy.deepcopy(_dump_pydantic_obj(value)),
                default_value=_dump_pydantic_obj(field.default_value),
                type=field.type,
                arg_parser=field.arg_parser,
            )
        owner = owner.parent_plugin
    # 构造元数据本身也可能读取尚未注册的配置。
    if importing is not None and registered is None and value is not _MISSING:
        return ConfigModel(value=copy.deepcopy(value))
    return registered


class ConfigGroup(BaseModel):
    """
    配置组
    """

    module: str
    """模块名"""
    name: str | None = None
    """插件名"""
    configs: dict[str, ConfigModel] = Field(default_factory=dict)
    """配置项列表"""
    plugins: list[str] = Field(default_factory=list)
    """注册过此配置组的插件"""

    def get(self, c: str, default: Any = None, *, build_model: bool = True) -> Any:
        """
        获取配置项的值。如果指定了类型，会自动构建实例。
        """
        key = c.upper()
        cfg = _config_for_read(self.module, key, self.configs.get(key))

        if cfg is None:
            return default

        value_to_process = cfg.value if cfg.value is not None else cfg.default_value

        if value_to_process is None:
            return default

        if cfg.arg_parser:
            try:
                return cfg.arg_parser(value_to_process)
            except Exception as e:
                logger.debug(
                    f"配置项类型转换 MODULE: [<u><y>{self.module}</y></u>] | "
                    f"KEY: [<u><y>{key}</y></u>] 的自定义解析器失败，将使用原始值",
                    e=e,
                )
                return value_to_process

        if not build_model or not cfg.type:
            return value_to_process

        try:
            if _is_pydantic_type(cfg.type):
                parsed_value = parse_as(cfg.type, value_to_process)
                return parsed_value
            else:
                structured_value = cattrs.structure(value_to_process, cfg.type)
                return structured_value
        except Exception as e:
            logger.error(
                f"❌ 配置项 '{self.module}.{key}' 自动类型转换失败 "
                f"(目标类型: {cfg.type})，将返回原始值。请检查配置文件格式。错误: {e}",
                e=e,
            )
            return value_to_process

    def to_dict(self, **kwargs):
        return model_dump(self, **kwargs)


class ConfigsManager:
    """
    插件配置 与 资源 管理器
    """

    import_readers = import_readers
    """导入期读取过的配置项 (模块, 键) 到读取它的插件 id"""

    def __init__(self, file: Path):
        self._data: dict[str, ConfigGroup] = {}
        self._simple_data: dict = {}
        self._simple_file = DATA_PATH / "config.yaml"
        self._reconciled = False
        self.add_module = []
        if file:
            file.parent.mkdir(exist_ok=True, parents=True)
            self.file = file
            self.load_data()
        if self._simple_file.exists():
            self._load_simple_data(raise_on_error=True)
            self._apply_simple_data(warn_unknown=False)

    @staticmethod
    def _mapping_location(mapping: Any, key: Any) -> tuple[int | None, int | None]:
        try:
            line, column = mapping.lc.key(key)
            return int(line) + 1, int(column) + 1
        except (AttributeError, KeyError, TypeError, ValueError):
            return None, None

    def _validate_simple_candidate(self, simple_data: dict) -> None:
        for module, module_data in simple_data.items():
            config_group = self._data.get(str(module))
            if config_group is None:
                continue
            if not isinstance(module_data, dict):
                line, column = self._mapping_location(simple_data, module)
                raise SimpleConfigValidationError(
                    f"配置组 {module} 必须是映射。",
                    path=str(module),
                    line=line,
                    column=column,
                )
            for raw_key, value in module_data.items():
                key = str(raw_key).upper()
                config_key = self._find_mapping_key(config_group.configs, key)
                if config_key is None:
                    continue
                config = config_group.configs[config_key]
                if value is None:
                    continue
                try:
                    if config.arg_parser:
                        config.arg_parser(value)
                    elif config.type:
                        if _is_pydantic_type(config.type):
                            parse_as(config.type, value)
                        else:
                            cattrs.structure(value, config.type)
                except Exception as error:
                    line, column = self._mapping_location(module_data, raw_key)
                    raise SimpleConfigValidationError(
                        f"配置项 {module}.{key} 的值不符合声明类型。",
                        path=f"{module}.{key}",
                        line=line,
                        column=column,
                    ) from error

    def _load_simple_data(self, *, raise_on_error: bool = False) -> bool:
        if not self._simple_file.exists():
            self._simple_data = {}
            return True
        raw_text: str | None = None
        try:
            raw_text = self._simple_file.read_text(encoding="utf8")
            simple_data = fast_load_yaml(raw_text) or {}
        except (yaml.YAMLError, ScannerError) as e:
            mark = getattr(e, "problem_mark", None)
            line = int(mark.line) + 1 if mark is not None else None
            column = int(mark.column) + 1 if mark is not None else None
            message = (
                f"{e}\n**********************************************\n"
                f"****** 可能为config.yaml配置文件填写不规范 ******\n"
                f"**********************************************"
            )
            if raise_on_error:
                raise SimpleConfigValidationError(
                    "config.yaml YAML 语法无效。",
                    line=line,
                    column=column,
                ) from e
            logger.warning(f"读取config.yaml失败，已跳过本次重载: {message}", e=e)
            return False
        except Exception as e:
            if raise_on_error:
                mark = getattr(e, "problem_mark", None)
                if mark is not None:
                    raise SimpleConfigValidationError(
                        "config.yaml YAML 语法无效。",
                        line=int(mark.line) + 1,
                        column=int(mark.column) + 1,
                    ) from e
                raise RuntimeError(f"读取config.yaml失败: {e}") from e
            logger.warning(f"读取config.yaml失败，已跳过本次重载: {e}", e=e)
            return False
        if not isinstance(simple_data, dict):
            message = "config.yaml 顶层必须为字典，已忽略当前内容。"
            if raise_on_error:
                raise ValueError(message)
            logger.warning(message)
            return False
        try:
            self._validate_simple_candidate(simple_data)
        except SimpleConfigValidationError as e:
            if raise_on_error:
                if e.line is None and raw_text is not None:
                    try:
                        located = _yaml.load(raw_text)
                        if isinstance(located, dict):
                            self._validate_simple_candidate(located)
                    except SimpleConfigValidationError as located_err:
                        raise located_err from e.__cause__
                    except Exception:
                        pass
                raise
            logger.warning(f"读取config.yaml失败，已跳过本次重载: {e}", e=e)
            return False
        self._simple_data = simple_data
        return True

    @staticmethod
    def _find_mapping_key(data: dict, key: str) -> str | None:
        if key in data:
            return key
        upper_key = key.upper()
        for raw_key in data:
            if str(raw_key).upper() == upper_key:
                return raw_key
        return None

    def _get_simple_config_value(self, module: str, key: str) -> Any:
        module_data = self._simple_data.get(module)
        if not isinstance(module_data, dict):
            return _MISSING
        simple_key = self._find_mapping_key(module_data, key.upper())
        if simple_key is None:
            return _MISSING
        return module_data[simple_key]

    def stored_value(self, module: str, key: str) -> Any:
        """声明注册前读取旧配置，简易配置优先，不补入新声明的默认值。"""
        value = self._get_simple_config_value(module, key)
        if value is not _MISSING:
            return copy.deepcopy(value)
        group = self._data.get(module)
        if group and (name := self._find_mapping_key(group.configs, key)):
            return copy.deepcopy(group.configs[name].value)
        return None

    def _apply_simple_data(self, *, warn_unknown: bool) -> None:
        for module, module_data in self._simple_data.items():
            if not isinstance(module_data, dict):
                if warn_unknown:
                    logger.warning(f"配置组 {module} 不是字典，已跳过。")
                continue
            config_group = self._data.get(module)
            if not config_group:
                if warn_unknown:
                    logger.warning(f"未知配置组 {module}，已跳过。")
                continue
            for raw_key, value in module_data.items():
                key = str(raw_key).upper()
                config_key = self._find_mapping_key(config_group.configs, key)
                if config_key is None:
                    if warn_unknown:
                        logger.warning(f"未知配置项 {module}.{raw_key}，已跳过。")
                    continue
                config_group.configs[config_key].value = value

    def set_name(self, module: str, name: str):
        """设置插件配置中文名出

        参数:
            module: 模块名
            name: 中文名称

        异常:
            ValueError: module不能为为空
        """
        if not module:
            raise ValueError("set_name: module不能为为空")
        if data := self._data.get(module):
            data.name = name

    def _merge_dicts(self, new_data: dict, original_data: dict) -> dict:
        """合并两个字典，只进行key值的新增和删除操作，不修改原有key的值

        递归处理嵌套字典，确保所有层级的key保持一致

        参数:
            new_data: 新数据字典
            original_data: 原数据字典

        返回:
            合并后的字典
        """
        result = dict(original_data)

        for key, value in new_data.items():
            if key not in original_data:
                result[key] = value
            elif isinstance(value, dict) and isinstance(original_data[key], dict):
                result[key] = self._merge_dicts(value, original_data[key])

        return result

    def _normalize_config_data(
        self,
        value: Any,
        original_value: Any = _MISSING,
    ) -> Any:
        """标准化配置数据，处理BaseModel和字典的情况

        参数:
            value: 要标准化的值
            original_value: 原始值/用户配置值，用于保留用户配置并补齐字典默认项

        返回:
            标准化后的值
        """
        processed_value = _dump_pydantic_obj(value)

        if original_value is _MISSING:
            return processed_value

        processed_original = _dump_pydantic_obj(original_value)
        if isinstance(processed_value, dict) and isinstance(processed_original, dict):
            return self._merge_dicts(processed_value, processed_original)
        if processed_original is not None:
            return processed_original
        return processed_value

    def add_plugin_config(
        self,
        module: str,
        key: str,
        value: Any,
        *,
        help: str | None = None,
        default_value: Any = None,
        type: type | None = None,
        arg_parser: Callable | None = None,
        ui: ConfigUIModel | dict[str, Any] | None = None,
        plugin: str | None = None,
        _override: bool = False,
    ):
        """为插件添加一个配置，不会被覆盖，只有第一个生效

        参数:
            module: 模块
            key: 键
            value: 值
            help: 配置注解.
            default_value: 默认值.
            type: 值类型.
            arg_parser: 值解析器，一般与webui配合使用.
            ui: WebUI 展示元数据.
            plugin: 注册配置的插件名，为空时按调用方模块识别.
            _override: 强制覆盖值.

        异常:
            ValueError: module和key不能为为空
            ValueError: 填写错误
        """
        key = key.upper()
        if not module or not key:
            raise ValueError("add_plugin_config: module和key不能为为空")

        existing_value = _MISSING
        if module in self._data and (config := self._data[module].configs.get(key)):
            existing_value = config.value

        simple_value = self._get_simple_config_value(module, key)
        if simple_value is _MISSING:
            processed_value = self._normalize_config_data(value, existing_value)
        else:
            processed_value = self._normalize_config_data(value, simple_value)
        processed_default_value = self._normalize_config_data(default_value)

        self.add_module.append(f"{module}:{key}".lower())
        if plugin is None and (
            owner := get_plugin_by_module_name(
                sys._getframe(1).f_globals.get("__name__", "")
            )
        ):
            plugin = owner.name
        if module in self._data and (config := self._data[module].configs.get(key)):
            config.help = help
            config.arg_parser = arg_parser
            config.type = type
            config.ui = ConfigUIModel(**ui) if isinstance(ui, dict) else ui
            if simple_value is not _MISSING or _override:
                config.value = processed_value
                config.default_value = processed_default_value
        else:
            key = key.upper()
            if not self._data.get(module):
                self._data[module] = ConfigGroup(module=module)
            self._data[module].configs[key] = ConfigModel(
                value=processed_value,
                help=help,
                default_value=processed_default_value,
                type=type,
                arg_parser=arg_parser,
                ui=ConfigUIModel(**ui) if isinstance(ui, dict) else ui,
            )
        if plugin and plugin not in self._data[module].plugins:
            self._data[module].plugins.append(plugin)

    def set_config(
        self,
        module: str,
        key: str,
        value: Any,
        auto_save: bool = False,
    ):
        """设置配置值

        参数:
            module: 模块名
            key: 配置名称
            value: 值
            auto_save: 自动保存.
        """
        if auto_save:
            self.update_configs(module, {key: value})
        elif module in self._data:
            self._assign(module, key, value)

    def _assign(self, module: str, key: str, value: Any) -> None:
        key = key.upper()
        value = copy.deepcopy(value)
        # 首次注册时会从简易配置取值，不能让旧值反向覆盖本次赋值。
        simple = self._simple_data.setdefault(module, {})
        simple[self._find_mapping_key(simple, key) or key] = value
        if config := self._data[module].configs.get(key):
            config.value = value
        else:
            self.add_plugin_config(module, key, value)

    @staticmethod
    def _edit(startup: bool = False):
        """主动变更先核验再改内存；启动补项只在提交文件时核验。"""
        from zhenxun.services.migration.state import configuration_guard

        return nullcontext() if startup else configuration_guard(manual=True)

    def update_configs(self, module: str, values: dict[str, Any]) -> None:
        """主动修改同一模块的配置，在修改内存前核验迁移归属并一次保存。"""
        if module not in self._data:
            return
        with self._edit():
            for key, value in values.items():
                self._assign(module, key, value)
            self._save_files(self.file, True)

    def get_config(
        self,
        module: str,
        key: str,
        default: Any = None,
        *,
        build_model: bool = True,
    ) -> Any:
        """
        获取指定配置值，自动构建Pydantic模型或其它类型实例。
        - 兼容Pydantic V1/V2。
        - 支持 list[BaseModel] 等泛型容器。
        - 优先使用Pydantic原生方式解析，失败后回退到cattrs。
        """
        key = key.upper()
        config_group = self._data.get(module)
        config = _config_for_read(
            module, key, config_group.configs.get(key) if config_group else None, self
        )
        if not config:
            return copy.deepcopy(default)

        value_to_process = (
            config.value if config.value is not None else config.default_value
        )
        if value_to_process is None:
            return copy.deepcopy(default)

        value_to_process = copy.deepcopy(value_to_process)

        if config.arg_parser:
            try:
                return config.arg_parser(value_to_process)
            except Exception as e:
                logger.debug(
                    f"配置项类型转换 MODULE: [<u><y>{module}</y></u>]"
                    f" | KEY: [<u><y>{key}</y></u>] 将使用原始值",
                    e=e,
                )

        if config.type:
            if _is_pydantic_type(config.type):
                if build_model:
                    try:
                        return parse_as(config.type, value_to_process)
                    except Exception as e:
                        logger.warning(
                            f"pydantic类型转换失败 MODULE: [<u><y>{module}</y></u>] | "
                            f"KEY: [<u><y>{key}</y></u>].",
                            e=e,
                        )
            else:
                try:
                    return cattrs.structure(value_to_process, config.type)
                except Exception as e:
                    logger.warning(
                        f"cattrs类型转换失败 MODULE: [<u><y>{module}</y></u>] | "
                        f"KEY: [<u><y>{key}</y></u>].",
                        e=e,
                    )

        return value_to_process

    @staticmethod
    def forget_import_readers(plugin_ids: set[str] | frozenset[str]) -> None:
        """移除插件在导入期读取配置的记录

        参数:
            plugin_ids: 插件 id
        """
        for dependency, readers in list(import_readers.items()):
            readers -= plugin_ids
            if not readers:
                import_readers.pop(dependency, None)

    def get(self, key: str) -> ConfigGroup:
        """获取插件配置数据

        参数:
            key: 键，一般为模块名

        返回:
            ConfigGroup: ConfigGroup
        """
        if key not in self._data:
            self._data[key] = ConfigGroup(module=key)
        return self._data[key]

    def save(
        self,
        path: str | Path | None = None,
        save_simple_data: bool = False,
        *,
        startup: bool = False,
    ):
        """保存数据

        参数:
            path: 路径.
            save_simple_data: 同时保存至config.yaml.
            startup: 启动补项允许推迟或交由验证 Worker 记入回滚日志。
        """
        with self._edit(startup):
            self._save_files(Path(path or self.file), save_simple_data, startup=startup)

    def _save_files(
        self, path: Path, save_simple_data: bool, *, startup: bool = False
    ) -> None:
        from zhenxun.services.migration.state import (
            configuration_guard,
            write_worker_configurations,
        )

        documents = {}
        if save_simple_data:
            documents[self._simple_file] = self._dump_yaml(self._simple_data)
        save_data = {
            module: {
                config_key: model_dump(config_model, exclude={"type", "arg_parser"})
                for config_key, config_model in config_group.configs.items()
            }
            for module, config_group in self._data.items()
        }
        documents[path] = self._dump_yaml(save_data)
        for target, content in list(documents.items()):
            try:
                if target.read_text(encoding="utf8") == content:
                    del documents[target]
            except OSError:
                pass
        if not documents:
            return
        with configuration_guard() if startup else nullcontext() as migration:
            if migration:
                write_worker_configurations(migration, documents)
            else:
                for target, content in documents.items():
                    target.write_text(content, encoding="utf8")

    @staticmethod
    def _dump_yaml(data: dict) -> str:
        if isinstance(data, CommentedBase):
            stream = StringIO()
            _yaml.dump(data, stream)
            return stream.getvalue()
        return fast_dump_yaml(data)

    def remove_groups(
        self,
        modules: set[str],
        keys: dict[str, set[str]] | None = None,
        *,
        startup: bool = False,
    ) -> None:
        """删除配置组或其中的配置项，并保存 plugins2config.yaml 与 config.yaml

        参数:
            modules: 整组删除的配置组名称
            keys: 只删除部分配置项的配置组及其配置键
            startup: 是否由启动清理触发
        """
        with self._edit(startup):
            changed = self.discard_groups(modules, keys)
            if changed is not None:
                self._save_files(self.file, changed, startup=startup)

    def discard_groups(
        self, modules: set[str], keys: dict[str, set[str]] | None = None
    ) -> bool | None:
        """仅清理内存，返回简易配置是否变化；没有匹配的配置组时返回 None。"""
        keys = {module: set(items) for module, items in (keys or {}).items() if items}
        targets = (modules | set(keys)) & (set(self._data) | set(self._simple_data))
        if not targets:
            return None
        simple_changed = bool(modules & set(self._simple_data))
        dropped = {f"{module}:".lower() for module in modules}
        self.add_module = [
            item for item in self.add_module if not item.startswith(tuple(dropped))
        ]
        for module in modules:
            self._data.pop(module, None)
            self._simple_data.pop(module, None)
        for module, items in keys.items():
            upper = {key.upper() for key in items}
            entries = {f"{module}:{key}".lower() for key in upper}
            self.add_module = [item for item in self.add_module if item not in entries]
            if group := self._data.get(module):
                for key in [key for key in group.configs if key.upper() in upper]:
                    group.configs.pop(key)
                if not group.configs:
                    self._data.pop(module)
            stored = self._simple_data.get(module)
            if isinstance(stored, dict):
                for key in [key for key in stored if str(key).upper() in upper]:
                    stored.pop(key)
                    simple_changed = True
                if not stored:
                    self._simple_data.pop(module)
        return simple_changed

    def plugin_groups(self, plugins: set[str]) -> set[str]:
        """只属于这些插件的配置组：由它们注册且没有其他插件共用，或与插件同名且
        没有其他插件注册

        参数:
            plugins: 插件名

        返回:
            set[str]: 配置组名
        """
        return {
            module
            for module, group in self._data.items()
            if ((owners := set(group.plugins)) and owners <= plugins)
            or (not owners and module in plugins)
        }

    def stale_configs(self) -> dict[str, list[str]]:
        """本次运行中没有插件注册的配置项，以及没有配置项也没有插件注册的空配置组，
        通常来自已卸载的插件或插件旧版本

        返回:
            dict[str, list[str]]: 配置组名到未注册配置键的映射
        """
        registered = set(self.add_module)
        result = {}
        for module, group in self._data.items():
            stale = [
                key
                for key in group.configs
                if f"{module}:{key}".lower() not in registered
            ]
            if stale or not (group.configs or group.plugins):
                result[module] = stale
        return result

    def snapshot_runtime_values(self) -> tuple[dict, dict[str, dict[str, Any]]]:
        """Capture mutable config values for transactional runtime reloads."""
        values = {
            module: {
                key: copy.deepcopy(config.value)
                for key, config in group.configs.items()
            }
            for module, group in self._data.items()
        }
        return copy.deepcopy(self._simple_data), values

    def restore_runtime_values(
        self, snapshot: tuple[dict, dict[str, dict[str, Any]]]
    ) -> None:
        """Restore a snapshot created by snapshot_runtime_values()."""
        simple_data, values = snapshot
        self._simple_data = copy.deepcopy(simple_data)
        for module, module_values in values.items():
            group = self._data.get(module)
            if group is None:
                continue
            for key, value in module_values.items():
                if config := group.configs.get(key):
                    config.value = copy.deepcopy(value)

    def reload(self, *, strict: bool = False, startup: bool = False) -> None:
        """重新加载配置文件"""
        with self._edit(startup):
            if not self._load_simple_data(raise_on_error=strict):
                return
            self._apply_simple_data(warn_unknown=True)
            self._save_files(self.file, False, startup=startup)

    def load_data(self):
        """加载数据

        异常:
            ValueError: 配置文件为空！
        """
        if not self.file.exists():
            return
        temp_data = fast_load_yaml(self.file.read_text(encoding="utf8"))
        if not temp_data:
            from zhenxun.services.migration.restore import business_blocked

            if business_blocked():
                logger.warning("迁移期间配置为空，保留原文件，不自动删除。")
                return
            self.file.unlink()
            raise ValueError(
                "配置文件为空！\n"
                "***********************************************************\n"
                "****** 配置文件 plugins2config.yaml 为空，已删除，请重启 ******\n"
                "***********************************************************"
            )
        count = 0
        for module in temp_data:
            config_group = ConfigGroup(module=module)
            for config in temp_data[module]:
                config_group.configs[config] = ConfigModel(**temp_data[module][config])
                count += 1
            self._data[module] = config_group
        logger.info(
            f"加载配置完成，共加载 <u><y>{len(temp_data)}</y></u> 个配置组及对应"
            f" <u><y>{count}</y></u> 个配置项"
        )

    def get_data(self) -> dict[str, ConfigGroup]:
        return copy.deepcopy(self._data)

    def is_empty(self) -> bool:
        return not bool(self._data)

    def keys(self):
        return self._data.keys()

    def __str__(self):
        return str(self._data)

    def __setitem__(self, key, value):
        self._data[key] = value

    def __getitem__(self, key):
        return self._data[key]


__all__ = [
    "AICallableParam",
    "AICallableProperties",
    "AICallableTag",
    "BaseBlock",
    "Command",
    "ConfigGroup",
    "ConfigModel",
    "ConfigsManager",
    "Example",
    "NoSuchConfig",
    "PluginCdBlock",
    "PluginCountBlock",
    "PluginExtraData",
    "PluginSetting",
    "RegisterConfig",
    "Task",
    "fast_dump_yaml",
    "fast_load_yaml",
]
