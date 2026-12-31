"""源码插件的静态运行声明。目录由入口限定，不递归发现项目或执行构建。"""

from collections.abc import Iterable
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import platform
from stat import S_ISREG

from packaging.requirements import Requirement
from packaging.specifiers import InvalidSpecifier, SpecifierSet
from packaging.utils import canonicalize_name
from packaging.version import Version

DECLARATION_FILES = ("requirement.txt", "requirements.txt", "pyproject.toml")
DECLARATION_ERRORS = {
    "dependency_requirement_option_forbidden": "依赖声明包含安装器参数",
    "dependency_requirement_direct_url": "依赖声明包含直链或本地路径",
    "dependency_requirement_invalid": "依赖声明格式错误",
    "dependency_project_invalid": "pyproject.toml 项目声明格式错误",
    "dependency_project_dynamic": "不自动解析动态运行依赖",
    "python_requirement_invalid": "插件的 Python 版本声明无效",
    "python_version_incompatible": "当前 Python 版本不满足插件要求",
    "dependency_source_unreadable": "插件依赖声明不可读",
    "dependency_source_missing": "插件依赖声明文件不存在",
}


def declaration_files(*directories: Path) -> list[Path]:
    """只列出指定目录直属声明，保留断链供读取时报告错误。"""
    return [
        path
        for directory in dict.fromkeys(directories)
        for name in DECLARATION_FILES
        if (path := directory / name).exists() or path.is_symlink()
    ]


def dependency_files(root: Path) -> set[Path]:
    """热加载时忽略只有工具配置或项目元数据的 TOML。"""
    files = declaration_files(root)
    if len(files) == 1 and files[0].name == "pyproject.toml":
        try:
            if not read_declarations(files).owners:
                return set()
        except (OSError, RuntimeError, ValueError):
            # 由维护流程统一报告无效声明，不能据此判定可热加载。
            pass
    return set(files)


def _parse(values: Iterable[str], warnings: list[str] | None) -> list[Requirement]:
    """仅压缩包预览允许逐条展示错误，确认时严格解析。"""
    from .nonebot_store.dependencies import DependencyAnalysisError, parse_requirement

    result = []
    for index, value in enumerate(values, 1):
        try:
            result.append(parse_requirement(value))
        except DependencyAnalysisError as error:
            reason = DECLARATION_ERRORS.get(error.code, "依赖声明无效")
            message = f"第 {index} 条：{reason}（{error.code}）"
            if warnings is None:
                raise DependencyAnalysisError(error.code, message) from None
            warnings.append(message)
    return result


def _applicable(values: list[Requirement], active_only: bool) -> list[str]:
    return list(
        dict.fromkeys(
            str(req)
            for req in values
            if not active_only or not req.marker or req.marker.evaluate({"extra": ""})
        )
    )


def normalize_requirements(values: Iterable[str]) -> list[str]:
    """按同一套规则处理发行元数据和用户追加的依赖。"""
    return _applicable(_parse(values, None), True)


@dataclass(frozen=True, slots=True)
class PluginDeclarations:
    """无来源与声明为空不同；保留各文件独立归属，求解时合并去重。"""

    owners: dict[str, list[str]]
    project: str = ""
    version: str = ""
    digest: str = ""

    @property
    def requirements(self) -> list[str]:
        return list(dict.fromkeys(v for lines in self.owners.values() for v in lines))


def _read_project(
    path: Path, *, has_text: bool
) -> tuple[list[str] | None, str, str, str]:
    """只读取插件自身的静态运行依赖，不执行构建或展开可选依赖。"""
    from .nonebot_store.dependencies import DependencyAnalysisError, tomllib

    try:
        project = tomllib.loads(path.read_text(encoding="utf-8-sig")).get("project", {})
    except ValueError as error:
        raise DependencyAnalysisError("dependency_project_invalid") from error
    if not isinstance(project, dict):
        raise DependencyAnalysisError("dependency_project_invalid")
    dynamic = project.get("dynamic", [])
    if not isinstance(dynamic, list) or not all(isinstance(v, str) for v in dynamic):
        raise DependencyAnalysisError("dependency_project_invalid")
    # 部分项目由构建器从 requirements.txt 动态生成依赖，只使用现成文本。
    if "requires-python" in dynamic or (
        "dependencies" in dynamic and (not has_text or "dependencies" in project)
    ):
        raise DependencyAnalysisError("dependency_project_dynamic")
    name, version = project.get("name", ""), project.get("version", "")
    if not isinstance(name, str) or not isinstance(version, str):
        raise DependencyAnalysisError("dependency_project_invalid")
    try:
        if "name" in project:
            name = canonicalize_name(name, validate=True)
        if "version" in project:
            version = str(Version(version))
    except ValueError as error:
        raise DependencyAnalysisError("dependency_project_invalid") from error
    python = project.get("requires-python", "")
    if "requires-python" in project:
        if not isinstance(python, str) or not python.strip():
            raise DependencyAnalysisError("python_requirement_invalid")
        try:
            spec = SpecifierSet(python)
        except InvalidSpecifier as error:
            raise DependencyAnalysisError("python_requirement_invalid") from error
        if not spec.contains(platform.python_version(), prereleases=True):
            raise DependencyAnalysisError("python_version_incompatible")
        python = str(spec)
    values = project.get("dependencies")
    if values is not None and (
        not isinstance(values, list) or not all(isinstance(v, str) for v in values)
    ):
        raise DependencyAnalysisError("dependency_project_invalid")
    return values, name, version, python


def read_declarations(
    files: Iterable[Path],
    *,
    active_only: bool = True,
    warnings: list[str] | None = None,
) -> PluginDeclarations:
    """读取同一插件的文本和静态项目声明，项目根在前、实际入口在后。"""
    from .nonebot_store.dependencies import DependencyAnalysisError, requirement_lines

    owners = {}
    project = version = digest = ""
    paths = sorted(dict.fromkeys(files), key=lambda p: p.name == "pyproject.toml")
    has_text = any(p.name != "pyproject.toml" for p in paths)
    for path in paths:
        try:
            if path.resolve() != path.absolute() or not S_ISREG(path.stat().st_mode):
                raise DependencyAnalysisError("dependency_source_unreadable")
            if path.name == "pyproject.toml":
                values, name, ver, python = _read_project(path, has_text=has_text)
                parsed = _parse(values or [], warnings)
                # 沿用已有事务证据，不让开发组或可选依赖变化作废暂存计划。
                if name or ver or python or values is not None:
                    project, version = name, ver
                    raw = list(map(str, parsed)) if values is not None else None
                    evidence = json.dumps([name, ver, python, raw])
                    digest = hashlib.sha256(evidence.encode()).hexdigest()
                if values is None:
                    continue
            else:
                parsed = _parse(requirement_lines(path), warnings)
            owners[path.as_posix()] = _applicable(parsed, active_only)
        except DependencyAnalysisError as error:
            reason = DECLARATION_ERRORS.get(error.code, "依赖声明不可用")
            raise DependencyAnalysisError(
                error.code, f"{path.name}: {reason}", details=error.details
            ) from None
        except (OSError, UnicodeError) as error:
            code = (
                "dependency_source_missing"
                if isinstance(error, FileNotFoundError)
                else "dependency_source_unreadable"
            )
            raise DependencyAnalysisError(code, path.name) from None
    return PluginDeclarations(owners, project, version, digest)
