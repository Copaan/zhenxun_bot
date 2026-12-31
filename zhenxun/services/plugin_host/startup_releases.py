"""无本地声明的手动插件：锁外核对唯一发行包，不执行或安装插件本身。"""

import ast
import asyncio
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from email.parser import BytesParser
import hashlib
from io import BytesIO
from pathlib import Path
import platform
import re
from urllib.parse import urlsplit
from zipfile import ZipFile

from packaging.specifiers import SpecifierSet
from packaging.tags import sys_tags
from packaging.utils import canonicalize_name, parse_wheel_filename
from packaging.version import Version

from zhenxun.services.network_proxy import ManagedAsyncClient
from zhenxun.services.nonebot_store import dependencies, registry
from zhenxun.services.nonebot_store.environment import EnvironmentSnapshot
from zhenxun.services.plugin_declarations import normalize_requirements
from zhenxun.services.startup_sources import (
    MAX_SOURCE_BYTES,
    SourceDeclaration,
    local_python_digest,
    python_digest,
)

_WHEEL_LIMIT = 8 * 1024 * 1024
_BATCH_LIMIT = 24 * 1024 * 1024
_TOTAL_TIMEOUT = 20


class _Skip(Exception):
    """只返回固定原因，不暴露本地内容、远端异常或下载地址。"""


def _home(value: str) -> str:
    url = urlsplit(value.strip())
    if url.scheme not in {"https", "http"} or not url.hostname or url.username:
        raise _Skip("无法确认插件主页")
    path = url.path.rstrip("/").removesuffix(".git")
    return url.netloc.lower() + (path.lower() if url.hostname == "github.com" else path)


def _hints(entry: Path) -> tuple[set[str], set[Version]]:
    """只读模块作用域（含 with、try 等）的字面版本和插件元数据。"""
    homes: set[str] = set()
    versions: set[Version] = set()

    def add(key, value):
        if not isinstance(value, ast.Constant) or not isinstance(value.value, str):
            return
        if key in {"version", "__version__"}:
            versions.add(Version(value.value))
        elif key == "homepage" and value.value:
            homes.add(_home(value.value))

    tree = ast.parse(entry.read_bytes())
    stack: list[ast.AST] = list(tree.body)
    while stack:
        node = stack.pop()
        if isinstance(node, ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        if isinstance(node, ast.Assign | ast.AnnAssign):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in targets:
                if not isinstance(target, ast.Name):
                    continue
                add(target.id, node.value)
                if target.id == "__plugin_meta__" and isinstance(node.value, ast.Call):
                    for kw in node.value.keywords:
                        add(kw.arg, kw.value)
                        if kw.arg == "extra" and isinstance(kw.value, ast.Dict):
                            for k, v in zip(kw.value.keys, kw.value.values):
                                if isinstance(k, ast.Constant):
                                    add(k.value, v)
        else:
            stack.extend(ast.iter_child_nodes(node))
    return homes, versions


def _identity(source: SourceDeclaration, rows: list[dict]) -> tuple[str, str, str]:
    if not rows:
        raise _Skip("注册表无有效的同名模块")
    projects = {canonicalize_name(row["project_link"], validate=True) for row in rows}
    if len(projects) != 1 or (source.project and source.project not in projects):
        raise _Skip("注册项目不唯一或与本地项目不符")
    entry = Path(source.directory) / "__init__.py"
    if entry.stat().st_size > 1024 * 1024:
        raise _Skip("源码入口超出核验上限")
    homes, versions = _hints(entry)
    homes.update(_home(row["homepage"]) for row in rows if row.get("homepage"))
    if len(homes) > 1:
        raise _Skip("注册主页与本地声明不符")
    if source.version:
        versions.add(Version(source.version))
    if not versions:
        versions.update(Version(row["version"]) for row in rows)
    if len(versions) != 1:
        raise _Skip("无法确定唯一发行版本")
    version = versions.pop()
    if version.local is not None:
        raise _Skip("不查询本地版本")
    return projects.pop(), str(version), next(iter(homes), "")


def _requirements(values, project: str) -> list[str]:
    """只取默认环境的运行依赖，保留声明明确指定的依赖 extras。"""
    if not isinstance(values, list) or not values:
        raise _Skip("发行包无有效运行依赖")
    if not all(isinstance(raw, str) for raw in values):
        raise _Skip("发行依赖声明格式不正确")
    active = normalize_requirements(values)
    if not active:
        raise _Skip("发行包没有适用的依赖")
    if any(dependencies.parse_requirement(value).name == project for value in active):
        raise _Skip("发行声明包含插件自身")
    return sorted(active)


def _candidate(
    metadata: dict, project: str, version: str, installed: dict[str, str]
) -> tuple[dict, list[str], str]:
    """先排除候选冲突，只有可尝试补齐时才读取 wheel。"""
    info = metadata["info"]
    if (
        canonicalize_name(info["name"], validate=True) != project
        or Version(info["version"]) != Version(version)
        or info.get("yanked")
    ):
        raise _Skip("发行项目、版本不符或已撤回")
    requirements = _requirements(info.get("requires_dist"), project)
    if dependencies.metadata_compatibility(metadata, installed=installed):
        raise _Skip("候选发行版本与当前 Python 或核心依赖不兼容")
    conflicts = []
    for value in requirements:
        req = dependencies.parse_requirement(value)
        if req.name in installed and not req.specifier.contains(
            installed[req.name], prereleases=True
        ):
            conflicts.append(
                f"{req.name}=={installed[req.name]}（需要 {req.specifier}）"
            )
    if conflicts:
        raise _Skip(
            f"{project} {version} 候选约束与已装包冲突：" + "、".join(conflicts[:4])
        )
    homes = {
        _home(v)
        for k, v in (info.get("project_urls") or {}).items()
        if k.lower() == "homepage" and v
    }
    if info.get("home_page"):
        homes.add(_home(info["home_page"]))
    if len(homes) > 1:
        raise _Skip("发行主页不一致")
    supported = set(sys_tags())
    for file in metadata.get("urls") or []:
        if file.get("packagetype") != "bdist_wheel" or file.get("yanked"):
            continue
        name, ver, _, tags = parse_wheel_filename(file["filename"])
        if name != project or ver != Version(version) or tags.isdisjoint(supported):
            continue
        url = urlsplit(file["url"])
        if (
            url.scheme == "https"
            and url.netloc == "files.pythonhosted.org"
            and url.path.startswith("/packages/")
            and url.path.endswith("/" + file["filename"])
            and not url.query
            and not url.fragment
            and re.fullmatch("[a-f0-9]{64}", file["digests"]["sha256"])
            and 0 < file["size"] <= _WHEEL_LIMIT
        ):
            return file, requirements, next(iter(homes), "")
    raise _Skip("无适用且可核验的发行 wheel")


async def _download(file: dict) -> bytes:
    data = bytearray()
    async with ManagedAsyncClient(timeout=8, follow_redirects=False) as client:
        async with client.stream(
            "GET", file["url"], headers={"Accept-Encoding": "identity"}
        ) as response:
            response.raise_for_status()
            async for chunk in response.aiter_raw():
                if len(data) + len(chunk) > file["size"]:
                    raise _Skip("发行文件超出声明大小")
                data.extend(chunk)
    if (
        len(data) != file["size"]
        or hashlib.sha256(data).hexdigest() != file["digests"]["sha256"]
    ):
        raise _Skip("发行文件摘要不符")
    return bytes(data)


@dataclass
class _Release:
    project: str
    version: str
    requirements: list[str]
    wheel: str
    content: bytes

    def verify(self, source: SourceDeclaration, missing: str) -> SourceDeclaration:
        """只读压缩包内元数据和对应目录的 Python 文件，不落盘解压。"""
        prefix = source.plugin_id + "/"
        files = {}
        size = 0
        with ZipFile(BytesIO(self.content)) as archive:
            names = archive.namelist()
            if any(n.startswith(missing + "/") or n == missing + ".py" for n in names):
                raise _Skip("缺少同一发行包内的其他模块，请完整安装插件")
            metas = [name for name in names if name.endswith(".dist-info/METADATA")]
            if len(metas) != 1 or archive.getinfo(metas[0]).file_size > 1024 * 1024:
                raise _Skip("发行包元数据不可用")
            meta = BytesParser().parsebytes(archive.read(metas[0]), headersonly=True)
            if (
                canonicalize_name(str(meta["Name"])) != self.project
                or Version(str(meta["Version"])) != Version(self.version)
                or not SpecifierSet(str(meta.get("Requires-Python", ""))).contains(
                    platform.python_version(), prereleases=True
                )
                or _requirements(meta.get_all("Requires-Dist"), self.project)
                != self.requirements
            ):
                raise _Skip("发行文件与 PyPI 声明不一致")
            for item in archive.infolist():
                if item.filename.startswith(prefix) and item.filename.endswith(".py"):
                    name = item.filename[len(prefix) :]
                    size += item.file_size
                    if name in files or size > MAX_SOURCE_BYTES:
                        raise _Skip("发行源码重复或过大")
                    files[name] = archive.read(item)
        code = python_digest(files)
        if code != local_python_digest(Path(source.directory)):
            raise _Skip("本地源码与候选发行版本不一致")
        if any(
            dependencies.parse_requirement(v).name
            == canonicalize_name(source.plugin_id)
            for v in self.requirements
        ):
            raise _Skip("发行声明包含插件自身")
        return source.bind_release(
            self.project, self.version, self.requirements, self.wheel, code
        )


async def resolve_releases(
    sources: dict[str, SourceDeclaration],
    missing: dict[str, str],
    snapshot: Callable[[], EnvironmentSnapshot],
) -> tuple[dict[str, SourceDeclaration], dict[str, str]]:
    """按项目版本合并请求；超时仍保留已核实的项，取消则终止整批。"""
    resolved = {}
    errors = {}
    remaining = _BATCH_LIMIT
    installed: dict[str, str] = {}
    slots = asyncio.Semaphore(3)
    groups = defaultdict(list)

    async def fetch(project: str, version: str, keys: list[tuple[str, str]]) -> None:
        nonlocal remaining
        metadata = await dependencies.fetch_pypi_metadata(project, version)
        file, requirements, homepage = await asyncio.to_thread(
            _candidate, metadata, project, version, installed
        )
        eligible = []
        for key, home in keys:
            if homepage and home and homepage != home:
                errors[key] = "发行主页与插件不符"
            else:
                eligible.append(key)
        if not eligible:
            return
        if file["size"] > remaining:
            raise _Skip("超出本批发行文件下载上限")
        remaining -= file["size"]
        release = _Release(
            project,
            version,
            requirements,
            file["digests"]["sha256"],
            await _download(file),
        )
        for key in eligible:
            try:
                resolved[key] = await asyncio.to_thread(
                    release.verify, sources[key], missing[key]
                )
            except _Skip as error:
                errors[key] = str(error)
            except Exception as error:
                errors[key] = f"发行源码核验失败（{type(error).__name__}）"

    async def lookup(identity: tuple[str, str], keys: list[tuple[str, str]]):
        async with slots:
            try:
                await asyncio.wait_for(fetch(*identity, keys), timeout=10)
            except dependencies.DependencyAnalysisError as error:
                for key, _ in keys:
                    errors[key] = f"无法使用候选发行声明（{error.code}）"
            except Exception as error:
                reason = (
                    str(error)
                    if isinstance(error, _Skip)
                    else f"发行查询失败（{type(error).__name__}）"
                )
                for key, _ in keys:
                    if key not in resolved:
                        errors.setdefault(key, reason)

    async def run():
        entries, meta = await asyncio.wait_for(registry.get_registry(), timeout=7)
        if meta.get("stale"):
            raise _Skip("注册表已过期")
        by_module = defaultdict(list)
        for row in entries:
            if row.get("valid") is True and row.get("module_name") in sources:
                by_module[row["module_name"]].append(row)
        for key, source in sources.items():
            try:
                project, version, home = await asyncio.to_thread(
                    _identity, source, by_module[key]
                )
            except _Skip as error:
                errors[key] = str(error)
            except Exception as error:
                errors[key] = f"无法核验插件身份（{type(error).__name__}）"
            else:
                groups[project, version].append((key, home))
        if groups:
            installed.update((await asyncio.to_thread(snapshot)).versions)
            await asyncio.gather(*(lookup(pair, keys) for pair, keys in groups.items()))

    try:
        await asyncio.wait_for(run(), timeout=_TOTAL_TIMEOUT)
    except Exception as error:
        reason = (
            str(error)
            if isinstance(error, _Skip)
            else f"发行来源不可用（{type(error).__name__}）"
        )
        for key in sources.keys() - resolved.keys():
            errors.setdefault(key, reason)
    return resolved, errors
