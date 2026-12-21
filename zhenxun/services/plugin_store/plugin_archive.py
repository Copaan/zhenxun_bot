"""本地插件压缩包（zip / tar.gz / py）安全解压、静态分析与安装服务。"""

from __future__ import annotations

import ast
import io
import json
from pathlib import Path, PurePosixPath
import re
import shutil
import sys
import tarfile
import time
from typing import Any
from uuid import uuid4
import zipfile

from packaging.requirements import InvalidRequirement, Requirement
from packaging.utils import canonicalize_name

from zhenxun.services.log import logger
from zhenxun.services.nonebot_store import dependencies as dep_mod
from zhenxun.services.nonebot_store import environment as env_mod
from zhenxun.services.nonebot_store.runtime import uninstall_base_packages
from zhenxun.services.plugin_host import plugin_host
from zhenxun.services.plugin_host.models import ApplyMode
from zhenxun.services.plugin_store.operation_journal import (
    clear_operation_progress,
    set_operation_progress,
)
from zhenxun.services.plugin_store.plugin_store_receipts import StoreReceiptStore
from zhenxun.services.plugin_store.plugin_store_transaction import (
    preflight_source_requirements,
    stage_operation,
)
from zhenxun.utils.pythonpath import INSTANCE_ROOT

try:
    import tomllib
except ImportError:  # pragma: no cover
    import tomli as tomllib  # type: ignore[no-redef]

STAGING_ROOT = INSTANCE_ROOT / "data/runtime/plugin-archive-staging"
PLUGINS_ROOT = INSTANCE_ROOT / "zhenxun/plugins"
BUILTIN_ROOT = INSTANCE_ROOT / "zhenxun/builtin_plugins"
MAX_ARCHIVE_BYTES = 50 * 1024 * 1024
MAX_EXTRACTED_BYTES = 120 * 1024 * 1024
MAX_FILES = 2000
STAGING_TTL_SECONDS = 2 * 3600
_ARCHIVE_PROGRESS_STEPS: list[tuple[str, str]] = [
    ("dependencies", "处理依赖"),
    ("deploy", "写入插件文件"),
    ("runtime", "加载生效"),
]

_IGNORED_PARTS = frozenset({"__MACOSX", ".git", "__pycache__", ".DS_Store", ".venv"})
_UPLOAD_ID_RE = re.compile(r"^[0-9a-f]{32}$")
_IMPORT_TO_PACKAGE = {
    "PIL": "pillow",
    "bs4": "beautifulsoup4",
    "yaml": "pyyaml",
    "cv2": "opencv-python",
    "jwt": "pyjwt",
    "dotenv": "python-dotenv",
    "sklearn": "scikit-learn",
    "Crypto": "pycryptodome",
    "dateutil": "python-dateutil",
    "OpenSSL": "pyopenssl",
    "docx": "python-docx",
    "pptx": "python-pptx",
    "fitz": "pymupdf",
    "bilibili_api": "bilibili-api-python",
    "qrcode": "qrcode",
    "socks": "pysocks",
}


class PluginArchiveError(RuntimeError):
    def __init__(self, code: str, message: str = "", *, details: Any = None):
        super().__init__(message or code)
        self.code = code
        self.details = details


def _prune_stale_staging() -> None:
    if not STAGING_ROOT.is_dir():
        return
    cutoff = time.time() - STAGING_TTL_SECONDS
    for child in STAGING_ROOT.iterdir():
        try:
            if child.stat().st_mtime < cutoff:
                shutil.rmtree(child, ignore_errors=True)
        except OSError:
            continue


def _safe_rel_path(raw: str) -> PurePosixPath | None:
    cleaned = raw.replace("\\", "/").lstrip("/")
    if not cleaned or cleaned.endswith("/"):
        return None
    parts = [p for p in PurePosixPath(cleaned).parts if p not in {"", "."}]
    if not parts or any(p == ".." for p in parts):
        raise PluginArchiveError("archive_unsafe_path", f"压缩包包含非法路径: {raw}")
    if any(p in _IGNORED_PARTS for p in parts):
        return None
    return PurePosixPath(*parts)


def _extract_archive(filename: str, content: bytes, target_dir: Path) -> list[Path]:
    lower = filename.lower()
    if len(content) > MAX_ARCHIVE_BYTES:
        raise PluginArchiveError("archive_too_large", "压缩包超过 50MB 限制")
    extracted: list[Path] = []
    total_size = 0

    if lower.endswith(".py"):
        stem = Path(filename).stem
        safe_name = re.sub(r"[^A-Za-z0-9_]", "_", stem).strip("_") or "imported_plugin"
        if safe_name[0].isdigit():
            safe_name = f"plugin_{safe_name}"
        dest = target_dir / f"{safe_name}.py"
        dest.write_bytes(content)
        return [dest]

    if lower.endswith(".zip"):
        root_resolved = target_dir.resolve()
        try:
            with zipfile.ZipFile(io.BytesIO(content)) as zf:
                infos = zf.infolist()
                if len(infos) > MAX_FILES:
                    raise PluginArchiveError(
                        "archive_too_many_files", "压缩包文件数过多"
                    )
                for info in infos:
                    if info.is_dir():
                        continue
                    # 跳过符号链接
                    if (info.external_attr >> 16) & 0o170000 == 0o120000:
                        continue
                    rel = _safe_rel_path(info.filename)
                    if rel is None:
                        continue
                    total_size += info.file_size
                    if total_size > MAX_EXTRACTED_BYTES:
                        raise PluginArchiveError(
                            "archive_too_large", "解压后体积超出限制"
                        )
                    dest = target_dir.joinpath(*rel.parts)
                    if not dest.resolve().is_relative_to(root_resolved):
                        raise PluginArchiveError(
                            "archive_unsafe_path",
                            f"压缩包包含非法路径: {info.filename}",
                        )
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    with zf.open(info) as src, dest.open("wb") as dst:
                        shutil.copyfileobj(src, dst)
                    extracted.append(dest)
        except zipfile.BadZipFile as exc:
            raise PluginArchiveError("archive_invalid", "无法解析 ZIP 压缩包") from exc
        return extracted

    if lower.endswith((".tar.gz", ".tgz", ".tar")):
        root_resolved = target_dir.resolve()
        try:
            with tarfile.open(fileobj=io.BytesIO(content), mode="r:*") as tf:
                members = tf.getmembers()
                if len(members) > MAX_FILES:
                    raise PluginArchiveError(
                        "archive_too_many_files", "压缩包文件数过多"
                    )
                for member in members:
                    if not member.isfile():
                        continue
                    rel = _safe_rel_path(member.name)
                    if rel is None:
                        continue
                    total_size += member.size
                    if total_size > MAX_EXTRACTED_BYTES:
                        raise PluginArchiveError(
                            "archive_too_large", "解压后体积超出限制"
                        )
                    dest = target_dir.joinpath(*rel.parts)
                    if not dest.resolve().is_relative_to(root_resolved):
                        raise PluginArchiveError(
                            "archive_unsafe_path", f"压缩包包含非法路径: {member.name}"
                        )
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    src = tf.extractfile(member)
                    if src is None:
                        continue
                    with src, dest.open("wb") as dst:
                        shutil.copyfileobj(src, dst)
                    extracted.append(dest)
        except tarfile.TarError as exc:
            raise PluginArchiveError("archive_invalid", "无法解析 TAR 压缩包") from exc
        return extracted

    raise PluginArchiveError(
        "archive_unsupported_format", "仅支持 .zip、.tar.gz、.tgz 或 .py 插件文件"
    )


def _normalize_module_name(raw: str) -> str:
    cleaned = re.sub(
        r"-(main|master|dev|release|v?\d+(?:\.\d+)*)$", "", raw.strip(), flags=re.I
    )
    cleaned = re.sub(r"[^A-Za-z0-9_]+", "_", cleaned).strip("_").lower()
    if not cleaned:
        return "imported_plugin"
    if cleaned[0].isdigit():
        cleaned = f"plugin_{cleaned}"
    return cleaned


def _file_has_plugin_meta(path: Path) -> bool:
    try:
        text = path.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return False
    return "__plugin_meta__" in text


def _detect_plugin_root(extract_dir: Path, filename: str) -> tuple[str, Path, str]:
    """定位压缩包中的插件根目录与建议模块名，返回 (kind, source_path, module_name)"""
    entries = [p for p in extract_dir.iterdir() if p.name not in _IGNORED_PARTS]
    if len(entries) == 1 and entries[0].is_file() and entries[0].suffix == ".py":
        return "file", entries[0], _normalize_module_name(entries[0].stem)

    # 剥离常见单层外壳目录（如 GitHub repo-main/ 或 plugins/xxx/）
    current = extract_dir
    for _ in range(3):
        children = [p for p in current.iterdir() if p.name not in _IGNORED_PARTS]
        dirs = [p for p in children if p.is_dir()]
        files = [p for p in children if p.is_file()]
        if len(dirs) == 1 and not any(f.name == "__init__.py" for f in files):
            only_dir = dirs[0]
            if (only_dir / "__init__.py").is_file():
                return "package", only_dir, _normalize_module_name(only_dir.name)
            # 只有一层包装目录（含 README/requirements/plugins 等）时继续向内探测
            sub_dirs = [
                p
                for p in only_dir.iterdir()
                if p.is_dir() and p.name not in _IGNORED_PARTS
            ]
            if len(sub_dirs) == 1 and (sub_dirs[0] / "__init__.py").is_file():
                return "package", sub_dirs[0], _normalize_module_name(sub_dirs[0].name)
            current = only_dir
            continue
        break

    # 若当前目录本身就是插件包
    if (current / "__init__.py").is_file():
        name = current.name if current != extract_dir else Path(filename).stem
        return "package", current, _normalize_module_name(name)

    # 在子目录中查找含 __init__.py 的插件包（优先含 __plugin_meta__）
    pkg_candidates = [
        p
        for p in sorted(current.rglob("__init__.py"))
        if not any(part in _IGNORED_PARTS for part in p.parts)
        and "tests" not in p.parts
        and "test" not in p.parts
    ]
    if pkg_candidates:
        pkg_candidates.sort(key=lambda p: (not _file_has_plugin_meta(p), len(p.parts)))
        pkg_dir = pkg_candidates[0].parent
        return "package", pkg_dir, _normalize_module_name(pkg_dir.name)

    # 单文件 .py 打包在目录内
    py_files = [
        p
        for p in sorted(current.rglob("*.py"))
        if not any(part in _IGNORED_PARTS for part in p.parts)
    ]
    if len(py_files) == 1:
        return "file", py_files[0], _normalize_module_name(py_files[0].stem)
    if py_files:
        name = current.name if current != extract_dir else Path(filename).stem
        return "package", current, _normalize_module_name(name)

    raise PluginArchiveError(
        "archive_no_python_plugin", "压缩包中未检测到可用的 Python 插件文件"
    )


def _extract_static_plugin_meta(source_path: Path) -> dict[str, str]:
    """通过 AST 静态提取 __plugin_meta__ 中的基础信息，不执行代码"""
    target_file = (
        source_path if source_path.is_file() else (source_path / "__init__.py")
    )
    if not target_file.is_file():
        return {}
    try:
        tree = ast.parse(target_file.read_bytes())
    except (OSError, SyntaxError, ValueError):
        return {}

    meta: dict[str, str] = {}
    for node in ast.walk(tree):
        if not isinstance(node, ast.Assign):
            continue
        if not any(
            isinstance(t, ast.Name) and t.id == "__plugin_meta__" for t in node.targets
        ):
            continue
        if isinstance(node.value, ast.Call):
            for kw in node.value.keywords:
                if (
                    kw.arg in {"name", "description"}
                    and isinstance(kw.value, ast.Constant)
                    and isinstance(kw.value.value, str)
                ):
                    meta[kw.arg] = kw.value.value.strip()[:200]
                elif kw.arg == "extra" and isinstance(kw.value, ast.Call):
                    for ekw in kw.value.keywords:
                        if (
                            ekw.arg in {"author", "version"}
                            and isinstance(ekw.value, ast.Constant)
                            and isinstance(ekw.value.value, str)
                        ):
                            meta[ekw.arg] = ekw.value.value.strip()[:80]
                    # 兼容 PluginExtraData(...).to_dict()
                    if isinstance(kw.value.func, ast.Attribute) and isinstance(
                        kw.value.func.value, ast.Call
                    ):
                        for ekw in kw.value.func.value.keywords:
                            if (
                                ekw.arg in {"author", "version"}
                                and isinstance(ekw.value, ast.Constant)
                                and isinstance(ekw.value.value, str)
                            ):
                                meta[ekw.arg] = ekw.value.value.strip()[:80]
        break
    return meta


def _collect_declared_requirements(
    extract_dir: Path,
) -> tuple[list[str], list[Path], list[str]]:
    req_files = [
        p
        for p in sorted(extract_dir.rglob("*"))
        if p.is_file() and p.name.lower() in {"requirements.txt", "requirement.txt"}
    ]
    reqs: list[str] = []
    warnings: list[str] = []
    for req_file in req_files:
        try:
            raw_lines = req_file.read_text(
                encoding="utf-8", errors="ignore"
            ).splitlines()
        except OSError:
            continue
        for lineno, raw_line in enumerate(raw_lines, start=1):
            line = raw_line.split("#", 1)[0].strip()
            if not line:
                continue
            if line.startswith("-"):
                warnings.append(
                    f"{req_file.name}:{lineno} 包含未自动解析的选项声明: {line[:80]}"
                )
                continue
            try:
                parsed = Requirement(line)
            except InvalidRequirement:
                warnings.append(
                    f"{req_file.name}:{lineno} 无法解析的依赖声明: {line[:80]}"
                )
                continue
            if parsed.marker and not parsed.marker.evaluate():
                continue
            text = str(parsed)
            if text not in reqs:
                reqs.append(text)
    for toml_file in sorted(extract_dir.rglob("pyproject.toml")):
        try:
            data = tomllib.loads(toml_file.read_text(encoding="utf-8"))
        except Exception:
            warnings.append(f"{toml_file.name} 解析失败，已跳过其中的依赖声明")
            continue
        for raw in data.get("project", {}).get("dependencies", []) or []:
            try:
                parsed = Requirement(str(raw))
            except InvalidRequirement:
                warnings.append(f"{toml_file.name} 无法解析的依赖声明: {str(raw)[:80]}")
                continue
            if parsed.marker and not parsed.marker.evaluate():
                continue
            text = str(parsed)
            if text not in reqs:
                reqs.append(text)
    return reqs, req_files, warnings


def _detect_missing_imports(
    source_path: Path,
    declared_requirements: list[str],
    snapshot: env_mod.EnvironmentSnapshot,
) -> list[dict[str, Any]]:
    """通过 AST 扫描压缩包内第三方导入，筛出当前环境缺失且未声明的模块"""
    imported = env_mod.imported_modules_detailed([source_path])
    stdlib = set(getattr(sys, "stdlib_module_names", ())) | set(
        sys.builtin_module_names
    )
    local_modules = {source_path.stem if source_path.is_file() else source_path.name}
    if source_path.is_dir():
        for child in source_path.iterdir():
            if child.is_file() and child.suffix == ".py":
                local_modules.add(child.stem)
            elif child.is_dir() and (child / "__init__.py").is_file():
                local_modules.add(child.name)

    installed_modules: set[str] = {"zhenxun", "nonebot"}
    for dist in snapshot.selected.values():
        installed_modules |= env_mod.distribution_modules(dist)
    declared_names = set()
    for raw in declared_requirements:
        try:
            declared_names.add(canonicalize_name(Requirement(raw).name))
        except InvalidRequirement:
            continue

    missing: list[dict[str, Any]] = []
    for mod, files in sorted(imported.items()):
        if mod in stdlib or mod in local_modules or mod in installed_modules:
            continue
        suggested = _IMPORT_TO_PACKAGE.get(mod, mod.replace("_", "-"))
        if canonicalize_name(suggested) in declared_names:
            continue
        missing.append(
            {
                "module": mod,
                "suggested_package": suggested,
                "files": [Path(f).name for f in files[:5]],
            }
        )
    return missing


async def analyze_plugin_archive(filename: str, content: bytes) -> dict[str, Any]:
    """分析上传的本地插件压缩包，返回结构、元数据、依赖预检与缺失导入提示

    参数:
        filename: 上传文件名
        content: 文件二进制内容

    返回:
        dict[str, Any]: 分析结果，包含 upload_id 供确认安装使用
    """
    _prune_stale_staging()
    upload_id = uuid4().hex
    stage_dir = STAGING_ROOT / upload_id
    extract_dir = stage_dir / "extracted"
    extract_dir.mkdir(parents=True, exist_ok=True)
    try:
        extracted_files = _extract_archive(filename, content, extract_dir)
        kind, source_path, suggested_module = _detect_plugin_root(extract_dir, filename)
        plugin_meta = _extract_static_plugin_meta(source_path)
        declared_reqs, req_files, requirement_warnings = _collect_declared_requirements(
            extract_dir
        )
        snapshot = env_mod.capture_environment()
        missing_imports = _detect_missing_imports(source_path, declared_reqs, snapshot)

        dir_path = PLUGINS_ROOT / suggested_module
        file_path = PLUGINS_ROOT / f"{suggested_module}.py"
        target_path = file_path if kind == "file" else dir_path
        exists = dir_path.exists() or file_path.exists()
        existing_modules = sorted(
            {
                p.stem if p.is_file() else p.name
                for p in PLUGINS_ROOT.iterdir()
                if not p.name.startswith("_")
                and (p.is_dir() or (p.is_file() and p.suffix == ".py"))
            }
            if PLUGINS_ROOT.is_dir()
            else set()
        )
        builtin_conflict = (BUILTIN_ROOT / suggested_module).exists() or (
            BUILTIN_ROOT / f"{suggested_module}.py"
        ).exists()

        dependency_plan: dict[str, Any] = {}
        dependency_error: dict[str, Any] | None = None
        conflict_blockers: list[dict[str, Any]] = []
        if declared_reqs:
            combined_req_file = stage_dir / "combined-requirements.txt"
            combined_req_file.write_text(
                "\n".join(declared_reqs) + "\n", encoding="utf-8"
            )
            try:
                dependency_plan = await preflight_source_requirements(
                    [combined_req_file],
                    store_key=f"local_archive:{suggested_module}",
                    plugin_path=target_path if exists else None,
                    allow_build=True,
                )
            except dep_mod.DependencyAnalysisError as exc:
                raw_details = exc.details
                if isinstance(raw_details, dict) and raw_details.get(
                    "conflict_blockers"
                ):
                    conflict_blockers = raw_details["conflict_blockers"]
                dependency_error = {
                    "code": exc.code,
                    "message": dep_mod.safe_process_error(str(exc)),
                }

        meta_record = {
            "upload_id": upload_id,
            "filename": filename,
            "kind": kind,
            "source_path": str(source_path.relative_to(stage_dir)),
            "suggested_module": suggested_module,
            "declared_requirements": declared_reqs,
            "created_at": time.time(),
        }
        (stage_dir / "meta.json").write_text(
            json.dumps(meta_record, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        return {
            "upload_id": upload_id,
            "filename": filename,
            "kind": kind,
            "module_name": suggested_module,
            "plugin_meta": plugin_meta,
            "exists": exists,
            "existing_modules": existing_modules,
            "builtin_conflict": builtin_conflict,
            "file_count": len(extracted_files),
            "sample_files": [
                p.relative_to(extract_dir).as_posix() for p in extracted_files[:15]
            ],
            "declared_requirements": declared_reqs,
            "requirement_warnings": requirement_warnings,
            "missing_imports": missing_imports,
            "dependency_plan": dependency_plan,
            "dependency_error": dependency_error,
            "conflict_blockers": conflict_blockers,
        }
    except Exception:
        shutil.rmtree(stage_dir, ignore_errors=True)
        raise


def _copy_entry(src: Path, dst: Path) -> None:
    if dst.exists():
        if dst.is_dir():
            shutil.rmtree(dst)
        else:
            dst.unlink()
    if src.is_dir():
        shutil.copytree(src, dst)
    else:
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)


async def install_plugin_archive(
    upload_id: str,
    *,
    module_name: str | None = None,
    extra_requirements: list[str] | None = None,
    remove_conflicts: list[str] | None = None,
    overwrite: bool = False,
    operation_id: str | None = None,
) -> dict[str, Any]:
    """确认安装已分析的本地插件压缩包，自动处理依赖层与热加载

    参数:
        upload_id: 分析阶段返回的上传标识
        module_name: 目标插件模块名（留空使用建议名）
        extra_requirements: 用户补充的依赖包列表
        remove_conflicts: 安装前需要移除的非核心冲突包名
        overwrite: 目标插件已存在时是否允许覆盖更新
        operation_id: 操作编号

    返回:
        dict[str, Any]: 安装结果（含 apply_mode、module_name、dependency_changes 等）
    """
    if not _UPLOAD_ID_RE.fullmatch(upload_id):
        raise PluginArchiveError("archive_upload_invalid", "无效的上传任务编号")
    stage_dir = STAGING_ROOT / upload_id
    meta_file = stage_dir / "meta.json"
    if not meta_file.is_file():
        raise PluginArchiveError("archive_upload_expired", "上传记录已过期，请重新上传")

    record = json.loads(meta_file.read_text(encoding="utf-8"))
    kind = str(record["kind"])
    source_path = (stage_dir / record["source_path"]).resolve()
    if not source_path.exists():
        raise PluginArchiveError(
            "archive_upload_expired", "临时插件文件已缺失，请重新上传"
        )

    target_module = (module_name or record["suggested_module"]).strip()
    if not target_module.isidentifier() or target_module.startswith("_"):
        raise PluginArchiveError(
            "archive_module_name_invalid", f"插件模块名不合法: {target_module}"
        )
    if (BUILTIN_ROOT / target_module).exists() or (
        BUILTIN_ROOT / f"{target_module}.py"
    ).exists():
        raise PluginArchiveError(
            "archive_builtin_conflict", f"模块名与内置插件冲突: {target_module}"
        )

    dir_path = PLUGINS_ROOT / target_module
    file_path = PLUGINS_ROOT / f"{target_module}.py"
    live_path = file_path if kind == "file" else dir_path
    alt_path = dir_path if kind == "file" else file_path
    update = live_path.exists() or alt_path.exists()
    if update and not overwrite:
        raise PluginArchiveError(
            "plugin_already_exists", f"插件 {target_module} 已存在，请勾选覆盖后重试"
        )

    declared = list(record.get("declared_requirements") or [])
    for raw in extra_requirements or []:
        text = str(raw).strip()
        if text and text not in declared:
            declared.append(text)

    store_key = f"local_archive:{target_module}"
    runtime_module = f"zhenxun.plugins.{target_module}"
    progress_id = operation_id or upload_id
    dep_plan: dict[str, Any] = {}
    ignore_base = {str(n).strip() for n in (remove_conflicts or []) if str(n).strip()}
    try:
        if declared:
            set_operation_progress(
                progress_id,
                stage="dependencies",
                steps=_ARCHIVE_PROGRESS_STEPS,
                percent=25,
                detail="正在预检插件依赖声明…",
            )
            req_file = stage_dir / "install-requirements.txt"
            req_file.write_text("\n".join(declared) + "\n", encoding="utf-8")
            try:
                dep_plan = await preflight_source_requirements(
                    [req_file],
                    store_key=store_key,
                    plugin_path=(
                        live_path
                        if live_path.exists()
                        else (alt_path if alt_path.exists() else None)
                    ),
                    allow_build=True,
                    ignore_base_packages=ignore_base or None,
                )
            except dep_mod.DependencyAnalysisError as exc:
                raise PluginArchiveError(
                    exc.code,
                    dep_mod.safe_process_error(str(exc)),
                    details=exc.details,
                ) from exc
        else:
            set_operation_progress(
                progress_id,
                stage="dependencies",
                steps=_ARCHIVE_PROGRESS_STEPS,
                percent=35,
                detail="无额外依赖声明，准备写入插件…",
            )

        base_removed: list[str] = []
        if ignore_base:
            import asyncio

            set_operation_progress(
                progress_id,
                stage="dependencies",
                steps=_ARCHIVE_PROGRESS_STEPS,
                percent=48,
                detail=f"正在卸载所选冲突包（{len(ignore_base)} 项）…",
            )
            base_removed = await asyncio.to_thread(
                uninstall_base_packages, sorted(ignore_base)
            )

        pkg_changes = dep_plan.get("package_changes") or {}
        has_dep_changes = bool(
            pkg_changes.get("added")
            or pkg_changes.get("changed")
            or pkg_changes.get("removed")
        )
        dep_packages = {
            str(item["name"]): str(item.get("version") or item.get("to") or "")
            for item in [
                *(pkg_changes.get("added") or []),
                *(pkg_changes.get("changed") or []),
            ]
            if item.get("name") and (item.get("version") or item.get("to"))
        }
        receipt = {
            "store_key": store_key,
            "source": "local_archive",
            "module": target_module,
            "runtime_module": runtime_module,
            "dependency_inputs": list(declared),
            "filename": record.get("filename", ""),
        }

        try:
            if has_dep_changes:
                set_operation_progress(
                    progress_id,
                    stage="deploy",
                    steps=_ARCHIVE_PROGRESS_STEPS,
                    percent=78,
                    detail="检测到依赖变化，正在暂存待重启事务…",
                )
                runtime_op = await plugin_host.request_restart(
                    {runtime_module},
                    "plugin_dependencies_changed",
                    submit_launcher=False,
                )
                staged = stage_operation(
                    action="update" if update else "install",
                    store_key=store_key,
                    module=target_module,
                    runtime_module=runtime_module,
                    live_path=live_path,
                    candidate_path=source_path,
                    receipt=receipt,
                    reason="plugin_dependencies_changed",
                    dependency_inputs=declared,
                    dependency_packages=dep_packages,
                    source_build_confirmed=True,
                    operation_id=operation_id,
                )
                return {
                    **runtime_op.public_dict(),
                    **staged,
                    "module_name": target_module,
                    "runtime_module": runtime_module,
                    "dependency_changes": pkg_changes,
                    "base_uninstalled": base_removed,
                }

            set_operation_progress(
                progress_id,
                stage="deploy",
                steps=_ARCHIVE_PROGRESS_STEPS,
                percent=66,
                detail=f"正在写入插件 {target_module} 到插件目录…",
            )
            backup = stage_dir / "backup" / live_path.name
            alt_backup = stage_dir / "backup" / alt_path.name
            had_live = live_path.exists()
            had_alt = alt_path.exists()
            if had_live:
                _copy_entry(live_path, backup)
            if had_alt:
                _copy_entry(alt_path, alt_backup)
                if alt_path.is_dir():
                    shutil.rmtree(alt_path)
                else:
                    alt_path.unlink(missing_ok=True)
            try:
                _copy_entry(source_path, live_path)
                set_operation_progress(
                    progress_id,
                    stage="runtime",
                    steps=_ARCHIVE_PROGRESS_STEPS,
                    percent=86,
                    detail=(
                        f"正在热重载插件 {target_module}…"
                        if update
                        else f"正在热加载插件 {target_module}…"
                    ),
                )
                if update:
                    runtime_op = await plugin_host.recover_plugin(
                        runtime_module, submit_restart=False
                    )
                else:
                    runtime_op = await plugin_host.load_new_plugin(
                        runtime_module,
                        live_path,
                        submit_restart=False,
                        dependencies_verified=True,
                    )
            except Exception:
                if had_live and backup.exists():
                    _copy_entry(backup, live_path)
                elif live_path.exists():
                    if live_path.is_dir():
                        shutil.rmtree(live_path, ignore_errors=True)
                    else:
                        live_path.unlink(missing_ok=True)
                if had_alt and alt_backup.exists():
                    _copy_entry(alt_backup, alt_path)
                if update:
                    await plugin_host.recover_plugin(
                        runtime_module, submit_restart=False
                    )
                raise

            op_dict = runtime_op.public_dict()
            if runtime_op.mode is ApplyMode.HOT_RELOADED:
                StoreReceiptStore.set(store_key, receipt)
            elif runtime_op.mode is ApplyMode.FAILED:
                logger.warning(
                    f"压缩包插件 {target_module} 加载失败: {runtime_op.reason}，"
                    "撤销安装",
                    "PluginArchive",
                )
                if update and backup.exists():
                    _copy_entry(backup, live_path)
                    await plugin_host.recover_plugin(
                        runtime_module, submit_restart=False
                    )
                elif live_path.exists():
                    if live_path.is_dir():
                        shutil.rmtree(live_path, ignore_errors=True)
                    else:
                        live_path.unlink(missing_ok=True)
                op_dict["rolled_back"] = True
            else:
                if update and backup.exists():
                    _copy_entry(backup, live_path)
                elif live_path.exists():
                    if live_path.is_dir():
                        shutil.rmtree(live_path, ignore_errors=True)
                    else:
                        live_path.unlink(missing_ok=True)
                staged = stage_operation(
                    action="update" if update else "install",
                    store_key=store_key,
                    module=target_module,
                    runtime_module=runtime_module,
                    live_path=live_path,
                    candidate_path=source_path,
                    receipt=receipt,
                    reason=runtime_op.reason or "plugin_restart_required",
                    dependency_inputs=declared,
                    dependency_packages=dep_packages,
                    source_build_confirmed=True,
                    operation_id=operation_id,
                )
                op_dict.update(staged)
            return {
                **op_dict,
                "module_name": target_module,
                "runtime_module": runtime_module,
                "dependency_changes": pkg_changes,
                "base_uninstalled": base_removed,
            }
        finally:
            shutil.rmtree(stage_dir, ignore_errors=True)
    finally:
        clear_operation_progress(progress_id)
