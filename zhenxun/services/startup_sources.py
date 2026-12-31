"""启动规划与重启前维护进程共用的源码证据，不依赖已初始化的插件宿主。"""

from collections.abc import Iterator
from dataclasses import dataclass, replace
import hashlib
import json
import os
from pathlib import Path
from stat import S_ISREG

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

from .plugin_declarations import DECLARATION_FILES, declaration_files, read_declarations
from .plugin_store.plugin_store_receipts import (
    StoreReceiptStore,
    receipt_dependency_inputs,
)

_ROOT = Path("zhenxun/plugins")
MAX_SOURCE_BYTES = 16 * 1024 * 1024


def python_digest(files: dict[str, bytes]) -> str:
    """按模块内相对路径及源码内容比对，仅容许换行符差异。"""
    if "__init__.py" not in files:
        raise ValueError("source_entry_missing")
    digest = hashlib.sha256()
    for name in sorted(files):
        digest.update(name.encode() + b"\0")
        digest.update(hashlib.sha256(files[name].replace(b"\r\n", b"\n")).digest())
    return digest.hexdigest()


def local_python_digest(root: Path) -> str:
    """发行来源须完整核对目录，不沿用启动索引忽略不可读文件的策略。"""
    files = {}
    remaining = MAX_SOURCE_BYTES
    stack = [root]
    while stack:
        for path in stack.pop().iterdir():
            if path.name == "__pycache__":
                continue
            if path.resolve() != path.absolute():
                raise ValueError("source_redirected")
            if path.is_dir():
                stack.append(path)
            elif path.suffix == ".py":
                stat = path.stat()
                remaining -= stat.st_size
                if not S_ISREG(stat.st_mode) or remaining < 0:
                    raise ValueError("source_limit")
                files[path.relative_to(root).as_posix()] = path.read_bytes()
    return python_digest(files)


def _iter_py_files_with_stat(root: Path) -> list[tuple[Path, os.stat_result]]:
    """通过 os.scandir 递归列出 .py 文件并复用目录项 stat 结果"""
    if not root.is_dir():
        try:
            return [(root, root.stat())]
        except OSError:
            return []
    found: list[tuple[Path, os.stat_result]] = []
    stack = [root]
    while stack:
        current = stack.pop()
        try:
            with os.scandir(current) as entries:
                for item in entries:
                    name = item.name
                    if name == "__pycache__":
                        continue
                    try:
                        if item.is_dir(follow_symlinks=False):
                            stack.append(Path(item.path))
                        elif name.endswith(".py") and item.is_file():
                            found.append((Path(item.path), item.stat()))
                    except OSError:
                        continue
        except OSError:
            continue
    found.sort(key=lambda pair: pair[0])
    return found


def source_stamps(root: Path) -> Iterator[tuple[Path, tuple[int, int], bytes]]:
    """启动规划和变更复核共用同一份文件签名规则。"""
    for path, stat in _iter_py_files_with_stat(root):
        stamp = (stat.st_size, stat.st_mtime_ns)
        yield path, stamp, f"{path}:{stamp}".encode()


def source_unchanged(root: Path, expected: str) -> bool:
    """按启动扫描时的路径、大小、修改时间复核指定插件。"""
    digest = hashlib.sha256()
    for _, _, signature in source_stamps(root):
        digest.update(signature)
    return digest.hexdigest() == expected


def managed_modules(manifest: dict) -> set[str]:
    """合并两类商店的托管身份；记录损坏时不能推断为手动插件。"""
    names = set(manifest.get("paused_plugins", []))
    for item in manifest["plugins"].values():
        if not item.get("module_name"):
            raise ValueError("plugin_manifest_owner_unknown")
        names.add(item["module_name"])
    for receipt in StoreReceiptStore.load(strict=True).values():
        owners = {
            receipt.get(key) for key in ("runtime_module", "module") if receipt.get(key)
        }
        if path := receipt.get("local_path"):
            owners.add(Path(path).stem)
        if not owners:
            raise ValueError("plugin_receipt_owner_unknown")
        names.update(owners)
    return names


@dataclass(frozen=True, slots=True)
class SourceDeclaration:
    """一个手动源码插件的依赖输入。缺失模块是本次观察，不属于声明。"""

    plugin_id: str
    source_digest: str
    owners: dict[str, list[str]]
    project: str = ""
    version: str = ""
    declaration_digest: str = ""
    wheel_digest: str = ""
    verified_digest: str = ""

    @property
    def directory(self) -> str:
        return (_ROOT / self.plugin_id).as_posix()

    @property
    def kind(self) -> str:
        if not self.owners:
            return "unresolved"
        return "release" if self.directory in self.owners else "local"

    @property
    def requirements(self) -> list[str]:
        return list(dict.fromkeys(v for lines in self.owners.values() for v in lines))

    def attempt_fingerprint(self, root: Path = Path(".")) -> str:
        """仅给缺包候选计算内容指纹，不绑定时间戳、缺包名或当前环境。"""
        evidence = [
            local_python_digest(root / self.directory),
            self.project,
            self.version,
            sorted(self.requirements),
        ]
        return hashlib.sha256(json.dumps(evidence).encode()).hexdigest()

    @property
    def label(self) -> str:
        if self.kind == "release":
            return f"PyPI {self.project} {self.version}"
        return "、".join(Path(k).name for k, values in self.owners.items() if values)

    def bind_release(
        self, project: str, version: str, requirements: list[str], wheel: str, code: str
    ) -> "SourceDeclaration":
        """把核验过的发行包与本地证据固定到同一份事务，不持久化源码。"""
        if self.owners or not requirements or not wheel:
            raise ValueError("invalid_release_source")
        evidence = [
            self.declaration_digest,
            project,
            version,
            requirements,
            wheel,
            code,
        ]
        return replace(
            self,
            owners={self.directory: requirements},
            project=project,
            version=version,
            declaration_digest=hashlib.sha256(
                json.dumps(evidence).encode()
            ).hexdigest(),
            wheel_digest=wheel,
            verified_digest=code,
        )

    def replace_owners(self, declared: dict[str, list[str]]) -> set[str]:
        """只在目标清单中替换本插件的已知来源；旧来源也须退出本轮求解。"""
        if not self.owners:
            raise ValueError("plugin_dependency_source_unresolved")
        keys = {self.directory}
        keys.update(f"{self.directory}/{name}" for name in DECLARATION_FILES)
        replaced = keys.intersection(declared)
        for owner in replaced:
            del declared[owner]
        declared.update(self.owners)
        return replaced | self.owners.keys()

    def evidence(self) -> dict:
        """沿用启动事务格式，版本与摘要不进入归属键。"""
        return {
            "owners": list(self.owners),
            "source_digest": self.source_digest,
            "kind": self.kind,
            "project": self.project,
            "version": self.version,
            "declaration_digest": self.declaration_digest,
            "wheel_digest": self.wheel_digest,
        }

    def matches(self, item: dict, target: dict) -> bool:
        """比对本次声明、历史事务与目标清单，兼容只记录文本文件的旧事务。"""
        return (
            bool(self.owners)
            and item.get("source_digest") == self.source_digest
            and item.get("kind", "local") == self.kind
            and item.get("project", "") == self.project
            and item.get("version", "") == self.version
            and item.get("declaration_digest", "") == self.declaration_digest
            and item.get("wheel_digest", "") == self.wheel_digest
            and set(item["owners"]) == self.owners.keys()
            and all(target.get(k) == values for k, values in self.owners.items())
        )

    def recheck(self, item: dict, target: dict) -> bool:
        """提交和重启前仅复核本地输入，不重新选择发行版本。"""
        if item.get("kind") != "release":
            fingerprint = item.get("attempt_fingerprint")
            return self.matches(item, target) and (
                not fingerprint or self.attempt_fingerprint() == fingerprint
            )
        if self.owners or self.directory not in target:
            return False
        current = self.bind_release(
            item["project"],
            item["version"],
            target[self.directory],
            item["wheel_digest"],
            local_python_digest(Path(self.directory)),
        )
        return current.matches(item, target)


def _local_directory(
    plugin_id: str, module_name: str, plugin_root: Path
) -> Path | None:
    """判断源码入口是否独立且属于插件自身，与声明文件是否存在无关。"""
    directory = _ROOT / plugin_id
    root = directory.absolute()
    init = root / "__init__.py"
    if (
        root.parent != _ROOT.absolute()
        or module_name != f"zhenxun.plugins.{plugin_id}"
        or plugin_root != root
        or init.resolve() != init
        or not init.is_file()
    ):
        return None
    return directory


def source_declarations(
    plugin_id: str,
    module_name: str,
    plugin_root: Path,
    source_digest: str,
    *,
    text_only: bool = False,
) -> tuple[SourceDeclaration | None, str]:
    """区分无声明的合法目录和声明不可用的插件，后者不能改走发行来源。"""
    directory = _local_directory(plugin_id, module_name, plugin_root)
    if not directory:
        return None, "不是独立的本地源码插件目录或源码已变化"
    paths = declaration_files(directory)
    if text_only:
        paths = [path for path in paths if path.name != "pyproject.toml"]
    local = read_declarations(paths)
    owners = local.owners
    if owners and not any(owners.values()):
        return None, "没有适用于当前环境的依赖声明"
    source = SourceDeclaration(
        plugin_id, source_digest, owners, local.project, local.version, local.digest
    )
    if not owners:
        return source, "未找到本地依赖声明，请提供 requirements.txt 或 pyproject.toml"
    if any(
        Requirement(v).name in {local.project, canonicalize_name(plugin_id)}
        for v in source.requirements
    ):
        return None, "声明包含插件自身，不能作为新增依赖安装"
    return source, ""


def receipt_digest(inputs: dict) -> str:
    """固定求解时的商店约束，不向事务复制回执正文。"""
    return hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()


def staged_sources_match(transaction: dict) -> bool:
    """重启前按当前文件与商店归属复核整批来源，不加载插件或联网。"""
    from .nonebot_store.storage import startup_evidence

    managed = managed_modules(transaction["base_manifest"])
    if "startup_receipts" in transaction and transaction[
        "startup_receipts"
    ] != receipt_digest(receipt_dependency_inputs()):
        return False
    target = transaction["target_manifest"]["plugin_requirements"]
    for key, item in startup_evidence(transaction).items():
        module = f"zhenxun.plugins.{key}"
        if key in managed or module in managed:
            return False
        root = (_ROOT / key).absolute()
        digest = item["source_digest"]
        source, _ = source_declarations(
            key, module, root, digest, text_only="kind" not in item
        )
        if (
            not source
            or not source.recheck(item, target)
            or (
                not item.get("attempt_fingerprint")
                and not source_unchanged(root, digest)
            )
        ):
            return False
    return True
