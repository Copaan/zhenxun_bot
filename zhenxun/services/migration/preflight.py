"""迁移在线准备的文件、数据格式及只读目标核验。"""

from __future__ import annotations

from dataclasses import dataclass
from dataclasses import field as data_field
from hashlib import sha256
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import sys

from zhenxun.services.orm_columns import column_converters

from . import policy
from . import progress as activity
from . import state as tasks
from .paths import io_path


def digest(value) -> str:
    return sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def file_digest(path: Path) -> str:
    value = tasks.Files.digest(path)
    if value is None:
        raise RuntimeError("migration_prepared_file_missing:" + path.name)
    return value


def tree_digest(path: Path) -> str:
    """绑定任务私有制品内容，不依赖文件时间或工作目录。"""
    path = io_path(path)
    files = {}
    for item in sorted(path.rglob("*")):
        if item.is_file():
            activity.begin_scan()
            files[item.relative_to(path).as_posix()] = file_digest(item)
    return digest(files)


def environment() -> str:
    """记录解释器、活动依赖和相关配置，不包含在线业务数据。"""
    from zhenxun.services.nonebot_store import runtime, storage

    root = tasks.mutation.INSTANCE_ROOT
    names = (
        ".env",
        ".env.dev",
        "data/config.yaml",
        "data/configs/plugins2config.yaml",
        "pyproject.toml",
        "uv.lock",
    )
    return digest(
        {
            "interpreter": os.path.normcase(str(Path(sys.executable).resolve())),
            "environment": runtime.environment_signature(),
            "manifest": {
                key: value
                for key, value in storage.load_manifest().items()
                if key != "updated_at"
            },
            "configuration": {name: tasks.Files.digest(root / name) for name in names},
        }
    )


@dataclass
class _Volume:
    directory: Path
    required: int = 0
    estimate: int = 0
    uses: set[str] = data_field(default_factory=set)


class SpaceBudget:
    """按实际落盘卷累计净新增和临时峰值，估算不足不阻断迁移。"""

    def __init__(self):
        self.volumes: dict[int, _Volume] = {}

    def add(self, directory: Path, use: str, *, required=0, estimate=0):
        if not required and not estimate:
            return
        while not directory.exists() and directory != directory.parent:
            directory = directory.parent
        volume = self.volumes.setdefault(directory.stat().st_dev, _Volume(directory))
        volume.required += required
        volume.estimate += estimate
        volume.uses.add(use)

    def check(self, code="migration_target_space_insufficient") -> list[str]:
        warnings = []
        for volume in self.volumes.values():
            free = shutil.disk_usage(volume.directory).free
            peak = volume.required + volume.estimate
            if free < volume.required:
                raise RuntimeError(code)
            if free < peak:
                uses = "、".join(sorted(volume.uses))
                warnings.append(
                    f"{uses}所在卷空间可能不足：估算需 {peak / 2**20:.1f} MiB，"
                    f"可用 {free / 2**20:.1f} MiB，实际以写入为准"
                )
        return warnings


def database_space(
    space: SpaceBudget, request: dict, package: Path, target: dict, source: dict
):
    """逻辑体积、原生副本和目标 SQLite 增长只估算；已解压文件已占用磁盘。"""
    rollback = package.parent / "rollback"
    size = source.get("estimated_bytes", 0)
    if policy.original_snapshot(request):
        space.add(rollback, "逻辑导出", estimate=size)
        if source["identity"].get("engine") == "sqlite":
            space.add(rollback, "SQLite 快照", estimate=size)
    if request["kind"] == "switch":
        space.add(package, "切库副本", estimate=size)
    filename = target["identity"].get("file")
    if policy.target_backup(request) or (
        policy.mode(request) != "replace_database"
        and (filename or not policy.requires_empty(request))
    ):
        space.add(rollback, "目标回滚", estimate=target.get("estimated_bytes", 0))
    if filename and filename != ":memory:":
        if request["kind"] != "switch":
            size = sum(p.stat().st_size for p in (package / "database").glob("*.jsonl"))
        space.add(Path(filename).parent, "SQLite 导入", estimate=size)
    return space.check()


async def _database_bytes(client) -> int:
    """仅取当前库的大小元数据，不扫描业务行；无统计权限时跳过估算。"""
    dialect = client.capabilities.dialect
    try:
        if dialect == "sqlite":
            _, pages = await client.execute_query("PRAGMA page_count")
            _, size = await client.execute_query("PRAGMA page_size")
            return pages[0][0] * size[0][0]
        sql = (
            "SELECT pg_database_size(current_database()) AS bytes"
            if dialect == "postgres"
            else "SELECT SUM(data_length + index_length) AS bytes"
            " FROM information_schema.tables WHERE table_schema=DATABASE()"
        )
        rows = await client.execute_query_dict(sql)
        return int(rows[0]["bytes"] or 0)
    except Exception:
        return 0


def archive_check(
    path: Path, password: str | None, choices: policy.Choices | None = None
) -> int:
    """核验路径、重复成员及暂存空间，返回无需落盘的文件数。"""
    from . import backup

    seen = set()
    required = 0
    ignored = 0
    with backup._open(path, "r", password) as archive:
        for info in archive.infolist():
            relative = PurePosixPath(info.filename)
            if (
                relative.is_absolute()
                or ".." in relative.parts
                or "\\" in info.filename
                or re.match(r"^[A-Za-z]:", info.filename)
                or (info.external_attr >> 16) & 0o170000 == 0o120000
            ):
                raise RuntimeError("migration_archive_path_invalid:" + info.filename)
            normalized = os.path.normcase(relative.as_posix())
            if normalized in seen:
                raise RuntimeError("migration_archive_duplicate_path:" + info.filename)
            seen.add(normalized)
            if info.is_dir():
                continue
            if not backup.stage_member(relative, choices):
                ignored += 1
                continue
            required += info.file_size
    space = SpaceBudget()
    space.add(tasks.ROOT, "解压暂存", required=required)
    space.check("migration_staging_space_insufficient")
    return ignored


def validate_data(directory: Path, db=None, request: dict | None = None) -> dict:
    """逐行检查备份结构和已知字段转换，未知插件模型留到受控验证。"""
    from . import data

    manifest = json.loads((directory / data.MANIFEST).read_text("utf-8"))
    if manifest.get("format") != data.FORMAT or not isinstance(
        manifest.get("tables"), dict
    ):
        raise RuntimeError("migration_database_manifest_invalid")
    models = {data._table_key(model): model for model in data._models()}
    selected = policy.selected_tables(request or {}, manifest["tables"])
    deferred, maxima = [], {}
    for name, table in manifest["tables"].items():
        if (
            not isinstance(name, str)
            or Path(name).name != name
            or any(character in name for character in ("/", "\\", ":"))
        ):
            raise RuntimeError("migration_table_path_invalid")
        fields = table.get("fields")
        if (
            not isinstance(fields, list)
            or not fields
            or not all(isinstance(item, str) for item in fields)
            or len(set(fields)) != len(fields)
            or type(table.get("rows")) is not int
            or table["rows"] < 0
        ):
            raise RuntimeError("migration_table_manifest_invalid:" + name)
        model = models.get(name) if name in selected else None
        executor = db.executor_class(model=model, db=db) if db and model else None
        converters = {}
        to_db = column_converters(executor) if executor else {}
        if executor:
            for field in executor.regular_columns_all:
                definition = model._meta.fields_map[field]
                if not type(definition).__module__.startswith("tortoise."):
                    deferred.append(name + "." + field)
                    continue
                if field in fields:
                    converters[field] = data._decoder(definition)
                else:
                    data._default(model, field)
        elif name in selected:
            deferred.append(name)
        count, seen, maximum = 0, set(), None
        with (directory / (name + ".jsonl")).open(encoding="utf-8") as stream:
            for line in stream:
                if count % 1000 == 0:
                    activity.report(
                        "校验备份", name, count, safe=True, total=table["rows"]
                    )
                count += 1
                row = json.loads(line)
                if not isinstance(row, list) or len(row) != len(fields):
                    raise RuntimeError(f"migration_row_shape_invalid:{name}:{count}")
                if executor:
                    for field, decode in converters.items():
                        try:
                            value = decode(row[fields.index(field)])
                            if db.capabilities.dialect == "postgres":
                                value = data._strip_nul(value)
                            value = to_db[field](value, model)
                            if field == model._meta.pk_attr:
                                token = digest(value)
                                if token in seen:
                                    raise ValueError("duplicate_primary_key")
                                seen.add(token)
                                if isinstance(value, int):
                                    maximum = (
                                        max(maximum, value)
                                        if maximum is not None
                                        else value
                                    )
                        except Exception as error:
                            raise RuntimeError(
                                f"migration_row_conversion_invalid:{name}:{count}:{field}"
                            ) from error
        if count != table["rows"]:
            raise RuntimeError(f"migration_row_count_mismatch:{name}")
        activity.report("校验备份", name, count, safe=True, total=table["rows"])
        maxima[name] = maximum
    from .merge import validate_origins

    validate_origins(directory)
    return {"manifest": manifest, "deferred": deferred, "maxima": maxima}


def plugin_entries(plugin: str) -> tuple[str, str]:
    """外置插件的包入口和单文件入口，均相对插件目录。"""
    return f"{plugin}/__init__.py", f"{plugin}.py"


def plugin_table_scope(
    tables: dict, selected: set[str]
) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    """区分缺少源码与有源码但模型尚未注册的插件，后者不阻断准备。"""
    from . import data

    registered = {data._table_key(model) for model in data._models()}
    root = tasks.mutation.INSTANCE_ROOT / "zhenxun/plugins"
    grouped: dict[str, list[str]] = {}
    for name in sorted(selected - registered):
        parts = str(tables[name].get("model", "")).split(".")
        # 只判断可定位的源码入口；动态模型和依赖层插件仍由新 worker 核验。
        if len(parts) < 4 or parts[:2] != ["zhenxun", "plugins"]:
            continue
        plugin = parts[2]
        if plugin.isidentifier():
            grouped.setdefault(plugin, []).append(name)
    missing, deferred = {}, {}
    for plugin, names in grouped.items():
        if any((root / entry).is_file() for entry in plugin_entries(plugin)):
            deferred[plugin] = names
        else:
            missing[plugin] = names
    return missing, deferred


def check_plugin_sources(request: dict, package: Path, tables: dict) -> None:
    """按实际解压结果复核选中表，不能仅依赖读取备份时的提示。"""
    missing, _ = plugin_table_scope(tables, policy.selected_tables(request, tables))
    if "plugins" in request["categories"]:
        root = io_path(package / "files/zhenxun/plugins")
        missing = {
            plugin: names
            for plugin, names in missing.items()
            if not any((root / entry).is_file() for entry in plugin_entries(plugin))
        }
    if missing:
        detail = "；".join(
            f"{plugin}（{'、'.join(names)}）" for plugin, names in missing.items()
        )
        raise RuntimeError(
            f"所选数据表缺少插件源码：{detail}。请先安装对应插件，"
            "或中止本次任务，重新选择恢复插件文件或取消勾选相关表。"
        )


def files_check(
    request: dict,
    package: Path,
    choices: policy.Choices | None = None,
    progress=None,
    *,
    space: SpaceBudget | None = None,
) -> dict:
    """检查计划覆盖的目标、祖先目录及空间；不试写正式目录。"""
    from . import backup, restore

    root = tasks.mutation.INSTANCE_ROOT
    journal = tasks.Files(root, package.parent / "rollback")
    scope = choices or policy.Choices(request)
    targets = {} if scope.supplement else {restore._environment_file(root): 0}
    if request.get("setup_account"):
        targets.update({"data/config.yaml": 0, "data/configs/plugins2config.yaml": 0})
    categories = {}
    source = io_path(package / "files")
    for item in source.rglob("*"):
        if item.is_file():
            relative = item.relative_to(source).as_posix()
            category = backup.category_for(relative)
            if category in request["categories"] and not scope.omitted(relative):
                targets[relative] = item.stat().st_size
                categories[relative] = category
    result = {}
    space = space or SpaceBudget()
    for index, (relative, size) in enumerate(targets.items(), 1):
        if progress:
            progress(relative, index, len(targets))
        activity.begin_scan()
        activity.report("文件预检", relative, index, "files", total=len(targets))
        target = journal.target(relative)
        try:
            if scope.supplement and target.exists():
                raise RuntimeError("migration_supplement_file_exists:" + relative)
            if target.exists() and not target.is_file():
                raise RuntimeError("migration_target_not_file:" + relative)
            parent = target.parent
            while not parent.exists():
                parent = parent.parent
            if not parent.is_dir() or not os.access(parent, os.W_OK):
                raise RuntimeError("migration_target_directory_unwritable:" + relative)
            if target.exists() and not os.access(target, os.W_OK):
                raise RuntimeError("migration_target_file_unwritable:" + relative)
            digest_value = tasks.Files.digest(target)
            old = target.stat().st_size if target.exists() else 0
            space.add(journal.directory, "文件回滚", required=old)
            # 目标原子替换前新旧文件会暂时共存，最终只增加差额。
            space.add(parent, "目标文件", required=size - old, estimate=old)
        except (RuntimeError, PermissionError) as error:
            if choices is None:
                raise
            reasons = {
                "migration_supplement_file_exists": "已有同名文件，不覆盖",
                "migration_target_not_file": "目标路径已被目录占用",
                "migration_target_directory_unwritable": "目标目录不可写",
                "migration_target_file_unwritable": "文件只读或被占用",
            }
            category = categories.get(relative)
            reason = (
                "目标文件无权访问"
                if isinstance(error, PermissionError)
                else reasons.get(str(error).partition(":")[0])
            )
            if not reason or category not in {"data", "resources"}:
                raise
            choices.skip(category, relative, reason)
            continue
        result[relative] = digest_value
        if category := categories.get(relative):
            scope.counts[category] = scope.counts.get(category, 0) + 1
    space.check()
    return result


async def occupied_tables(request: dict, tables: set[str]) -> set[str]:
    """在生成依赖候选前识别无法安全补回的插件表，切换和导入时仍须复核。"""
    from . import data
    from . import data_guard as guard

    client = await data.open_client(request["db_url"], "zx_supplement", read_only=True)
    try:
        identity = await guard.require_same(client, request["supplement"]["identity"])
        present = await guard.table_names(client)
        occupied = set()
        for table in tables:
            schema, name = (
                table.rsplit(".", 1)
                if identity["engine"] == "postgres" and "." in table
                else (identity.get("schema"), table)
            )
            if (schema, name) in present and await guard.has_business_rows(
                client, schema, name
            ):
                occupied.add(table)
        return occupied
    finally:
        await client.close()


async def database_check(
    request: dict, package: Path | None = None, *, estimate=False
) -> dict:
    """只读核验身份、结构及可判定权限，不创建目标库或保存最终回滚点。"""
    from zhenxun.configs.database import DatabaseConnection

    from . import data, native_backup, target
    from . import data_guard as guard

    endpoint = DatabaseConnection.parse(
        request["db_url"], root=tasks.mutation.INSTANCE_ROOT
    )
    if policy.target_backup(request):
        native_backup.tools_for(endpoint)
    if endpoint.engine == "sqlite" and not Path(endpoint.database).exists():
        if request.get("supplement"):
            raise RuntimeError("补充恢复的目标数据库已不存在")
        return {
            "identity": {
                "engine": "sqlite",
                "file": os.path.normcase(str(Path(endpoint.database).resolve())),
                "missing": True,
            },
            "structure": digest([]),
            "warnings": [],
            "deferred": ["目标 SQLite 尚不存在，切换时建立并复核身份与权限"],
        }
    activity.begin_scan()
    activity.report("核对数据库身份", "", unit="step")
    client = await data.open_client(request["db_url"], "zx_preflight", read_only=True)
    try:
        identity = await guard.require_same(
            client, (request.get("supplement") or {}).get("identity")
        )
        existing = await guard.table_names(client)
        models = data._models()
        model_map = {data._table_key(model): model for model in models}
        validated = (
            await activity.blocking(
                validate_data, package / "database", client, request
            )
            if package
            else None
        )
        tables = (
            set(validated["manifest"]["tables"])
            if validated
            else set((request.get("preflight_database") or {}).get("tables", model_map))
        )
        tables = policy.selected_tables(request, tables)
        selected = {
            guard.model_key(model_map[name], identity.get("schema"))
            if name in model_map
            else (
                tuple(name.rsplit(".", 1))
                if client.capabilities.dialect == "postgres" and "." in name
                else (identity.get("schema"), name)
            )
            for name in tables
        }
        empty = policy.requires_empty(request)
        activity.report("核对目标数据库", "", unit="step")
        if empty:
            for index, (schema, name) in enumerate(sorted(existing, key=str), 1):
                if await guard.has_business_rows(client, schema, name):
                    raise RuntimeError("migration_target_not_empty:" + name)
                activity.report("检查空表", name, index, "tables", total=len(existing))
        structure, warnings = {}, []
        replacing_database = policy.mode(request) == "replace_database"
        preview = await target.database_objects(client) if replacing_database else None
        if replacing_database:
            await target.database_permissions(
                client, backup=policy.target_backup(request)
            )
        present = sorted(existing & selected, key=str)
        for index, (schema, name) in enumerate(present, 1):
            if request.get("supplement") and await guard.has_business_rows(
                client, schema, name
            ):
                raise RuntimeError(
                    f"表 {name} 已有数据，不能补充覆盖。请改用按表合并。"
                )
            if client.capabilities.dialect == "sqlite":
                definition = await client.execute_query_dict(
                    "SELECT type,name,sql FROM sqlite_master WHERE tbl_name=?"
                    " ORDER BY type,name",
                    [name],
                )
            else:
                definition = await target.describe(client, schema, name)
            structure[target.key(schema, name)] = target.digest(definition)
            if client.capabilities.dialect == "postgres":
                for permission in ("SELECT", "INSERT", "UPDATE", "DELETE"):
                    allowed = await client.execute_query_dict(
                        "SELECT has_table_privilege(current_user,$1,$2) AS allowed",
                        [guard.relation_sql(client, name, schema), permission],
                    )
                    if not allowed[0]["allowed"]:
                        raise RuntimeError(
                            f"migration_target_privilege_required:{name}:{permission}"
                        )
            activity.report("核对目标结构", name, index, "tables", total=len(present))
        missing = selected - existing
        if client.capabilities.dialect == "mysql":
            await target._mysql_permissions(
                client,
                {name for _, name in selected},
                {name for _, name in missing},
                set(),
            )
        elif client.capabilities.dialect == "postgres":
            for schema in {schema for schema, _ in missing}:
                rows = await client.execute_query_dict(
                    "SELECT has_schema_privilege(current_user,$1,'CREATE') AS allowed",
                    [schema],
                )
                if not rows[0]["allowed"]:
                    raise RuntimeError(f"migration_schema_create_required:{schema}")
        known = (
            []
            if replacing_database
            else [
                name
                for name in sorted(tables & model_map.keys())
                if guard.model_key(model_map[name], identity.get("schema")) in existing
            ]
        )
        for index, name in enumerate(known, 1):
            model = model_map[name]
            columns = ",".join(
                guard.quote(client, col)
                for col in model._meta.fields_db_projection.values()
            )
            await client.execute_query(
                f"SELECT {columns} FROM {guard.table_sql(client, model)} WHERE 1=0"
            )
            if validated:
                await data._reset_sequence(
                    client, model, validated["maxima"].get(name), read_only=True
                )
            activity.report("核对字段与序列", name, index, "tables", total=len(known))
        activity.report("核对外键", "", unit="step")
        keys = await guard.foreign_keys(client)
        if validated and policy.mode(request) == "replace_tables":
            await data._retained_references(
                client,
                keys,
                [model_map[name] for name in tables & model_map.keys()],
                validated["manifest"]["tables"],
                package / "database",
                identity.get("schema"),
            )
        # 外键查询没有固定行序；保留每列的位置和约束身份，只规范摘要输入。
        return {
            "identity": identity,
            **({"estimated_bytes": await _database_bytes(client)} if estimate else {}),
            "structure": digest(
                [
                    structure,
                    sorted(existing, key=str),
                    sorted(keys, key=digest),
                    preview,
                ]
            ),
            "tables": sorted(tables),
            "preview": preview,
            "warnings": warnings,
            "deferred": [
                "停写后复核内容、外键影响、实际写入和锁权限",
                "插件动态模型与 ORM 升级在受控启动中核验",
            ]
            + (
                ["待加载模型：" + name for name in validated["deferred"]]
                if validated
                else []
            ),
        }
    finally:
        await client.close()


async def orm_check(request: dict, package: Path) -> dict:
    """只读比对静态 ORM 迁移头与外部库版本，不加载插件或执行迁移脚本。"""
    import ast

    from dotenv import dotenv_values

    from zhenxun.services.nonebot_store import storage

    from . import data, restore
    from . import data_guard as guard

    child = storage.pending_transaction() or {}
    if not child.get("database_migration_possible"):
        return {"state": "not_required"}
    if child.get("parent_operation_id") != request["operation_id"]:
        raise RuntimeError("migration_dependency_owner_changed")
    root = tasks.mutation.INSTANCE_ROOT
    config = restore._environment_file(root)
    candidate = package / "files" / config
    if "configuration" not in request["categories"] or not candidate.is_file():
        candidate = root / config
    values = {
        str(key).lower(): value for key, value in dotenv_values(candidate).items()
    }
    values.update({key.lower(): value for key, value in os.environ.items()})
    unknown = {"state": "deferred", "reason": "ORM 动态模型、绑定或脚本需受控启动核验"}
    if any(
        values.get(key)
        for key in (
            "sqlalchemy_binds",
            "alembic_config",
            "alembic_context",
            "alembic_script_location",
            "alembic_version_locations",
        )
    ):
        return unknown
    raw = values.get("sqlalchemy_database_url")
    if not raw:
        return unknown
    scheme, separator, location = str(raw).partition("://")
    dialect = scheme.split("+", 1)[0].lower()
    if not separator or dialect not in {"postgresql", "mysql"}:
        return {
            "state": "deferred",
            "reason": "SQLite ORM 使用父任务或独立附属库回滚点",
        }
    directories = []
    generation = storage.generation_path(child["generation"])
    for plugin in child.get("target_manifest", {}).get("plugins", {}).values():
        module = str(plugin.get("module_name") or "")
        if module and all(part.isidentifier() for part in module.split(".")):
            directories.append(generation.joinpath(*module.split(".")) / "migrations")
    sources = {
        item.name: item / "migrations"
        for item in (root / "zhenxun/plugins").glob("*")
        if item.is_dir()
    }
    if "plugins" in request["categories"]:
        sources.update(
            {
                item.name: item / "migrations"
                for item in (package / "files/zhenxun/plugins").glob("*")
                if item.is_dir()
            }
        )
    directories.extend(sources.values())
    revisions, parents = set(), set()
    for directory in directories:
        for script in directory.rglob("*.py"):
            fields = {}
            tree = ast.parse(script.read_text("utf-8-sig"))
            for node in tree.body:
                targets = (
                    node.targets
                    if isinstance(node, ast.Assign)
                    else [node.target]
                    if isinstance(node, ast.AnnAssign)
                    else []
                )
                for target in targets:
                    if isinstance(target, ast.Name) and target.id in {
                        "revision",
                        "down_revision",
                        "depends_on",
                    }:
                        try:
                            fields[target.id] = ast.literal_eval(node.value)
                        except (ValueError, TypeError):
                            return unknown
            if not isinstance(fields.get("revision"), str):
                continue
            revisions.add(fields["revision"])
            for field in ("down_revision", "depends_on"):
                value = fields.get(field)
                if isinstance(value, str):
                    parents.add(value)
                elif isinstance(value, list | tuple):
                    parents.update(value)
    heads = revisions - parents
    if not heads:
        return unknown
    connection = ("postgres" if dialect == "postgresql" else "mysql") + "://" + location
    client = await data.open_client(connection, "zx_orm_preflight", read_only=True)
    try:
        identity = await guard.identity(client)
        existing = await guard.table_names(client)
        table = (identity.get("schema"), "alembic_version")
        current = set()
        if table in existing:
            current = {
                row["version_num"]
                for row in await client.execute_query_dict(
                    "SELECT version_num FROM "
                    + guard.relation_sql(client, table[1], table[0])
                )
            }
        if current - revisions:
            return unknown
        if not heads <= current:
            raise RuntimeError(
                "external_database_manual_migration_required:插件 ORM 需独立维护升级；"
                "原实例尚未被迁移修改。待应用版本："
                + ",".join(sorted(heads - current))
                + "；备份并完成控制台维护后重试原任务"
            )
        return {
            "state": "revisions_ready",
            "heads": sorted(heads),
            "reason": "静态迁移版本已就绪，动态模型差异仍须受控验证",
        }
    finally:
        await client.close()
