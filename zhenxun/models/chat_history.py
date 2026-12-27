import asyncio
from contextlib import suppress
from datetime import datetime, timedelta
import os
from pathlib import PureWindowsPath
import time
from typing import TYPE_CHECKING, Any, ClassVar, Literal
from typing_extensions import Self
import uuid

from tortoise import Tortoise, fields
from tortoise.expressions import Q
from tortoise.functions import Max
from tortoise.indexes import Index
from tortoise.transactions import in_transaction

from zhenxun.services.db_context import Model
from zhenxun.services.db_context.schema_ops import (
    AlterColumnType,
    CreateIndex,
    RenameColumn,
    SchemaOpRisk,
    SetColumnNullable,
)

if TYPE_CHECKING:
    from nonebot_plugin_alconna import UniMessage


class CleanupResult(tuple):
    """聊天清理计数与本轮批次状态，支持清空数、删除数解包。"""

    pause_reason: str
    batches: int
    scanned: int

    def __new__(
        cls, cleared: int, deleted: int, pause_reason: str, batches: int, scanned: int
    ):
        result = super().__new__(cls, (cleared, deleted))
        result.pause_reason = pause_reason
        result.batches = batches
        result.scanned = scanned
        return result


async def ensure_chat_history_nullable_columns() -> None:
    """Rebuild legacy SQLite chat history tables with nullable text columns."""
    connection = Tortoise.get_connection("default")
    raw_dialect = str(
        getattr(getattr(connection, "capabilities", None), "dialect", "") or ""
    ).lower()
    if not raw_dialect.startswith("sqlite"):
        return

    columns = await connection.execute_query_dict("PRAGMA table_info(chat_history)")
    if not columns:
        return
    nullable_columns = {"group_id", "text", "plain_text"}
    if not any(
        str(row.get("name")) in nullable_columns and int(row.get("notnull") or 0)
        for row in columns
    ):
        return

    column_names = [str(row["name"]) for row in columns if row.get("name")]
    definitions: list[str] = []
    for row in columns:
        name = str(row["name"])
        sql_type = str(row.get("type") or "TEXT")
        definition = f'"{name.replace(chr(34), chr(34) + chr(34))}" {sql_type}'
        if int(row.get("pk") or 0) == 1:
            definition += " PRIMARY KEY"
            if name == "id" and sql_type.upper() == "INTEGER":
                definition += " AUTOINCREMENT"
        elif int(row.get("notnull") or 0) and name not in nullable_columns:
            definition += " NOT NULL"
        if row.get("dflt_value") is not None:
            definition += f" DEFAULT {row['dflt_value']}"
        definitions.append(definition)

    indexes = await connection.execute_query_dict("PRAGMA index_list(chat_history)")
    index_definitions: list[tuple[str, tuple[str, ...], bool]] = []
    for index in indexes:
        name = str(index.get("name") or "")
        if not name or name.startswith("sqlite_autoindex"):
            continue
        info = await connection.execute_query_dict(
            f'PRAGMA index_info("{name.replace(chr(34), chr(34) + chr(34))}")'
        )
        index_columns = tuple(
            str(item["name"])
            for item in sorted(info, key=lambda item: int(item.get("seqno") or 0))
            if item.get("name")
        )
        if index_columns:
            index_definitions.append((name, index_columns, bool(index.get("unique"))))

    temporary_table = f"chat_history__nullable_{os.getpid()}"

    def quote(value: str) -> str:
        return f'"{value.replace(chr(34), chr(34) + chr(34))}"'

    table_sql = quote("chat_history")
    temporary_sql = quote(temporary_table)
    columns_sql = ", ".join(quote(name) for name in column_names)
    statements = [
        "PRAGMA foreign_keys=OFF",
        f"DROP TABLE IF EXISTS {temporary_sql}",
        f"CREATE TABLE {temporary_sql} ({', '.join(definitions)})",
        f"INSERT INTO {temporary_sql} ({columns_sql}) "
        f"SELECT {columns_sql} FROM {table_sql}",
        f"DROP TABLE {table_sql}",
        f"ALTER TABLE {temporary_sql} RENAME TO {table_sql}",
    ]
    statements.extend(
        "CREATE "
        f"{'UNIQUE ' if unique else ''}INDEX {quote(name)} ON {table_sql}"
        f"({', '.join(quote(column) for column in index_columns)})"
        for name, index_columns, unique in index_definitions
    )
    statements.append("PRAGMA foreign_keys=ON")

    try:
        async with in_transaction(connection_name="default") as transaction:
            for statement in statements:
                await transaction.execute_query(statement)
    except Exception:
        with suppress(Exception):
            await connection.execute_query("PRAGMA foreign_keys=ON")
        raise


class ChatHistoryMaintenance(Model):
    """记录最近一次自动和手动维护；批次进度与所处理记录同事务提交。"""

    slot = fields.CharField(16, pk=True)
    run_id = fields.CharField(32)
    boot = fields.CharField(32)
    operator = fields.CharField(255)
    selection = fields.JSONField(default=dict)
    status = fields.CharField(32)
    cleared = fields.IntField(default=0)
    deleted = fields.IntField(default=0)
    scanned = fields.IntField(default=0)
    batches = fields.IntField(default=0)
    updated = fields.DatetimeField(auto_now=True)
    last_success = fields.DatetimeField(null=True)

    class Meta:
        table = "chat_history_maintenance"


class ChatHistory(Model):
    maintenance_lock: ClassVar = asyncio.Lock()
    maintenance_boot: ClassVar = uuid.uuid4().hex
    unsaved_status: ClassVar[dict[str, tuple[str, str]]] = {}

    id = fields.IntField(pk=True, generated=True, auto_increment=True)
    """自增id"""
    user_id = fields.CharField(255)
    """用户id"""
    group_id = fields.CharField(255, null=True)
    """群聊id"""
    text = fields.TextField(null=True)
    """文本内容"""
    plain_text = fields.TextField(null=True)
    """纯文本"""
    create_time = fields.DatetimeField(auto_now_add=True)
    """创建时间"""
    bot_id = fields.CharField(255, null=True)
    """bot记录id"""
    platform = fields.CharField(255, null=True)
    """平台"""
    message_id = fields.CharField(255, null=True)
    """消息id"""
    segments = fields.JSONField(null=True)
    """结构化消息段，媒体只存地址"""
    is_bot = fields.BooleanField(default=False)
    """是否为 Bot 自己的发言"""

    class Meta:  # pyright: ignore [reportIncompatibleVariableOverride]
        table = "chat_history"
        table_description = "聊天记录数据表"
        indexes: ClassVar = [
            Index(fields=["create_time", "id"], name="zx_chat_time_id"),
            Index(fields=["bot_id", "group_id", "message_id"], name="zx_chat_message"),
            ("user_id", "create_time"),
            ("group_id", "create_time"),
            # 用户和群仍是左前缀；个人发言总数和日期分组可直接读取索引。
            Index(
                fields=["user_id", "group_id", "bot_id", "is_bot", "create_time"],
                name="idx_chat_history_user_id_group_id_bot_id_is_bot_create_time",
            ),
            ("bot_id", "group_id", "create_time"),
            ("bot_id", "create_time"),
            ("is_bot", "create_time"),
        ]

    @staticmethod
    def dump_segments(message: "UniMessage") -> list[dict[str, Any]]:
        """把消息转为可存储的结构化消息段，去掉内嵌的二进制和本地路径

        参数:
            message: 消息

        返回:
            list[dict[str, Any]]: 消息段
        """

        def clean(value, key=""):
            if isinstance(value, dict):
                return {
                    k: item
                    for k, v in value.items()
                    if k not in {"raw", "path", "base64"}
                    and (item := clean(v, k)) is not None
                }
            if isinstance(value, list):
                return [item for v in value if (item := clean(v)) is not None]
            if isinstance(value, str):
                if key in {"file", "url", "src", "id"} and (
                    value.lower().startswith(("base64://", "file://", "data:", "/"))
                    or PureWindowsPath(value).is_absolute()
                ):
                    return None
                return value.replace("\x00", "")
            return value if isinstance(value, int | float | bool) else None

        return clean(message.dump(media_save_dir=False))

    @classmethod
    async def prune(cls, operations, high, job, *, stop=None, budget=30):
        """按到期时间取下一批候选；已提交的记录不再满足筛选条件。"""
        from zhenxun.services.hot_query_cache import invalidate_chat_history
        from zhenxun.services.lifecycle import lifecycle_kernel
        from zhenxun.services.log import logger
        from zhenxun.services.message_load import (
            should_pause_db_tasks,
            signal_sqlite_damage,
            sqlite_damage,
        )
        from zhenxun.utils.time_utils import TimeUtils

        deadline = time.monotonic() + budget
        cleared = deleted = batches = scanned = 0
        state = "completed"
        failed = False
        try:
            for kind, selection in operations:
                query = selection.filter(id__lte=high)
                if kind == "segments":
                    query = query.filter(segments__isnull=False)
                page = query
                while True:
                    if lifecycle_kernel.shutdown_requested or (stop and stop.is_set()):
                        state = "interrupted"
                        break
                    if sqlite_damage() is not None:
                        state = "sqlite_corrupt"
                        break
                    if should_pause_db_tasks() or time.monotonic() >= deadline:
                        state = "db_pressure" if should_pause_db_tasks() else "budget"
                        break
                    async with in_transaction(
                        connection_name=cls._meta.default_connection
                    ) as tx:
                        rows = (
                            await page.using_db(tx)
                            .order_by("create_time", "id")
                            .limit(500)
                            .values_list("create_time", "id")
                        )
                        if not rows:
                            break
                        ids = [row[1] for row in rows]
                        batch = query.using_db(tx).filter(id__in=ids)
                        if kind == "segments":
                            cleared += await batch.update(segments=None)
                        else:
                            deleted += await batch.delete()
                        batches += 1
                        scanned += len(ids)
                        await (
                            ChatHistoryMaintenance.filter(run_id=job.run_id)
                            .using_db(tx)
                            .update(
                                cleared=cleared,
                                deleted=deleted,
                                batches=batches,
                                scanned=scanned,
                                updated=TimeUtils.now(),
                            )
                        )
                    stamp, pk = rows[-1]
                    page = query.filter(
                        Q(create_time__gt=stamp) | Q(create_time=stamp, id__gt=pk)
                    )
                    await asyncio.sleep(0.01)
                if state != "completed":
                    break
        except asyncio.CancelledError:
            failed = True
            state = "interrupted"
            raise
        except Exception as exc:
            from zhenxun.services.sqlite_health import is_locked

            failed = True
            state = "sqlite_corrupt" if signal_sqlite_damage(exc) else "failed"
            if state == "failed" and is_locked(exc):
                state = "locked"
            raise
        finally:
            changes = {"last_success": TimeUtils.now()} if state == "completed" else {}
            try:
                await ChatHistoryMaintenance.filter(run_id=job.run_id).update(
                    status=state, updated=TimeUtils.now(), **changes
                )
            except Exception as exc:
                # 不用可能已经回滚的内存计数覆盖同事务提交的进度。
                if signal_sqlite_damage(exc):
                    state = "sqlite_corrupt"
                elif state == "completed":
                    state = "unconfirmed"
                cls.unsaved_status[job.slot] = (job.run_id, state)
                logger.error("聊天维护状态写入失败", "chat_history", e=exc)
                if not failed:
                    raise
            finally:
                if deleted:
                    try:
                        await invalidate_chat_history()
                    except Exception as exc:
                        logger.warning("聊天记录缓存清理失败", "chat_history", e=exc)
        return CleanupResult(
            cleared, deleted, "" if state == "completed" else state, batches, scanned
        )

    @classmethod
    async def maintenance_job(cls, slot, operator, selection):
        """在持有维护锁时登记运行，不复播旧清理。"""
        job, _ = await ChatHistoryMaintenance.update_or_create(
            slot=slot,
            defaults={
                "run_id": uuid.uuid4().hex,
                "boot": cls.maintenance_boot,
                "operator": operator,
                "selection": selection,
                "status": "running",
                "cleared": 0,
                "deleted": 0,
                "batches": 0,
                "scanned": 0,
            },
        )
        cls.unsaved_status.pop(slot, None)
        return job

    @classmethod
    async def high_water(cls):
        """获取当前可见的最大记录编号。"""
        ids = await cls.all().order_by("-id").limit(1).values_list("id", flat=True)
        return ids[0] if ids else 0

    @classmethod
    async def cleanup(cls, segment_days: int, retention_days: int, *, progress=None):
        """限时清理已到期的消息和结构化段；压力解除后可继续。"""
        from zhenxun.services.message_load import signal_sqlite_damage, sqlite_damage
        from zhenxun.utils.time_utils import TimeUtils

        if sqlite_damage() is not None:
            return CleanupResult(0, 0, "sqlite_corrupt", 0, 0)
        if cls.maintenance_lock.locked() or max(segment_days, retention_days) <= 0:
            return CleanupResult(
                0, 0, "busy" if cls.maintenance_lock.locked() else "disabled", 0, 0
            )
        async with cls.maintenance_lock:
            now = TimeUtils.now()
            ops = [
                (kind, cls.filter(create_time__lt=now - timedelta(days=days)))
                for kind, days in [("rows", retention_days), ("segments", segment_days)]
                if days > 0
            ]
            try:
                high = await cls.high_water()
                job = await cls.maintenance_job(
                    "auto",
                    "scheduler",
                    {
                        "segment_days": segment_days,
                        "retention_days": retention_days,
                        "high": high,
                    },
                )
            except Exception as exc:
                signal_sqlite_damage(exc)
                raise
            result = await cls.prune(ops, high, job)
            if progress is not None:
                progress.update(
                    cleared=result[0],
                    deleted=result[1],
                    batches=result.batches,
                    scanned=result.scanned,
                    processed=sum(result),
                )
            return result

    @classmethod
    def _platform_from_scope(cls, platform_scope: str | None) -> str | None:
        """Map the new fine-grained scope back to the legacy platform column."""
        if not platform_scope:
            return None
        scope = str(platform_scope).lower()
        if scope in {"qq", "qq_client", "qq_api"} or scope.startswith("qq_"):
            return "qq"
        if "onebot" in scope:
            return "qq"
        return scope

    @classmethod
    def _includes_legacy_platform(cls, platform_scope: str | None) -> bool:
        return (platform_scope or "").lower() in {"qq", "qq_client"}

    @classmethod
    def scoped_query(cls, platform_scope: str | None = None, **filters: Any):
        """Return a chat-history query compatible with platform_scope callers.

        chat_history currently stores the coarse legacy ``platform`` column rather
        than a dedicated ``platform_scope`` column, so this method intentionally
        stays as a thin compatibility shim.
        """
        query = cls.filter(**filters)
        if not platform_scope:
            return query
        if "platform" in filters or any(k.startswith("platform__") for k in filters):
            return query

        platform = cls._platform_from_scope(platform_scope)
        if not platform:
            return query
        if cls._includes_legacy_platform(platform_scope):
            return query.filter(
                Q(platform=platform) | Q(platform__isnull=True) | Q(platform="")
            )
        return query.filter(platform=platform)

    @classmethod
    async def latest_group_activity(
        cls, bot_id: str, platform_scope: str, group_ids: list[str]
    ) -> dict[str, datetime]:
        """一次查询本批各群最后一条成员发言，无历史的群不返回。"""
        groups = list(dict.fromkeys(group_ids))
        if not groups:
            return {}
        db = cls._meta.db
        dialect = db.capabilities.dialect
        if dialect == "mysql":
            return dict(
                await cls.scoped_query(
                    platform_scope, bot_id=bot_id, group_id__in=groups, is_bot=False
                )
                .annotate(last_at=Max("create_time"))
                .group_by("group_id")
                .values_list("group_id", "last_at")
            )
        params = []

        def bind(value: str) -> str:
            params.append(value)
            if dialect == "postgres":
                return f"${len(params)}"
            return "?"

        targets = " UNION ALL ".join(f"SELECT {bind(g)} AS gid" for g in groups)
        criteria = f"group_id = targets.gid AND bot_id = {bind(bot_id)} AND NOT is_bot"
        if platform := cls._platform_from_scope(platform_scope):
            match = f"platform = {bind(platform)}"
            if cls._includes_legacy_platform(platform_scope):
                match += " OR platform IS NULL OR platform = ''"
            criteria += f" AND ({match})"
        rows = await db.execute_query_dict(
            f"WITH targets AS ({targets}) SELECT gid, "
            f"(SELECT create_time FROM chat_history WHERE {criteria} "
            "ORDER BY create_time DESC LIMIT 1) AS last_at FROM targets",
            params,
        )
        timestamp = cls._meta.fields_map["create_time"]
        return {
            row["gid"]: timestamp.to_python_value(row["last_at"])
            for row in rows
            if row["last_at"] is not None
        }

    @classmethod
    def session_rows(cls, bot_id: str, group_id: str, platform_scope: str):
        """取得本 Bot 在指定平台与群的明细查询。"""
        return cls.scoped_query(platform_scope, bot_id=bot_id, group_id=group_id)

    @classmethod
    async def message_by_id(
        cls, bot_id: str, group_id: str, platform_scope: str, message_id: str
    ):
        """按平台消息编号读取本群最新一条匹配明细。"""
        return (
            await cls.session_rows(bot_id, group_id, platform_scope)
            .filter(message_id=message_id)
            .order_by("-id")
            .first()
        )

    @classmethod
    async def plain_text_batches(cls, query, size=1000):
        """在同一高水位内只读文本，按主键推进，不加载消息段。"""
        high = await query.order_by("-id").limit(1).values_list("id", flat=True)
        cursor = 0
        while high and cursor < high[0]:
            rows = (
                await query.filter(id__gt=cursor, id__lte=high[0])
                .order_by("id")
                .limit(max(1, min(size, 1000)))
                .values_list("id", "plain_text")
            )
            if not rows:
                break
            cursor = rows[-1][0]
            yield [text for _, text in rows if text]

    @classmethod
    async def get_group_msg_rank(
        cls,
        gid: str | None,
        limit: int = 10,
        order: str = "DESC",
        date_scope: tuple[datetime, datetime] | None = None,
        *,
        bot_id: str | None = None,
    ) -> list[tuple[str, int]]:
        """获取排行数据

        参数:
            gid: 群号
            limit: 获取数量
            order: 排序类型，desc，des
            date_scope: 日期范围
        """
        from zhenxun.services.hot_query_cache import get_chat_history_rank_cached

        return await get_chat_history_rank_cached(
            cls, gid, limit, order, date_scope, bot_id=bot_id
        )

    @classmethod
    async def get_group_first_msg_datetime(
        cls, group_id: str | None, *, bot_id: str | None = None
    ) -> datetime | None:
        """获取群第一条记录消息时间

        参数:
            group_id: 群组id
        """
        from zhenxun.services.hot_query_cache import (
            get_chat_history_first_msg_datetime_cached,
        )

        return await get_chat_history_first_msg_datetime_cached(
            cls, group_id, bot_id=bot_id
        )

    @classmethod
    async def get_message(
        cls,
        uid: str | None,
        gid: str | None,
        type_: Literal["user", "group"],
        msg_type: Literal["private", "group"] | None = None,
        days: int | tuple[datetime, datetime] | None = None,
        platform_scope: str | None = None,
    ) -> list[Self]:
        """获取消息查询query

        参数:
            uid: 用户id
            gid: 群聊id
            type_: 类型，私聊或群聊
            msg_type: 消息类型，用户或群聊
            days: 限制日期
            platform_scope: 兼容细粒度平台作用域
        """
        if type_ == "user":
            query = cls.scoped_query(platform_scope=platform_scope, user_id=uid)
            if msg_type == "private":
                query = query.filter(group_id__isnull=True)
            elif msg_type == "group":
                query = query.filter(group_id__not_isnull=True)
        else:
            query = cls.scoped_query(
                platform_scope=platform_scope, group_id=gid, is_bot=False
            )
            if uid:
                query = query.filter(user_id=uid)
        if days:
            if isinstance(days, int):
                query = query.filter(
                    create_time__gte=datetime.now() - timedelta(days=days)
                )
            elif isinstance(days, tuple):
                query = query.filter(create_time__range=days)
        return await query.all()  # type: ignore

    @classmethod
    async def _run_script(cls):
        return [
            CreateIndex("chat_history", ["create_time", "id"], name="zx_chat_time_id"),
            CreateIndex(
                "chat_history",
                ["bot_id", "group_id", "message_id"],
                name="zx_chat_message",
            ),
            AlterColumnType(
                "chat_history",
                "message_id",
                {"postgres": "character varying(255)", "mysql": "VARCHAR(255)"},
                nullable=True,
                risk=SchemaOpRisk.SAFE,
            ),
            # 允许 group_id 为空
            SetColumnNullable("chat_history", "group_id", {"mysql": "VARCHAR(255)"}),
            # 允许 text 为空
            SetColumnNullable("chat_history", "text", {"mysql": "LONGTEXT"}),
            # 允许 plain_text 为空
            SetColumnNullable("chat_history", "plain_text", {"mysql": "LONGTEXT"}),
            # 将user_id改为user_id
            RenameColumn("chat_history", "user_qq", "user_id"),
            AlterColumnType(
                "chat_history",
                "user_id",
                {"postgres": "character varying(255)", "mysql": "VARCHAR(255)"},
            ),
            AlterColumnType(
                "chat_history",
                "group_id",
                {"postgres": "character varying(255)", "mysql": "VARCHAR(255)"},
            ),
        ]
