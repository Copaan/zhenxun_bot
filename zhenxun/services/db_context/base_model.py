import asyncio
from collections.abc import Iterable
import contextlib
from typing import Any, ClassVar
from typing_extensions import Self

from tortoise.backends.base.client import BaseDBAsyncClient
from tortoise.exceptions import (
    IntegrityError,
    MultipleObjectsReturned,
)
from tortoise.manager import Manager
from tortoise.models import Model as TortoiseModel
from tortoise.queryset import QuerySet
from tortoise.transactions import in_transaction

from zhenxun.services.log import logger
from zhenxun.services.platform_identity import (
    BUSINESS_TABLES,
    CURRENT_PLATFORM_SCOPE,
    UnsafeLegacyIdentityWrite,
    guard_legacy_identity_write,
    is_isolated_scope,
)
from zhenxun.utils.enum import DbLockType

from .config import LOG_COMMAND, db_model
from .utils import with_db_timeout
from .write import WriteQuery, notify_bulk_write, write_boundary


class _PlatformGuardedQuerySet(QuerySet):
    def _guard_platform_write(self, changed=None) -> None:
        if not is_isolated_scope(CURRENT_PLATFORM_SCOPE.get()):
            return

        # Only a positive user_id/group_id constraint is an authorization
        # boundary. OR/negated/raw predicates cannot prove which rows are touched.
        def keys_for(node, field):
            if node._is_negated or node.join_type != "AND":
                return None
            values = node.filters
            if field in values:
                return {str(values[field])}
            if f"{field}__in" in values:
                return set(map(str, values[f"{field}__in"]))
            for child in node.children:
                if (keys := keys_for(child, field)) is not None:
                    return keys
            return None

        def constraint(field):
            keys = None
            for node in self._q_objects:
                if (keys := keys_for(node, field)) is not None:
                    break
            if changed and field in changed:
                keys = (keys | {str(changed[field])}) if keys else None
            return keys

        guard_legacy_identity_write(
            self.model._meta.db_table,
            constraint("user_id"),
            constraint("group_id"),
            business_identity=self.model.requires_business_identity,
        )

    def update(self, **kwargs: Any):
        return WriteQuery(
            super().update(**kwargs),
            self.model,
            lambda: self._guard_platform_write(kwargs),
        )

    def delete(self):
        return WriteQuery(super().delete(), self.model, self._guard_platform_write)

    def bulk_create(
        self,
        objects,
        batch_size=None,
        ignore_conflicts=False,
        update_fields=None,
        on_conflict=None,
    ):
        # 批量写入针对传入对象，查询条件不能证明对象归属。
        return WriteQuery(
            super().bulk_create(
                objects,
                batch_size,
                ignore_conflicts,
                update_fields,
                on_conflict,
            ),
            self.model,
            self.model._guard_platform_write,
        )

    def bulk_update(self, objects, fields, batch_size=None):
        return WriteQuery(
            super().bulk_update(objects, fields, batch_size),
            self.model,
            self.model._guard_platform_write,
        )

    def raw(self, sql: str):
        self.model._guard_platform_write()
        return super().raw(sql)


class _PlatformGuardedManager(Manager):
    def get_queryset(self) -> _PlatformGuardedQuerySet:
        return _PlatformGuardedQuerySet(self._model)


class Model(TortoiseModel):
    """
    增强的ORM基类，解决锁嵌套问题
    """

    requires_business_identity: ClassVar[bool] = False
    """隔离平台写入本模型时，要求 user_id 属于当前业务身份。"""

    sem_data: ClassVar[dict[type, dict[DbLockType, asyncio.Semaphore]]] = {}
    _current_locks: ClassVar[
        dict[tuple[type, asyncio.Task], tuple[DbLockType, ...]]
    ] = {}

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)

        cls._meta.manager = _PlatformGuardedManager(cls)

        for name in ("create", "save", "delete", "get_or_create", "update_or_create"):
            descriptor = next(
                base.__dict__[name] for base in cls.__mro__ if name in base.__dict__
            )
            if isinstance(descriptor, classmethod):
                setattr(cls, name, classmethod(write_boundary(descriptor.__func__)))
            else:
                setattr(cls, name, write_boundary(descriptor))

        is_abstract = (
            getattr(cls.Meta, "abstract", False) if hasattr(cls, "Meta") else False
        )
        if not is_abstract and cls.__module__ not in db_model.models:
            db_model.models.append(cls.__module__)

        if func := getattr(cls, "_run_script", None):
            db_model.script_method.append((cls.__module__, func))

    @classmethod
    def get_semaphore(cls, lock_type: DbLockType):
        enable_lock = getattr(cls, "enable_lock", None)
        if not enable_lock or lock_type not in enable_lock:
            return None

        if cls not in cls.sem_data:
            cls.sem_data[cls] = {}
        if lock_type not in cls.sem_data[cls]:
            cls.sem_data[cls][lock_type] = asyncio.Semaphore(1)
        return cls.sem_data[cls][lock_type]

    @classmethod
    def _require_lock(cls, lock_type: DbLockType) -> bool:
        """检查是否需要真正加锁"""
        lock_key = (cls, asyncio.current_task())
        return lock_type not in cls._current_locks.get(lock_key, ())

    @classmethod
    @contextlib.asynccontextmanager
    async def _lock_context(cls, lock_type: DbLockType):
        """带重入检查的锁上下文"""
        lock_key = (cls, asyncio.current_task())
        need_lock = cls._require_lock(lock_type)

        if need_lock and (sem := cls.get_semaphore(lock_type)):
            async with sem:
                previous = cls._current_locks.get(lock_key, ())
                cls._current_locks[lock_key] = (*previous, lock_type)
                try:
                    yield
                finally:
                    if previous:
                        cls._current_locks[lock_key] = previous
                    else:
                        cls._current_locks.pop(lock_key, None)
        else:
            yield

    @classmethod
    def _guard_platform_write(cls, user_id=None, group_id=None) -> None:
        guard_legacy_identity_write(
            cls._meta.db_table,
            {str(user_id)} if user_id is not None else None,
            {str(group_id)} if group_id is not None else None,
            business_identity=cls.requires_business_identity,
        )

    @classmethod
    async def create(
        cls, using_db: BaseDBAsyncClient | None = None, **kwargs: Any
    ) -> Self:
        """创建数据（使用CREATE锁）"""
        cls._guard_platform_write(kwargs.get("user_id"), kwargs.get("group_id"))
        async with cls._lock_context(DbLockType.CREATE):
            # 直接调用父类的_create方法避免触发save的锁
            return await super().create(using_db=using_db, **kwargs)

    @classmethod
    async def get_or_create(
        cls,
        defaults: dict | None = None,
        using_db: BaseDBAsyncClient | None = None,
        **kwargs: Any,
    ) -> tuple[Self, bool]:
        """获取或创建数据（无锁版本，依赖数据库约束）"""
        cls._guard_platform_write(kwargs.get("user_id"), kwargs.get("group_id"))
        from uuid import uuid4

        db = using_db or cls._choose_db(True)
        existing = await cls.filter(**kwargs).using_db(db).get_or_none()
        if existing is not None:
            return existing, False
        active = getattr(db, "_finalized", None) is False
        context = (
            contextlib.nullcontext(db) if active else in_transaction(db.connection_name)
        )
        async with context as connection:
            savepoint = "zx_create_" + uuid4().hex
            await connection.execute_query(f"SAVEPOINT {savepoint}")
            try:
                result = (
                    await cls.create(
                        using_db=connection, **{**(defaults or {}), **kwargs}
                    ),
                    True,
                )
            except IntegrityError:
                await connection.execute_query(f"ROLLBACK TO SAVEPOINT {savepoint}")
                obj = (
                    await cls.filter(**kwargs)
                    .using_db(connection)
                    .select_for_update()
                    .get_or_none()
                )
                if obj is None:
                    raise
                result = obj, False
            except BaseException:
                with contextlib.suppress(Exception):
                    await connection.execute_query(f"ROLLBACK TO SAVEPOINT {savepoint}")
                raise
            finally:
                # Release errors after a successful write must remain visible;
                # don't attempt SQL on an already disconnected/aborted transaction.
                if "result" in locals():
                    await connection.execute_query(f"RELEASE SAVEPOINT {savepoint}")

        return result

    @classmethod
    async def update_or_create(
        cls,
        defaults: dict | None = None,
        using_db: BaseDBAsyncClient | None = None,
        **kwargs: Any,
    ) -> tuple[Self, bool]:
        """更新或创建数据（使用UPSERT锁）"""
        cls._guard_platform_write(kwargs.get("user_id"), kwargs.get("group_id"))
        async with cls._lock_context(DbLockType.UPSERT):
            db = using_db or cls._choose_db(True)
            active = getattr(db, "_finalized", None) is False
            context = (
                contextlib.nullcontext(db)
                if active
                else in_transaction(db.connection_name)
            )
            async with context as connection:
                obj, created = await cls.get_or_create(
                    defaults=defaults, using_db=connection, **kwargs
                )
                if not created:
                    obj = (
                        await cls.filter(pk=obj.pk)
                        .using_db(connection)
                        .select_for_update()
                        .get()
                    )
                    obj.update_from_dict(defaults or {})
                    if defaults:
                        await obj.save(
                            using_db=connection, update_fields=list(defaults)
                        )
                return obj, created

    @contextlib.asynccontextmanager
    async def _instance_write(self, using_db, *, updating: bool):
        """隔离平台更新和删除时，在同一事务锁定并核对主键实际所属账户。"""
        user_id = getattr(self, "user_id", None)
        self._guard_platform_write(user_id, getattr(self, "group_id", None))
        if not (
            updating
            and self.pk is not None
            and is_isolated_scope(CURRENT_PLATFORM_SCOPE.get())
            and (
                self.requires_business_identity
                or self._meta.db_table in BUSINESS_TABLES
            )
        ):
            yield using_db
            return

        db = using_db or self._choose_db(True)
        context = (
            contextlib.nullcontext(db)
            if getattr(db, "_finalized", None) is False
            else in_transaction(db.connection_name)
        )
        async with context as connection:
            row = await (
                type(self)
                .filter(pk=self.pk)
                .using_db(connection)
                .select_for_update()
                .only("user_id")
                .first()
            )
            if row is None or str(row.user_id) != str(user_id):
                raise UnsafeLegacyIdentityWrite("实例与持久化账户不一致")
            yield connection

    async def save(
        self,
        using_db: BaseDBAsyncClient | None = None,
        update_fields: Iterable[str] | None = None,
        force_create: bool = False,
        force_update: bool = False,
    ):
        """保存数据（根据操作类型自动选择锁）"""
        lock_type = (
            DbLockType.CREATE
            if getattr(self, "id", None) is None
            else DbLockType.UPDATE
        )
        updating = not force_create and (
            force_update or self._saved_in_db or bool(update_fields)
        )
        async with (
            self._lock_context(lock_type),
            self._instance_write(using_db, updating=updating) as connection,
        ):
            await super().save(
                using_db=connection,
                update_fields=update_fields,
                force_create=force_create,
                force_update=force_update,
            )
            if self._meta.db_table in {"group_info_users", "group_plugin_settings"}:
                await notify_bulk_write(type(self))

    async def delete(self, using_db: BaseDBAsyncClient | None = None):
        async with self._instance_write(using_db, updating=True) as connection:
            await super().delete(using_db=connection)
        if self._meta.db_table in {"group_info_users", "group_plugin_settings"}:
            await notify_bulk_write(type(self))

    @classmethod
    async def safe_get_or_none(
        cls,
        *args,
        using_db: BaseDBAsyncClient | None = None,
        clean_duplicates: bool = True,
        **kwargs: Any,
    ) -> Self | None:
        """安全地获取一条记录或None，处理存在多个记录时返回最新的那个
        注意，默认会删除重复的记录，仅保留最新的

        参数:
            *args: 查询参数
            using_db: 数据库连接
            clean_duplicates: 是否删除重复的记录，仅保留最新的
            **kwargs: 查询参数

        返回:
            Self | None: 查询结果，如果不存在返回None
        """
        try:
            # 先尝试使用 get_or_none 获取单个记录
            try:
                return await with_db_timeout(
                    cls.get_or_none(*args, using_db=using_db, **kwargs),
                    operation=f"{cls.__name__}.get_or_none",
                    source="DataBaseModel",
                )
            except MultipleObjectsReturned:
                # 如果出现多个记录的情况，进行特殊处理
                logger.warning(
                    f"{cls.__name__} safe_get_or_none 发现多个记录: {kwargs}",
                    LOG_COMMAND,
                )

                # 查询所有匹配记录
                records = await with_db_timeout(
                    cls.filter(*args, **kwargs).all(),
                    operation=f"{cls.__name__}.filter.all",
                    source="DataBaseModel",
                )

                if not records:
                    return None

                # 如果需要清理重复记录
                if clean_duplicates and hasattr(records[0], "id"):
                    # 按 id 排序
                    records = sorted(
                        records, key=lambda x: getattr(x, "id", 0), reverse=True
                    )
                    for record in records[1:]:
                        try:
                            await with_db_timeout(
                                record.delete(),
                                operation=f"{cls.__name__}.delete_duplicate",
                                source="DataBaseModel",
                            )
                            logger.info(
                                f"{cls.__name__} 删除重复记录:"
                                f" id={getattr(record, 'id', None)}",
                                LOG_COMMAND,
                            )
                        except Exception as del_e:
                            logger.error(f"删除重复记录失败: {del_e}")
                    return records[0]
                # 如果不需要清理或没有 id 字段，则返回最新的记录
                if hasattr(cls, "id"):
                    return await with_db_timeout(
                        cls.filter(*args, **kwargs).order_by("-id").first(),
                        operation=f"{cls.__name__}.filter.order_by.first",
                        source="DataBaseModel",
                    )
                # 如果没有 id 字段，则返回第一个记录
                return await with_db_timeout(
                    cls.filter(*args, **kwargs).first(),
                    operation=f"{cls.__name__}.filter.first",
                    source="DataBaseModel",
                )
        except asyncio.TimeoutError:
            logger.error(
                f"数据库操作超时: {cls.__name__}.safe_get_or_none", LOG_COMMAND
            )
            return None
        except Exception as e:
            # 其他类型的错误则继续抛出
            logger.error(
                f"数据库操作异常: {cls.__name__}.safe_get_or_none, {e!s}", LOG_COMMAND
            )
            raise
