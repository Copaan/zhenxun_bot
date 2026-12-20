from collections.abc import Iterable
from typing import ClassVar

from tortoise import fields
from tortoise.backends.base.client import BaseDBAsyncClient

from zhenxun.services.db_context import Model

_MAX_DISABLED_CACHE = 4096


class AIChatScene(Model):
    id = fields.IntField(pk=True)
    scene_id = fields.CharField(255, unique=True)
    current_id = fields.CharField(255, null=True)
    revision = fields.IntField(default=0)
    settings = fields.JSONField(default=dict)
    updated_at = fields.DatetimeField(auto_now=True)

    _disabled_cache: ClassVar[dict[str, bool | None]] = {}
    _disabled_version: ClassVar[int] = 0

    class Meta:  # pyright: ignore [reportIncompatibleVariableOverride]
        table = "ai_chat_scene"
        table_description = "AI 聊天场景及当前对话"

    @classmethod
    def clear_disabled_cache(cls, scene_id: str | None = None) -> None:
        """清空场景停用覆盖缓存，避免写入后读到过期状态

        参数:
            scene_id: 指定场景标识，为空时清空全部缓存
        """
        cls._disabled_version += 1
        if scene_id is None:
            cls._disabled_cache.clear()
        else:
            cls._disabled_cache.pop(scene_id, None)

    @classmethod
    async def get_disabled_override(cls, scene_id: str) -> bool | None:
        """读取场景级的 AI 停用覆盖值，未命中时查库并写入有界内存缓存

        参数:
            scene_id: 场景标识

        返回:
            bool | None: 场景显式停用/启用覆盖，未覆盖或无记录时为 None
        """
        if scene_id in cls._disabled_cache:
            return cls._disabled_cache[scene_id]
        version = cls._disabled_version
        rows = (
            await cls.filter(scene_id=scene_id)
            .limit(1)
            .values_list("settings", flat=True)
        )
        settings = rows[0] if rows else None
        raw = settings.get("disabled") if isinstance(settings, dict) else None
        value = None if raw is None else bool(raw)
        if cls._disabled_version == version:
            if len(cls._disabled_cache) >= _MAX_DISABLED_CACHE:
                cls._disabled_cache.pop(next(iter(cls._disabled_cache)), None)
            cls._disabled_cache[scene_id] = value
        return value

    async def save(
        self,
        using_db: BaseDBAsyncClient | None = None,
        update_fields: Iterable[str] | None = None,
        force_create: bool = False,
        force_update: bool = False,
    ):
        await super().save(
            using_db=using_db,
            update_fields=update_fields,
            force_create=force_create,
            force_update=force_update,
        )
        type(self).clear_disabled_cache(self.scene_id)

    async def delete(self, using_db: BaseDBAsyncClient | None = None):
        await super().delete(using_db=using_db)
        type(self).clear_disabled_cache(self.scene_id)
