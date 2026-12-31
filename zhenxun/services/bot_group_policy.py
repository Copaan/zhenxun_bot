import asyncio
from collections.abc import Callable
from copy import deepcopy
from datetime import datetime, timezone

from zhenxun.models.bot_group_policy import BotGroupMembership, BotGroupPluginPolicy
from zhenxun.models.group_plugin_setting import GroupPluginSetting, build_scope_key
from zhenxun.services.db_context.write import CacheUnavailable, on_publication_failed
from zhenxun.services.log import logger
from zhenxun.services.plugin_policy import (
    PluginPolicyConflict,
    PluginPolicyError,
    PluginPolicyNotFound,
    _decode_modules,
    _revision,
    plugin_policy_service,
    policy_transaction,
)
from zhenxun.services.runtime_mutation import runtime_mutation_coordinator

_BLOCK_FIELDS = ("block_plugins", "block_tasks", "forced_plugins", "forced_tasks")
_LEGACY_PLATFORMS = {None, "qq", "qq_client", "OneBot V11", "QQClient"}
_INACTIVE_TASKS_SETTING = "__zx_inactive_tasks__"


class _InactivePauseCancelled(Exception):
    pass


def _valid_group_id(scope, group_id):
    """检查群关联标识，OneBot 群号必须是大于零的十进制整数。"""
    value = str(group_id or "").strip()
    return bool(value) and (
        scope != "qq_client" or (value.isdecimal() and int(value) > 0)
    )


def group_key(bot_id, platform_scope, group_id, channel_id=None):
    key = str(bot_id), str(platform_scope), str(group_id), str(channel_id or "")
    if any(len(value) > limit for value, limit in zip(key, (191, 32, 191, 191))):
        raise PluginPolicyError("账号或群标识超过支持长度")
    return key


def key_fields(key):
    return dict(zip(("bot_id", "platform_scope", "group_id", "channel_id"), key))


async def _console_rows(identities, connection, *fields):
    """分段读取精确群资料；同群同频道记录不唯一时不猜测。"""
    from zhenxun.models.group_console import GroupConsole

    wanted = set(identities)
    ids = list({pair[0] for pair in wanted})
    unique = {}
    for start in range(0, len(ids), 400):
        for row in (
            await GroupConsole.filter(group_id__in=ids[start : start + 400])
            .using_db(connection)
            .values("group_id", "channel_id", *fields)
        ):
            pair = row["group_id"], row["channel_id"]
            if pair in wanted:
                unique[pair] = None if pair in unique else row
    return [row for row in unique.values() if row is not None]


class BotGroupPolicyService:
    def __init__(self):
        self._epoch = 0
        self._policies = {}
        self._revisions = {}
        self._stale = set()
        self._stale_marks = {}
        self._refresh_tasks = {}
        self._memberships = set()
        self._pending = set()
        self._inactive_pending = set()
        self._inactive_inflight = {}
        self._queue = asyncio.Queue(maxsize=1000)
        self.context = None
        self.loaded = False

    async def start(self, context):
        self._epoch += 1
        self.context = context
        self._policies.clear()
        self._revisions.clear()
        self._stale.clear()
        for row in await BotGroupPluginPolicy.all():
            self._accept_row(
                group_key(row.bot_id, row.platform_scope, row.group_id, row.channel_id),
                row,
            )
        self._memberships = {
            group_key(row.bot_id, row.platform_scope, row.group_id, row.channel_id)
            for row in await BotGroupMembership.all()
        }
        self._inactive_pending = {
            group_key(row.bot_id, row.platform_scope, row.group_id, row.channel_id)
            for row in await GroupPluginSetting.filter(
                plugin_name=_INACTIVE_TASKS_SETTING,
                bot_id__not_isnull=True,
                platform_scope__not_isnull=True,
            )
            if row.bot_id and row.platform_scope
        }
        self._inactive_inflight.clear()
        self.loaded = True
        context.add_finalizer(self.close)
        context.spawn_task(self._write_memberships(), name="bot-group-memberships")

    def close(self):
        self._epoch += 1
        for task in self._refresh_tasks.values():
            task.cancel()
        self._refresh_tasks.clear()
        self.loaded = False
        self.context = None
        self._pending.clear()
        self._inactive_pending.clear()
        self._inactive_inflight.clear()
        self._policies.clear()
        self._revisions.clear()
        self._stale.clear()
        self._memberships.clear()
        while not self._queue.empty():
            self._queue.get_nowait()
            self._queue.task_done()

    def scene_blocks(
        self,
        bot_id,
        platform_scope,
        group_id,
        channel_id=None,
        *,
        task=False,
    ):
        """读取当前群聊或私聊场景的禁用模块，尚无策略记录时为空

        参数:
            bot_id: 账号
            platform_scope: 平台范围
            group_id: 群号，私聊为空
            channel_id: 频道
            task: 是否为被动技能

        返回:
            tuple[Collection[str], Collection[str]]: 超级管理员禁用与普通禁用的模块
        """
        key = group_key(
            bot_id,
            platform_scope if group_id else "private",
            group_id or self.PRIVATE_KEY,
            channel_id,
        )
        if key in self._stale:
            raise CacheUnavailable("plugin_policy_stale")
        if key in self._policies:
            return self._policies[key][int(task)]
        return (), ()

    def _accept_row(self, key, row, *, clear_stale=True):
        """写入内存策略，修订号比已加载的旧时保留已加载的策略

        参数:
            key: 策略键
            row: 策略行，为空表示没有记录
            clear_stale: 是否清除待刷新标记
        """
        revision = row.revision if row is not None else -1
        if row is None and revision >= self._revisions.get(key, -1):
            self._policies.pop(key, None)
        elif row is not None and revision >= self._revisions.get(key, -1):
            self._policies[key] = tuple(
                (frozenset(forced or []), frozenset(local or []))
                for forced, local in (
                    (row.forced_plugins, row.block_plugins),
                    (row.forced_tasks, row.block_tasks),
                )
            )
            self._revisions[key] = revision
        if clear_stale:
            self._stale.discard(key)

    def mark_stale(self, *keys):
        """将策略标记为待刷新，使用前从数据库重新读取

        参数:
            keys: 策略键
        """
        self._stale.update(keys)
        for key in keys:
            self._stale_marks[key] = self._stale_marks.get(key, 0) + 1

    @staticmethod
    async def clear_pause_receipts(bot_id, connection):
        """仅随账号删除本体的暂停收据，保留各插件自己的群设置。"""
        await (
            GroupPluginSetting.filter(
                bot_id=bot_id, plugin_name=_INACTIVE_TASKS_SETTING
            )
            .using_db(connection)
            .delete()
        )

    def forget_bot(self, bot_id):
        """移除账号已加载的群聊与私聊策略和已知群

        参数:
            bot_id: 账号
        """
        bot_id = str(bot_id)
        for store in (self._policies, self._revisions):
            for key in [key for key in store if key[0] == bot_id]:
                store.pop(key, None)
        self._stale = {key for key in self._stale if key[0] != bot_id}
        self._memberships = {key for key in self._memberships if key[0] != bot_id}
        self._inactive_pending = {
            key for key in self._inactive_pending if key[0] != bot_id
        }
        self._inactive_inflight = {
            key: count
            for key, count in self._inactive_inflight.items()
            if key[0] != bot_id
        }

    def mark_all_stale(self):
        """将已加载的群聊与私聊策略全部标记为待刷新，使用前从数据库重新读取"""
        self.mark_stale(*(set(self._policies) | self._inactive_pending))

    async def refresh_policy(self, key):
        """从数据库重新读取策略，读取期间有新的待刷新标记时保留标记

        参数:
            key: 策略键
        """
        epoch, marks = self._epoch, self._stale_marks.get(key, 0)
        row = await BotGroupPluginPolicy.get_or_none(**key_fields(key))
        snapshot = await self._inactive_snapshot(key)
        if epoch != self._epoch:
            return
        if marks == self._stale_marks.get(key, 0):
            self._accept_inactive_snapshot(key, snapshot is not None)
        self._accept_row(key, row, clear_stale=marks == self._stale_marks.get(key, 0))

    async def ensure_fresh(self, bot_id, scope, group_id, channel_id=None):
        if group_id and not _valid_group_id(scope, group_id):
            return
        key = group_key(
            bot_id,
            scope if group_id else "private",
            group_id or self.PRIVATE_KEY,
            channel_id,
        )
        initialize = bool(
            group_id
            and self.loaded
            and (key not in self._memberships or key not in self._policies)
        )
        if key not in self._stale and not initialize:
            return
        task = self._refresh_tasks.get(key)
        if task is None:
            task = asyncio.create_task(
                self.record_memberships([key_fields(key)], source="event")
                if initialize
                else self.refresh_policy(key)
            )
            self._refresh_tasks[key] = task

            def completed(done):
                if self._refresh_tasks.get(key) is done:
                    self._refresh_tasks.pop(key, None)
                if not done.cancelled():
                    done.exception()

            task.add_done_callback(completed)
        await asyncio.shield(task)

    def observe(self, bot_id, scope, group_id, channel_id=None):
        if (
            not _valid_group_id(scope, group_id)
            or not self.context
            or not self.context.accepting
        ):
            return
        key = group_key(bot_id, scope, group_id, channel_id)
        if key in self._memberships or key in self._pending:
            return
        try:
            self._queue.put_nowait(key)
            self._pending.add(key)
        except asyncio.QueueFull:
            pass

    async def _write_memberships(self):
        while True:
            batch = [await self._queue.get()]
            while len(batch) < 100 and not self._queue.empty():
                batch.append(self._queue.get_nowait())
            try:
                await self.record_memberships(
                    [key_fields(key) for key in batch], source="event"
                )
            except Exception:
                logger.warning(
                    "Bot群关联写入失败 | code=group_membership_write_failed",
                    "PluginPolicy",
                )
                await asyncio.sleep(1)
            finally:
                for key in batch:
                    self._pending.discard(key)
                    self._queue.task_done()

    async def record_memberships(self, entries, *, source):
        entries = [
            entry
            for entry in entries
            if _valid_group_id(entry["platform_scope"], entry["group_id"])
        ]
        if not entries:
            return
        keys = set()
        async with runtime_mutation_coordinator.operation("bot_group_membership"):
            async with policy_transaction() as connection:
                for entry in entries:
                    fields = {
                        k: entry[k]
                        for k in ("bot_id", "platform_scope", "group_id", "channel_id")
                    }
                    defaults = {
                        "source": source,
                        "last_seen": datetime.now(timezone.utc),
                    }
                    if entry.get("group_name"):
                        defaults["group_name"] = entry["group_name"]
                    await BotGroupMembership.update_or_create(
                        defaults=defaults, using_db=connection, **fields
                    )
                    key = group_key(**fields)
                    keys.add(key)
                    row = (
                        await BotGroupPluginPolicy.filter(**fields)
                        .using_db(connection)
                        .first()
                    )
                    if row is None:
                        await self._write(key, lambda current: current)
                    elif key not in self._policies:
                        self._accept_row(key, row)
            self._memberships.update(keys)

    async def list_groups(self, bot_id, *, account=None):
        if account is None:
            account = await plugin_policy_service.get_account(bot_id)
        bot_id = account["bot_id"]
        rows = await BotGroupMembership.filter(bot_id=bot_id).order_by(
            "group_name", "group_id", "platform_scope", "channel_id"
        )
        missing = {
            row.group_id
            for row in rows
            if row.platform_scope == "qq_client"
            and not row.channel_id
            and (not row.group_name or row.group_name == row.group_id)
        }
        names = {}
        if missing:
            for group in await _console_rows(
                [(gid, None) for gid in missing], None, "group_name", "platform"
            ):
                if (
                    group["platform"] in _LEGACY_PLATFORMS
                    and group["group_name"]
                    and group["group_name"] != group["group_id"]
                ):
                    names[group["group_id"]] = group["group_name"]
        return [
            {
                "bot_id": bot_id,
                "platform_scope": row.platform_scope,
                "group_id": row.group_id,
                "channel_id": row.channel_id,
                "group_name": (
                    row.group_name
                    if row.group_name and row.group_name != row.group_id
                    else names.get(row.group_id, "")
                    if row.platform_scope == "qq_client" and not row.channel_id
                    else ""
                ),
                "last_seen": row.last_seen.isoformat(),
                "source": row.source,
                "connected": account["connected"],
            }
            for row in rows
            if _valid_group_id(row.platform_scope, row.group_id)
        ]

    PRIVATE_KEY = "__all__"

    async def _state(self, key, connection=None):
        row = await BotGroupPluginPolicy.get_or_none(**key_fields(key)).using_db(
            connection
        )
        initial = None if row else await self._initial_blocks(key, connection)
        return row, self._state_payload(key, row, initial)

    @staticmethod
    def _state_payload(key, row, initial):
        """正向与反向读取使用同一份完整修订，包含其他功能和锁定。"""
        state = {
            **key_fields(key),
            **(
                {field: sorted(getattr(row, field) or []) for field in _BLOCK_FIELDS}
                if row
                else initial
            ),
            "revision_number": row.revision if row else 0,
            "migration_version": row.migration_version if row else 0,
        }
        state["revision"] = _revision(state)
        return state

    async def _initial_blocks(self, key, connection=None):
        if key[1] == "private":
            return {field: [] for field in _BLOCK_FIELDS}
        return (await self._initial_groups([key], connection))[key]

    @staticmethod
    async def _initial_groups(keys, connection=None):
        """只读预览未初始化的群，优先采用唯一的旧群资料，其余使用新群默认。"""
        from zhenxun.models.group_console import GroupConsole
        from zhenxun.models.plugin_policy import PluginPolicyMigration

        if not keys:
            return {}
        old = {}
        for group in await _console_rows(
            [(k[2], k[3] or None) for k in keys if k[1] == "qq_client"],
            connection,
            "platform",
            "block_plugin",
            "block_task",
            "superuser_block_plugin",
            "superuser_block_task",
        ):
            if group["platform"] not in _LEGACY_PLATFORMS:
                continue
            blocks = {
                target: set(_decode_modules(group[source]))
                for target, source in (
                    ("block_plugins", "block_plugin"),
                    ("block_tasks", "block_task"),
                    ("forced_plugins", "superuser_block_plugin"),
                    ("forced_tasks", "superuser_block_task"),
                )
            }
            if any(blocks.values()):
                old[group["group_id"], group["channel_id"] or ""] = blocks
        if old:
            for receipt in await PluginPolicyMigration.filter(
                key__startswith="task-create:"
            ).using_db(connection):
                for pair in receipt.previous.get("groups", []):
                    if tuple(pair) in old:
                        old[tuple(pair)]["block_tasks"].update(
                            receipt.previous.get("block_tasks", [])
                        )
            plugins, tasks = plugin_policy_service._catalog_modules(
                await plugin_policy_service.catalog()
            )
            for blocks in old.values():
                for field, modules in blocks.items():
                    modules.intersection_update(
                        tasks if field.endswith("tasks") else plugins
                    )
        result = {}
        defaults = None
        for key in keys:
            if key[1] == "qq_client" and key[2:] in old:
                result[key] = {f: sorted(v) for f, v in old[key[2:]].items()}
            else:
                if defaults is None:
                    defaults = {
                        "block_plugins": sorted(
                            await GroupConsole._get_plugin_modules(default_status=False)
                        ),
                        "block_tasks": sorted(
                            await GroupConsole._get_task_modules(default_status=False)
                        ),
                        "forced_plugins": [],
                        "forced_tasks": [],
                    }
                result[key] = defaults
        return result

    @staticmethod
    async def _group_contexts(keys):
        """与消息鉴权按相同的平台、群和频道查找群资料，不补建群。"""
        from zhenxun.services.cache.runtime_snapshot import QQ_API_GROUP_LEVEL
        from zhenxun.services.platform_identity import (
            is_namespaced_scope,
            scoped_group_id,
        )

        identities = {
            key: (
                scoped_group_id(key[2], key[1]),
                None if is_namespaced_scope(key[1]) else key[3] or None,
            )
            for key in keys
            if key[1] != "qq_api"
        }
        rows = await _console_rows(
            identities.values(), None, "level", "status", "is_super"
        )
        profiles = {
            (row["group_id"], row["channel_id"]): {
                field: row[field] for field in ("level", "status", "is_super")
            }
            for row in rows
        }
        return {
            key: {"is_super": False, "status": True, "level": QQ_API_GROUP_LEVEL}
            if key[1] == "qq_api"
            else profiles.get(identities[key])
            for key in keys
        }

    def _publication_pending(self, key, account):
        from zhenxun.services.cache.runtime_cache import GroupMemoryCache

        return (
            key in self._stale
            or account["publication_pending"]
            or (
                key[1] not in {"private", "qq_api"}
                and GroupMemoryCache._publication_failed
            )
        )

    @staticmethod
    def _scene_decisions(items, kind, state, account, group):
        """单群与单功能视图共用同一套账号、平台和场景限制。"""
        scope = state["platform_scope"]
        return plugin_policy_service.decisions(
            items,
            private=scope == "private",
            account=account[f"block_{kind}"],
            local=state[f"block_{kind}"],
            forced=state[f"forced_{kind}"],
            super_group=bool(group and group["is_super"]),
            group=group,
            qq_api=account["qq_api"] if scope == "private" else scope == "qq_api",
            bot_enabled=account["bot_enabled"],
        )

    async def _view(self, key):
        row, state = await self._state(key)
        catalog = await plugin_policy_service.catalog()
        account = await plugin_policy_service.get_account(key[0], catalog=catalog)
        private = key[1] == "private"
        group = None
        paused = set()
        pause_unknown = False
        if not private:
            group = (await self._group_contexts([key]))[key]
            paused, pause_unknown = self._pause_state(
                await self._inactive_snapshot(key), state
            )
        decisions = {
            kind: self._scene_decisions(catalog[kind], kind, state, account, group)
            for kind in ("plugins", "tasks")
        }
        return {
            **state,
            "scope": "private" if private else key[1],
            "scope_label": "所有私聊" if private else "当前账号群聊设置",
            "account_block_plugins": account["block_plugins"],
            "account_block_tasks": account["block_tasks"],
            "bot_enabled": account["bot_enabled"],
            "group_block_plugins": state["forced_plugins"],
            "group_block_tasks": state["forced_tasks"],
            "private_policy_exists": row is not None,
            "missing_plugins": sorted(
                set(state["block_plugins"]) - {p["module"] for p in catalog["plugins"]}
            ),
            "missing_tasks": sorted(
                set(state["block_tasks"]) - {p["module"] for p in catalog["tasks"]}
            ),
            "effective": decisions,
            "group_context": group,
            "auto_paused_tasks": sorted(paused),
            "pause_unknown": pause_unknown,
            "source": "database",
            "editable_scope": key_fields(key),
            "publication_pending": self._publication_pending(key, account),
        }

    def _pause_state(self, snapshot, state):
        if snapshot is None:
            return set(), False
        try:
            data = self._inactive_snapshot_data(snapshot)
            return set(data["auto_added"]).intersection(state["block_tasks"]), False
        except PluginPolicyError:
            return set(), True

    async def feature_groups(self, bot_id, kind, module):
        """返回单账号、单功能的已知群投影，供前端在同一快照上筛选分页。"""
        catalog = await plugin_policy_service.catalog(display=True)
        matches = [item for item in catalog[kind] if item["module"] == module]
        if not matches:
            raise PluginPolicyNotFound("功能不存在或不支持群设置")
        if len(matches) != 1 or matches[0]["ambiguous"]:
            raise PluginPolicyError("模块标识不唯一")
        feature = matches[0]
        account = await plugin_policy_service.get_account(bot_id, catalog=catalog)
        if bot_id != account["bot_id"]:
            raise PluginPolicyError("请使用准确的机器人账号标识")
        members = await self.list_groups(bot_id, account=account)
        keys = {
            group_key(bot_id, m["platform_scope"], m["group_id"], m["channel_id"]): m
            for m in members
            if m["platform_scope"] not in {"private", ""}
        }
        rows = {
            group_key(bot_id, r.platform_scope, r.group_id, r.channel_id): r
            for r in await BotGroupPluginPolicy.filter(bot_id=bot_id).only(
                "platform_scope",
                "group_id",
                "channel_id",
                "revision",
                "migration_version",
                *_BLOCK_FIELDS,
            )
        }
        initial = await self._initial_groups(keys.keys() - rows.keys())
        groups = await self._group_contexts(keys)
        receipts = {}
        if kind == "tasks":
            for snapshot in await GroupPluginSetting.filter(
                bot_id=bot_id, plugin_name=_INACTIVE_TASKS_SETTING
            ):
                receipts[
                    (
                        bot_id,
                        snapshot.platform_scope,
                        snapshot.group_id,
                        snapshot.channel_id,
                    )
                ] = snapshot
        result = []
        account[f"block_{kind}"] = set(account[f"block_{kind}"])
        for key, member in keys.items():
            state = self._state_payload(key, rows.get(key), initial.get(key))
            decision = self._scene_decisions(
                [feature], kind, state, account, groups[key]
            )[0]
            paused, unknown = self._pause_state(receipts.get(key), state)
            result.append(
                {
                    **key_fields(key),
                    "group_name": member["group_name"],
                    "initialized": bool(state["migration_version"]),
                    "revision": state["revision"],
                    **decision,
                    "paused": module in paused,
                    "pause_unknown": unknown,
                    "publication_pending": self._publication_pending(key, account),
                }
            )
        return {
            "feature": {**feature, "kind": kind},
            "bot_id": bot_id,
            "connected": account["connected"],
            "bot_enabled": account["bot_enabled"],
            "account_enabled": module not in account[f"block_{kind}"],
            "groups": result,
        }

    async def update_feature_groups(self, bot_id, kind, module, enabled, targets):
        """一次只允许一个功能；独立提交每个群，不修改其他层或整组回放。"""
        from zhenxun.models.plugin_info import PluginInfo
        from zhenxun.models.task_info import TaskInfo

        if not targets or len(targets) > 32 or kind not in ("plugins", "tasks"):
            raise PluginPolicyError("请选择一个功能和 1 至 32 个群")
        revisions = {}
        for target in targets:
            key = group_key(
                bot_id,
                target["platform_scope"],
                target["group_id"],
                target["channel_id"],
            )
            if key[1] in {"private", ""} or not _valid_group_id(key[1], key[2]):
                raise PluginPolicyError("群身份无效")
            if key in revisions:
                raise PluginPolicyError("目标群重复")
            revisions[key] = target["expected_revision"]

        def change(state):
            field = f"block_{kind}"
            blocked = set(state[field])
            if enabled:
                blocked.discard(module)
            else:
                blocked.add(module)
            return {**state, field: sorted(blocked)}

        results = []
        async with runtime_mutation_coordinator.operation(
            "plugin_policy_feature", fail_if_busy=True
        ):
            if bot_id != await plugin_policy_service._resolve_bot_id(bot_id):
                raise PluginPolicyError("请使用准确的机器人账号标识")
            task = kind == "tasks"
            model = TaskInfo if task else PluginInfo
            plugin_policy_service._selected_rows(
                await model.filter(module=module), {module}, task=task, default=True
            )
            for key, revision in revisions.items():
                message = ""
                try:
                    status = await self._write(
                        key,
                        change,
                        revision,
                        feature=(kind, module),
                    )
                except PluginPolicyConflict:
                    status, message = "conflict", "群设置已变化，请重新核对"
                except PluginPolicyNotFound as error:
                    status, message = "skipped", str(error)
                except PluginPolicyError as error:
                    status, message = "failed", str(error)
                except Exception as error:
                    logger.error("修改单群启用范围异常", "plugin_policy", e=error)
                    status, message = "unknown", "保存结果未知，请核对落库状态"
                results.append(
                    {**key_fields(key), "status": status, "message": message}
                )
        return results

    async def get_group(self, bot_id, scope, group_id, channel_id=""):
        if not _valid_group_id(scope, group_id):
            raise PluginPolicyNotFound("群标识无效，无法读取群设置")
        bot_id = await plugin_policy_service._resolve_bot_id(bot_id)
        key = group_key(bot_id, scope, group_id, channel_id)
        membership = await BotGroupMembership.get_or_none(**key_fields(key))
        if membership is None:
            raise PluginPolicyNotFound("该账号没有此群的关联记录")
        return {
            **await self._view(key),
            "group_name": membership.group_name or group_id,
        }

    async def get_private(self, bot_id):
        bot_id = await plugin_policy_service._resolve_bot_id(bot_id)
        return await self._view(group_key(bot_id, "private", self.PRIVATE_KEY))

    @staticmethod
    async def _inactive_snapshot(key, connection=None, *, lock=False):
        """读取精确作用域的自动暂停收据，不继承其他账号或历史配置。"""
        query = GroupPluginSetting.get_or_none(
            **key_fields(key), plugin_name=_INACTIVE_TASKS_SETTING
        ).using_db(connection)
        if lock:
            query = query.select_for_update()
        return await query

    def _accept_inactive_snapshot(self, key, present):
        """更新已提交的暂停收据索引。"""
        if present:
            self._inactive_pending.add(key)
        else:
            self._inactive_pending.discard(key)

    @staticmethod
    def _inactive_snapshot_data(snapshot):
        """校验自动暂停收据，异常材料不用于恢复。"""
        data = snapshot.settings
        if (
            not isinstance(data, dict)
            or type(data.get("version")) is not int
            or data["version"] != 1
            or not isinstance(data.get("tasks"), dict)
            or not isinstance(data.get("auto_added"), list)
            or not isinstance(data.get("paused_at"), str)
        ):
            raise PluginPolicyError("群被动自动暂停记录异常，保留记录等待处理")
        tasks = data["tasks"]
        if any(
            not isinstance(module, str)
            or not isinstance(state, dict)
            or type(state.get("blocked")) is not bool
            or type(state.get("forced")) is not bool
            or type(state.get("effective_enabled")) is not bool
            or not isinstance(state.get("blocked_by"), list)
            or any(not isinstance(reason, str) for reason in state["blocked_by"])
            for module, state in tasks.items()
        ) or any(
            not isinstance(module, str)
            or module not in tasks
            or tasks[module]["blocked"]
            for module in data["auto_added"]
        ):
            raise PluginPolicyError("群被动自动暂停记录异常，保留记录等待处理")
        return deepcopy(data)

    async def pause_inactive_tasks(
        self,
        bot_id,
        scope,
        group_id,
        modules,
        *,
        channel_id=None,
        guard: Callable[[], bool] | None = None,
    ) -> bool:
        """记录群被动原有开关并暂停，观察结果失效时取消事务。"""
        bot_id = await plugin_policy_service._resolve_bot_id(bot_id)
        key = group_key(bot_id, scope, group_id, channel_id)
        self._inactive_inflight[key] = self._inactive_inflight.get(key, 0) + 1
        requested = set(modules)
        try:
            return await self._write(
                key,
                lambda state: {
                    **state,
                    "block_tasks": sorted(set(state["block_tasks"]) | requested),
                },
                inactive_action="pause",
                inactive_modules=requested,
                guard=guard,
            )
        except _InactivePauseCancelled:
            return False
        finally:
            remaining = self._inactive_inflight.get(key, 1) - 1
            if remaining:
                self._inactive_inflight[key] = remaining
            else:
                self._inactive_inflight.pop(key, None)

    async def resume_inactive_tasks(
        self, bot_id, scope, group_id, channel_id=None
    ) -> bool:
        """恢复仍归自动暂停所有的本群被动开关，失败保留收据。"""
        key = group_key(bot_id, scope, group_id, channel_id)
        if key not in self._inactive_pending and key not in self._inactive_inflight:
            return False
        return await self._write(key, lambda state: state, inactive_action="resume")

    async def _write(
        self,
        key,
        transform,
        expected_revision=None,
        *,
        touched_tasks=(),
        extra_tasks=(),
        inactive_action=None,
        inactive_modules=(),
        guard=None,
        feature=None,
        import_modules=None,
    ):
        from zhenxun.models.bot_console import BotConsole
        from zhenxun.services.db_context.write import defer, require_publication

        written = False
        async with runtime_mutation_coordinator.operation("plugin_policy_scope"):
            try:
                async with policy_transaction() as connection:
                    # A stable parent row also serializes the first scope insert.
                    parent = (
                        await BotConsole.filter(bot_id=key[0])
                        .using_db(connection)
                        .select_for_update()
                        .first()
                    )
                    if parent is None:
                        raise PluginPolicyNotFound("机器人账号不存在")
                    if feature is not None or (
                        import_modules is not None and key[1] != "private"
                    ):
                        member = (
                            await BotGroupMembership.filter(**key_fields(key))
                            .using_db(connection)
                            .select_for_update()
                            .first()
                        )
                        if member is None:
                            raise PluginPolicyNotFound("群关联已失效")
                    row, current = await self._state(key, connection)
                    if expected_revision is not None:
                        plugin_policy_service._check_revision(
                            expected_revision, current["revision"]
                        )
                    changed = transform(current)
                    if feature is not None:
                        kind, module = feature
                        if module in current[f"forced_{kind}"]:
                            return "locked"
                        if changed == current:
                            return "unchanged"
                    snapshot = await self._inactive_snapshot(key, connection, lock=True)
                    snapshot_present = snapshot is not None
                    snapshot_data = None
                    if inactive_action == "pause" and snapshot_present:
                        self._accept_inactive_snapshot(key, True)
                        return False
                    if inactive_action == "resume" and not snapshot_present:
                        self._accept_inactive_snapshot(key, False)
                        return False
                    if snapshot_present:
                        snapshot_data = self._inactive_snapshot_data(snapshot)
                    if inactive_action == "resume":
                        changed = {
                            **changed,
                            "block_tasks": sorted(
                                set(current["block_tasks"])
                                - set(snapshot_data["auto_added"])
                            ),
                        }
                    if import_modules is not None:
                        catalog_plugins, catalog_tasks = import_modules
                    elif feature is None:
                        catalog_plugins, catalog_tasks = (
                            plugin_policy_service._catalog_modules(
                                await plugin_policy_service.catalog()
                            )
                        )
                    else:
                        # 互斥区内已核对该功能，其他模块仅允许原样保留。
                        kind, module = feature
                        catalog_plugins, catalog_tasks = (
                            ({module}, set())
                            if kind == "plugins"
                            else (set(), {module})
                        )
                    modules = (catalog_plugins, catalog_tasks | set(extra_tasks))
                    plugins, tasks = plugin_policy_service._validate_modules(
                        modules,
                        changed["block_plugins"],
                        changed["block_tasks"],
                        preserve_plugins=current["block_plugins"],
                        preserve_tasks=current["block_tasks"],
                    )
                    (
                        forced_plugins,
                        forced_tasks,
                    ) = plugin_policy_service._validate_modules(
                        modules,
                        changed["forced_plugins"],
                        changed["forced_tasks"],
                        preserve_plugins=current["forced_plugins"],
                        preserve_tasks=current["forced_tasks"],
                    )
                    if expected_revision is not None and feature is None:
                        await plugin_policy_service.check_module_changes(
                            current,
                            plugins,
                            tasks,
                            locks={"plugins": forced_plugins, "tasks": forced_tasks},
                        )
                    if guard is not None and not guard():
                        raise _InactivePauseCancelled
                    if inactive_action == "pause":
                        requested = set(inactive_modules)
                        auto_added = set(tasks) - set(current["block_tasks"])
                        if not auto_added:
                            return False
                        original_view = await self._view(key)
                        effective = {
                            item["module"]: item
                            for item in original_view["effective"]["tasks"]
                        }
                        snapshot_data = {
                            "version": 1,
                            "paused_at": datetime.now(timezone.utc).isoformat(),
                            "tasks": {
                                module: {
                                    "blocked": module in current["block_tasks"],
                                    "forced": module in current["forced_tasks"],
                                    "effective_enabled": effective[module][
                                        "effective_enabled"
                                    ],
                                    "blocked_by": effective[module]["blocked_by"],
                                }
                                for module in sorted(requested)
                            },
                            "auto_added": sorted(auto_added),
                        }
                    elif snapshot_data is not None and inactive_action is None:
                        touched = (
                            set(snapshot_data["auto_added"])
                            if touched_tasks is None
                            else set(touched_tasks)
                            | (set(current["block_tasks"]) ^ set(tasks))
                        )
                        snapshot_data["auto_added"] = sorted(
                            set(snapshot_data["auto_added"]) - touched
                        )
                    if guard is not None and not guard():
                        raise _InactivePauseCancelled
                    if (
                        import_modules is not None
                        and row is not None
                        and row.migration_version
                        and changed == current
                        and (snapshot is None or snapshot_data == snapshot.settings)
                    ):
                        return
                    fields = {
                        "block_plugins": plugins,
                        "block_tasks": tasks,
                        "forced_plugins": forced_plugins,
                        "forced_tasks": forced_tasks,
                        "migration_version": 1,
                        "migration_snapshot": (
                            row.migration_snapshot
                            if row and row.migration_version
                            else current
                        ),
                        "revision": current["revision_number"] + 1,
                    }
                    if row is None:
                        row = await BotGroupPluginPolicy.create(
                            **key_fields(key), **fields, using_db=connection
                        )
                    else:
                        for name, value in fields.items():
                            setattr(row, name, value)
                        await row.save(using_db=connection, update_fields=list(fields))
                    written = True
                    if inactive_action == "pause":
                        await GroupPluginSetting.create(
                            **key_fields(key),
                            plugin_name=_INACTIVE_TASKS_SETTING,
                            scope_key=build_scope_key(
                                key[2], _INACTIVE_TASKS_SETTING, key[0], key[1], key[3]
                            ),
                            settings=snapshot_data,
                            using_db=connection,
                        )
                        snapshot_present = True
                    elif inactive_action == "resume":
                        await snapshot.delete(using_db=connection)
                        snapshot_present = False
                    elif snapshot is not None and snapshot_data != snapshot.settings:
                        snapshot.settings = snapshot_data
                        await snapshot.save(
                            using_db=connection, update_fields=["settings"]
                        )
                    if guard is not None and not guard():
                        raise _InactivePauseCancelled

                    async def publish():
                        try:
                            self._accept_row(key, row)
                            self._accept_inactive_snapshot(key, snapshot_present)
                            require_publication(self._publish_policy_revision(key))
                        except BaseException:
                            self.mark_stale(key)
                            raise

                    if not defer(("bot_group_policy", *key), publish):
                        raise RuntimeError("policy_transaction_publication_unavailable")
            except BaseException:
                if written:
                    self.mark_stale(key)
                raise
        if inactive_action is not None:
            return True
        if feature is not None:
            return "pending" if key in self._stale else "saved"
        if import_modules is not None:
            return
        return await self._view(key)

    async def update_group(
        self,
        bot_id,
        scope,
        group_id,
        channel_id,
        *,
        expected_revision,
        block_plugins,
        block_tasks,
        forced_plugins=None,
        forced_tasks=None,
        touched_tasks=None,
    ):
        current = await self.get_group(bot_id, scope, group_id, channel_id)
        key = group_key(current["bot_id"], scope, group_id, channel_id)
        return await self._write(
            key,
            self._replace_blocks(
                block_plugins, block_tasks, forced_plugins, forced_tasks
            ),
            expected_revision,
            # 常规保存只接管显式指定或确实改动的任务，整份导入才接管全部。
            touched_tasks=touched_tasks or (),
        )

    async def update_private(
        self, bot_id, *, expected_revision, block_plugins, block_tasks
    ):
        bot_id = await plugin_policy_service._resolve_bot_id(bot_id)
        key = group_key(bot_id, "private", self.PRIVATE_KEY)
        return await self._write(
            key, self._replace_blocks(block_plugins, block_tasks), expected_revision
        )

    @staticmethod
    def _replace_blocks(
        block_plugins, block_tasks, forced_plugins=None, forced_tasks=None
    ):
        """生成整体替换禁用列表的变更函数，超管锁定为空时保持不变

        参数:
            block_plugins: 禁用插件
            block_tasks: 禁用被动技能
            forced_plugins: 超管锁定的插件
            forced_tasks: 超管锁定的被动技能

        返回:
            Callable: 供 _write 使用的变更函数
        """

        replaced = {
            "block_plugins": block_plugins,
            "block_tasks": block_tasks,
            "forced_plugins": forced_plugins,
            "forced_tasks": forced_tasks,
        }

        def change(state):
            return {
                **state,
                **{
                    name: value for name, value in replaced.items() if value is not None
                },
            }

        return change

    async def set_features(
        self,
        bot_id,
        scope,
        group_id,
        modules,
        enabled,
        *,
        task=False,
        channel_id=None,
        force=False,
        is_superuser=False,
    ):
        if force and not is_superuser:
            raise PluginPolicyError("需要超级用户权限")
        bot_id = await plugin_policy_service._resolve_bot_id(bot_id)
        key = group_key(
            bot_id,
            scope if group_id else "private",
            group_id or self.PRIVATE_KEY,
            channel_id,
        )
        modules = set(modules)

        kind = "tasks" if task else "plugins"
        if enabled:
            fields = [f"block_{kind}"] + [f"forced_{kind}"] * is_superuser
        else:
            fields = [f"{'forced' if force else 'block'}_{kind}"]

        def change(state):
            return {
                **state,
                **{
                    field: sorted(
                        set(state[field]) - modules
                        if enabled
                        else set(state[field]) | modules
                    )
                    for field in fields
                },
            }

        return await self._write(
            key, change, touched_tasks=modules if task and not force else ()
        )

    async def legacy_set_feature(
        self,
        group_id,
        module,
        enabled,
        *,
        task=False,
        is_superuser=False,
        platform=None,
        channel_id=None,
    ):
        bot_id, scope = await self._legacy_identity(group_id, channel_id, platform)
        return await self.set_features(
            bot_id,
            scope,
            group_id,
            [module],
            enabled,
            task=task,
            channel_id=channel_id,
            force=is_superuser,
            is_superuser=is_superuser,
        )

    async def _legacy_identity(self, group_id, channel_id=None, platform=None):
        from nonebot.matcher import current_bot

        from zhenxun.utils.platform import PlatformUtils

        try:
            bot = current_bot.get()
        except LookupError:
            bot = None
        if bot is not None:
            return PlatformUtils.get_storage_bot_id(
                bot
            ), PlatformUtils.get_platform_scope(bot)
        query = BotGroupMembership.filter(
            group_id=str(group_id), channel_id=str(channel_id or "")
        )
        if platform in {"qq_client", "qq_api"}:
            query = query.filter(platform_scope=platform)
        identities = {(row.bot_id, row.platform_scope) for row in await query}
        if len(identities) != 1:
            raise PluginPolicyError("旧接口缺少唯一 Bot 作用域，请使用策略服务指定账号")
        return identities.pop()

    async def legacy_blocked(
        self, group_id, module, *, channel_id=None, kind="plugins", forced=None
    ):
        try:
            bot_id, scope = await self._legacy_identity(group_id, channel_id)
        except PluginPolicyError:
            if not await BotGroupMembership.filter(
                group_id=str(group_id), channel_id=str(channel_id or "")
            ).exists():
                return None
            raise
        key = group_key(bot_id, scope, group_id, channel_id)
        _, state = await self._state(key)
        fields = (
            [f"forced_{kind}"]
            if forced is True
            else [f"block_{kind}"]
            if forced is False
            else [f"forced_{kind}", f"block_{kind}"]
        )
        return any(module in state[field] for field in fields)

    async def migration_preview(self):
        """旧群资料迁移概况

        已关联 Bot 的群：有策略记录为 migrated，否则为 pending（首次收到消息或修改时
        按旧群资料或进群默认写入）；尚未关联任何 Bot、但旧禁用列表不为空的旧群资料
        为 unlinked，等 Bot 关联该群时再导入。

        返回:
            list[dict]: 迁移概况
        """
        from zhenxun.models.group_console import GroupConsole

        result = []
        members = await BotGroupMembership.all()
        known = {(row.group_id, row.channel_id) for row in members}
        for member in members:
            key = group_key(
                member.bot_id, member.platform_scope, member.group_id, member.channel_id
            )
            _, state = await self._state(key)
            migrated = bool(state["migration_version"])
            result.append(
                {
                    **state,
                    "status": "migrated" if migrated else "pending",
                    "reason": ""
                    if migrated
                    else "首次收到该群消息或修改策略时按旧群资料或进群默认写入",
                }
            )
        for group in await GroupConsole.all():
            if (group.group_id, group.channel_id or "") in known or not any(
                _decode_modules(getattr(group, field))
                for field in (
                    "block_plugin",
                    "block_task",
                    "superuser_block_plugin",
                    "superuser_block_task",
                )
            ):
                continue
            result.append(
                {
                    "group_id": group.group_id,
                    "channel_id": group.channel_id or "",
                    "status": "unlinked",
                    "reason": "旧群资料尚未关联 Bot，Bot 关联该群时导入",
                }
            )
        return result

    async def initialize_created_tasks(self, modules):
        from zhenxun.models.group_console import GroupConsole
        from zhenxun.models.plugin_policy import PluginPolicyMigration

        modules = sorted(set(modules))
        if not modules:
            return
        key = "task-create:" + _revision({"modules": modules})
        async with runtime_mutation_coordinator.operation("plugin_policy_new_tasks"):
            async with policy_transaction() as connection:
                if (
                    await PluginPolicyMigration.filter(key=key)
                    .using_db(connection)
                    .exists()
                ):
                    return
                groups = await GroupConsole.all().using_db(connection)
                await PluginPolicyMigration.create(
                    key=key,
                    previous={
                        "groups": [
                            [row.group_id, row.channel_id or ""] for row in groups
                        ],
                        "block_tasks": modules,
                    },
                    using_db=connection,
                )
                for member in (
                    await BotGroupMembership.all()
                    .using_db(connection)
                    .order_by("bot_id", "group_id", "channel_id")
                ):
                    scope_key = group_key(
                        member.bot_id,
                        member.platform_scope,
                        member.group_id,
                        member.channel_id,
                    )
                    await self._write(
                        scope_key,
                        lambda state: {
                            **state,
                            "block_tasks": sorted(
                                set(state["block_tasks"]) | set(modules)
                            ),
                        },
                        extra_tasks=modules,
                    )

    async def export_document(self) -> dict:
        """导出全部插件策略

        返回:
            dict: 群/私聊作用域、账号、共享策略与全局开关，修订号作为 expected_revision
        """

        def expected(state: dict) -> dict:
            state["expected_revision"] = state.pop("revision")
            return state

        scopes = []
        for row in await BotGroupPluginPolicy.all().order_by(
            "bot_id", "platform_scope", "group_id", "channel_id"
        ):
            key = group_key(
                row.bot_id, row.platform_scope, row.group_id, row.channel_id
            )
            scopes.append(expected(self._state_payload(key, row, None)))
        accounts = [
            expected(await plugin_policy_service.get_account(account["bot_id"]))
            for account in await plugin_policy_service.list_accounts()
        ]
        return {
            "version": 1,
            "scopes": scopes,
            "accounts": accounts,
            "policies": [
                expected(policy)
                for policy in await plugin_policy_service.list_policies()
            ],
            "global_policy": expected(
                await plugin_policy_service.global_state(for_export=True)
            ),
            "global_tasks": expected(
                await plugin_policy_service.global_state(task=True, for_export=True)
            ),
            "authority": "database",
        }

    def import_pending(self, document) -> bool:
        """提交后核对本次导入涉及的缓存，不把发布异常当作数据库回滚。"""
        from zhenxun.services.cache.runtime_cache import BotMemoryCache

        return bool(
            (
                document.global_policy
                and plugin_policy_service.global_publication_pending()
            )
            or (
                document.global_tasks
                and plugin_policy_service.global_publication_pending(task=True)
            )
            or (
                (document.accounts or document.policies)
                and BotMemoryCache._publication_failed
            )
            or any(
                group_key(r.bot_id, r.platform_scope, r.group_id, r.channel_id)
                in self._stale
                for r in document.scopes
            )
        )

    async def import_document(self, document) -> int:
        """在同一事务内导入插件策略，任一修订号不匹配则整体回滚

        参数:
            document: 导出格式的策略文档

        返回:
            int: 写入的群/私聊作用域数量
        """
        from tortoise.transactions import in_transaction

        from zhenxun.models.bot_console import BotConsole
        from zhenxun.models.plugin_info import PluginInfo
        from zhenxun.models.plugin_policy import PluginPolicy
        from zhenxun.models.task_info import TaskInfo

        service = plugin_policy_service
        # 保留小文档原有额度；大文档不能超过本实例可以导出的记录数。
        for items, model in (
            (document.scopes, BotGroupPluginPolicy),
            (document.policies, PluginPolicy),
        ):
            if len(items) > 256 and len(items) > await model.all().count():
                raise PluginPolicyError("策略文档超出本实例记录数，请重新导出")
        if len(document.accounts) > 256 and len(document.accounts) > len(
            await service._known_accounts()
        ):
            raise PluginPolicyError("策略文档超出本实例账号数，请重新导出")
        scopes = sorted(
            document.scopes,
            key=lambda row: (
                row.bot_id,
                row.platform_scope,
                row.group_id,
                row.channel_id,
            ),
        )
        keys = [
            group_key(row.bot_id, row.platform_scope, row.group_id, row.channel_id)
            for row in scopes
        ]
        if len(set(keys)) != len(keys):
            raise PluginPolicyError("策略作用域重复")
        if len({row.bot_id for row in document.accounts}) != len(
            document.accounts
        ) or len({row.id for row in document.policies}) != len(document.policies):
            raise PluginPolicyError("重复的账号或模板")
        async with runtime_mutation_coordinator.operation("plugin_policy_import"):
            async with in_transaction() as connection:
                policies = {
                    p.id: p
                    for p in await PluginPolicy.all()
                    .using_db(connection)
                    .select_for_update()
                    .order_by("id")
                }
                await (
                    BotConsole.all()
                    .using_db(connection)
                    .select_for_update()
                    .order_by("id")
                )
                for row in document.accounts:
                    current = await service.get_account(row.bot_id)
                    service._check_revision(row.expected_revision, current["revision"])
                for section, model in (
                    (document.global_policy, PluginInfo),
                    (document.global_tasks, TaskInfo),
                ):
                    if section is not None:
                        rows = await (
                            model.all()
                            .using_db(connection)
                            .select_for_update()
                            .order_by("id")
                        )
                        await service.import_global(
                            section, rows, connection, task=model is TaskInfo
                        )
                for row in sorted(document.policies, key=lambda item: item.id):
                    expected = row.expected_revision
                    # 旧 V1 修订只包含模板正文，必须同时匹配原文档的绑定名单。
                    policy = policies.get(row.id)
                    if policy and row.bound_bot_ids is not None:
                        payload = service._policy_payload(policy)
                        if expected == _revision(payload):
                            expected = service._policy_view(policy, row.bound_bot_ids)[
                                "revision"
                            ]
                    await service.update_policy(
                        row.id,
                        expected_revision=expected,
                        name=row.name,
                        description=row.description,
                        block_plugins=row.block_plugins,
                        block_tasks=row.block_tasks,
                    )
                for row in sorted(document.accounts, key=lambda item: item.bot_id):
                    current = await service.get_account(row.bot_id)
                    if current["policy_id"] == row.policy_id and (
                        row.policy_id is not None
                        or (
                            current["block_plugins"] == row.block_plugins
                            and current["block_tasks"] == row.block_tasks
                        )
                    ):
                        continue
                    if row.policy_id is not None:
                        await service.bind_accounts(
                            policy_id=row.policy_id,
                            bot_ids=[row.bot_id],
                            expected_revisions={row.bot_id: current["revision"]},
                        )
                    else:
                        await service.update_account(
                            row.bot_id,
                            expected_revision=current["revision"],
                            block_plugins=row.block_plugins,
                            block_tasks=row.block_tasks,
                        )
                if not scopes:
                    return 0
                known = await service._known_accounts()
                modules = service._catalog_modules(await service.catalog())
                for row in scopes:
                    if row.platform_scope == "private":
                        if row.group_id != self.PRIVATE_KEY or row.channel_id:
                            raise PluginPolicyError("私聊策略范围无效")
                    elif not _valid_group_id(row.platform_scope, row.group_id):
                        raise PluginPolicyNotFound("群标识无效，无法读取群设置")
                    await self._write(
                        group_key(
                            await service._resolve_bot_id(row.bot_id, known=known),
                            row.platform_scope,
                            row.group_id,
                            row.channel_id,
                        ),
                        lambda state, item=row: {
                            **state,
                            "block_plugins": item.block_plugins,
                            "block_tasks": item.block_tasks,
                            "forced_plugins": item.forced_plugins,
                            "forced_tasks": item.forced_tasks,
                        },
                        row.expected_revision,
                        touched_tasks=None,
                        import_modules=modules,
                    )
        return len(scopes)

    @staticmethod
    def _publish_policy_revision(key):
        from zhenxun.services.cache.runtime_sync import RuntimeCacheMutation

        return RuntimeCacheMutation.publish(
            "permission", "policy_changed", key_fields(key)
        )


bot_group_policy_service = BotGroupPolicyService()


@on_publication_failed
def _mark_policy_stale(key: tuple | None) -> None:
    if key and key[0] == "bot_group_policy":
        bot_group_policy_service.mark_stale(tuple(key[1:]))
