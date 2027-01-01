from typing import Literal

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import JSONResponse

from zhenxun.services.plugin_policy import (
    PluginPolicyConflict,
    PluginPolicyError,
    PluginPolicyInUse,
    PluginPolicyNotFound,
    plugin_policy_service,
)
from zhenxun.services.runtime_mutation import RuntimeMutationBusyError
from zhenxun.utils.enum import BlockType

from ....base_model import Result
from ....config import MUTATION_BUSY_MESSAGE
from ....utils import authentication
from .model import (
    AccountPolicyUpdate,
    FeatureGroupsUpdate,
    GlobalToggle,
    GroupPolicyUpdate,
    PluginRangeUpdate,
    PolicyBindingUpdate,
    PolicyCopy,
    PolicyCreate,
    PolicyDocument,
    PolicyUpdate,
    TaskDefaultUpdate,
)

router = APIRouter(prefix="/plugin-policy")


def _saved(result: dict, label: str, action: str = "已保存"):
    suffix = (
        f"{action}，缓存发布待核验" if result.get("publication_pending") else action
    )
    return Result.ok(result, label + suffix)


@router.get("/accounts/{bot_id}/private", dependencies=[authentication()])
async def get_account_private(bot_id: str):
    from zhenxun.services.bot_group_policy import bot_group_policy_service

    return Result.ok(await bot_group_policy_service.get_private(bot_id))


@router.put("/accounts/{bot_id}/private", dependencies=[authentication()])
async def update_account_private(bot_id: str, payload: AccountPolicyUpdate):
    from zhenxun.services.bot_group_policy import bot_group_policy_service

    try:
        return _saved(
            await bot_group_policy_service.update_private(
                bot_id,
                expected_revision=payload.expected_revision,
                block_plugins=payload.block_plugins,
                block_tasks=payload.block_tasks,
            ),
            "私聊设置",
        )
    except (PluginPolicyError, RuntimeMutationBusyError) as error:
        _raise_api_error(error)


@router.get("/accounts/{bot_id}/groups", dependencies=[authentication()])
async def get_account_groups(bot_id: str):
    from zhenxun.services.bot_group_policy import bot_group_policy_service
    from zhenxun.services.bot_group_sync import bot_group_sync

    try:
        groups = await bot_group_policy_service.list_groups(bot_id)
        return Result.ok({"groups": groups, "sync": bot_group_sync.status.get(bot_id)})
    except PluginPolicyError as error:
        _raise_api_error(error)


@router.get("/accounts/{bot_id}/feature-groups", dependencies=[authentication()])
async def get_feature_groups(
    bot_id: str,
    kind: Literal["plugins", "tasks"],
    module: str = Query(min_length=1, max_length=255),
):
    from zhenxun.services.bot_group_policy import bot_group_policy_service

    try:
        return Result.ok(
            await bot_group_policy_service.feature_groups(bot_id, kind, module)
        )
    except PluginPolicyError as error:
        _raise_api_error(error)


@router.put("/accounts/{bot_id}/feature-groups", dependencies=[authentication()])
async def update_feature_groups(bot_id: str, payload: FeatureGroupsUpdate):
    from zhenxun.services.bot_group_policy import bot_group_policy_service

    try:
        results = await bot_group_policy_service.update_feature_groups(
            bot_id, **payload.model_dump()
        )
        return Result.ok({"results": results}, "请核对各群处理结果")
    except (PluginPolicyError, RuntimeMutationBusyError) as error:
        _raise_api_error(error)


@router.get("/accounts/{bot_id}/groups/{group_id}", dependencies=[authentication()])
async def get_account_group(
    bot_id: str, group_id: str, platform_scope: str, channel_id: str = ""
):
    from zhenxun.services.bot_group_policy import bot_group_policy_service

    try:
        return Result.ok(
            await bot_group_policy_service.get_group(
                bot_id, platform_scope, group_id, channel_id
            )
        )
    except PluginPolicyError as error:
        _raise_api_error(error)


@router.put("/accounts/{bot_id}/groups/{group_id}", dependencies=[authentication()])
async def update_account_group(
    bot_id: str,
    group_id: str,
    payload: GroupPolicyUpdate,
    platform_scope: str,
    channel_id: str = "",
):
    from zhenxun.services.bot_group_policy import bot_group_policy_service

    try:
        return _saved(
            await bot_group_policy_service.update_group(
                bot_id,
                platform_scope,
                group_id,
                channel_id,
                expected_revision=payload.expected_revision,
                block_plugins=payload.block_plugins,
                block_tasks=payload.block_tasks,
                forced_plugins=payload.forced_plugins,
                forced_tasks=payload.forced_tasks,
                touched_tasks=payload.touched_tasks,
            ),
            "单群设置",
        )
    except (PluginPolicyError, RuntimeMutationBusyError) as error:
        _raise_api_error(error)


def _raise_api_error(error: Exception) -> None:
    busy = isinstance(error, RuntimeMutationBusyError)
    if isinstance(error, PluginPolicyNotFound):
        status_code = 404
    elif busy or isinstance(error, PluginPolicyConflict | PluginPolicyInUse):
        status_code = 409
    else:
        status_code = 422
    raise HTTPException(
        status_code=status_code,
        detail={
            "code": getattr(error, "code", "runtime_mutation_busy"),
            "message": MUTATION_BUSY_MESSAGE if busy else str(error),
            "details": getattr(error, "details", {}),
        },
    ) from error


@router.get(
    "/catalog",
    dependencies=[authentication()],
    response_model=Result[dict],
    response_class=JSONResponse,
)
async def get_catalog() -> Result[dict]:
    return Result.ok(await plugin_policy_service.catalog(display=True))


@router.get("/global", dependencies=[authentication()])
async def get_global_settings() -> Result[dict]:
    return Result.ok(await plugin_policy_service.global_catalog())


@router.put("/global", dependencies=[authentication()])
async def update_global_settings(payload: GlobalToggle) -> Result[dict]:
    """同一事务只写一类功能的一个开关，不混用插件与被动修订。"""
    task = payload.target != "plugin_defaults"
    default = payload.target != "tasks"
    try:
        state = await plugin_policy_service.set_global(
            frozenset(payload.modules),
            payload.enabled,
            expected_revision=payload.expected_revision,
            task=task,
            default=default,
        )
        pending = plugin_policy_service.global_publication_pending(task=task)
        return _saved(
            {"revision": state["revision"], "publication_pending": pending},
            "新群默认设置" if default else "被动全局设置",
        )
    except (PluginPolicyError, RuntimeMutationBusyError) as error:
        _raise_api_error(error)


@router.put("/plugin-range", dependencies=[authentication()])
async def update_plugin_range(payload: PluginRangeUpdate) -> Result[dict]:
    """按同一修订切换所选插件，已开启项不因批量开启而扩大范围。"""
    try:
        state = await plugin_policy_service.set_global(
            frozenset(payload.modules),
            payload.block_type != BlockType.ALL,
            block_type=payload.block_type,
            set_range=payload.set_range,
            expected_revision=payload.expected_revision,
        )
        pending = plugin_policy_service.global_publication_pending()
        return _saved(
            {"revision": state["revision"], "publication_pending": pending},
            "插件可用范围",
        )
    except (PluginPolicyError, RuntimeMutationBusyError) as error:
        _raise_api_error(error)


@router.get("/task-defaults", dependencies=[authentication()])
async def get_task_defaults() -> Result[dict]:
    return Result.ok(await plugin_policy_service.global_state(task=True))


@router.put("/task-defaults", dependencies=[authentication()])
async def update_task_default(payload: TaskDefaultUpdate) -> Result[dict]:
    """设置单个被动技能的新群初始状态，不修改全局启停或已有群策略。"""
    try:
        state = await plugin_policy_service.set_global(
            payload.module,
            payload.default_status,
            task=True,
            default=True,
            expected_revision=payload.expected_revision,
        )
        state["publication_pending"] = plugin_policy_service.global_publication_pending(
            task=True
        )
        return _saved(state, "新群默认设置")
    except (PluginPolicyError, RuntimeMutationBusyError) as error:
        _raise_api_error(error)


@router.get(
    "/accounts",
    dependencies=[authentication()],
    response_model=Result[list[dict]],
    response_class=JSONResponse,
)
async def get_accounts() -> Result[list[dict]]:
    return Result.ok(await plugin_policy_service.list_accounts())


@router.get(
    "/accounts/{bot_id}",
    dependencies=[authentication()],
    response_model=Result[dict],
    response_class=JSONResponse,
)
async def get_account(bot_id: str) -> Result[dict]:
    try:
        return Result.ok(await plugin_policy_service.get_account(bot_id))
    except PluginPolicyError as error:
        _raise_api_error(error)


@router.put(
    "/accounts/{bot_id}",
    dependencies=[authentication()],
    response_model=Result[dict],
    response_class=JSONResponse,
)
async def update_account(bot_id: str, payload: AccountPolicyUpdate) -> Result[dict]:
    try:
        result = await plugin_policy_service.update_account(
            bot_id,
            expected_revision=payload.expected_revision,
            block_plugins=payload.block_plugins,
            block_tasks=payload.block_tasks,
        )
        return _saved(result, "账号插件设置")
    except (PluginPolicyError, RuntimeMutationBusyError) as error:
        _raise_api_error(error)


@router.delete(
    "/accounts/{bot_id}",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def delete_account(
    bot_id: str,
    expected_revision: str = Query(min_length=64, max_length=64),
) -> Result:
    try:
        await plugin_policy_service.delete_account(bot_id, expected_revision)
        return Result.ok(info="机器人账号已删除")
    except (PluginPolicyError, RuntimeMutationBusyError) as error:
        _raise_api_error(error)


@router.get(
    "/policies",
    dependencies=[authentication()],
    response_model=Result[list[dict]],
    response_class=JSONResponse,
)
async def get_policies() -> Result[list[dict]]:
    return Result.ok(await plugin_policy_service.list_policies())


@router.post(
    "/policies",
    dependencies=[authentication()],
    response_model=Result[dict],
    response_class=JSONResponse,
)
async def create_policy(payload: PolicyCreate) -> Result[dict]:
    try:
        result = await plugin_policy_service.create_policy(
            name=payload.name,
            description=payload.description,
            source_bot_id=payload.source_bot_id,
            source_revision=payload.source_revision,
            block_plugins=payload.block_plugins,
            block_tasks=payload.block_tasks,
            bind_bot_ids=payload.bind_bot_ids,
            expected_revisions=payload.expected_revisions,
        )
        return _saved(result, "插件策略", "已创建")
    except (PluginPolicyError, RuntimeMutationBusyError) as error:
        _raise_api_error(error)


@router.put(
    "/policies/{policy_id}",
    dependencies=[authentication()],
    response_model=Result[dict],
    response_class=JSONResponse,
)
async def update_policy(policy_id: int, payload: PolicyUpdate) -> Result[dict]:
    try:
        result = await plugin_policy_service.update_policy(
            policy_id,
            expected_revision=payload.expected_revision,
            name=payload.name,
            description=payload.description,
            block_plugins=payload.block_plugins,
            block_tasks=payload.block_tasks,
        )
        return _saved(result, "共享策略")
    except (PluginPolicyError, RuntimeMutationBusyError) as error:
        _raise_api_error(error)


@router.delete(
    "/policies/{policy_id}",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def delete_policy(
    policy_id: int,
    expected_revision: str = Query(min_length=64, max_length=64),
) -> Result:
    try:
        await plugin_policy_service.delete_policy(policy_id, expected_revision)
        return Result.ok(info="插件策略已删除")
    except (PluginPolicyError, RuntimeMutationBusyError) as error:
        _raise_api_error(error)


@router.put(
    "/bindings",
    dependencies=[authentication()],
    response_model=Result[dict],
    response_class=JSONResponse,
)
async def bind_accounts(payload: PolicyBindingUpdate) -> Result[dict]:
    try:
        result = await plugin_policy_service.bind_accounts(
            policy_id=payload.policy_id,
            expected_policy_revision=payload.expected_policy_revision,
            bot_ids=payload.bot_ids,
            expected_revisions=payload.expected_revisions,
        )
        return _saved(result, "策略分配")
    except (PluginPolicyError, RuntimeMutationBusyError) as error:
        _raise_api_error(error)


@router.post(
    "/copy",
    dependencies=[authentication()],
    response_model=Result[dict],
    response_class=JSONResponse,
)
async def copy_account(payload: PolicyCopy) -> Result[dict]:
    try:
        result = await plugin_policy_service.copy_account(
            source_bot_id=payload.source_bot_id,
            source_revision=payload.source_revision,
            target_bot_ids=payload.target_bot_ids,
            expected_revisions=payload.expected_revisions,
        )
        return _saved(result, "账号设置", "已复制")
    except (PluginPolicyError, RuntimeMutationBusyError) as error:
        _raise_api_error(error)


@router.get("/migration/preview", dependencies=[authentication()])
async def policy_migration_preview():
    from zhenxun.services.bot_group_policy import bot_group_policy_service

    return Result.ok(await bot_group_policy_service.migration_preview())


@router.get("/export", dependencies=[authentication()])
async def export_policy_configuration():
    from zhenxun.services.bot_group_policy import bot_group_policy_service

    try:
        return Result.ok(await bot_group_policy_service.export_document())
    except PluginPolicyError as error:
        _raise_api_error(error)


@router.post("/import", dependencies=[authentication()])
async def import_policy_configuration(payload: PolicyDocument):
    from zhenxun.services.bot_group_policy import bot_group_policy_service

    try:
        applied = await bot_group_policy_service.import_document(payload)
        return _saved(
            {
                "applied": applied,
                "source": "database",
                "publication_pending": bot_group_policy_service.import_pending(payload),
            },
            "策略",
            "已导入",
        )
    except (PluginPolicyError, RuntimeMutationBusyError) as error:
        _raise_api_error(error)
