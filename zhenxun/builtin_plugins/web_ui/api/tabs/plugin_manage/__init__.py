from fastapi import APIRouter, File, HTTPException, Query, UploadFile
from fastapi.responses import JSONResponse

from zhenxun.models.plugin_info import PluginInfo as DbPluginInfo
from zhenxun.services.log import logger
from zhenxun.services.plugin_host.models import ApplyMode
from zhenxun.services.plugin_policy import (
    PluginPolicyConflict,
    PluginPolicyError,
    plugin_policy_service,
)
from zhenxun.services.runtime_mutation import RuntimeMutationBusyError
from zhenxun.utils.enum import PluginType

from ....apply_result import (
    APPLY_CONFIG_RELOADED,
    APPLY_HOT_RELOADED,
    apply_result_data,
)
from ....base_model import Result
from ....utils import authentication, plugin_read_access
from .data_source import ApiDataSource
from .model import (
    ArchiveInstallPayload,
    BatchUpdatePlugins,
    BatchUpdateResult,
    InstallDependenciesPayload,
    PluginCount,
    PluginDetail,
    PluginInfo,
    PluginSwitch,
    PluginUnload,
    RenameMenuTypePayload,
    UpdatePlugin,
)

router = APIRouter(prefix="/plugin")


@router.get(
    "/get_plugin_list",
    dependencies=[plugin_read_access()],
    response_model=Result[list[PluginInfo]],
    response_class=JSONResponse,
    description="获取插件列表",  # type: ignore
)
async def _(
    plugin_type: list[PluginType] = Query(None), menu_type: str | None = None
) -> Result[list[PluginInfo]]:
    try:
        result = await ApiDataSource.get_plugin_list(plugin_type, menu_type)
        return Result.ok(result, "拿到信息啦!")
    except Exception as e:
        logger.error(f"{router.prefix}/get_plugin_list 调用错误", "WebUi", e=e)
        return Result.fail(f"发生了一点错误捏 {type(e)}: {e}")


@router.get(
    "/get_plugin_count",
    dependencies=[plugin_read_access(cached=True)],
    response_model=Result[PluginCount],
    response_class=JSONResponse,
    description="获取插件数量",  # type: ignore
)
async def _() -> Result[PluginCount]:
    try:
        from zhenxun.services.nonebot_store.storage import load_manifest

        plugin_count = PluginCount(
            paused_plugins=load_manifest().get("paused_plugins", [])
        )
        plugins = await DbPluginInfo.get_plugins(
            load_status=True,
            filter_parent=False,
            include_parked=True,
        )
        for plugin in plugins:
            plugin_type = plugin.plugin_type
            if plugin_type == PluginType.NORMAL:
                plugin_count.normal += 1
            if plugin_type in {PluginType.ADMIN, PluginType.SUPER_AND_ADMIN}:
                plugin_count.admin += 1
            if plugin_type in {PluginType.SUPERUSER, PluginType.SUPER_AND_ADMIN}:
                plugin_count.superuser += 1
            if plugin_type in {PluginType.HIDDEN, PluginType.DEPENDANT}:
                plugin_count.other += 1
        return Result.ok(plugin_count, "拿到信息啦!")
    except Exception as e:
        logger.error(f"{router.prefix}/get_plugin_count 调用错误", "WebUi", e=e)
        return Result.fail(f"发生了一点错误捏 {type(e)}: {e}")


@router.post(
    "/update_plugin",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="更新插件参数",
)
async def _(param: UpdatePlugin) -> Result:
    try:
        await ApiDataSource.update_plugin(param)
        if plugin_policy_service.global_publication_pending():
            result = apply_result_data(apply_mode="unknown", publication_pending=True)
            return Result.ok(result, info="插件设置已保存，缓存发布待核验。")
        return Result.ok(
            apply_result_data(apply_mode=APPLY_CONFIG_RELOADED),
            info="插件设置已保存并生效。",
        )
    except PluginPolicyConflict as error:
        raise HTTPException(409, detail="插件设置已变化，请重新读取后核对。") from error
    except RuntimeMutationBusyError as error:
        raise HTTPException(409, detail="系统正忙，本次未保存，请稍后重试。") from error
    except PluginPolicyError as error:
        return Result.fail(str(error))
    except (ValueError, KeyError):
        return Result.fail("插件数据不存在...")
    except Exception as e:
        logger.error(f"{router.prefix}/update_plugin 调用错误", "WebUi", e=e)
        return Result.fail(f"{type(e)}: {e}")


@router.post(
    "/change_switch",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="开关插件",
)
async def _(param: PluginSwitch) -> Result:
    try:
        db_plugin = await DbPluginInfo.get_plugin(
            module=param.module, include_parked=True
        )
        if not db_plugin:
            return Result.fail("插件不存在...")
        await plugin_policy_service.set_global(
            param.module, param.status, expected_revision=param.expected_revision
        )
        return Result.ok(info="成功改变了开关状态!")
    except PluginPolicyConflict as error:
        raise HTTPException(409, detail=str(error)) from error
    except Exception as e:
        logger.error(f"{router.prefix}/change_switch 调用错误", "WebUi", e=e)
        return Result.fail(f"{type(e)}: {e}")


@router.post(
    "/unload",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="卸载全局禁用的插件以释放资源，或重新加载",
)
async def _(param: PluginUnload) -> Result:
    try:
        db_plugin = await DbPluginInfo.get_plugin(
            module=param.module, include_parked=True
        )
        if not db_plugin:
            return Result.fail("插件不存在...")
        if param.unloaded and db_plugin.status:
            return Result.fail("请先全局关闭该插件")
        from zhenxun.services.plugin_host import plugin_host

        module_path = str(db_plugin.module_path or db_plugin.module)
        if param.unloaded == plugin_host.is_parked(module_path):
            return Result.fail("插件已停止加载" if param.unloaded else "插件未停止加载")
        operation = await plugin_host.set_unloaded(module_path, param.unloaded)
        if operation is None:
            return Result.fail(
                "该插件当前无法停止加载：内置插件、不支持热重载、被其他未关闭的插件依赖，"
                "或仍有开启的被动技能/定时任务"
            )
        if operation.mode == ApplyMode.FAILED:
            return Result.fail(f"操作失败: {operation.reason}")
        return Result.ok(
            apply_result_data(
                apply_mode=APPLY_HOT_RELOADED, changed_keys=operation.changed
            ),
            info="插件已停止加载，安装文件已保留"
            if param.unloaded
            else "插件已恢复加载，仍保持关闭",
        )
    except Exception as e:
        logger.error(f"{router.prefix}/unload 调用错误", "WebUi", e=e)
        return Result.fail(f"{type(e)}: {e}")


@router.get(
    "/get_plugin_menu_type",
    dependencies=[plugin_read_access(cached=True)],
    response_model=Result[list[str]],
    response_class=JSONResponse,
    description="获取插件类型",
)
async def _() -> Result[list[str]]:
    try:
        menu_type_list = []
        result = await DbPluginInfo.get_plugins_values_list(
            "menu_type",
            load_status=True,
            filter_parent=False,
            include_parked=True,
        )
        for r in result:
            if r not in menu_type_list and r:
                menu_type_list.append(r)
        return Result.ok(menu_type_list)
    except Exception as e:
        logger.error(f"{router.prefix}/get_plugin_menu_type 调用错误", "WebUi", e=e)
        return Result.fail(f"{type(e)}: {e}")


@router.get(
    "/get_plugin",
    dependencies=[plugin_read_access()],
    response_model=Result[PluginDetail],
    response_class=JSONResponse,
    description="获取插件详情",
)
async def _(module: str) -> Result[PluginDetail]:
    try:
        detail = await ApiDataSource.get_plugin_detail(module)
        return Result.ok(detail, "已经帮你写好啦!")
    except (ValueError, KeyError):
        return Result.fail("插件数据不存在...")
    except Exception as e:
        logger.error(f"{router.prefix}/get_plugin 调用错误", "WebUi", e=e)
        return Result.fail(f"{type(e)}: {e}")


@router.put(
    "/plugins/batch_update",
    dependencies=[authentication()],
    response_model=Result[BatchUpdateResult],
    response_class=JSONResponse,
    description="批量更新插件配置",
)
async def _(
    params: BatchUpdatePlugins,
) -> Result[BatchUpdateResult]:
    """批量更新插件配置，如开关、类型等"""
    try:
        result_dict = await ApiDataSource.batch_update_plugins(params=params)
        result_model = BatchUpdateResult(
            success=result_dict["success"],
            updated_count=result_dict["updated_count"],
            errors=result_dict["errors"],
        )
        return Result.ok(result_model, "插件配置更新完成")
    except Exception as e:
        logger.error(f"{router.prefix}/plugins/batch_update 调用错误", "WebUi", e=e)
        return Result.fail(f"发生了一点错误捏 {type(e)}: {e}")


# 新增：重命名菜单类型路由
@router.put(
    "/menu_type/rename",
    dependencies=[authentication()],
    response_model=Result,
    description="重命名菜单类型",
)
async def _(payload: RenameMenuTypePayload) -> Result[str]:
    try:
        result = await ApiDataSource.rename_menu_type(
            old_name=payload.old_name, new_name=payload.new_name
        )
        if result.get("success"):
            return Result.ok(
                info=result.get(
                    "info",
                    f"成功将 {result.get('updated_count', 0)} 个插件的菜单类型从 "
                    f"'{payload.old_name}' 修改为 '{payload.new_name}'",
                )
            )
        else:
            return Result.fail(info=result.get("info", "重命名失败"))
    except ValueError as ve:
        return Result.fail(info=str(ve))
    except RuntimeError as re:
        logger.error(f"{router.prefix}/menu_type/rename 调用错误", "WebUi", e=re)
        return Result.fail(info=str(re))
    except Exception as e:
        logger.error(f"{router.prefix}/menu_type/rename 调用错误", "WebUi", e=e)
        return Result.fail(info=f"发生未知错误: {type(e).__name__}")


@router.get(
    "/dependencies/inventory",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="获取已安装依赖与使用来源清单",
)
async def dependency_inventory() -> Result:
    from .manual_dependencies import inventory

    return await inventory()


@router.post(
    "/dependencies/preview",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def preview_dependencies(payload: InstallDependenciesPayload) -> Result:
    from .manual_dependencies import preview

    return await preview(payload)


@router.post(
    "/install_dependencies",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="安装/卸载依赖",
)
async def _(payload: InstallDependenciesPayload) -> Result:
    from .manual_dependencies import apply

    return await apply(payload)


@router.post(
    "/archive/analyze",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="上传并分析本地插件压缩包",
)
async def analyze_plugin_archive_endpoint(file: UploadFile = File(...)) -> Result:
    from zhenxun.services.plugin_store.plugin_archive import (
        MAX_ARCHIVE_BYTES,
        PluginArchiveError,
        analyze_plugin_archive,
    )

    try:
        content = await file.read(MAX_ARCHIVE_BYTES + 1)
        data = await analyze_plugin_archive(file.filename or "plugin.zip", content)
        return Result.ok(data)
    except PluginArchiveError as error:
        return Result.fail(
            error.code,
            code=400,
            details={"message": str(error), "issues": error.details},
        )
    except Exception as error:
        logger.error("分析插件压缩包失败", "WebUi", e=error)
        return Result.fail(f"分析插件压缩包失败: {error}")


@router.post("/archive/preview", dependencies=[authentication()], response_model=Result)
async def preview_archive_resolution(payload: ArchiveInstallPayload) -> Result:
    """复用压缩包暂存区，仅返回预演结果。"""
    if not payload.resolution or payload.resolution_revision:
        return Result.fail("dependency_request_invalid", code=400)
    return await install_plugin_archive_endpoint(payload)


@router.post(
    "/archive/install",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="确认安装已分析的本地插件压缩包",
)
async def install_plugin_archive_endpoint(payload: ArchiveInstallPayload) -> Result:
    from zhenxun.services.plugin_store.plugin_archive import (
        PluginArchiveError,
        install_plugin_archive,
    )

    from .store import StoreOperationBusyError, _store_operation

    if payload.remove_conflicts:
        return Result.fail("dependency_preview_changed", code=409)
    try:
        async with _store_operation(
            operation_id=payload.operation_id or payload.upload_id,
            owner="webui.archive-install",
        ):
            data = await install_plugin_archive(
                payload.upload_id,
                module_name=payload.module_name,
                extra_requirements=payload.extra_requirements,
                resolution=payload.resolution,
                resolution_revision=payload.resolution_revision,
                overwrite=payload.overwrite,
                operation_id=payload.operation_id,
            )
        return Result.ok(
            data,
            info="依赖预演完成"
            if data.get("resolution_preview")
            else "插件导入操作已完成",
        )
    except StoreOperationBusyError:
        return Result.fail("plugin_operation_in_progress", code=409)
    except PluginArchiveError as error:
        raw = error.details
        details: dict = {"message": str(error), "issues": raw}
        if isinstance(raw, dict) and raw.get("conflict_blockers"):
            details["conflict_blockers"] = raw["conflict_blockers"]
        return Result.fail(error.code, code=409, details=details)
    except Exception as error:
        logger.error("安装插件压缩包失败", "WebUi", e=error)
        return Result.fail(f"安装插件压缩包失败: {error}")
