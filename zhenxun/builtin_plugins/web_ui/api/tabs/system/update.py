from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, StrictBool

from zhenxun.services.resource_install import resource_updates_disabled
from zhenxun.services.update.update_service import (
    UpdateServiceError,
    cancel_update,
    check_updates,
    create_update_job,
    job_status,
    request_update_apply,
    set_resource_updates_disabled,
)

from ....base_model import Result
from ....restart_service import read_restart_status
from ....utils import authentication

router = APIRouter(prefix="/update")


class UpdateCheckRequest(BaseModel):
    channel: Literal["main", "release"] = "main"
    source: Literal["github", "aliyun"] = "aliyun"


class ResourcePolicyRequest(BaseModel):
    disabled: StrictBool


class UpdateJobRequest(BaseModel):
    component: Literal["bot", "resource", "webui"]
    channel: Literal["main", "release"] = "main"
    method: Literal["download", "git"] = "git"
    source: Literal["github", "aliyun"] = "aliyun"
    force: bool = False
    skip_dependency_sync: bool = False


def _service_error(error: UpdateServiceError) -> HTTPException:
    code = str(error)
    if code == "job_not_found":
        return HTTPException(status_code=404, detail="更新任务不存在。")
    if code == "resource_update_disabled":
        return HTTPException(status_code=409, detail="请先在高级设置中开启资源更新。")
    if code == "migration_operation_in_progress":
        return HTTPException(
            status_code=409, detail="恢复或数据库切换尚未结束，暂不能更新资源。"
        )
    if code == "migration_recovery_required":
        return HTTPException(
            status_code=409, detail="请先在「备份与迁移」核对未完成的任务，再更新资源。"
        )
    if code == "resource_management_only":
        return HTTPException(
            status_code=409, detail="当前仅开放管理功能，业务恢复后才能更新资源。"
        )
    if code == "runtime_mutation_in_progress":
        return HTTPException(status_code=409, detail="其他变更正在进行，请稍后重试。")
    if code == "resource_update_busy":
        return HTTPException(
            status_code=409, detail="请先取消资源更新或等待任务完成，再关闭资源更新。"
        )
    if code in {"update_in_progress", "pending_update_exists"}:
        return HTTPException(status_code=409, detail="已有更新任务正在进行。")
    if code in {"resource_recovery_required", "resource_startup_record_invalid"}:
        return HTTPException(
            status_code=409,
            detail={
                "code": code,
                "message": "资源更新结果待核验，请保留备份并处理后再更新。",
            },
        )
    if code == "release_blocked":
        return HTTPException(
            status_code=409,
            detail={
                "code": "release_blocked",
                "message": "该正式版不比当前版本新或无法比较版本号，已禁止更新。",
            },
        )
    if code == "update_not_cancellable":
        return HTTPException(
            status_code=409, detail="更新已进入应用阶段或已结束，无法取消。"
        )
    if code == "update_not_pending":
        return HTTPException(
            status_code=409,
            detail="该更新任务不处于等待应用状态，请重新检查任务状态。",
        )
    return HTTPException(status_code=422, detail=f"更新请求无效（{code}）。")


@router.get(
    "/status",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def update_status(
    channel: Literal["main", "release"] = "main",
    source: Literal["github", "aliyun"] = "aliyun",
) -> Result:
    return Result.ok(await check_updates(channel=channel, source=source))


@router.post(
    "/check",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def update_check(payload: UpdateCheckRequest) -> Result:
    return Result.ok(
        await check_updates(
            channel=payload.channel, source=payload.source, refresh=True
        )
    )


@router.get(
    "/resource-policy",
    dependencies=[authentication()],
    response_model=Result,
)
async def read_resource_policy() -> Result:
    """只读取本机策略，不等待远端版本检查。"""
    return Result.ok({"resource_updates_disabled": resource_updates_disabled()})


@router.post(
    "/resource-policy",
    dependencies=[authentication()],
    response_model=Result,
)
async def update_resource_policy(payload: ResourcePolicyRequest) -> Result:
    try:
        await set_resource_updates_disabled(payload.disabled)
    except UpdateServiceError as error:
        raise _service_error(error) from error
    except OSError as error:
        raise HTTPException(
            status_code=500, detail="资源设置保存失败，请检查配置目录写入权限。"
        ) from error
    return await read_resource_policy()


@router.post(
    "/jobs",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def start_update(payload: UpdateJobRequest) -> Result:
    try:
        job = await create_update_job(
            component=payload.component,
            channel=payload.channel,
            method=payload.method,
            source=payload.source,
            force=payload.force,
            skip_dependency_sync=payload.skip_dependency_sync,
        )
    except UpdateServiceError as error:
        raise _service_error(error) from error
    return Result.ok(job, info="更新任务已创建。")


@router.get(
    "/jobs/{job_id}",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def update_job(job_id: str) -> Result:
    try:
        return Result.ok(job_status(job_id))
    except UpdateServiceError as error:
        raise _service_error(error) from error


@router.post(
    "/jobs/{job_id}/apply",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def apply_update_job(job_id: str) -> Result:
    try:
        ok, message, job = await request_update_apply(job_id)
    except UpdateServiceError as error:
        raise _service_error(error) from error
    restart = await read_restart_status()
    data = {
        **job,
        **restart,
        "apply_mode": "restart_requested" if ok else "restart_pending",
        "restart_required": True,
        "restart_available": ok,
        "reason_codes": [f"update:{job.get('component', 'unknown')}:{job_id}"],
    }
    return Result.ok(data, info=message) if ok else Result.fail(message, code=409)


@router.post(
    "/jobs/{job_id}/cancel",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
)
async def cancel_update_job(job_id: str) -> Result:
    try:
        job = await cancel_update(job_id)
    except UpdateServiceError as error:
        raise _service_error(error) from error
    return Result.ok(job, info="已取消更新，暂存的更新文件已删除。")


__all__ = ["router"]
