import asyncio
import secrets
import time
from typing import Annotated, Literal
from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field, StrictInt

from zhenxun.configs.webui_tls import WebUITLSConfigError, settings_from_values
from zhenxun.services.migration import backup, restore

from ...base_model import Result
from ...restart_service import (
    preferred_access_urls,
    read_restart_status,
    request_webui_restart,
)
from ...utils import authentication
from ..configure.data_source import build_database_url
from ..configure.model import DatabaseConfig
from ..configure.setup_access import SetupSession, require_setup_token, setup_access

router = APIRouter(prefix="/backup", dependencies=[authentication()])
file_router = APIRouter(prefix="/backup")
setup_router = APIRouter(
    prefix="/configure/backup", dependencies=[Depends(require_setup_token)]
)


DOWNLOAD_TTL = 7200
"""下载凭证的有效期（秒），每次使用后顺延"""
_download_tickets: dict[str, tuple[str, float]] = {}


class BackupFileResponse(FileResponse):
    """备份包下载响应，无法交给内核发送时按 4MB 分块读取"""

    chunk_size = 4 * 1024 * 1024


def issue_download_ticket(name: str) -> str:
    """为备份包签发下载凭证

    参数:
        name: 备份包文件名

    返回:
        str: 下载凭证
    """
    now = time.monotonic()
    for token, (_, expires) in list(_download_tickets.items()):
        if expires <= now:
            del _download_tickets[token]
    token = secrets.token_urlsafe(32)
    _download_tickets[token] = (name, now + DOWNLOAD_TTL)
    return token


def use_download_ticket(token: str, name: str) -> bool:
    """校验下载凭证并顺延有效期

    参数:
        token: 下载凭证
        name: 请求的备份包文件名

    返回:
        bool: 凭证是否有效且属于该备份包
    """
    ticket = _download_tickets.get(token)
    now = time.monotonic()
    if ticket is None or ticket[0] != name or ticket[1] <= now:
        return False
    _download_tickets[token] = (name, now + DOWNLOAD_TTL)
    return True


class ExportPayload(BaseModel):
    categories: list[str] = list(backup.DEFAULT_CATEGORIES)
    """备份的文件分类"""
    extras: list[str] | None = None
    """高级模式选择记录的依赖包名，为空时记录全部依赖"""
    password: str | None = None
    """加密密码"""
    excluded_paths: list[str] = Field(default_factory=list)
    """不导出的项目内目录"""


class UploadPayload(BaseModel):
    name: str
    """备份包文件名"""
    size: int
    """备份包总字节数"""


class InspectPayload(BaseModel):
    name: str = ""
    """备份包文件名"""
    password: str | None = None
    """加密备份的密码"""


class RestorePayload(InspectPayload):
    operation_id: str | None = None
    """客户端生成并跨重试续用的任务标识"""
    categories: list[str] = Field(default_factory=list)
    """恢复的文件分类，与数据库导入独立"""
    restore_mode: (
        Literal[
            "empty", "replace_database", "replace_tables", "merge_upsert", "merge_skip"
        ]
        | None
    ) = None
    """恢复方式，未指定时恢复当前实例按包内表替换，恢复到新数据库须为空库"""
    backup_before_replace: bool = True
    included_tables: list[str] | None = Field(default=None, min_length=1)
    source_binding: str | None = Field(default=None, max_length=128)
    retry: bool = False
    batch_preflight: bool = False
    decision: Literal["retry", "skip", "skip_all", "skip_selected"] | None = None
    indices: list[StrictInt] = Field(default_factory=list)
    decision_revision: int | None = None
    confirmation_digest: str | None = None
    skip_failed: bool = False
    """依赖无法安装时跳过对应插件继续"""


class SwitchPayload(DatabaseConfig):
    operation_id: str | None = None


class SetupRestoreAccount(BaseModel):
    username: str = Field(min_length=1, max_length=128)
    password: str = Field(min_length=8, max_length=1024, repr=False)
    confirm_password: str = Field(min_length=8, max_length=1024, repr=False)


class SetupRestorePayload(RestorePayload):
    database: DatabaseConfig | None = None
    """恢复到的目标数据库"""
    setup_account: SetupRestoreAccount | None = None
    """首次配置使用的目标端管理员，仅在停写事务中应用"""


def _restored_access(preview: dict | None) -> dict | None:
    """备份中的配置恢复后 WebUI 的访问地址与管理员账号

    参数:
        preview: restore.configuration_preview 的结果

    返回:
        dict | None: access_urls 为访问地址（无法确定时为空），username 为管理员账号，
            password_set 为是否设置了管理员密码
    """
    if preview is None:
        return None
    urls = []
    if preview["environment"]:
        try:
            settings = settings_from_values(preview["environment"])
            urls = preferred_access_urls(
                settings.host, settings.port, settings=settings, http_available=True
            )
        except (WebUITLSConfigError, ValueError):
            pass
    return {
        "access_urls": urls,
        "username": preview["username"],
        "password_set": preview["password_set"],
    }


class _Restart:
    """调用 WebUI 重启并保留重启信息，供前端等待新进程

    恢复配置时，重启信息中的访问地址按恢复后生效的配置计算
    """

    def __init__(
        self,
        categories: list[str] | None = None,
        session=None,
        username: str | None = None,
        operation_id: str | None = None,
    ):
        self.categories = categories or []
        self.data: dict = {}
        self.session = session
        self.username = username
        self.operation_id = operation_id

    async def __call__(self) -> tuple[bool, str]:
        prepared = self.data or await self.prepare()
        access = prepared.get("restored_access")
        ok, message, self.data = await request_webui_restart(
            "webui.backup-restore",
            access_urls=(access or {}).get("access_urls") or None,
        )
        self.data["restored_access"] = access
        if ok and self.session:
            try:
                await setup_access.mark_applied(self.session)
            except HTTPException as error:
                if error.status_code != 401:
                    raise
        return ok, message

    async def prepare(self) -> dict:
        """在停写前提供静态交接信息，让现有轮询进入重启续查。"""
        if self.operation_id and not self.username:
            from zhenxun.services.migration.state import load

            request = load(self.operation_id) or {}
            self.username = (request.get("setup_account") or {}).get("username")
        self.data = await read_restart_status()
        access = None
        if "configuration" in self.categories:
            access = await asyncio.to_thread(
                _restored_access, await asyncio.to_thread(restore.configuration_preview)
            )
        if self.username:
            access = {**(access or {}), "username": self.username, "password_set": True}
        if access and access.get("access_urls"):
            targets = [
                {"url": url, "scheme": urlsplit(url).scheme}
                for url in access["access_urls"]
            ]
            self.data.update(
                access_urls=access["access_urls"],
                target_access_urls=access["access_urls"],
                access_targets=targets,
                target_access_targets=targets,
                preferred_url=access["access_urls"][0],
            )
        self.data["restored_access"] = access
        return self.data


@router.get("/scan", response_class=JSONResponse, description="导出预览")
async def _() -> Result[dict]:
    return Result.ok(await asyncio.to_thread(backup.scan))


@router.post("/export", response_class=JSONResponse, description="开始导出备份")
async def _(payload: ExportPayload) -> Result[dict]:
    try:
        status = backup.ExportTask.start(
            payload.categories,
            payload.extras,
            payload.password or None,
            excluded_paths=payload.excluded_paths,
        )
    except backup.BackupError as error:
        return Result.fail(str(error), 400)
    return Result.ok(status)


@router.get("/export", response_class=JSONResponse, description="导出任务状态")
async def _() -> Result[dict]:
    return Result.ok(backup.ExportTask.status)


@router.get("/list", response_class=JSONResponse, description="备份列表")
async def _() -> Result[list[dict]]:
    return Result.ok(await asyncio.to_thread(backup.list_backups))


@router.post(
    "/download/{name}", response_class=JSONResponse, description="签发下载凭证"
)
async def _(name: str) -> Result[str]:
    try:
        backup.backup_path(name)
    except backup.BackupError as error:
        return Result.fail(str(error), 404)
    return Result.ok(issue_download_ticket(name))


@file_router.get("/file/{token}/{name}", description="凭下载凭证下载备份包")
async def _(token: str, name: str):
    if not use_download_ticket(token, name):
        return JSONResponse({"detail": "下载链接无效或已过期，请重新下载"}, 403)
    try:
        path = backup.backup_path(name)
    except backup.BackupError as error:
        return JSONResponse({"detail": str(error)}, 404)
    return BackupFileResponse(path, filename=path.name, media_type="application/zip")


@setup_router.post(
    "/upload", response_class=JSONResponse, description="首次部署开始分片上传备份包"
)
@router.post("/upload", response_class=JSONResponse, description="开始分片上传备份包")
async def _(payload: UploadPayload) -> Result[dict]:
    try:
        upload_id = await asyncio.to_thread(
            backup.ChunkUpload.start, payload.name, payload.size
        )
    except backup.BackupError as error:
        return Result.fail(str(error), 400)
    return Result.ok({"id": upload_id, "chunk_size": backup.ChunkUpload.CHUNK_SIZE})


@setup_router.get(
    "/upload/{upload_id}", response_class=JSONResponse, description="首次部署上传进度"
)
@router.get("/upload/{upload_id}", response_class=JSONResponse, description="上传进度")
async def _(upload_id: str) -> Result[int]:
    try:
        return Result.ok(await asyncio.to_thread(backup.ChunkUpload.offset, upload_id))
    except backup.BackupError as error:
        return Result.fail(str(error), 404)


@setup_router.put(
    "/upload/{upload_id}", response_class=JSONResponse, description="首次部署上传分片"
)
@router.put("/upload/{upload_id}", response_class=JSONResponse, description="上传分片")
async def _(upload_id: str, offset: int, request: Request) -> Result[int]:
    limit = backup.ChunkUpload.CHUNK_LIMIT
    if int(request.headers.get("content-length") or 0) > limit:
        return Result.fail("分片过大", 413)
    chunk = bytearray()
    async for data in request.stream():
        chunk += data
        if len(chunk) > limit:
            return Result.fail("分片过大", 413)
    try:
        received = await asyncio.to_thread(
            backup.ChunkUpload.write, upload_id, offset, bytes(chunk)
        )
    except backup.UploadOffsetError as error:
        return Result.fail(str(error), 409, {"offset": error.offset})
    except backup.BackupError as error:
        return Result.fail(str(error), 400)
    return Result.ok(received)


@setup_router.post(
    "/upload/{upload_id}/finish",
    response_class=JSONResponse,
    description="首次部署完成分片上传",
)
@router.post(
    "/upload/{upload_id}/finish",
    response_class=JSONResponse,
    description="完成分片上传",
)
async def _(upload_id: str) -> Result[str]:
    try:
        path = await asyncio.to_thread(backup.ChunkUpload.finish, upload_id)
    except backup.BackupError as error:
        return Result.fail(str(error), 400)
    return Result.ok(path.name)


@setup_router.delete(
    "/upload/{upload_id}", response_class=JSONResponse, description="首次部署取消上传"
)
@router.delete(
    "/upload/{upload_id}", response_class=JSONResponse, description="取消上传"
)
async def _(upload_id: str) -> Result:
    try:
        await asyncio.to_thread(backup.ChunkUpload.cancel, upload_id)
    except backup.BackupError as error:
        return Result.fail(str(error), 404)
    return Result.ok()


@setup_router.post(
    "/inspect", response_class=JSONResponse, description="首次部署读取备份包摘要"
)
@router.post("/inspect", response_class=JSONResponse, description="读取备份包摘要")
async def _(payload: InspectPayload) -> Result[dict]:
    try:
        path = backup.backup_path(payload.name)
        summary = await asyncio.to_thread(
            restore.inspect, path, payload.password or None
        )
    except backup.BackupError as error:
        return Result.fail(str(error), 400)
    summary["restored_access"] = await asyncio.to_thread(
        _restored_access, summary.pop("configuration_preview", None)
    )
    return Result.ok(summary)


class SupplementPayload(BaseModel):
    parent: str
    operation_id: str
    indices: list[StrictInt] = Field(min_length=1)
    password: str | None = Field(default=None, repr=False)


@router.post(
    "/supplement", response_class=JSONResponse, description="仅补充上次未恢复的项目"
)
async def _(payload: SupplementPayload) -> Result[dict]:
    try:
        status = await restore.request_supplement(
            payload.parent,
            payload.operation_id,
            payload.indices,
            payload.password or None,
            _Restart(),
        )
    except (backup.BackupError, RuntimeError, OSError) as error:
        return Result.fail(str(error), 400)
    return Result.ok({"restore": status})


@router.post("/restore", response_class=JSONResponse, description="从备份包恢复")
async def _(payload: RestorePayload) -> Result[dict]:
    restart = _Restart(payload.categories)
    try:
        if payload.retry:
            current = restore.status(payload.operation_id)
            status = await restore.retry_preparation(
                str(payload.operation_id or ""),
                password=payload.password,
                confirmation=payload.confirmation_digest,
                restart=_Restart(
                    current.get("categories"), operation_id=payload.operation_id
                ),
                inputs=payload.model_dump(exclude_unset=True),
            )
            return Result.ok({"restore": status}, "已续接原准备任务")
        status = await restore.request_restore(
            backup.backup_path(payload.name),
            payload.password or None,
            payload.categories,
            payload.skip_failed,
            restart,
            operation_id=payload.operation_id,
            batch_preflight=payload.batch_preflight,
            restore_mode=payload.restore_mode,
            backup_before_replace=payload.backup_before_replace,
            included_tables=payload.included_tables,
            source_binding=payload.source_binding,
        )
    except (backup.BackupError, RuntimeError, OSError) as error:
        return Result.fail(str(error), 400)
    return Result.ok(
        {**restart.data, "restore": status},
        "任务已接受，在线准备通过后自动短暂停机切换",
    )


@setup_router.post(
    "/restore", response_class=JSONResponse, description="首次部署从备份包恢复"
)
async def _(
    payload: SetupRestorePayload,
    session: Annotated[SetupSession, Depends(require_setup_token)],
) -> Result[dict]:
    if payload.retry:
        try:
            current = restore.status(payload.operation_id)
            inputs = payload.model_dump(exclude_unset=True)
            if "database" in inputs:
                if payload.database is None:
                    return Result.fail("migration_operation_input_changed", 400)
                inputs["db_url"] = build_database_url(payload.database)
            status = await restore.retry_preparation(
                str(payload.operation_id or ""),
                password=payload.password,
                confirmation=payload.confirmation_digest,
                restart=_Restart(
                    current.get("categories"),
                    session,
                    operation_id=payload.operation_id,
                ),
                inputs=inputs,
            )
            return Result.ok({"restore": status}, "已续接原准备任务")
        except (RuntimeError, OSError) as error:
            return Result.fail(str(error), 400)
    if payload.database is None:
        return Result.fail("首次部署恢复必须选择目标数据库", 400)
    try:
        path = backup.backup_path(payload.name)
        summary = await asyncio.to_thread(
            restore.inspect, path, payload.password or None
        )
        from zhenxun.configs.config import Config

        has_local_account = bool(
            Config.get_config("web-ui", "username")
            and Config.get_config("web-ui", "password")
        )
        preview = summary.get("configuration_preview") or {}
        has_source_account = "configuration" in payload.categories and bool(
            preview.get("username") and preview.get("password_set")
        )
        if payload.setup_account is None and not (
            has_local_account or has_source_account
        ):
            return Result.fail(
                "请设置目标端管理员账号和密码，或选择包含有效管理员的配置恢复", 400
            )
        restart = _Restart(
            payload.categories,
            session,
            payload.setup_account.username
            if payload.setup_account is not None
            else None,
        )
        status = await restore.request_restore(
            path,
            payload.password or None,
            payload.categories,
            payload.skip_failed,
            restart,
            db_url=build_database_url(payload.database),
            operation_id=payload.operation_id,
            batch_preflight=payload.batch_preflight,
            restore_mode=payload.restore_mode,
            backup_before_replace=payload.backup_before_replace,
            included_tables=payload.included_tables,
            source_binding=payload.source_binding,
            setup_account=payload.setup_account.model_dump()
            if payload.setup_account is not None
            else None,
        )
    except (backup.BackupError, RuntimeError, ValueError, OSError) as error:
        return Result.fail(str(error), 400)
    return Result.ok(
        {**restart.data, "restore": status},
        "任务已接受，在线准备通过后自动短暂停机切换",
    )


@router.post("/switch", response_class=JSONResponse, description="切换到新数据库")
async def _(payload: SwitchPayload) -> Result[dict]:
    restart = _Restart()
    try:
        status = await restore.request_switch(
            build_database_url(payload), restart, operation_id=payload.operation_id
        )
    except (RuntimeError, OSError) as error:
        return Result.fail(str(error), 400)
    return Result.ok(
        {**restart.data, "restore": status}, "任务已接受，预检通过后自动短暂停机切换"
    )


@setup_router.get(
    "/restore", response_class=JSONResponse, description="首次部署上次恢复的状态"
)
@router.get("/restore", response_class=JSONResponse, description="恢复状态")
async def _(operation_id: str | None = None) -> Result[dict]:
    return Result.ok(restore.status(operation_id))


class RecoveryConfirmation(BaseModel):
    operation_id: str
    revision: StrictInt
    digest: str
    archive_config: Literal[True]


@router.get("/recovery", description="只读核验中断的迁移回滚")
async def review_recovery() -> Result[dict]:
    try:
        return Result.ok(await asyncio.to_thread(restore.review_recovery))
    except restore.RestoreError as error:
        return Result.fail(str(error), 409, details=error.details)


@router.post("/recovery", description="确认另存冲突配置并在停机后继续回滚")
async def confirm_recovery(payload: RecoveryConfirmation) -> Result[dict]:
    try:
        await restore.request_recovery(
            payload.operation_id, payload.revision, payload.digest
        )
    except restore.RestoreError as error:
        return Result.fail(str(error), 409, details=error.details)
    return Result.ok({"restore": restore.status()}, "已提交，等待停机核验")


@setup_router.delete("/restore", response_class=JSONResponse)
@router.delete("/restore", response_class=JSONResponse, description="清除恢复记录")
async def _(operation_id: str | None = None) -> Result:
    try:
        if operation_id:
            from zhenxun.services.migration.state import request_cancellation

            request_cancellation(operation_id)
            await restore.cancel_preparation(operation_id)
        else:
            restore.dismiss()
    except (RuntimeError, OSError) as error:
        return Result.fail(str(error), 400)
    return Result.ok()


@router.delete("/{name}", response_class=JSONResponse, description="删除备份包")
async def _(name: str) -> Result:
    try:
        backup.backup_path(name).unlink()
    except backup.BackupError as error:
        return Result.fail(str(error), 404)
    return Result.ok()
