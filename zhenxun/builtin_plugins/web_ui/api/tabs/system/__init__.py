import asyncio
import hashlib
import os
from pathlib import Path
import shutil
import time
from typing import Any, Literal

import aiofiles
from cryptography import x509
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives import serialization
from dotenv import dotenv_values
from fastapi import APIRouter, File, Form, Request, UploadFile
from fastapi.responses import JSONResponse

from zhenxun.configs.environment import environment_file
from zhenxun.configs.path_config import DATA_PATH
from zhenxun.configs.webui_display import DisplayAddress, display_status
from zhenxun.configs.webui_tls import runtime_webui_settings
from zhenxun.services.lifecycle import lifecycle_kernel
from zhenxun.services.startup import startup_coordinator
from zhenxun.utils._build_image import BuildImage
from zhenxun.utils.network import InterfaceSnapshot

from ....base_model import Result
from ....restart_service import (
    network_configuration_status,
    transaction_verification_status,
)
from ....utils import (
    authentication,
    public_startup_status,
    request_authenticated,
    validate_filename,
    validate_path,
)
from ...configure.persistence import _write_transaction
from .configuration import router as configuration_router
from .model import (
    AddFile,
    DeleteFile,
    DirFile,
    LifecycleStatus,
    RenameFile,
    SaveFile,
)
from .restart import router as restart_router
from .update import router as update_router

router = APIRouter(prefix="/system")
router.include_router(configuration_router)
router.include_router(update_router)
router.include_router(restart_router)

TLS_DIR = DATA_PATH / "web_ui" / "tls"
"""WebUI 上传的 HTTPS 证书与私钥目录"""
TLS_MAX_SIZE = 1024 * 1024
TLS_ENV_KEYS = (
    "WEBUI_TLS_CERTFILE",
    "WEBUI_TLS_KEYFILE",
    "QQ_WEBHOOK_TLS_CERTFILE",
    "QQ_WEBHOOK_TLS_KEYFILE",
)


@router.get("/display-address", dependencies=[authentication()])
async def get_display_address() -> Result:
    return Result.ok(await asyncio.to_thread(display_status, runtime_webui_settings()))


@router.post("/display-address", dependencies=[authentication()])
async def save_display_address(payload: DisplayAddress) -> Result:
    settings = runtime_webui_settings()

    def save():
        snapshot = InterfaceSnapshot()
        pref = payload.normalized(settings.host, snapshot)
        status = display_status(settings, pref, snapshot=snapshot)
        _write_transaction([pref.document()])
        return status

    try:
        return Result.ok(await asyncio.to_thread(save))
    except ValueError as error:
        return Result.fail(str(error), code=422)


def _with_http_compat_degradation(value: dict[str, Any]) -> dict[str, Any]:
    from zhenxun.services.webui_http import http_compat_state

    if http_compat_state().get("state") != "degraded":
        return value
    reason = {
        "stage": "management",
        "source_type": "component",
        "source_id": "management:webui-http",
        "display_name": "HTTP兼容入口",
        "code": "http_compat_unavailable",
    }
    reasons = list(value.get("degraded_reasons") or [])
    if not any(
        item.get("source_id") == reason["source_id"]
        and item.get("code") == reason["code"]
        for item in reasons
        if isinstance(item, dict)
    ):
        reasons.append(reason)
    return {
        **value,
        "state": (
            "degraded"
            if value.get("state") in {"runtime_ready", "warmup_ready"}
            else value.get("state")
        ),
        "degraded_reasons": reasons,
    }


@router.get(
    "/startup/status",
    response_model=Result[dict[str, Any]],
    response_class=JSONResponse,
    description="获取worker分级启动状态",
)
async def get_startup_status(request: Request) -> Result[dict[str, Any]]:
    status = _with_http_compat_degradation(
        {**startup_coordinator.snapshot(), **transaction_verification_status()}
    )
    if not request_authenticated(request):
        status = public_startup_status(status)
    return Result.ok(status)


@router.get(
    "/startup/report",
    dependencies=[authentication()],
    response_model=Result[dict[str, Any]],
    response_class=JSONResponse,
    description="获取worker完整启动事务报告",
)
async def get_startup_report() -> Result[dict[str, Any]]:
    return Result.ok(_with_http_compat_degradation(startup_coordinator.report()))


@router.get(
    "/lifecycle/status",
    dependencies=[authentication()],
    response_model=Result[LifecycleStatus],
    response_class=JSONResponse,
    description="获取统一生命周期组件状态",
)
async def get_lifecycle_status() -> Result[LifecycleStatus]:
    from zhenxun.services.plugin_host import plugin_host

    return Result.ok(
        {
            **lifecycle_kernel.status(),
            "plugin_runtime": plugin_host.status(),
            "network": await asyncio.to_thread(network_configuration_status),
        }
    )


IMAGE_TYPE = ["jpg", "jpeg", "png", "gif", "bmp", "webp"]


@router.get(
    "/get_dir_list",
    dependencies=[authentication()],
    response_model=Result[list[DirFile]],
    response_class=JSONResponse,
    description="获取文件列表",
)
async def _(path: str | None = None) -> Result[list[DirFile]]:
    try:
        base_path, error = validate_path(path)
        if error:
            return Result.fail(error)
        if not base_path:
            return Result.fail("无效的路径")
        data_list = []
        for file in os.listdir(base_path):
            file_path = base_path / file
            is_image = any(file.endswith(f".{t}") for t in IMAGE_TYPE)
            data_list.append(
                DirFile(
                    is_file=not file_path.is_dir(),
                    is_image=is_image,
                    name=file,
                    parent=path,
                    size=None if file_path.is_dir() else file_path.stat().st_size,
                    mtime=file_path.stat().st_mtime,
                )
            )
        data_list.sort(key=lambda f: f.name)
        return Result.ok(data_list)
    except Exception as e:
        return Result.fail(f"获取文件列表失败: {e!s}")


@router.post(
    "/delete_file",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="删除文件",
)
async def _(param: DeleteFile) -> Result:
    path, error = validate_path(param.full_path)
    if error:
        return Result.fail(error)
    if not path:
        return Result.fail("无效的路径")
    if not path.exists():
        return Result.warning_("文件不存在...")
    try:
        path.unlink()
        return Result.ok(info="删除成功!")
    except Exception as e:
        return Result.warning_(f"删除失败: {e!s}")


@router.post(
    "/delete_folder",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="删除文件夹",
)
async def _(param: DeleteFile) -> Result:
    path, error = validate_path(param.full_path)
    if error:
        return Result.fail(error)
    if not path:
        return Result.fail("无效的路径")
    if not path.exists() or path.is_file():
        return Result.warning_("文件夹不存在...")
    try:
        shutil.rmtree(path.absolute())
        return Result.ok(info="删除成功!")
    except Exception as e:
        return Result.warning_(f"删除失败: {e!s}")


@router.post(
    "/rename_file",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="重命名文件",
)
async def _(param: RenameFile) -> Result:
    parent_path, error = validate_path(param.parent)
    if error:
        return Result.fail(error)
    if not parent_path:
        return Result.fail("无效的路径")

    if err := validate_filename(param.old_name):
        return Result.fail(err)
    if err := validate_filename(param.name):
        return Result.fail(err)

    root = os.path.realpath(Path())
    path = Path(os.path.realpath(parent_path / param.old_name))
    if not str(path).startswith(root + os.sep):
        return Result.fail("访问路径超出允许范围")
    if not path.exists():
        return Result.warning_("文件不存在...")
    try:
        dest = Path(os.path.realpath(path.parent / param.name))
        if not str(dest).startswith(root + os.sep):
            return Result.fail("目标路径超出允许范围")
        path.rename(dest)
        return Result.ok(info="重命名成功!")
    except Exception as e:
        return Result.warning_(f"重命名失败: {e!s}")


@router.post(
    "/rename_folder",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="重命名文件夹",
)
async def _(param: RenameFile) -> Result:
    parent_path, error = validate_path(param.parent)
    if error:
        return Result.fail(error)
    if not parent_path:
        return Result.fail("无效的路径")

    if err := validate_filename(param.old_name):
        return Result.fail(err)
    if err := validate_filename(param.name):
        return Result.fail(err)

    root = os.path.realpath(Path())
    path = Path(os.path.realpath(parent_path / param.old_name))
    if not str(path).startswith(root + os.sep):
        return Result.fail("访问路径超出允许范围")
    if not path.exists() or path.is_file():
        return Result.warning_("文件夹不存在...")
    try:
        dest = Path(os.path.realpath(path.parent / param.name))
        if not str(dest).startswith(root + os.sep):
            return Result.fail("目标路径超出允许范围")
        shutil.move(path.absolute(), dest)
        return Result.ok(info="重命名成功!")
    except Exception as e:
        return Result.warning_(f"重命名失败: {e!s}")


@router.post(
    "/add_file",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="新建文件",
)
async def _(param: AddFile) -> Result:
    parent_path, error = validate_path(param.parent)
    if error:
        return Result.fail(error)
    if not parent_path:
        return Result.fail("无效的路径")

    if err := validate_filename(param.name):
        return Result.fail(err)

    path = (parent_path / param.name) if param.parent else Path(param.name)
    # 二次确认拼接后路径仍在允许范围内
    resolved, err = validate_path(str(path))
    if err or not resolved:
        return Result.fail(err or "无效的路径")
    path = resolved
    if path.exists():
        return Result.warning_("文件已存在...")
    try:
        path.touch()
        return Result.ok(info="新建文件成功!")
    except Exception as e:
        return Result.warning_(f"新建文件失败: {e!s}")


@router.post(
    "/add_folder",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="新建文件夹",
)
async def _(param: AddFile) -> Result:
    parent_path, error = validate_path(param.parent)
    if error:
        return Result.fail(error)
    if not parent_path:
        return Result.fail("无效的路径")

    if err := validate_filename(param.name):
        return Result.fail(err)

    path = (parent_path / param.name) if param.parent else Path(param.name)
    # 二次确认拼接后路径仍在允许范围内
    resolved, err = validate_path(str(path))
    if err or not resolved:
        return Result.fail(err or "无效的路径")
    path = resolved
    if path.exists():
        return Result.warning_("文件夹已存在...")
    try:
        path.mkdir()
        return Result.ok(info="新建文件夹成功!")
    except Exception as e:
        return Result.warning_(f"新建文件夹失败: {e!s}")


@router.get(
    "/read_file",
    dependencies=[authentication()],
    response_model=Result[str],
    response_class=JSONResponse,
    description="读取文件",
)
async def _(full_path: str) -> Result:
    path, error = validate_path(full_path)
    if error:
        return Result.fail(error)
    if not path:
        return Result.fail("无效的路径")
    if not path.exists():
        return Result.warning_("文件不存在...")
    try:
        text = path.read_text(encoding="utf-8")
        return Result.ok(text)
    except Exception as e:
        return Result.warning_(f"读取文件失败: {e!s}")


@router.post(
    "/save_file",
    dependencies=[authentication()],
    response_model=Result[str],
    response_class=JSONResponse,
    description="保存文件",
)
async def _(param: SaveFile) -> Result[str]:
    path, error = validate_path(param.full_path)
    if error:
        return Result.fail(error)
    if not path:
        return Result.fail("无效的路径")
    try:
        async with aiofiles.open(str(path), "w", encoding="utf-8") as f:
            await f.write(param.content)
        return Result.ok(info="更新成功!")
    except Exception as e:
        return Result.warning_(f"保存文件失败: {e!s}")


@router.get(
    "/get_image",
    dependencies=[authentication()],
    response_model=Result[str],
    response_class=JSONResponse,
    description="读取图片base64",
)
async def _(full_path: str) -> Result[str]:
    path, error = validate_path(full_path)
    if error:
        return Result.fail(error)
    if not path:
        return Result.fail("无效的路径")
    if not path.exists():
        return Result.warning_("文件不存在...")
    try:
        return Result.ok(BuildImage.open(path).pic2bs4())
    except Exception as e:
        return Result.warning_(f"获取图片失败: {e!s}")


def _check_tls_file(kind: str, data: bytes) -> str | None:
    """检查上传的证书或私钥是否为可用的 PEM

    参数:
        kind: cert 为证书，key 为私钥
        data: 文件内容

    返回:
        str | None: 错误信息，可用时为 None
    """
    try:
        if kind == "cert":
            x509.load_pem_x509_certificates(data)
        else:
            serialization.load_pem_private_key(data, password=None)
    except TypeError:
        return "私钥已加密，请上传未加密的 PEM 私钥"
    except (ValueError, UnsupportedAlgorithm):
        name = "证书" if kind == "cert" else "私钥"
        return f"{name}不是有效的 PEM 文件，请选择 PEM 格式（如 Nginx 版本）的{name}"
    return None


def _save_tls_file(kind: str, data: bytes) -> Path:
    """按内容哈希保存证书或私钥，并清理超过一天且未被环境配置引用的旧文件

    参数:
        kind: cert 为证书，key 为私钥
        data: 文件内容

    返回:
        Path: 保存后的绝对路径
    """
    TLS_DIR.mkdir(parents=True, exist_ok=True)
    path = (TLS_DIR / f"{kind}-{hashlib.sha256(data).hexdigest()[:16]}.pem").resolve()
    temp = path.with_suffix(".part")
    temp.write_bytes(data)
    if os.name != "nt":
        temp.chmod(0o600)
    os.replace(temp, path)
    values = dotenv_values(environment_file())
    used = {
        Path(str(values[key])).expanduser().resolve()
        for key in TLS_ENV_KEYS
        if values.get(key)
    }
    expire = time.time() - 24 * 3600
    for old in TLS_DIR.glob("*.pem"):
        old = old.resolve()
        if old != path and old not in used and old.stat().st_mtime < expire:
            old.unlink(missing_ok=True)
    return path


@router.post(
    "/tls/upload",
    dependencies=[authentication()],
    response_model=Result[dict],
    response_class=JSONResponse,
    description="上传 HTTPS 证书或私钥",
)
async def _(
    kind: Literal["cert", "key"] = Form(...), file: UploadFile = File(...)
) -> Result[dict]:
    data = await file.read(TLS_MAX_SIZE + 1)
    if len(data) > TLS_MAX_SIZE:
        return Result.fail("文件超过 1MB，请确认选择的是证书或私钥文件")
    if error := _check_tls_file(kind, data):
        return Result.fail(error)
    path = await asyncio.to_thread(_save_tls_file, kind, data)
    return Result.ok({"path": str(path)}, info="已上传")


@router.get(
    "/ping",
    response_model=Result[str],
    response_class=JSONResponse,
    description="检查服务器状态",
)
async def _() -> Result[str]:
    return Result.ok("pong")
