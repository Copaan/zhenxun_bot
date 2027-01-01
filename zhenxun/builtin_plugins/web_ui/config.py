import sys

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
import nonebot

from zhenxun.services.runtime_mutation import RuntimeMutationBusyError
from zhenxun.services.startup import startup_coordinator

if sys.version_info >= (3, 11):
    from enum import StrEnum
else:
    from strenum import StrEnum


MUTATION_BUSY_MESSAGE = "暂时无法执行此操作。请检查迁移或其他变更的进度，稍后刷新再试。"

PRIVATE_ORIGIN_REGEX = (
    r"^https?://(?:localhost|127(?:\.\d{1,3}){3}|10(?:\.\d{1,3}){3}|"
    r"192\.168(?:\.\d{1,3}){2}|172\.(?:1[6-9]|2\d|3[01])"
    r"(?:\.\d{1,3}){2}|\[::1\])(?::\d{1,5})?$"
)


def install_cors_middleware(app: FastAPI | None = None) -> bool:
    """Install the WebUI CORS boundary before the ASGI application starts."""
    target = app or nonebot.get_app()
    if any(item.cls is CORSMiddleware for item in target.user_middleware):
        return True
    if target.middleware_stack is not None:
        return False
    target.add_middleware(
        CORSMiddleware,
        allow_origin_regex=PRIVATE_ORIGIN_REGEX,
        allow_credentials=True,
        allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type"],
    )
    if not getattr(target.state, "zhenxun_startup_guard", False):

        @target.middleware("http")
        async def startup_mutation_guard(request: Request, call_next):
            path = request.url.path
            if (
                not startup_coordinator.runtime_ready
                and path.startswith("/zhenxun/api/main/")
                and request.method == "GET"
            ):
                from zhenxun.services.db_context import database_ready

                from .utils import request_authenticated

                if not database_ready() and request_authenticated(request):
                    return JSONResponse(
                        content={
                            "suc": False,
                            "code": 503,
                            "info": "数据库尚未就绪，暂时无法读取统计。",
                            "data": None,
                        }
                    )
            recovery_prefixes = (
                "/zhenxun/api/auth",
                "/zhenxun/api/configure",
                "/zhenxun/api/system/restart",
                "/zhenxun/api/system/update",
            )
            cancel_restore = (
                request.method == "DELETE"
                and path == "/zhenxun/api/backup/restore"
                and bool(request.query_params.get("operation_id"))
            )
            if (
                request.method in {"POST", "PUT", "PATCH", "DELETE"}
                and path.startswith("/zhenxun/api/")
                and not path.startswith(recovery_prefixes)
                and not cancel_restore
                and not (
                    request.method == "POST"
                    and path in {"/zhenxun/api/login", "/zhenxun/api/backup/recovery"}
                )
                and not startup_coordinator.runtime_ready
            ):
                snapshot = startup_coordinator.snapshot()
                runtime = (snapshot.get("stages") or {}).get("runtime") or {}
                recovering = runtime.get("error_code") == "migration_recovery_required"
                return JSONResponse(
                    status_code=409,
                    content={
                        "code": 409,
                        "message": "startup_in_progress",
                        "info": (
                            "迁移回滚尚未完成，请先到「备份与迁移」检查中断任务。"
                            if recovering
                            else "启动尚未完成，暂不能执行此操作，请稍后重试。"
                        ),
                        "suc": False,
                        "data": {
                            "state": snapshot["state"],
                            "operating_mode": snapshot.get("operating_mode"),
                            "current_operation": snapshot.get("current_operation"),
                            "load_plan": snapshot.get("load_plan"),
                        },
                    },
                )
            try:
                return await call_next(request)
            except RuntimeMutationBusyError:
                if not path.startswith("/zhenxun/api/"):
                    raise
                return JSONResponse(
                    status_code=409,
                    content={
                        "suc": False,
                        "code": 409,
                        "info": MUTATION_BUSY_MESSAGE,
                        "detail": MUTATION_BUSY_MESSAGE,
                    },
                )

        target.state.zhenxun_startup_guard = True
    return True


AVA_URL = "http://q1.qlogo.cn/g?b=qq&nk={}&s=160"

GROUP_AVA_URL = "http://p.qlogo.cn/gh/{}/{}/640/"


class QueryDateType(StrEnum):
    """
    查询日期类型
    """

    DAY = "day"
    """日"""
    WEEK = "week"
    """周"""
    MONTH = "month"
    """月"""
    YEAR = "year"
    """年"""
