"""外置插件的声明式管理页。只发现本进程已加载的插件，不挂载第三方路由。"""

import asyncio
import hashlib
import inspect
import json
import re
import secrets
from typing import Any

from fastapi import APIRouter, HTTPException, Request, Response
import nonebot

from zhenxun.models.plugin_info import PluginInfo
from zhenxun.services.log import logger
from zhenxun.services.plugin_host import plugin_host
from zhenxun.services.startup import startup_coordinator
from zhenxun.utils.enum import BlockType

from ..base_model import Result
from ..security import decode_access_token_status
from ..utils import authentication

router = APIRouter(prefix="/extensions/v1", dependencies=[authentication()])
_KEY = re.compile(r"(?!constructor\Z)[a-z][a-z0-9_]{0,47}")
_SALT = secrets.token_bytes(32)
_MAX_BODY = 16 * 1024


def _digest(value: str) -> str:
    return hashlib.blake2s(value.encode(), key=_SALT, digest_size=16).hexdigest()


def _available(plugin) -> bool:
    path = plugin.module_name
    return (
        not plugin_host.is_parked(path)
        and path not in plugin_host.stopped
        and nonebot.get_plugin(plugin.id_) is plugin
    )


async def _pages():
    """按模块路径匹配运行中插件和数据库记录；同名、卸载、无效声明不开放。"""
    if not startup_coordinator.runtime_ready:
        raise HTTPException(409, "extension_runtime_pending")
    plugins = {}
    for plugin in nonebot.get_loaded_plugins():
        if plugin.parent_plugin or not _KEY.fullmatch(plugin.name):
            continue
        spec = vars(plugin.module).get("__webui__")
        if (
            not isinstance(spec, dict)
            or type(spec.get("version")) is not int
            or spec["version"] != 1
        ):
            continue
        name = spec.get("name")
        if not isinstance(name, str) or not 1 <= len(name.strip()) <= 28:
            continue
        if not inspect.iscoroutinefunction(spec.get("panel")):
            continue
        if "action" in spec and not inspect.iscoroutinefunction(spec["action"]):
            continue
        selections = spec.get("selections", ())
        if not isinstance(selections, list | tuple) or not all(
            isinstance(key, str) and _KEY.fullmatch(key) for key in selections
        ):
            continue
        plugins[plugin.module_name] = plugin
    if not plugins:
        return {}
    profiles = await PluginInfo.filter(
        module_path__in=list(plugins), load_status=True, is_delete=False
    )
    pages = {}
    for profile in profiles:
        plugin = plugins[profile.module_path]
        key = plugin.name
        if key != profile.module or not _available(plugin):
            continue
        if key in pages:
            pages[key] = None
            continue
        spec = vars(plugin.module)["__webui__"]
        enabled = profile.status or profile.block_type in (
            BlockType.GROUP,
            BlockType.PRIVATE,
        )
        version = _digest(
            f"{plugin.module_name}:{id(plugin.module)}:{id(spec)}:"
            f"{plugin_host.generation}:{profile.policy_revision}:{enabled}"
        )
        pages[key] = (
            {"key": key, "name": spec["name"].strip(), "enabled": enabled},
            plugin,
            spec,
            version,
        )
    return {k: v for k, v in pages.items() if v}


@router.get("/catalog")
async def catalog(response: Response):
    """返回可用入口，不执行插件回调。"""
    response.headers["Cache-Control"] = "no-store"
    pages = await _pages()
    return Result.ok({"v": 1, "pages": [pages[k][0] for k in sorted(pages)]})


async def _invoke(key, kind, params, request, response):
    response.headers["Cache-Control"] = "no-store"
    page = (await _pages()).get(key)
    if not page:
        raise HTTPException(404, "插件页面不可用")
    info, plugin, spec, generation = page
    if kind == "action":
        if not info["enabled"] or kind not in spec:
            raise HTTPException(403, "该页面仅供查看")
        if params.pop("generation", None) != generation:
            raise HTTPException(409, "页面已更新，请刷新后重试")
        selections = spec.get("selections", ())
        for name, value in params.get("fields", {}).items():
            if isinstance(value, list) and name not in selections:
                raise HTTPException(400, "不支持该多选字段")
    claims, _ = decode_access_token_status(request.headers.get("Authorization", ""))
    if not claims:
        raise HTTPException(401, "登录已失效")
    # 回调只接收按插件隔离的会话标识；不转发令牌、请求头、请求对象。
    session = _digest(key + ":" + claims["sid"])
    try:
        result = await asyncio.wait_for(spec[kind](params, session), timeout=45)
        if type(result) is not dict:
            raise TypeError
        if len(json.dumps(result, ensure_ascii=False, allow_nan=False)) > 512 * 1024:
            raise ValueError
    except Exception as exc:
        logger.warning(f"插件页面 {key} {kind} 处理失败：{type(exc).__name__}")
        raise HTTPException(503, "插件暂时无法完成请求，请刷新核对") from None
    if not _available(plugin):
        raise HTTPException(409, "插件已切换，请刷新页面")
    if isinstance(result.get("error"), str):
        return Result.fail(result["error"][:160], 400)
    if kind == "panel":
        icon = spec.get("icon")
        result = {
            **result,
            "v": 1,
            "title": info["name"],
            "generation": generation,
            "icon": icon if isinstance(icon, str) and _KEY.fullmatch(icon) else "plug",
            "enabled": info["enabled"] and "action" in spec,
        }
    return Result.ok(result)


@router.get("/{key}/panel")
async def panel(key: str, request: Request, response: Response):
    """仅转发分页、分区、搜索及有限数量的独立筛选条件。"""
    fields = {"tab", "q", "page", "filter"}
    facets = {
        k for k in request.query_params if k.startswith("by_") and _KEY.fullmatch(k[3:])
    }
    if len(facets) > 6:
        raise HTTPException(400, "筛选条件过多")
    fields.update(facets)
    params = {k: v for k, v in request.query_params.items() if k in fields}
    if any(len(v) > 100 for v in params.values()):
        raise HTTPException(400, "查询条件过长")
    return await _invoke(key, "panel", params, request, response)


@router.post("/{key}/action")
async def action(key: str, request: Request, response: Response):
    """执行当前页面声明的操作，拒绝过期页面及任意回调路径。"""
    if (
        request.headers.get("content-type", "").split(";")[0].strip().lower()
        != "application/json"
    ):
        raise HTTPException(415, "需要 JSON 请求")
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > _MAX_BODY:
            raise HTTPException(413, "请求过大")
        body.extend(chunk)
    try:
        params: dict[str, Any] = json.loads(body)
        if not isinstance(params, dict) or params.keys() - {
            "generation",
            "action",
            "ref",
            "revision",
            "fields",
            "nonce",
        }:
            raise ValueError
        if not _KEY.fullmatch(params["action"]):
            raise ValueError
        values = params.get("fields", {})
        if not isinstance(values, dict):
            raise ValueError
        for k, v in values.items():
            if not _KEY.fullmatch(k):
                raise ValueError
            if type(v) in (str, int, bool):
                continue
            if (
                not isinstance(v, list)
                or not 1 <= len(v) <= 40
                or not all(
                    isinstance(item, str) and 1 <= len(item) <= 128 for item in v
                )
            ):
                raise ValueError
        for name in ("generation", "ref", "revision", "nonce"):
            if name in params and (
                not isinstance(params[name], str) or len(params[name]) > 128
            ):
                raise ValueError
    except (ValueError, TypeError, KeyError, RecursionError):
        raise HTTPException(400, "无效操作") from None
    return await _invoke(key, "action", params, request, response)
