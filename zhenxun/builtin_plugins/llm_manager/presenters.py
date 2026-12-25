import math
import time
from typing import Any

from zhenxun import ui
from zhenxun.services.ai.core.models import REASONING_LEVELS, ModelModality
from zhenxun.services.ai.llm.client import Route
from zhenxun.utils.secret_mask import mask_text

_TASKS = {
    "chat": "聊天",
    "embedding": "向量",
    "rerank": "重排",
    "tts": "朗读",
    "stt": "听写",
    "image": "画图",
}
"""模型任务的中文名称"""


def _token_scale(value: int) -> dict[str, Any]:
    """token 数量的简写和在刻度条上的位置，刻度从 4K 到 2M 按倍数均分

    参数:
        value: token 数量

    返回:
        dict[str, Any]: 数量、简写与 0 到 1 的位置
    """
    if value >= 1_000_000:
        text = f"{value / 1_000_000:.1f}".removesuffix(".0") + "M"
    elif value >= 1000:
        unit = 1000 if value % 1000 == 0 or value % 1024 else 1024
        text = f"{round(value / unit)}K"
    else:
        text = str(value)
    ratio = math.log(value / 4000) / math.log(500)
    return {"value": value, "text": text, "ratio": min(max(ratio, 0), 1)}


def _format_seconds(seconds: int) -> str:
    """将秒数格式化为最多两级单位的时长"""
    minutes, seconds = divmod(max(seconds, 0), 60)
    hours, minutes = divmod(minutes, 60)
    units = [(hours, "小时"), (minutes, "分"), (seconds, "秒")]
    while len(units) > 1 and not units[0][0]:
        units.pop(0)
    head, *rest = units[:2]
    return " ".join(
        f"{value} {unit}" for value, unit in (head, *(u for u in rest if u[0]))
    )


async def _render(page: str, data: dict[str, Any]) -> list[bytes]:
    """渲染内置页面

    参数:
        page: 页面名称
        data: 模板数据

    返回:
        list[bytes]: 页面图片
    """
    return await ui.render_pages(
        f"pages/builtin/{page}",
        data=data,
        is_page=True,
        clip_selector=".wrapper",
        clip_padding=0,
        disable_animations=True,
    )


class Presenters:
    """格式化LLM管理插件的输出 (图片格式)"""

    @staticmethod
    async def format_model_list_as_image(
        models: list[dict[str, Any]], show_all: bool
    ) -> list[bytes]:
        """将模型列表按服务商画成机架图

        参数:
            models: 模型列表
            show_all: 是否包含停用的模型

        返回:
            list[bytes]: 模型列表图片
        """
        providers: dict[str, dict[str, Any]] = {}
        for model in models:
            provider = providers.setdefault(
                model["provider_name"],
                {"name": model["provider_name"], "protocols": [], "models": []},
            )
            protocol = model.get("protocol")
            if protocol and protocol not in provider["protocols"]:
                provider["protocols"].append(protocol)
            provider["models"].append(
                {
                    "name": model["model_name"],
                    "on": model.get("is_available", True),
                    "embed": model.get("is_embedding_model", False),
                }
            )
        items = [item for p in providers.values() for item in p["models"]]
        return await _render(
            "llm_models",
            {
                "providers": list(providers.values()),
                "show_all": show_all,
                "total": len(items),
                "usable": sum(item["on"] for item in items),
                "embed": sum(item["embed"] for item in items),
            },
        )

    @staticmethod
    async def format_model_details_as_image(details: dict[str, Any]) -> list[bytes]:
        """将模型详情画成角色卡，地址里的账号口令不展示

        参数:
            details: 服务商、模型与能力档案

        返回:
            list[bytes]: 模型详情图片
        """
        provider, model = details["provider"], details["model"]
        profile = details["profile"]
        route = Route(provider, model, profile)
        inputs = profile.input_modalities
        levels = profile.reasoning_levels
        skills = [
            ("看图", "picture", "#a3dbf5", ModelModality.IMAGE in inputs),
            ("看视频", "pad", "#ffb0c6", ModelModality.VIDEO in inputs),
            ("听声音", "bell", "#ffd975", ModelModality.AUDIO in inputs),
            ("读文件", "book", "#9fe3c9", ModelModality.FILE in inputs),
            ("用工具", "wrench", "#cbbcf8", profile.tools),
            ("会思考", "cloud", "#ffc9a3", bool(levels or profile.reasoning_off)),
        ]
        output = profile.max_output_tokens
        return await _render(
            "llm_model",
            {
                "name": model.name,
                "provider": provider.name,
                "enabled": model.enabled,
                "tasks": [_TASKS.get(task, task) for task in sorted(profile.tasks)],
                "skills": skills if "chat" in profile.tasks else [],
                "context": _token_scale(profile.context_window),
                "output": _token_scale(output) if output else None,
                "marks": [_token_scale(v) for v in (8000, 32000, 128000, 1000000)],
                "levels": [
                    {
                        "text": level,
                        "on": profile.reasoning_off
                        if level == "none"
                        else level in levels,
                    }
                    for level in REASONING_LEVELS
                ],
                "temperature": route.generation_config(None).common.temperature,
                "route": [
                    ("预设", provider.preset or "自定义"),
                    ("协议", route.protocol),
                    ("地址", mask_text(route.base_url or "") or "没有填写"),
                ],
            },
        )

    @staticmethod
    async def format_key_status_as_image(
        provider_name: str, sorted_stats: list[dict[str, Any]]
    ) -> list[bytes]:
        """将已排序的 API Key 状态画成钥匙牌

        参数:
            provider_name: 服务商名称
            sorted_stats: 每个密钥的状态

        返回:
            list[bytes]: 密钥状态图片
        """
        keys = []
        for info in sorted_stats:
            status = info.get("status", "healthy")
            ok, fail = info.get("successes", 0), info.get("failures", 0)
            total = ok + fail
            error = info.get("last_error") or ""
            if status == "cooldown":
                left = int(info.get("cooldown_until", 0) - time.time())
                advice = (
                    f"冷却中，还要等 {_format_seconds(left)}"
                    if left > 0
                    else "冷却结束，下次调用会再试"
                )
            elif status == "invalid":
                advice = "检查余额或者换一把"
            else:
                advice = "上次出错" if error else ""
            if status == "healthy" and not total:
                status = "unused"
            keys.append(
                {
                    "id": info["key_id"],
                    "status": status,
                    "ok": ok,
                    "fail": fail,
                    "rate": ok * 100 // total if total else None,
                    "advice": advice,
                    "error": mask_text(error),
                }
            )
        return await _render(
            "llm_keys",
            {
                "provider": provider_name,
                "usable": sum(k["status"] in ("healthy", "unused") for k in keys),
                "keys": keys,
            },
        )

    @staticmethod
    async def format_mcp_list_as_image(mcp_list: list[dict[str, Any]]) -> list[bytes]:
        """将 MCP 服务画成插座板，地址和启动参数里的密钥不展示

        参数:
            mcp_list: MCP 服务列表

        返回:
            list[bytes]: MCP 服务图片
        """
        return await _render(
            "llm_mcp",
            {
                "servers": [
                    {**mcp, "target": mask_text(mcp["target"])} for mcp in mcp_list
                ],
                "on": sum(mcp["enabled"] for mcp in mcp_list),
            },
        )
