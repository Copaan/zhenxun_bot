"""模型目录变更时，只联动明确引用；预览和保存使用同一份分析。"""

from __future__ import annotations

from dataclasses import dataclass, field

from fastapi import HTTPException
from tortoise.timezone import now
from tortoise.transactions import in_transaction

from zhenxun.models.ai_chat_group import AIChatGroup
from zhenxun.models.ai_chat_scene import AIChatScene
from zhenxun.models.ai_dsh_binding import AIDshBinding
from zhenxun.models.ai_persona import AIPersona
from zhenxun.services.ai.config.presets import tool_api_host
from zhenxun.services.ai.run.dsh import DshSettings
from zhenxun.services.ai.run.dsh_desktop import DshUnavailable
from zhenxun.services.ai.run.dsh_sdk import SdkClient, sdk_route_id
from zhenxun.services.ai.run.dsh_session import DshBindings

from ._store import ai_get, configuration_error, validate_ai


def _key(value):
    if isinstance(value, str) and "/" in value:
        name, model = value.split("/", 1)
        return f"{name.strip().lower()}/{model.strip()}"
    return value


@dataclass
class References:
    changes: list[str] = field(default_factory=list)
    issues: list[dict] = field(default_factory=list)
    updates: list[tuple] = field(default_factory=list)

    def block(self, path, message):
        self.issues.append(
            {"code": "model_reference_in_use", "path": path, "message": message}
        )

    def replace(self, path, value, mapping):
        target = mapping.get(_key(value), value)
        if not value or value == target:
            return value
        if not target:
            self.block(path, f"{path} 仍引用 {value}，请先改选或清除该引用。")
            return value
        self.changes.append(f"{path}：{value} → {target}")
        return target

    async def apply(self):
        """配置重载后按原值和修订号提交；任一引用已变化则回滚整批。"""
        if not self.updates:
            return
        async with in_transaction() as db:
            for row, values in self.updates:
                if isinstance(row, AIDshBinding):
                    await DshBindings.update(row, using_db=db, extra=values)
                    continue
                if isinstance(row, AIChatScene):
                    query = AIChatScene.filter(id=row.id, revision=row.revision)
                    fields = {"settings": values, "revision": row.revision + 1}
                else:
                    query = type(row).filter(id=row.id, model=row.model)
                    fields = {"model": values}
                    if isinstance(row, AIPersona):
                        fields["updated_at"] = now()
                if not await query.using_db(db).update(**fields):
                    raise HTTPException(
                        409,
                        detail={
                            "message": "引用已变化，已撤销本次修改，请刷新后重试。"
                        },
                    )
        AIChatGroup.clear_cache()
        AIPersona.clear_cache()

    async def database(self, mapping, routes):
        """只看存储的覆盖值，不把人设、群聊或任务的继承值写回场景。"""
        if mapping:
            for table in (AIChatGroup, AIPersona):
                label_key = "group_id" if table is AIChatGroup else "name"
                for row in await table.filter(model__not_isnull=True).only(
                    "id", "model", label_key
                ):
                    label = (
                        f"群聊 {row.group_id}"
                        if table is AIChatGroup
                        else f"人设 {row.name}"
                    )
                    value = self.replace(label, row.model, mapping)
                    if row.model != value:
                        if len(value) > 255:
                            self.block(label, "模型全名超过 255 个字符，请缩短名称。")
                        self.updates.append((row, value))
            for scene in await AIChatScene.all().only(
                "id", "scene_id", "settings", "revision"
            ):
                settings = dict(scene.settings or {})
                for key in ("model", "tts", "stt"):
                    if settings.get(key):
                        settings[key] = self.replace(
                            f"场景 {scene.scene_id} · {key}", settings[key], mapping
                        )
                if settings != (scene.settings or {}):
                    settings["_execution_revision"] = (
                        settings.get("_execution_revision", 0) + 1
                    )
                    self.updates.append((scene, settings))
        if routes:
            for binding in await AIDshBinding.filter(
                transport="sdk", open_key__not_isnull=True
            ).only("id", "run_id", "extra", "revision", "updated_at"):
                extra = binding.extra or {}
                if route := routes.get(extra.get("sdk_route")):
                    if binding.run_id:
                        self.block(
                            "DSH SDK", "相关会话仍有未结算请求，请先在 DSH 设置核对。"
                        )
                    else:
                        self.updates.append((binding, {**extra, "sdk_route": route}))
                        self.changes.append(
                            f"SDK 绑定 #{binding.id}：保留原会话与历史范围"
                        )


def _sdk_source(settings, providers):
    try:
        return SdkClient._select_provider(settings, providers).name
    except DshUnavailable:
        return None


def _sdk_refs(plan, data, before, after, names, mapping):
    raw = ai_get(data.get("ai_chat") or {}, "DSH")
    if not isinstance(raw, dict):
        return
    settings = DshSettings(**raw)
    if settings.transport != "sdk" and not (
        settings.sdk_provider or settings.sdk_model
    ):
        return
    source = settings.sdk_provider or _sdk_source(settings, before.providers)
    if not source:
        return
    name = (
        plan.replace("DSH SDK 服务商", source, names)
        if settings.sdk_provider
        else names.get(source, source)
    )
    if settings.sdk_provider and name != source:
        raw["sdk_provider"] = name
    if settings.sdk_model:
        old = f"{source}/{settings.sdk_model}"
        target = plan.replace("DSH SDK 默认模型", old, mapping)
        if target != old and target.split("/", 1)[1] != settings.sdk_model:
            raw["sdk_model"] = target.split("/", 1)[1]
    if source in names and not names[source] and settings.sdk_provider:
        return
    if not name or (
        _sdk_source(settings, before.providers)
        and _sdk_source(DshSettings(**raw), after.providers) != name
    ):
        plan.block(
            "DSH SDK",
            "原服务商将不可用或自动选择将改变，请先在 DSH 设置明确选择服务商和模型。",
        )


async def plan_references(
    before, candidate, *, old_name=None, new_name=None, models=None, groups=None
):
    """仅当目标消失、停用或显式改名时扫描关联数据。"""
    plan = References()
    ai = candidate["AI"]
    after = validate_ai(ai, strict_references=False)
    providers = {p.name: p for p in after.providers}
    names = {}
    mapping = {}
    routes = {}
    models = models or {}
    groups = groups or {}
    if (
        not groups
        and before.model_groups.keys() == after.model_groups.keys()
        and before.providers == after.providers
    ):
        return plan
    for old in before.providers:
        name = new_name if old.name == old_name else old.name
        new = providers.get(name)
        if not new:
            names[old.name] = None
        elif old.name != name:
            names[old.name] = name
            # SDK 的来源只看服务商和实际 Anthropic 地址。换址不迁移旧来源。
            if (
                old.base_url == new.base_url
                and old.protocol == new.protocol
                and old.headers == new.headers
                and old.api_keys == new.api_keys
            ):
                routes[sdk_route_id(old.name, old.base_url)] = sdk_route_id(
                    name, new.base_url
                )
            else:
                plan.changes.append(
                    "改名同时更改连接或凭据，无法确认同源；下轮按隔离设置处理。"
                )
        elif old.base_url != new.base_url:
            plan.changes.append(f"{name}：接口地址将变更，后续请求可能包含原对话历史。")
        if new == old:
            continue
        available = {m.name: m for m in new.models} if new else {}
        for model in old.models:
            target = (
                models.get(model.name, model.name)
                if old.name == old_name
                else model.name
            )
            saved = f"{old.name}/{model.name}"
            current = available.get(target)
            if not current or (model.enabled and not current.enabled):
                mapping[saved] = None
            else:
                if saved != f"{name}/{target}":
                    mapping[saved] = f"{name}/{target}"
                if (model.base_url or old.base_url) != (
                    current.base_url or new.base_url
                ) and (model.base_url or current.base_url):
                    plan.changes.append(
                        f"{saved}：模型接口地址将变更，请核对历史流向。"
                    )
    removed = before.model_groups.keys() - after.model_groups.keys()
    if (
        not groups.keys() <= removed
        or len(set(groups.values())) != len(groups)
        or any(
            v not in after.model_groups or v in before.model_groups
            for v in groups.values()
        )
    ):
        raise configuration_error(
            "ambiguous_group_rename", "路由组改名不唯一，请分开保存。"
        )
    mapping.update({name: groups.get(name) for name in removed})
    # 服务商匹配不区分大小写；模型名和路由组名仍按原样匹配。
    mapping = {_key(k): v for k, v in mapping.items()}
    defaults = ai_get(ai, "default_models") or {}
    for key, val in defaults.items():
        defaults[key] = plan.replace(f"默认任务 {key}", val, mapping)
    for key, targets in (ai_get(ai, "MODEL_GROUPS") or {}).items():
        for i, val in enumerate(targets):
            targets[i] = plan.replace(f"路由组 {key}", val, mapping)
    summary = (ai_get(ai, "context_settings") or {}).get("llm_summary") or {}
    if val := summary.get("summarization_model"):
        summary["summarization_model"] = plan.replace("上下文总结", val, mapping)
    tools = ai_get(ai, "deepseek_tools") or {}
    if val := tools.get("provider"):
        target = plan.replace("DeepSeek 工具", val, names)
        tools["provider"] = target
        old_provider = next((p for p in before.providers if p.name == val), None)
        if (
            old_provider
            and target in providers
            and tool_api_host(old_provider.base_url) == "api.deepseek.com"
            and tool_api_host(providers[target].base_url) != "api.deepseek.com"
        ):
            plan.block(
                "DeepSeek 工具",
                "新地址不再是官方接口，请先调整 DeepSeek 工具的服务商。",
            )
    elif any(tools.get(k) for k in ("ocr_enabled", "tts_enabled", "asr_enabled")):

        def official(config):
            return {
                p.name
                for p in config.providers
                if p.api_keys and tool_api_host(p.base_url) == "api.deepseek.com"
            }

        remaining = official(after)
        if any(names.get(p, p) not in remaining for p in official(before)):
            plan.block(
                "DeepSeek 工具",
                "自动选择的官方服务商将失效，请先指定服务商或关闭相关工具。",
            )
    _sdk_refs(plan, candidate, before, after, names, mapping)
    await plan.database(mapping, routes)
    return plan
