"""确定性的聊天控制入口，不通过模型解释或执行管理命令。"""

from datetime import date
import hashlib
import json
import re
import time

from tortoise.functions import Sum

from zhenxun.models.ai_chat_conversation import AIChatConversation
from zhenxun.models.ai_chat_group import AIChatGroup
from zhenxun.models.ai_persona import AIPersona
from zhenxun.services.ai.run.commands import (
    ALIASES,
    COMMANDS,
    SUBCOMMANDS,
    command_text,
)
from zhenxun.services.ai.run.context import NoneBotDeps, RunContext
from zhenxun.services.ai.utils.runtime import PermissionUtils

from ._agent import bind_source
from ._data_source import AIChatManager
from ._sessions import Conversations


class CommandDenied(ValueError):
    """权限不足；群聊中未 @ Bot 的控制命令被拒绝时不回复"""


def _runner_label(runner: str) -> str:
    """将执行器标识转为易读中文名称。"""
    if runner != "dsh":
        return "内置 Agent"
    from ._runner import dsh_settings

    return "DSH 独立 SDK" if dsh_settings().transport == "sdk" else "DSH 桌面端"


async def command_help(
    context: RunContext,
    runner: str,
    section: str = "",
    *,
    scope: str = "",
    personal: bool = False,
) -> str:
    """按当前身份、场景和执行器展示简洁直观的命令帮助。"""
    admin = await PermissionUtils.check_superuser(context)
    group = context.get_group_id()
    history = admin or not group
    reset = history or await PermissionUtils.check_admin_level(context, 1)
    allowed = {
        "all": True,
        "admin": admin,
        "super_group": admin and bool(group),
        "reset": reset,
        "history": history,
        "dsh": admin and runner == "dsh",
    }
    usages = {
        name: [usage, desc]
        for rows in COMMANDS.values()
        for name, usage, desc, perm, _ in rows
        if allowed[perm]
    }
    if not reset and "memory" in usages:
        usages["memory"] = [
            "/ai memory list|search <词>|add <内容>",
            "查看、检索或添加长期记忆",
        ]
    if runner == "dsh":
        from ._runner import dsh_settings

        sdk = dsh_settings().transport == "sdk"
        can_edit_model = sdk and (personal or not group)
        overrides = {
            "reset": [
                "/reset",
                "清空当前对话并解除 DSH 远端绑定（远端历史与长期记忆保留）",
            ],
            "provider": [
                "/provider tts|stt [编号或名称|default] · /provider --inherit",
                "切换语音服务商或清理本地覆盖",
            ],
            "model": [
                "/model tts|stt [编号|名称|default]",
                "切换语音模型（查看或修改 SDK 会话模型请用 /ai dsh model）"
                if can_edit_model
                else "切换语音模型（查看 DSH 远端会话模型请用 /ai dsh model）",
            ],
            "memory": [
                "/ai memory list|search <词>|add <内容>"
                + ("|del <ID>" if reset else ""),
                "管理本地长期记忆",
            ],
        }
        for key, value in overrides.items():
            if key in usages:
                usages[key] = value
        if "dsh" in usages:
            if personal:
                usages["dsh"] = [
                    "/ai dsh status|ls|switch|model [值]|thinking [值]|mode"
                    if sdk
                    else "/ai dsh status|ls|switch|model|thinking|mode",
                    (
                        "查看状态、接入已有远端 Agent 会话，"
                        "或调整空闲 SDK 会话的模型与思考等级"
                    )
                    if sdk
                    else "查看状态、接入已有远端 Agent 会话，或查看当前桌面会话参数",
                ]
            elif group:
                usages["dsh"] = [
                    "/ai dsh status|model|thinking|mode",
                    "查看 DSH 状态或当前群远端会话参数（只读）",
                ]
            elif sdk:
                usages["dsh"] = [
                    "/ai dsh status|model [值]|thinking [值]|mode",
                    "查看 DSH 状态，或查看/修改空闲 SDK 会话的模型与思考等级",
                ]
            else:
                usages["dsh"] = [
                    "/ai dsh status|model|thinking|mode",
                    "查看 DSH 状态或当前桌面会话参数（只读）",
                ]
    for name in ALIASES & usages.keys():
        if command_text("/" + name) is None:
            usages[name][0] = usages[name][0].replace("/" + name, "/ai " + name)
    groups = [
        name for name, rows in COMMANDS.items() if any(k in usages for k, *_ in rows)
    ]
    guide = "/ai help " + " | ".join(groups)
    if section:
        if section not in groups:
            return f"没有「{section}」分组。可用：{guide}"
        lines = [
            f"{usages[k][0]} - {usages[k][1]}"
            for k, *_ in COMMANDS[section]
            if k in usages
        ]
        return f"【{section}命令】\n" + "\n".join(lines)
    common_order = (
        "new",
        "reset",
        "ls",
        "switch",
        "stop",
        "sid",
        "persona",
        "model",
        "agent",
    )
    featured = [
        f"{usages[k][0]} - {usages[k][1]}" for k in common_order if k in usages
    ][:8]
    tail = [
        f"分组帮助：{guide}",
        f"当前执行器：{_runner_label(runner)}" + (f"（{scope}）" if scope else ""),
    ]
    return "【AI 常用命令】\n" + "\n".join(featured) + "\n\n" + "\n".join(tail)


_lists: dict[tuple, tuple[float, str, list[str]]] = {}


def select_number(key: tuple, items: list[tuple[str, str]], value: str | None):
    """编号只在同一主体读过且内容未变化的列表中有效。"""
    fingerprint = hashlib.sha256(
        json.dumps(items, ensure_ascii=False).encode()
    ).hexdigest()
    now = time.monotonic()
    for old, entry in list(_lists.items()):
        if entry[0] < now - 300:
            _lists.pop(old, None)
    if value is None:
        if len(_lists) >= 512:
            _lists.pop(next(iter(_lists)))
        _lists[key] = (now, fingerprint, [i[0] for i in items])
        return (
            "\n".join(
                f"{i}. {label} [{ident}]" for i, (ident, label) in enumerate(items, 1)
            )
            or "暂无项目。"
        )
    if value.isdigit():
        cached = _lists.get(key)
        if (
            not cached
            or cached[1] != fingerprint
            or not 1 <= int(value) <= len(cached[2])
        ):
            raise ValueError("列表已变化或编号失效，请先重新读取列表。")
        return cached[2][int(value) - 1]
    matches = [
        ident
        for ident, label in items
        if value in {ident, label, label.removesuffix("（当前）")}
    ]
    if len(matches) != 1:
        raise ValueError("没有唯一匹配项，请先读取列表并使用完整 ID。")
    return matches[0]


async def conversation_pairs(
    scene: str, current: str | None, archived: bool
) -> list[tuple[str, str]]:
    """场景内的本地对话列表，新建的在前

    参数:
        scene: 场景标识
        current: 当前对话 ID
        archived: 是否列出已归档对话

    返回:
        list[tuple[str, str]]: 对话 ID 与名称，当前对话带标记
    """
    items = await AIChatConversation.filter(scene_id=scene, archived=archived).order_by(
        "-id"
    )
    return [
        (i.session_id, i.name + ("（当前）" if i.session_id == current else ""))
        for i in items
    ]


async def require_admin(context: RunContext) -> None:
    if not await PermissionUtils.check_superuser(context):
        raise CommandDenied("此管理操作仅限真寻超级用户。")


async def require_scene(context: RunContext, *, reset: bool = False) -> None:
    if context.get_group_id() and not (
        await PermissionUtils.check_superuser(context)
        or (reset and await PermissionUtils.check_admin_level(context, 1))
    ):
        raise CommandDenied(
            "群对话由全群共享，此操作需要" + ("群管理员或超管。" if reset else "超管。")
        )


def native_model_status(settings, binding: dict | None, *, show_route=False) -> str:
    """分别展示本次映射确认过的原生模型和 SDK 新会话默认设置。"""
    selected = (binding or {}).get("model")
    if settings.transport == "sdk" and isinstance(selected, dict):
        # SDK 内部的 provider 是协议标识，不是实际请求线路。
        selected = selected.get("model")
    elif isinstance(selected, dict):
        selected = (
            "/".join(str(selected[k]) for k in ("provider", "model") if selected.get(k))
            if selected.get("model")
            else None
        )
    text = f"当前原生会话模型（上次确认）：{selected or '尚未确认'}"
    if settings.transport == "sdk":
        if show_route and binding and binding.get("sdk_route"):
            from zhenxun.services.ai.run.dsh_sdk import sdk_route_provider

            provider = sdk_route_provider(binding["sdk_route"])
            if binding.get("sdk_route_submitted") or binding.get("accepted_input"):
                label = "上次提交线路"
            elif binding.get("inherited"):
                label = "接入绑定线路"
            else:
                label = "会话绑定线路"
            text += f"\n{label}：{provider or '无法匹配当前配置'}"
        default = settings.sdk_model or "取所选服务商首个启用的模型"
        text += f"\nSDK 新会话默认模型：{default}（不影响已有会话）。"
    return text


async def stop_runs(owns, receipt, run_id: str = "") -> tuple[list[bool], list[dict]]:
    """停止归属发起人的本地运行，以及只剩原生在途收据的前台请求

    参数:
        owns: 判断本地运行上下文是否归属发起人
        receipt: 判断原生绑定和运行记录（可能为空）是否归属发起人
        run_id: 指定运行id，为空时停止全部归属运行

    返回:
        tuple[list[bool], list[dict]]: 本地运行是否收尾完成、原生前台停止结果

    异常:
        PermissionError: 指定的运行不属于发起人
    """
    from zhenxun.models.ai_agent_run import AIAgentRun
    from zhenxun.services.ai.run.dsh_control import DshControl
    from zhenxun.services.ai.run.dsh_session import DshBindings
    from zhenxun.services.ai.run.session import session_manager

    from ._runner import dsh_settings

    if run_id in session_manager.runs and not owns(session_manager.runs[run_id][0]):
        raise PermissionError("不能停止不属于当前入口的运行。")
    captured = [
        (ident, active)
        for ident, (active, task) in list(session_manager.runs.items())
        if (not run_id or ident == run_id) and task and not task.done() and owns(active)
    ]
    completed = [await session_manager.stop(ident) for ident, _ in captured]
    results = [
        {
            "state": active.run.operations.get("dsh", {}).get(
                "stop",
                "not_submitted" if active.run.phase == "queued" else "unknown",
            )
        }
        for _, active in captured
        if active.state.get("_dsh_binding")
    ]
    settings = dsh_settings()
    captured_ids = {ident for ident, _ in captured}
    for item in await DshBindings.active(settings.transport, running=True):
        flight = item["inflight"].get("run_id")
        if flight in captured_ids or (run_id and flight != run_id):
            continue
        row = await AIAgentRun.get_or_none(run_id=flight)
        if receipt(item, row):
            results.append(await DshControl.stop_owned(settings, dict(item), flight))
    return completed, results


async def stop(context: RunContext, run_id: str = "") -> str:
    """按发起人和入口停止运行；指定运行时不误停后来的请求。"""
    caller = context.run.caller
    entry = context.state.get("_entry_scene")
    superuser = await PermissionUtils.check_superuser(context)

    def owns(active) -> bool:
        other = active.run.caller
        return bool(
            other
            and other.source == "qq"
            and (other.platform, other.bot_id, other.group_id)
            == (caller.platform, caller.bot_id, caller.group_id)
            and other.user_id == caller.user_id
            and (
                caller.platform != "qq_api" or active.state.get("_entry_scene") == entry
            )
        )

    def receipt(item, row) -> bool:
        if row is None or row.session_id != item["local_id"]:
            return False
        audit = row.details or {}
        owner = (item.get("identity") or {}) if item["mode"] == "chat" else {}
        return (
            (item["mode"] != "agent" or superuser)
            and row.source == "qq"
            and audit.get("entry_scene") == entry
            and audit.get("platform", owner.get("platform")) == caller.platform
            and audit.get("bot_id", owner.get("bot_id")) == caller.bot_id
            and row.group_id == caller.group_id
            and str(row.user_id) == caller.user_id
        )

    try:
        completed, results = await stop_runs(owns, receipt, run_id)
    except PermissionError as error:
        raise ValueError(str(error)) from error
    if completed or results:
        return stop_message([r["state"] for r in results], all(completed))
    return "当前没有可停止的进行中对话；其他正在运行的外部任务未受影响。"


ACTION_NAMES = {
    "rename": "重命名",
    "archive": "归档",
    "unarchive": "恢复",
    "del": "删除",
}


async def change_message(scope: str, command: str, result: dict) -> str:
    """会话操作结果的回复

    参数:
        scope: 作用范围名称
        command: 会话命令
        result: Conversations.change 的结果

    返回:
        str: 回复文本
    """
    if not result.get("changed", True):
        return "已是当前对话，无需切换。"
    if command == "reset":
        extra = (
            "；已解除当前 DSH 远端绑定（远端历史保留），下次提问将建立新远端会话。"
            if result.get("dsh_closed")
            else "。"
        )
        return f"已重置当前对话（{scope}）：短期记录已清空，长期记忆保留{extra}"
    current = await AIChatConversation.get_or_none(session_id=result["current_id"])
    if command in {"new", "switch"}:
        name = current.name if current else "新对话"
        if command == "new":
            return f"已新建对话「{name}」（{scope}），旧对话和长期记忆保留。"
        return f"已切换到对话「{name}」（{scope}）。"
    item = await AIChatConversation.get_or_none(session_id=result["session_id"])
    label = f"「{item.name}」" if item else ""
    return (
        f"已{ACTION_NAMES[command]}对话{label}（{scope}）。当前对话："
        + (f"「{current.name}」" if current else "无，下次聊天时自动新建")
        + "。"
    )


def stop_message(states: list[str], local_done: bool) -> str:
    """分别说明本地收尾与远端前台停止确认状态。"""
    if not local_done:
        return "停止中，清理尚未完成；请重新查询状态。"
    if any(
        state
        not in {
            "confirmed",
            "foreground_confirmed",
            "foreground_idle",
            "target_removed",
            "not_submitted",
        }
        for state in states
    ):
        return "已发出停止请求，但尚未收到远端确认，请稍后刷新状态。"
    if states and all(state == "not_submitted" for state in states):
        return "已取消，请求尚未提交到 DSH。"
    if states:
        return "已停止当前远端前台请求（若存在其他后台任务，可能仍在运行）。"
    return "已停止本地运行；停止不会撤销已经提交的操作。"


async def execute(bot, event, text: str) -> str:
    """以真实发送者执行一条控制命令，错误不交给模型处理。"""
    context = RunContext(deps=NoneBotDeps(bot=bot, event=event))
    bind_source(context, "qq")
    scene = AIChatManager.session_id(bot, event)
    context.state["_entry_scene"] = scene
    pieces = text.strip().split(maxsplit=1)
    command = pieces[0] if pieces else "help"
    argument = pieces[1].strip() if len(pieces) > 1 else ""
    if command not in SUBCOMMANDS:
        return "未识别的 AI 控制命令，未发送给模型。输入 /ai help 查看用法。"
    if command in {"reset", "del", "archive"} and argument:
        raise ValueError(f"/{command} 只作用于当前对话，不需要额外参数。")
    if command == "stop":
        return await stop(context, argument)
    if command in {"approval", "answer"}:
        from zhenxun.services.ai.run.hitl import HITLController

        return await HITLController.command(context, command, argument)
    if command == "task":
        return await task_command(context, argument)
    if command in {
        "agent",
        "dsh",
        "provider",
        "model",
        "persona",
        "llm",
        "runner",
        "proactive",
    }:
        await require_admin(context)
    if command == "agent":
        if argument not in {"", "status", "on", "off"}:
            raise ValueError("用法：/agent [on|off|status]，只操作本人当前入口。")
        personal = await Conversations.personal(
            context, scene, {"on": True, "off": False}.get(argument)
        )
        return "本人在当前入口的共享 Agent：" + (
            "开启。此入口会与 WebUI 和其他已开启的超管共用对话上下文。"
            if personal
            else "关闭"
        )
    personal = await Conversations.personal(context, scene)
    group = context.get_group_id()
    scope = (
        "实例共享 Agent" if personal else "本群普通对话" if group else "本人普通私聊"
    )
    if personal:
        context.state["_personal_scene"] = personal
        scene = personal
    from ._runner import agent_runner

    if command == "help":
        return await command_help(
            context,
            agent_runner(),
            argument,
            scope=scope,
            personal=bool(personal),
        )
    local_change = command in {
        "new",
        "switch",
        "archive",
        "reset",
        "unarchive",
        "del",
        "rename",
    }
    if local_change:
        await require_scene(context, reset=command == "reset")
    settings_change = (
        command in {"model", "provider", "llm", "persona"}
        and argument
        and argument not in {"list", "status", "chat", "tts", "stt"}
        and not argument.startswith("view ")
    )
    snapshot = (
        await Conversations.snapshot(scene, create=False, activate=False)
        if local_change or settings_change
        else await Conversations.inspect(scene)
    )
    context.session_id = snapshot["session_id"]
    context.state["_conversation"] = snapshot
    resolved = context.state["_scene_configuration"] = await Conversations.resolve(
        scene,
        snapshot,
        inspect_policy=command in {"sid", "status", "llm", "proactive"},
    )
    group, user = context.get_group_id(), context.get_user_id()
    setting = await AIChatGroup.get_setting(group) if group and not personal else None
    from ._runner import dsh_entry_status, dsh_settings, scene_binding

    runner = resolved["effective"]["runner"]
    key = (context.run.caller.platform, str(bot.self_id), user, scene)
    session_id = snapshot["session_id"]
    binding = None
    remote = None
    if runner == "dsh" and command in {"sid", "status"}:
        remote = dsh_settings()
        binding = await scene_binding(context, remote)
    no_session = (
        "当前对话已不存在或已归档，请用 /ls 查看并切换已有对话。"
        if snapshot["invalid_pointer"]
        else "没有当前对话；可用 /ls 查看已有对话。"
    )
    if command in {"sid", "status"}:
        persona = await Conversations.persona(snapshot, group, user)
        AIChatManager.configuration(context, setting, persona, runner)
        active = session_id or no_session
        model_line = f"模型：{context.state['_configuration']['model']}"
        if remote:
            admin = not group and await PermissionUtils.check_superuser(context)
            entry = await dsh_entry_status(context, persona, hint=admin)
            model_line = (
                entry + "\n" + native_model_status(remote, binding, show_route=admin)
            )
            if binding and not binding.get("created"):
                active += "（尚未在 DSH 端建立）"
        lines = [
            f"范围：{scope} · 执行器：{_runner_label(runner)}",
            f"场景：{scene}",
            f"对话：{active}",
            model_line,
            f"人设：{persona.name if persona else '内置默认'}",
            f"状态：{'已停用' if resolved['effective']['disabled'] else '已开启'}"
            f" · TTS：{resolved['effective']['tts'] or '默认'}"
            f" · STT：{resolved['effective']['stt'] or '默认'}",
        ]
        if resolved["overrides"]:
            lines.append(f"场景覆盖：{', '.join(resolved['overrides'])}")
        if resolved["blockers"]:
            lines.append("阻断原因：" + "；".join(resolved["blockers"]))
        return "\n".join(lines)
    if command == "dsh" and runner != "dsh":
        return "当前全局执行器为内置 Agent，未操作 DSH 会话。"
    if command == "dsh":
        from ._runner import dsh_command

        return await dsh_command(context, argument)
    if command == "ls":
        archived = "--archived" in argument.split()
        page = argument.replace("--archived", "").strip() or "1"
        if not page.isdigit() or not 1 <= int(page) <= 10000:
            raise ValueError("页码须为正整数。")
        pairs = await conversation_pairs(scene, snapshot["session_id"], archived)
        listing = select_number((*key, "sessions", archived), pairs, None)
        listing = listing.splitlines()
        start = (int(page) - 1) * 10
        page_lines = listing[start : start + 10]
        tip = (
            "\n用法：/unarchive <编号> 恢复归档"
            if archived
            else "\n用法：/switch <编号> 切换对话"
        )
        return (
            scope
            + "：\n"
            + (no_session + "\n" if not session_id else "")
            + (("\n".join(page_lines) + tip) if page_lines else "本页没有对话。")
        )
    if command in {"new", "switch", "rename", "archive", "unarchive", "del", "reset"}:
        target = None
        if command in {"switch", "unarchive"}:
            archived = command == "unarchive"
            pairs = await conversation_pairs(scene, snapshot["session_id"], archived)
            target = select_number((*key, "sessions", archived), pairs, argument)

        async def authorize_change():
            if (
                agent_runner() != runner
                or await Conversations.personal(context, context.state["_entry_scene"])
                != personal
            ):
                raise ValueError("本人入口或执行器已变化，未切换共享对话。")

        result = await Conversations.change(
            scene,
            {"del": "delete"}.get(command, command),
            target=target,
            name=argument or None,
            expected_revision=snapshot["revision"],
            authorize=authorize_change if personal else None,
        )
        return await change_message(scope, command, result)
    if command == "history":
        if not session_id:
            return scope + "：" + no_session
        from zhenxun.models.ai_chat_message import AIChatMessage

        if argument and (not argument.isdigit() or int(argument) < 1):
            raise ValueError("页码须为正整数。")
        rows = (
            await AIChatMessage.filter(session_id=session_id)
            .order_by("-id")
            .offset((int(argument or 1) - 1) * 10)
            .limit(10)
        )
        # 历史展示遵循送达标记，工具调用不作为普通聊天输出。
        lines = []
        for row in reversed(rows):
            meta = row.metadata or {}
            if row.role not in {"user", "assistant"} or (
                meta.get("chat_run")
                and not (meta.get("chat_settled") and meta.get("chat_visible"))
            ):
                continue
            content = row.content
            value = (
                content
                if isinstance(content, str)
                else "".join(
                    p.get("text", "") for p in content or [] if p.get("type") == "text"
                )
            )
            if value:
                lines.append(f"{row.role}: {value[:800]}")
        return scope + "：\n" + ("\n".join(lines) or "本页没有可显示的已结算消息。")
    if command == "stats":
        from zhenxun.models.ai_agent_run import AIAgentRun
        from zhenxun.models.ai_token_usage import AITokenUsage
        from zhenxun.services.platform_identity import scoped_user_id
        from zhenxun.utils.platform import PlatformUtils

        usage = []
        if session_id:
            usage = (
                await AIAgentRun.filter(session_id=session_id)
                .annotate(total=Sum("tokens"))
                .values("total")
            )
        used = await AITokenUsage.used_today(
            scoped_user_id(user, PlatformUtils.get_platform_scope(bot))
        )
        total = (usage[0]["total"] or 0) if usage else 0
        return (
            f"{scope}累计用量：{total:,} tokens\n"
            if session_id
            else f"{scope}：{no_session}\n"
        ) + f"本人今日（{date.today()}）用量：{used:,} tokens"
    if command in {"provider", "model", "persona", "llm", "runner"}:
        return await configure(context, snapshot, command, argument, key)
    if command == "memory":
        if runner == "dsh" and argument.strip() == "organize":
            return "DSH 尚未桥接长期整理；本地记忆管理不表示已注入 DSH。"
        if not snapshot["session_id"] and argument.strip() == "organize":
            return "当前没有活跃对话，未启动整理。"
        return await memory_command(context, argument)
    if command == "proactive":
        from ._proactive import Proactive, ProactiveConfig

        if not group:
            raise ValueError("主动插话开关只适用于当前群。")
        if argument not in {"", "status", "on", "off"}:
            raise ValueError("用法：/ai proactive status|on|off")
        if argument in {"on", "off"}:
            await Proactive.configure(
                group,
                ProactiveConfig(mode="off") if argument == "off" else ProactiveConfig(),
                enable=argument == "on",
            )
        group_resolved = resolved
        if personal:
            group_scene = f"ai_chat:{bot.self_id}:{group}"
            group_snapshot = await Conversations.inspect(group_scene)
            group_resolved = await Conversations.resolve(
                group_scene, group_snapshot, inspect_policy=True
            )
        status = await Proactive.describe(
            group,
            bot_id=str(bot.self_id),
            scope=context.run.caller.platform,
            disabled=group_resolved["effective"]["disabled"],
            blockers=group_resolved["blockers"],
        )
        return status["summary"]
    return "未识别的 AI 控制命令，未发送给模型。使用 /ai help 查看用法。"


async def configure(context, snapshot, command, argument, key) -> str:
    """修改场景显式覆盖；模型选择按聊天、合成及识别能力隔离。"""

    settings = {}
    resolved = context.state["_scene_configuration"]
    if command == "runner":
        return (
            f"当前全局执行器：{_runner_label(resolved['effective']['runner'])}"
            "（切换请在 WebUI 的 DSH 设置中操作）。"
        )
    if command == "llm":
        name = "disabled"
        if argument in {"", "status"}:
            value = resolved["effective"][name]
            label = "关闭" if value else "开启"
            source = (
                "本场景设置"
                if resolved["sources"][name] == "scene"
                else "继承全局/群设置"
            )
            text = f"AI 回复：{label}（来源：{source}）"
            if resolved["blockers"]:
                text += "\n阻断原因：" + "；".join(resolved["blockers"])
            return text
        if argument not in {"on", "off", "default"}:
            raise ValueError("用法：/llm status|on|off|default")
        settings[name] = None if argument == "default" else argument == "off"
    elif command == "provider" and argument.split() in (
        ["--inherit"],
        ["all", "--inherit"],
    ):
        settings.update(model=None, tts=None, stt=None)
    elif command == "persona":
        people = await AIPersona.filter(enabled=True).order_by("id")
        current_pid = resolved["effective"].get("persona_id")
        pairs = [
            (str(p.id), p.name + ("（当前）" if p.id == current_pid else ""))
            for p in people
        ]
        if argument in {"", "list"}:
            return (
                select_number((*key, command), pairs, None)
                + "\n用法：/persona <编号或名称> 切换 · /persona view <名称> 查看"
                " · /persona unset 恢复默认"
            )
        if argument.startswith("view "):
            target = argument[5:].strip()
            person = next((p for p in people if target in {str(p.id), p.name}), None)
            if not person:
                raise ValueError("没有找到该人设。")
            return f"{person.name}\n{person.prompt[:1800]}"
        settings["persona_id"] = (
            None
            if argument == "unset"
            else int(select_number((*key, command), pairs, argument))
        )
    else:
        task, _, rest = argument.partition(" ")
        if task in {"chat", "tts", "stt"}:
            argument = rest.strip()
        else:
            task = "chat"
        field = "model" if task == "chat" else task
        inherit = argument == "default" or (
            command == "provider" and argument == "--inherit"
        )
        if (
            resolved["effective"]["runner"] == "dsh"
            and task == "chat"
            and not (command == "provider" and inherit)
        ):
            from ._runner import dsh_settings, scene_binding

            remote = dsh_settings()
            head = native_model_status(remote, await scene_binding(context, remote))
            if command == "provider" and not argument:
                return (
                    head + "\n语音服务商可发 /provider tts 或 /provider stt；"
                    "/provider --inherit 清理本地覆盖。"
                )
            if context.get_group_id() and not context.state.get("_personal_scene"):
                return head + "\n群聊不能修改 DSH 原生模型。"
            if remote.transport == "desktop":
                return (
                    head + "\n桌面会话模型请在 DSH 桌面端调整，/ai dsh model 可查询。"
                )
            return head + "\n请用 /ai dsh model [模型名] 查看或修改当前 SDK 会话模型。"
        choices = [] if inherit else Conversations.models(task)
        effective_value = str(resolved["effective"].get(field) or "")
        effective_provider = (
            effective_value.partition("/")[0] if "/" in effective_value else ""
        )
        pairs = (
            [
                (
                    name,
                    name + ("（当前）" if name == effective_provider else ""),
                )
                for name in dict.fromkeys(
                    item["provider"] for item in choices if item["provider"]
                )
            ]
            if command == "provider"
            else [
                (
                    item["id"],
                    item["label"]
                    + (
                        "（当前）"
                        if item["id"].removeprefix("group:") == effective_value
                        else ""
                    ),
                )
                for item in choices
            ]
        )
        if not argument:
            header = f"{task} {'服务商' if command == 'provider' else '模型'}列表：\n"
            prefix = "" if task == "chat" else f"{task} "
            tip = (
                f"\n用法：/provider {prefix}<编号或名称> 切换"
                + (" · /provider tts|stt 切语音" if task == "chat" else "")
                + " · /provider --inherit 恢复默认"
                if command == "provider"
                else f"\n用法：/model {prefix}<编号或名称> 切换"
                f" · /model {task} default 恢复默认"
            )
            return header + select_number((*key, command, task), pairs, None) + tip
        if inherit:
            settings[field] = None
        else:
            if command == "model" and "/" not in argument and not argument.isdigit():
                named = [
                    ident
                    for ident, _ in pairs
                    if ident.partition("/")[2] == argument
                    or ident == f"group:{argument}"
                ]
                if len(named) == 1:
                    argument = named[0]
            selected = select_number((*key, command, task), pairs, argument)
            if command == "provider":
                models = [
                    item["id"] for item in choices if item["provider"] == selected
                ]
                previous = effective_value.partition("/")[2]
                selected = next(
                    (model for model in models if model.partition("/")[2] == previous),
                    models[0],
                )
            settings[field] = selected.removeprefix("group:")
    await Conversations.change(
        snapshot["scene_id"],
        "configure",
        expected_revision=snapshot["revision"],
        settings=settings,
    )
    if all(v is None for v in settings.values()):
        return "已恢复默认继承设置。"
    return "已更新当前场景设置。"


async def memory_command(context, argument: str) -> str:
    from zhenxun.models.ai_memory import AIMemory

    from ._memory import Memory, context_scope, format_memories, scope_filter
    from ._memory_tools import MemoryToolkit

    action, _, value = argument.partition(" ")
    scope = context_scope(context)
    if scope is None:
        raise ValueError("不能确认记忆归属。")
    if action in {"", "list"}:
        rows = (
            await AIMemory.filter(archived=False, **scope_filter(scope))
            .order_by("-id")
            .limit(20)
        )
        return "真寻本地记忆：\n" + (
            "\n".join(f"#{m.id} {m.content[:200]}" for m in rows) or "暂无记忆。"
        )
    toolkit = MemoryToolkit()
    if action == "search" and value:
        hits = await Memory.recall(
            scope, value, reinforce=False, people=re.findall(r"\d{5,}", value)
        )
        return format_memories(hits) if hits else "没有相关的记忆。"
    elif action == "add" and value:
        result = await toolkit.memorize(context, value)
    elif action == "del" and value.isdigit():
        await require_scene(context, reset=True)
        result = await toolkit.forget(context, int(value))
    elif action == "organize":
        await require_scene(context, reset=True)
        row = await Memory.summarize(context.session_id, retry=True)
        from zhenxun.models.ai_memory_cursor import AIMemoryCursor

        cursor = await AIMemoryCursor.get_or_none(session_id=context.session_id)
        if cursor and (cursor.state or {}).get("status") in {"pending", "retry_wait"}:
            return "整理未完成，区段已保留；请在整理页查看待处理原因。"
        return (
            "已整理当前对话。" if row else "整理没有产生新记忆；详细状态请查看整理页。"
        )
    else:
        raise ValueError(
            "用法：/ai memory list|search <词>|add <内容>|del <ID>|organize"
        )
    return str(result.output)


async def task_command(context, argument: str) -> str:
    from zhenxun.services.ai.run.session import session_manager
    from zhenxun.services.scheduler import scheduler_manager

    from ._tasks import AITasks

    def active_runs(job_id: int) -> list[str]:
        return [
            run_id
            for run_id, (active, task) in list(session_manager.runs.items())
            if str(getattr(active.deps, "schedule_id", "")) == str(job_id)
            and task
            and not task.done()
        ]

    action, _, value = argument.partition(" ")
    if action in {"", "list"}:
        jobs = await AITasks.visible(context)
        lines = []
        for j in jobs[:30]:
            running = active_runs(j.id)
            suffix = f" [运行中: {running[0]}]" if running else ""
            state = "已暂停" if not j.is_enabled else (j.last_run_status or "等待")
            lines.append(f"#{j.id} {j.name} · {state}{suffix}")
        return (
            "\n".join(lines)
            + "\n用法：/ai task show|pause|resume|run|stop|del <计划ID>"
            if lines
            else "没有可管理的计划。"
        )
    parts = value.split()
    if (
        not parts
        or not parts[0].isascii()
        or not parts[0].isdigit()
        or len(parts[0]) > 18
    ):
        raise ValueError("请提供有效的计划 ID，先发 /ai task list 查看。")
    jobs = await AITasks.visible(context, int(parts[0]))
    if not jobs:
        raise ValueError("计划不存在或无权管理。")
    job = jobs[0]
    if action == "show":
        item = AITasks.item(job)
        target = (
            f"群 {item['group_id']}"
            if item.get("group_id")
            else f"私聊 {item.get('user_id') or item.get('creator')}"
        )
        running = active_runs(job.id)
        status_label = "启用" if item["enabled"] else "已暂停"
        last_status = item["last_run_status"] or "等待"
        lines = [
            f"计划 #{item['id']}：{item['name'] or '未命名'}",
            f"状态：{status_label} · 最近运行：{last_status}",
            f"触发：{item['trigger']}",
            f"目标：{target}",
            f"内容：{(item.get('prompt') or '')[:400]}",
        ]
        if item.get("last_run_reason"):
            lines.append(f"上次说明：{item['last_run_reason']}")
        if running:
            lines.append("当前运行：" + ", ".join(running))
        return "\n".join(lines)
    if action == "del":
        if not await AITasks.remove(job.id):
            raise ValueError("计划不存在或无权管理。")
        return f"已删除计划 #{job.id}。"
    if action == "stop":
        if len(parts) == 1:
            running = active_runs(job.id)
            if not running:
                return f"计划 #{job.id} 当前没有运行中的任务。"
            if len(running) > 1:
                return (
                    f"计划 #{job.id} 有多个运行中任务，请指定运行 ID：\n"
                    + "\n".join(f"/ai task stop {job.id} {rid}" for rid in running)
                )
            target_run = running[0]
        elif len(parts) == 2:
            target_run = parts[1]
        else:
            raise ValueError("用法：/ai task stop <计划ID> [运行ID]")
        entry = session_manager.runs.get(target_run)
        if not entry or str(getattr(entry[0].deps, "schedule_id", "")) != str(job.id):
            return "该计划没有对应的运行中任务。"
        done = await session_manager.stop(target_run)
        states = (
            [entry[0].run.operations.get("dsh", {}).get("stop", "unknown")]
            if entry[0].state.get("_dsh_binding")
            else []
        )
        return stop_message(states, done)
    handler = {
        "pause": scheduler_manager.pause_schedule,
        "resume": scheduler_manager.resume_schedule,
        "run": scheduler_manager.trigger_now,
    }.get(action)
    if handler is None:
        raise ValueError(
            "不支持的计划操作。可用：list / show / pause / resume / run / stop / del"
        )
    _, message = await handler(job.id)
    return message
