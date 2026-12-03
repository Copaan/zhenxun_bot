"""确定性的聊天控制入口，不通过模型解释或执行管理命令。"""

from datetime import date
import hashlib
import json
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

AGENT_PRIVATE = (
    "群会话请用 /ai ls、/ai new 等普通会话命令；"
    "实例共享 Agent 请在私聊或管理控制台操作。"
)


class CommandDenied(ValueError):
    """权限不足；群聊中未 @ Bot 的控制命令被拒绝时不回复"""


async def command_help(context: RunContext, runner: str, section: str = "") -> str:
    """按当前可信身份、场景和执行器展示已提供的控制命令。"""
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
        "local_history": history and runner == "local",
        "dsh": admin and runner == "dsh",
    }
    usages = {
        name: text
        for rows in COMMANDS.values()
        for name, text, scope, _ in rows
        if allowed[scope]
    }
    if not reset:
        usages["memory"] = "/ai memory list|search <词>|add <内容>"
    if runner == "dsh":
        from ._runner import dsh_settings

        usages.update(
            {
                k: v
                for k, v in {
                    "new": "/new",
                    "ls": "/ls",
                    "switch": "/switch <会话ID>",
                    "reset": "/reset（解除关联，保留远端历史）",
                    "provider": "/provider tts|stt [编号或名称|default|--inherit]"
                    " · /provider all --inherit（清本地覆盖）",
                    "model": "/model tts|stt [编号|模型全名|default]"
                    "（不改 DSH 原生模型）",
                }.items()
                if k in usages
            }
        )
        usages["memory"] = usages["memory"].removesuffix("|organize")
        if "dsh" in usages:
            if group:
                usages["dsh"] = "/ai dsh status（连接状态，不切换群模型）"
            else:
                usages["dsh"] += "；" + (
                    "空闲已加载的 SDK 会话可改 model、thinking，mode 只读。"
                    if dsh_settings().transport == "sdk"
                    else "桌面模型、思考和模式只读。"
                )
    for name in ALIASES & usages.keys():
        if command_text("/" + name) is None:
            usages[name] = usages[name].replace("/" + name, "/ai " + name)
    groups = [
        name for name, rows in COMMANDS.items() if any(k in usages for k, *_ in rows)
    ]
    guide = "/ai help " + " | ".join(groups)
    if section:
        if section not in groups:
            return "没有此帮助分组。用法：" + guide
        return (
            section
            + "命令：\n"
            + "\n".join(usages[k] for k, *_ in COMMANDS[section] if k in usages)
        )
    common = [
        f"/ai {k}" if usages[k].startswith("/ai ") else f"/{k}"
        for k in ("sid", "stop", "history", "ls", "agent")
        if k in usages
    ]
    return (
        f"常用：{' · '.join(common)}\n分组用法：{guide}"
        f"\n执行器：{runner}（全局切换在 WebUI）。"
    )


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
    """场景内的本地对话列表

    参数:
        scene: 场景标识
        current: 当前对话 ID
        archived: 是否列出已归档对话

    返回:
        list[tuple[str, str]]: 对话 ID 与名称，当前对话带标记
    """
    items = await AIChatConversation.filter(scene_id=scene, archived=archived).order_by(
        "id"
    )
    from zhenxun.services.ai.run import shared_agent

    if scene == shared_agent.SCENE:
        from ._shared_sessions import candidates

        items.extend(await candidates(archived))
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


def native_model_status(settings, binding: dict | None) -> str:
    """分别展示本次映射确认过的原生模型和 SDK 新会话默认设置。"""
    selected = (binding or {}).get("model")
    if isinstance(selected, dict):
        selected = (
            "/".join(str(selected[k]) for k in ("provider", "model") if selected.get(k))
            if selected.get("model")
            else None
        )
    text = f"当前原生会话模型（上次确认）：{selected or '尚未确认'}"
    if settings.transport == "sdk":
        default = settings.sdk_model or "取所选服务商首个启用的模型"
        text += f"\nSDK 新会话默认模型：{default}（不影响已有会话）。"
    return text


async def stop(context: RunContext, run_id: str = "") -> str:
    """按发起人和场景停止运行；指定运行时不误停后来的请求。"""
    from zhenxun.services.ai.run.dsh import DshSessions
    from zhenxun.services.ai.run.dsh_control import DshControl
    from zhenxun.services.ai.run.session import session_manager

    from ._runner import dsh_settings

    caller = context.run.caller

    def within(active):
        other = active.run.caller
        return (
            other
            and other.source == "qq"
            and (other.platform, other.bot_id, other.group_id)
            == (caller.platform, caller.bot_id, caller.group_id)
            and other.user_id == caller.user_id
            and (
                caller.platform != "qq_api"
                or active.state.get("_entry_scene") == context.state.get("_entry_scene")
            )
        )

    captured = [
        (ident, active)
        for ident, (active, task) in list(session_manager.runs.items())
        if (not run_id or ident == run_id)
        and task
        and not task.done()
        and within(active)
    ]
    if run_id in session_manager.runs and not captured:
        raise ValueError("不能停止不属于当前入口的运行。")
    completed = [await session_manager.stop(ident) for ident, _ in captured]
    states = [
        active.run.operations.get("dsh", {}).get("stop", "unknown")
        for _, active in captured
        if active.state.get("_dsh_binding")
    ]
    settings = dsh_settings()
    records = DshSessions.for_settings(settings)
    owners = {records.owner(context, "chat")}
    if await PermissionUtils.check_superuser(context):
        owners.add(records.owner(context, "agent"))
    captured_ids = {ident for ident, _ in captured}
    for item in records._read()["owners"].values():
        flight = item.get("inflight") or {}
        if (
            item["owner"] not in owners
            or not flight
            or flight.get("run_id") in captured_ids
        ):
            continue
        if run_id and flight.get("run_id") != run_id:
            continue
        from zhenxun.models.ai_agent_run import AIAgentRun

        row = await AIAgentRun.get_or_none(run_id=flight.get("run_id"))
        audit = (row.details or {}) if row else {}
        receipt_owner = (item.get("identity") or {}) if item["mode"] == "chat" else {}
        if (
            not row
            or row.source != "qq"
            or row.session_id != item["local_id"]
            or audit.get("entry_scene") != context.state.get("_entry_scene")
            or audit.get("platform", receipt_owner.get("platform")) != caller.platform
            or audit.get("bot_id", receipt_owner.get("bot_id")) != caller.bot_id
            or row.group_id != caller.group_id
            or str(row.user_id) != caller.user_id
        ):
            continue
        result = await DshControl.stop_owned(settings, dict(item), flight.get("run_id"))
        states.append(result["state"])
    if captured or states:
        return stop_message(states, all(completed))
    return "没有当前权限范围内的登记运行；未对无归属的原生活动执行停止。"


def stop_message(states: list[str], local_done: bool) -> str:
    """分别说明本地收尾与原生前台停止证据。"""
    if not local_done:
        return "停止中，清理尚未完成；请重新查询状态。"
    if any(
        state
        not in {
            "confirmed",
            "foreground_confirmed",
            "foreground_idle",
            "target_removed",
        }
        for state in states
    ):
        return "本地停止请求已处理；远端执行结果待核验，未宣称已停止。"
    if states:
        return "所属远端前台请求已停止或已移除；不代表其他原生后台任务结束。"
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
        return "未识别的 AI 控制命令，未发送给模型。使用 /ai help 查看用法。"
    if command == "provider" and argument == "--inherit":
        return (
            "未修改配置。单项继承请用 /provider chat|tts|stt --inherit；"
            "全部继承请用 /provider all --inherit。"
        )
    if command in {"reset", "del", "archive"} and argument:
        raise ValueError("此操作只针对当前对话，不接受额外目标参数。")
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
            "开启。群回复可能引用其他超管或 WebUI 的共享上下文。"
            if personal
            else "关闭"
        )
    personal = await Conversations.personal(context, scene)
    group = context.get_group_id()
    scope = (
        "本群普通对话" if group else "实例共享 Agent" if personal else "本人普通私聊"
    )
    destination = "实例共享 Agent" if personal else scope
    routing = (
        f"下一条定向消息：{destination}；会话命令：{scope}。"
        "\n停止范围：仅本人从当前入口发起的运行。"
    )
    if group and personal:
        routing += "\n群回复可能引用其他超管或管理控制台的共享上下文。"
    if personal and not group:
        context.state["_personal_scene"] = personal
        scene = personal
    from ._runner import agent_runner

    if command == "help":
        return routing + "\n" + await command_help(context, agent_runner(), argument)
    local_change = (
        command in {"new", "switch", "archive", "reset", "unarchive", "del", "rename"}
        and agent_runner() == "local"
    )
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
    setting = await AIChatGroup.get_setting(group) if group else None
    from ._runner import dsh_settings, scene_binding

    runner = resolved["effective"]["runner"]
    key = (context.run.caller.platform, str(bot.self_id), user, scene)
    session_id = snapshot["session_id"]
    binding = None
    remote = None
    if runner == "dsh" and command in {"sid", "status", "ls", "history", "stats"}:
        from zhenxun.utils.atomic_json import AtomicJsonRecordError

        remote = dsh_settings()
        try:
            binding = scene_binding(context, remote)
        except (AtomicJsonRecordError, OSError):
            return routing + "\nDSH 当前会话记录不可读；未新建或更改会话。"
        session_id = binding["local_id"] if binding else None
    no_session = (
        "当前指向失效，未修改历史；请用 /ls 查看已有对话。"
        if runner == "local" and snapshot["invalid_pointer"]
        else "没有当前对话；可用 /ls 查看已有对话。"
    )
    if command in {"sid", "status"}:
        persona = await Conversations.persona(snapshot, group, user)
        AIChatManager.configuration(context, setting, persona, runner)
        active = session_id or no_session
        model = f"模型：{context.state['_configuration']['model']}"
        if remote:
            mode = "agent" if not group and personal else "chat"
            model = f"DSH：{remote.transport} / {mode}\n" + native_model_status(
                remote, binding
            )
            if binding and not binding.get("created"):
                active += "（本地已登记，原生会话尚未确认建立）"
        return (
            f"{routing}\n场景：{scene}\n当前对话：{active}\n"
            f"执行器：{runner}\n{model}\n"
            f"人设：{persona.name if persona else '内置默认'}\n"
            + (
                "场景已停用"
                if resolved["effective"]["disabled"]
                else "AI 开关已开启，仍受插件启停、封禁与账号权限限制"
            )
            + f"\nTTS：{resolved['effective']['tts'] or '继承工具/未配置'}"
            + f" · STT：{resolved['effective']['stt'] or '继承工具/未配置'}"
            + f"\n覆盖字段：{', '.join(resolved['overrides']) or '无，全部继承'}"
            + (
                "\n阻断原因：" + "；".join(resolved["blockers"])
                if resolved["blockers"]
                else ""
            )
        )
    if command == "dsh" and runner != "dsh":
        return "全局执行器为内置，未操作 DSH 会话。"
    if command == "dsh":
        from ._runner import dsh_command

        return await dsh_command(context, argument)
    if runner == "dsh" and command in {"new", "ls", "switch", "archive", "reset"}:
        if command != "ls":
            await require_scene(context, reset=command == "reset")
        from ._runner import dsh_command

        return (
            scope
            + "：\n"
            + (no_session + "\n" if command == "ls" and not session_id else "")
            + await dsh_command(
                context,
                command + (" " + argument if argument else ""),
                current_mode=True,
            )
        )
    if runner == "dsh" and command in {
        "del",
        "rename",
        "unarchive",
    }:
        return f"{scope}使用 DSH，不支持此操作；未修改本地或远端历史。"
    if command == "ls":
        archived = "--archived" in argument.split()
        page = argument.replace("--archived", "").strip() or "1"
        if not page.isdigit() or not 1 <= int(page) <= 10000:
            raise ValueError("页码须为正整数。")
        pairs = await conversation_pairs(scene, snapshot["session_id"], archived)
        listing = select_number((*key, "sessions", archived), pairs, None)
        listing = listing.splitlines()
        start = (int(page) - 1) * 10
        return (
            scope
            + "：\n"
            + (no_session + "\n" if not session_id else "")
            + ("\n".join(listing[start : start + 10]) or "本页没有对话。")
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
            authorize=authorize_change if personal and not group else None,
        )
        if command == "new":
            return f"已新建{scope}。旧对话和长期记忆保留。"
        current = result["current_id"] or (
            "无，请选已有对话或新建" if personal and not group else "无，下次聊天新建"
        )
        return f"{scope}已完成 {command}；当前对话：{current}。长期记忆保留。"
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
            (
                f"{scope}已记录总 token：{total}\n"
                if session_id
                else f"{scope}：{no_session}\n"
            )
            + f"本人今日（{date.today()}）额度用量：{used}\n"
            "历史输入/输出分项未记录时不可推算。"
        )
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
        status = await Proactive.describe(
            group,
            bot_id=str(bot.self_id),
            scope=context.run.caller.platform,
            disabled=resolved["effective"]["disabled"],
            blockers=resolved["blockers"],
        )
        return status["summary"]
    return "未识别的 AI 控制命令，未发送给模型。使用 /ai help 查看用法。"


async def configure(context, snapshot, command, argument, key) -> str:
    """修改场景显式覆盖；模型选择按聊天、合成及识别能力隔离。"""

    settings = {}
    resolved = context.state["_scene_configuration"]
    if command == "runner":
        return f"全局执行器：{resolved['effective']['runner']}。仅可在 WebUI 切换。"
    if command == "llm":
        name = "disabled"
        if argument in {"", "status"}:
            value = resolved["effective"][name]
            label = "关闭" if value else "开启"
            return (
                f"{command} 有效值：{label}；来源：{resolved['sources'][name]}。"
                f"范围：{resolved['scope']}。插件启停、封禁和账号权限仍独立生效。"
                + (
                    "阻断原因：" + "；".join(resolved["blockers"])
                    if resolved["blockers"]
                    else ""
                )
            )
        if argument not in {"on", "off", "default"}:
            raise ValueError("有效值：on / off / default")
        settings[name] = None if argument == "default" else argument == "off"
    elif command == "provider" and argument.split() == ["all", "--inherit"]:
        settings.update(model=None, tts=None, stt=None)
    elif command == "persona":
        people = await AIPersona.filter(enabled=True).order_by("id")
        pairs = [(str(p.id), p.name) for p in people]
        if argument in {"", "list"}:
            return select_number((*key, command), pairs, None)
        if argument.startswith("view "):
            target = argument[5:].strip()
            person = next((p for p in people if target in {str(p.id), p.name}), None)
            if not person:
                raise ValueError("没有此人设。")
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
            if context.get_group_id():
                return native_model_status(remote, scene_binding(context, remote)) + (
                    "\n群命令不能修改本群原生模型。"
                )
            if remote.transport == "desktop":
                return (
                    "当前桌面会话的模型由 DSH 管理；"
                    "/ai dsh model 仅查询，不改桌面模型。"
                )
            return (
                "使用 /ai dsh model 查询当前 SDK 会话，已加载且空闲时可修改；"
                "新会话默认值在 WebUI 单独设置。"
            )
        choices = [] if inherit else Conversations.models(task)
        pairs = (
            [
                (name, name)
                for name in dict.fromkeys(
                    item["provider"] for item in choices if item["provider"]
                )
            ]
            if command == "provider"
            else [(item["id"], item["label"]) for item in choices]
        )
        if not argument:
            return f"{task} 可选项：\n" + select_number(
                (*key, command, task), pairs, None
            )
        if inherit:
            settings[field] = None
        else:
            if command == "model" and "/" not in argument and not argument.isdigit():
                named = [
                    ident for ident, _ in pairs if ident.partition("/")[2] == argument
                ]
                if len(named) == 1:
                    argument = named[0]
            selected = select_number((*key, command, task), pairs, argument)
            if command == "provider":
                models = [
                    item["id"] for item in choices if item["provider"] == selected
                ]
                previous = str(resolved["effective"].get(field) or "").partition("/")[2]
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
    return (
        f"已保存场景设置。适用范围：{resolved['scope']}；切换历史不换设置。"
        "语音模型选择不会自动开启语音回复；DSH 原生模型与模式不受本地模型选择覆盖。"
    )


async def memory_command(context, argument: str) -> str:
    from zhenxun.models.ai_memory import AIMemory

    from ._memory import Memory, context_scope, scope_filter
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
        result = await toolkit.recall_memory(context, value)
    elif action == "add" and value:
        result = await toolkit.memorize(context, value)
    elif action == "del" and value.isdigit():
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
    from zhenxun.services.scheduler import scheduler_manager

    from ._tasks import AITasks

    action, _, value = argument.partition(" ")
    if action in {"", "list"}:
        jobs = await AITasks.visible(context)
        return (
            "\n".join(
                f"#{j.id} {j.name} · {j.last_run_status or '等待'}" for j in jobs[:30]
            )
            or "没有可管理的计划。"
        )
    parts = value.split()
    if (
        not parts
        or not parts[0].isascii()
        or not parts[0].isdigit()
        or len(parts[0]) > 18
    ):
        raise ValueError("计划不存在或无权管理。")
    jobs = await AITasks.visible(context, int(parts[0]))
    if not jobs:
        raise ValueError("计划不存在或无权管理。")
    job = jobs[0]
    if action == "show":
        return json.dumps(AITasks.item(job), ensure_ascii=False, default=str)[:2500]
    if action == "del":
        if not await AITasks.remove(job.id):
            raise ValueError("计划不存在或无权管理。")
        return "已删除计划，不再触发；已提交的操作不会因此撤销。"
    if action == "stop":
        from zhenxun.services.ai.run.session import session_manager

        if len(parts) != 2:
            raise ValueError("停止本次执行须带运行ID：/ai task stop <计划ID> <运行ID>")
        entry = session_manager.runs.get(parts[1])
        if not entry or str(getattr(entry[0].deps, "schedule_id", "")) != str(job.id):
            return "此计划没有该次可停止的登记运行；未停止其他运行。"
        done = await session_manager.stop(parts[1])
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
        raise ValueError("不支持的计划操作。")
    _, message = await handler(job.id)
    return message
