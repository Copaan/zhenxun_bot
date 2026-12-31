"""聊天控制命令的登记与收件人判断，供聊天匹配和交互等待共用。"""

from arclet.alconna import command_manager
from nonebot.adapters.qq import Bot as QQBot
from nonebot.rule import TrieRule
from nonebot_plugin_alconna import At, UniMessage
from nonebot_plugin_alconna.uniseg import Hyper, SerializeFailed, Text

from zhenxun.configs.config import Config

# 每项依次为命令、用法、中文说明、权限、是否提供无前缀简写。
COMMANDS = {
    "会话": (
        ("sid", "/sid", "查看当前会话、模型与配置", "all", True),
        ("new", "/new [名称]", "保留旧历史，开启新对话", "history", True),
        ("reset", "/reset", "清空当前短期对话（保留长期记忆）", "reset", True),
        ("ls", "/ls [页码] [--archived]", "查看历史对话列表", "all", True),
        ("switch", "/switch <编号或ID>", "切换到指定历史对话", "history", True),
        ("stop", "/stop", "停止当前正在生成的回复", "all", True),
        ("history", "/history [页码]", "查看当前对话近期记录", "all", True),
        ("stats", "/stats", "查看当前对话与今日 token 用量", "all", True),
        ("rename", "/rename <名称>", "重命名当前对话", "history", True),
        ("archive", "/archive", "归档当前对话", "history", True),
        (
            "unarchive",
            "/unarchive <编号或ID>",
            "恢复已归档的对话",
            "history",
            True,
        ),
        ("del", "/del", "删除当前对话的短期记录", "history", True),
        (
            "approval",
            "/ai approval · /ai answer <问题ID> <回答>",
            "查看或回复待确认的 Agent 请求",
            "all",
            False,
        ),
    ),
    "设置": (
        (
            "persona",
            "/persona [编号|名称|view <名称>|unset]",
            "查看或切换人设",
            "admin",
            True,
        ),
        (
            "model",
            "/model [chat|tts|stt] [编号|名称|default]",
            "查看或切换模型 / 路由组",
            "admin",
            True,
        ),
        (
            "provider",
            "/provider [chat|tts|stt] [编号|名称|default] · /provider --inherit",
            "查看或按服务商切换模型",
            "admin",
            True,
        ),
        (
            "llm",
            "/llm [status|on|off|default]",
            "开关当前场景的 AI 回复",
            "admin",
            True,
        ),
        (
            "agent",
            "/agent [on|off|status]",
            "开关本人在当前入口的共享 Agent",
            "admin",
            True,
        ),
        ("runner", "/ai runner", "查看当前全局执行器（切换在 WebUI）", "admin", False),
        (
            "dsh",
            "/ai dsh status|model [值]|thinking [值]|mode",
            "查看 DSH 状态或调整原生会话参数",
            "dsh",
            False,
        ),
    ),
    "记忆": (
        (
            "memory",
            "/ai memory list|search <词>|add <内容>|del <ID>|organize",
            "查看、检索、增删或整理长期记忆",
            "all",
            False,
        ),
    ),
    "任务": (
        (
            "task",
            "/ai task list|show|pause|resume|run|stop|del <计划ID>",
            "管理 AI 定时/延时计划",
            "all",
            False,
        ),
        (
            "proactive",
            "/ai proactive [status|on|off]",
            "开关本群主动插话",
            "super_group",
            False,
        ),
    ),
}
ALIASES = {name for rows in COMMANDS.values() for name, _, _, _, alias in rows if alias}
SUBCOMMANDS = {name for rows in COMMANDS.values() for name, *_ in rows} | {
    "help",
    "status",
    "answer",
}
LEGACY = {"停止对话": "stop", "重置对话": "reset"}


def command_text(text: str) -> str | None:
    """解析 AI 控制入口，不接管其他插件已经注册的简写。"""
    parts = text.split(maxsplit=1)
    if not parts:
        return None
    head, rest = parts[0], parts[1].strip() if len(parts) > 1 else ""
    if head == "/ai":
        return rest or "help"
    name = head.removeprefix("/")
    if not rest and name in LEGACY:
        return LEGACY[name]
    if not head.startswith("/") or name not in ALIASES or head in TrieRule.prefix:
        return None
    for command in command_manager.get_commands():
        other = str(command.command)
        if head == other or any(head == str(p) + other for p in command.prefixes):
            return None
        if command_manager.get_shortcut(command):
            try:
                command_manager.find_shortcut(command, [head])
            except ValueError:
                continue
            return None
    return (name + " " + rest).rstrip()


def classify_input(bot, event, message) -> tuple[bool, str | None]:
    """返回普通聊天或回答资格、AI 命令；两者均无时留给其他接收方。"""

    def users(segments):
        return {
            str(s.target) for s in segments if isinstance(s, At) and s.flag == "user"
        }

    targets = users(message)
    if targets or getattr(event, "reply", None):
        own = {str(bot.self_id)}
        if isinstance(bot, QQBot):
            try:
                own.add(str(bot.self_info.id))
            except RuntimeError:
                pass
        directed = event.is_tome()
        original = getattr(event, "original_message", None)
        if original and (directed or getattr(event, "reply", None)):
            # to_me 也可能仅来自引用或昵称；用移除 @ 前的原消息区分收件人。
            try:
                original_targets = users(UniMessage.of(original, bot=bot))
            except SerializeFailed:
                original_targets = set()
            if original_targets:
                targets = targets | original_targets
                directed = False
        if targets and targets.isdisjoint(own) and not directed:
            return False, None
    text = message.extract_plain_text().strip()
    if command := command_text(text):
        return False, command
    # 纯群邀请是平台操作，不作为聊天或交互回答；混合消息仍按原规则处理。
    if not text and message.has(Hyper):
        match [seg for seg in message if not isinstance(seg, Text)]:
            case [Hyper(format="json", content={"app": "com.tencent.qun.invite"})]:
                return False, None
    for item in Config.get_config("ai_chat", "SKIP_PREFIXES", []):
        if (prefix := item.strip()) and text.startswith(prefix):
            return False, None
    head = text.split(maxsplit=1)[0] if text.startswith("/") else ""
    return head[1:] not in ALIASES, None
