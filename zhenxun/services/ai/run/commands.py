"""聊天控制命令的登记与收件人判断，供聊天匹配和交互等待共用。"""

from arclet.alconna import command_manager
from nonebot.adapters.qq import Bot as QQBot
from nonebot.rule import TrieRule
from nonebot_plugin_alconna import At, UniMessage
from nonebot_plugin_alconna.uniseg import SerializeFailed

# 每项依次为命令、用法、权限、是否提供无前缀简写。
COMMANDS = {
    "会话": (
        ("sid", "/sid · /ai status", "all", True),
        ("stop", "/stop [运行ID]", "all", True),
        ("ls", "/ls [页码] [--archived]", "all", True),
        ("history", "/history [页码]", "all", True),
        ("stats", "/stats", "all", True),
        ("reset", "/reset（清空当前短期对话）", "reset", True),
        ("new", "/new [名称]", "history", True),
        ("switch", "/switch <编号或ID>", "history", True),
        ("archive", "/archive", "history", True),
        ("rename", "/rename <名称>", "local_history", True),
        ("unarchive", "/unarchive <编号或ID>", "local_history", True),
        ("del", "/del", "local_history", True),
        ("approval", "/ai approval · /ai answer <问题ID> <回答>", "all", False),
    ),
    "设置": (
        ("agent", "/agent [on|off|status]", "admin", True),
        (
            "provider",
            "/provider [chat|tts|stt] [编号或名称|default|--inherit]"
            " · /provider all --inherit",
            "admin",
            True,
        ),
        (
            "model",
            "/model [chat|tts|stt] [编号|模型全名|group:组名|default]",
            "admin",
            True,
        ),
        ("persona", "/persona list|view <名称>|<名称>|unset", "admin", True),
        ("llm", "/llm status|on|off|default", "admin", True),
        ("runner", "/ai runner status（全局切换在 WebUI）", "admin", False),
        (
            "dsh",
            "/ai dsh status|ls|new|switch <ID>|reset|archive|model|thinking|mode",
            "dsh",
            False,
        ),
    ),
    "记忆": (
        (
            "memory",
            "/ai memory list|search <词>|add <内容>|del <ID>|organize",
            "all",
            False,
        ),
    ),
    "任务": (
        ("proactive", "/ai proactive status|on|off（仅本群）", "super_group", False),
        (
            "task",
            "/ai task list · /ai task show|pause|resume|run|del <计划ID>"
            " · /ai task stop <计划ID> <运行ID>",
            "all",
            False,
        ),
    ),
}
ALIASES = {name for rows in COMMANDS.values() for name, _, _, alias in rows if alias}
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
    if name in LEGACY:
        return (LEGACY[name] + " " + rest).rstrip()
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
    head = text.split(maxsplit=1)[0] if text.startswith("/") else ""
    return head[1:] not in ALIASES, None
