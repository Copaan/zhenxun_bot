from contextlib import contextmanager
import json
import os
from pathlib import Path, PureWindowsPath
import re
import tempfile
from typing import TypeGuard

from nonebot_plugin_alconna import File, Image, UniMessage

from zhenxun.configs.path_config import TEMP_PATH
from zhenxun.services.log import logger
from zhenxun.utils.platform import PlatformUtils

from ._reply import DeliveryResult, _deliver, delivery_target
from ._safety import Safety

MAX_BYTES = 8 * 1024 * 1024


@contextmanager
def export_slot(context, binding):
    """为本轮 OneBot 定向 Agent 预留临时导出路径，关闭句柄避免阻塞覆盖写入。"""
    caller = context.run.caller
    if not (
        caller
        and caller.source == "qq"
        and caller.platform == "qq_client"
        and binding.get("native")
    ):
        yield None
        return
    cwd = binding.get("cwd")
    if (
        not cwd
        and binding.get("sdk_home")
        and re.fullmatch(r"zx-[0-9a-f]{32}", binding.get("remote_id", ""))
    ):
        cwd = Path(binding["sdk_home"]) / "agent" / "workspace" / binding["remote_id"]
    try:
        if cwd and not binding.get("cwd"):
            cwd.mkdir(parents=True, exist_ok=True)
        fd, path = tempfile.mkstemp(prefix=".zx-export-", dir=cwd)
        os.close(fd)
    except OSError:
        logger.warning("本轮无法创建附件导出文件", "ai_chat")
        yield None
        return
    context.state["_attachment_export_path"] = path
    try:
        yield None, path
    finally:
        context.state.pop("_attachment_export_path", None)
        try:
            Path(path).unlink(missing_ok=True)
        except OSError:
            logger.warning("本轮附件临时文件未能清理", "ai_chat")


def export_instruction(path):
    """生成该轮附件的导出约定。"""
    return (
        f"仅当用户明确要求发文件或图片时，将成品写入 {path}（最多 8 MiB），"
        '并在回复最后一行单独写 {"qq_attachment":"文件名.扩展名"} 由机器人发送；'
        "如另有表情标记，放在附件声明之前的正文末尾。无附件时直接正常回复，不要提及临时路径。"
    )


def _valid_attachment_name(name: object) -> TypeGuard[str]:
    """校验附件展示文件名，禁止路径穿越、控制字符和系统保留名。"""
    if not isinstance(name, str):
        return False
    name = name.strip()
    if not 1 <= len(name) <= 120 or name in {".", ".."} or name[-1] in ". ":
        return False
    if any(c in name for c in '/\\:*?"<>|\x00\r\n') or any(ord(c) < 32 for c in name):
        return False
    if PureWindowsPath(name).is_reserved():
        return False
    return not Safety.filter_output(name)[1]


def split_declaration(text: str) -> tuple[str, str | None]:
    """分离代码外的附件控制行。仅接受唯一的末行声明，错位或重复返回空声明。"""
    from ._reply import _segments

    if '"qq_attachment"' not in text:
        return text, None
    body, declarations = [], []
    for code, block in _segments(text.strip()):
        for line in block.split("\n"):
            if not code and re.match(r'^\s*\{\s*"qq_attachment"\s*:', line):
                declarations.append((len(body), line.strip()))
            else:
                body.append(line)
    if not declarations:
        return text, None
    position, line = declarations[0]
    valid = len(declarations) == 1 and position == len(body)
    return "\n".join(body).strip(), line if valid else ""


def tool_attachment_error(context, text: str) -> str | None:
    """普通发送与语音只接收正文，不发送附件控制行和临时路径。"""
    path = context.state.get("_attachment_export_path")
    if path and path in text:
        return "不能发送附件临时路径，请只传入正文。"
    if split_declaration(text)[1] is None:
        return None
    if path:
        return "这里只接收正文，附件声明请单独放在最终回复末行。"
    return "当前会话不支持发送附件，请只传入正文。"


def collect_export(context, slot, text):
    """校验交付声明并读取预留路径的有限字节，保留模型伴随正文。"""
    _, path = slot
    target = Path(path)
    body, line = split_declaration(text)
    try:
        size = (
            0 if not target.exists() or target.is_symlink() else target.stat().st_size
        )
    except OSError:
        size = 0
    if not size and line is None:
        return text.replace(path, "[临时文件]")
    try:
        obj = json.loads(line) if line else {}
        name = obj.get("qq_attachment") if isinstance(obj, dict) else None
        if not _valid_attachment_name(name):
            raise ValueError
        name = name.strip()
        if target.is_symlink() or not 0 < size <= MAX_BYTES:
            raise ValueError
        with target.open("rb") as stream:
            data = stream.read(MAX_BYTES + 1)
        if not 0 < len(data) <= MAX_BYTES:
            raise ValueError
    except (KeyError, TypeError, ValueError, OSError):
        kept = body.replace(path, "[临时文件]").strip()
        context.run.operations["attachment"] = {
            "status": "invalid",
            "notice_only": not kept,
        }
        notice = "（附件未能发送：请确保文件非空、不超过 8 MiB 且文件名有效。）"
        return f"{kept}\n\n{notice}" if kept else notice
    context.state["_qq_attachment"] = (name, data)
    if context.run.reply_control and context.run.reply_control.closed:
        context.run.reply_control.closed = False
        context.run.operations.setdefault("dsh", {})["reply_completion_reopened"] = (
            "pending_attachment"
        )
    kept = body.replace(path, "[临时文件]").strip()
    return kept or f"[附件：{name}]"


async def send_export(context, payload, result: DeliveryResult):
    """在当前调用者的目标内投递一次，图片传字节，文件使用独立上传快照。"""
    ops = context.run.operations
    if "attachment" in ops:
        return
    name, data = payload
    record = ops["attachment"] = {"name": name, "status": "failed"}
    bot, caller = context.get_bot(), context.run.caller
    check = context.state.get("_dsh_authorization_check")
    if not (
        caller
        and caller.source == "qq"
        and bot
        and caller.bot_id == bot.self_id
        and PlatformUtils.get_platform_scope(bot) == caller.platform == "qq_client"
        and check
        and await check() == "agent"
    ):
        result.status, result.error = "failed", "当前会话无附件发送权限"
        return

    async def send(message, first):
        return await PlatformUtils.send_message(
            bot, caller.user_id, caller.group_id, message
        )

    from contextlib import ExitStack

    with ExitStack() as cleanup:
        try:
            if data.startswith(
                (b"\x89PNG\r\n\x1a\n", b"\xff\xd8\xff", b"GIF87a", b"GIF89a")
            ) or (data.startswith(b"RIFF") and data[8:12] == b"WEBP"):
                segment = Image(raw=data, name=name)
            else:
                folder = cleanup.enter_context(
                    tempfile.TemporaryDirectory(
                        prefix="zx-qq-upload-",
                        dir=TEMP_PATH,
                        ignore_cleanup_errors=True,
                    )
                )
                path = Path(folder) / name
                path.write_bytes(data)
                segment = File(path=path, name=name)
        except OSError:
            result.status, result.error = "failed", "无法准备临时上传文件"
            return
        try:
            await _deliver(
                f"[附件：{name}]",
                bot,
                send,
                result=result,
                context=context,
                target=delivery_target(bot, caller.group_id, caller.user_id),
                chunks=[(UniMessage(segment), f"[附件：{name}]")],
            )
        finally:
            record["status"] = (
                "unknown"
                if result.uncertain
                else "sent"
                if result.status == "sent"
                else "failed"
            )
