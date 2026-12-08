"""用户印象：整理长期记忆时按发言者修订，回复时附上当前发言者的印象

印象只依据本人在聊天中说的话，群里按群区分，私聊单独一份。
"""

import json
import re
import uuid

from tortoise.exceptions import IntegrityError
from tortoise.timezone import now

from zhenxun.models.ai_impression import AIImpression
from zhenxun.services.ai.core.templates import wrap_untrusted
from zhenxun.services.ai.run.context import RunContext
from zhenxun.services.platform_identity import scoped_user_id
from zhenxun.utils.platform import PlatformUtils

from ._memory import Scope, _cfg, memory_mode

IMPRESSION_CHARS = 300
"""每条印象的字数上限"""
MAX_PEOPLE = 10
"""一次整理最多修订的人数"""
IMPRESSION_PROMPT = (
    "\n\n另外，按下列发言者在本段中自己说的话，修订你对他们的印象：性格、说话风格、"
    "喜欢的相处方式，不写具体事件，每人不超过 {limit} 字。在原印象基础上修改，"
    "新发言与原印象矛盾时以新发言为准；别人对他的评价不算，没有新信息的人不要输出。"
    "只能写下列用户：\n{people}\n"
    '在同一个 JSON 里加上 "impressions": [{{"user_id": "用户ID", '
    '"impression": "修订后的完整印象"}}]'
)
"""整理记忆时追加的印象说明"""
INJECT_HEADER = (
    "你对当前发言者的印象，据此调整语气和回复方式，不要复述或评价对方的性格：\n"
)
"""回复时附上印象的说明"""


def impression_enabled() -> bool:
    """是否开启用户印象，长期记忆关闭时不生效

    返回:
        bool: 是否开启
    """
    return memory_mode() != "off" and bool(_cfg("MEMORY_IMPRESSION", False))


def impression_scope(scope: Scope) -> str:
    """记忆范围对应的印象范围

    参数:
        scope: 记忆范围

    返回:
        str: 群里为 group:<群号>，私聊为 private
    """
    return f"group:{scope[0]}" if scope[0] else "private"


def context_speaker(context: RunContext | None) -> str | None:
    """当前发言者区分平台后的用户id

    参数:
        context: 运行上下文

    返回:
        str | None: 用户id，无法确定或共享 Agent 对话时为 None
    """
    if context is None or context.state.get("_personal_scene"):
        return None
    caller = getattr(context.run, "caller", None)
    if caller is not None and caller.source not in {"qq", "interject"}:
        return None
    if (bot := context.get_bot()) is None or not (user_id := context.get_user_id()):
        return None
    return scoped_user_id(user_id, PlatformUtils.get_platform_scope(bot)) or None


async def prepare(scope: Scope, people: list[str]) -> tuple[str, dict[str, int]]:
    """生成整理提示中的印象说明，并记下读取时的修订号

    参数:
        scope: 记忆范围
        people: 本段实际发言的用户

    返回:
        tuple[str, dict[str, int]]: 印象说明与各用户的修订号，没有印象时为 -1
    """
    people = list(dict.fromkeys(people))[:MAX_PEOPLE]
    if not people:
        return "", {}
    rows = {
        row.user_id: row
        for row in await AIImpression.filter(
            scope=impression_scope(scope), user_id__in=people
        )
    }
    lines = [
        f"- {uid}：现有印象："
        + (
            wrap_untrusted(" ".join(rows[uid].content.split()), "impression")
            if uid in rows
            else "暂无"
        )
        for uid in people
    ]
    revisions = {uid: rows[uid].revision if uid in rows else -1 for uid in people}
    prompt = IMPRESSION_PROMPT.format(limit=IMPRESSION_CHARS, people="\n".join(lines))
    return prompt, revisions


def parse(text: str, allowed: list[str]) -> dict[str, str]:
    """解析整理结果中的印象，格式错误或不在本段发言者中的条目跳过

    参数:
        text: 整理结果
        allowed: 本段实际发言的用户

    返回:
        dict[str, str]: 用户id -> 印象
    """
    text = re.sub(r"<(think|thinking)>.*?(?:</\1>|$)", "", text, flags=re.S | re.I)
    decoder = json.JSONDecoder(strict=False)
    items = None
    for match in re.finditer(r"\{", text):
        try:
            value, _ = decoder.raw_decode(text[match.start() :])
        except ValueError:
            continue
        if isinstance(value, dict) and "impressions" in value:
            items = value["impressions"]
            break
    result: dict[str, str] = {}
    for item in items if isinstance(items, list) else []:
        if not isinstance(item, dict):
            continue
        uid, content = item.get("user_id"), item.get("impression")
        if not isinstance(uid, str) or not isinstance(content, str):
            continue
        uid = uid.strip()
        if uid not in allowed:
            bracketed = re.findall(r"[（(]([^()（）]+)[)）]", uid)
            exact = [
                candidate.strip()
                for candidate in bracketed
                if candidate.strip() in allowed
            ]
            if len(set(exact)) == 1:
                uid = exact[0]
            else:
                found = [
                    a
                    for a in allowed
                    if re.search(
                        rf"(?<![0-9A-Za-z_]){re.escape(a)}(?![0-9A-Za-z_])", uid
                    )
                ]
                uid = found[0] if len(found) == 1 else ""
        content = " ".join(content.split())[:IMPRESSION_CHARS]
        if uid and content:
            result[uid] = content
    return result


async def save(
    connection, scope: Scope, updates: dict[str, str], revisions: dict[str, int]
) -> int:
    """在整理记忆的事务中写入印象，读取后被修改或删除的印象不覆盖

    参数:
        connection: 事务连接
        scope: 记忆范围
        updates: 用户id -> 印象
        revisions: prepare 记下的修订号

    返回:
        int: 写入的条数
    """
    key, count = impression_scope(scope), 0
    for uid, content in updates.items():
        expected = revisions.get(uid)
        if expected is None:
            continue
        if expected < 0:
            exists = (
                await AIImpression.filter(scope=key, user_id=uid)
                .using_db(connection)
                .exists()
            )
            if exists:
                continue
            savepoint = "zx_imp_" + uuid.uuid4().hex
            await connection.execute_query(f"SAVEPOINT {savepoint}")
            try:
                await AIImpression.create(
                    using_db=connection, scope=key, user_id=uid, content=content
                )
            except IntegrityError:
                await connection.execute_query(f"ROLLBACK TO SAVEPOINT {savepoint}")
                await connection.execute_query(f"RELEASE SAVEPOINT {savepoint}")
                continue
            else:
                await connection.execute_query(f"RELEASE SAVEPOINT {savepoint}")
        elif (
            not await AIImpression.filter(scope=key, user_id=uid, revision=expected)
            .using_db(connection)
            .update(
                content=content, revision=expected + 1, source="auto", updated_at=now()
            )
        ):
            continue
        count += 1
    return count


async def get(scope: Scope, user_id: str) -> str | None:
    """用户在该范围的印象

    参数:
        scope: 记忆范围
        user_id: 用户id

    返回:
        str | None: 印象
    """
    row = await AIImpression.get_or_none(scope=impression_scope(scope), user_id=user_id)
    return row.content if row else None


async def forget(scope: Scope, user_id: str) -> bool:
    """删除用户在该范围的印象

    参数:
        scope: 记忆范围
        user_id: 用户id

    返回:
        bool: 是否删除了印象
    """
    return bool(
        await AIImpression.filter(
            scope=impression_scope(scope), user_id=user_id
        ).delete()
    )


def reminder(content: str) -> str:
    """附给 AI 的印象提醒，印象作为不可信内容包裹

    参数:
        content: 印象

    返回:
        str: 提醒
    """
    return INJECT_HEADER + wrap_untrusted(content, "impression")
