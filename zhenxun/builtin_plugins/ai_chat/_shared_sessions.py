"""将可核验的旧本地 Agent 对话原地接入实例会话。"""

import re

from zhenxun.models.ai_chat_conversation import AIChatConversation
from zhenxun.models.ai_chat_scene import AIChatScene
from zhenxun.services.ai.run import shared_agent

LEGACY = re.compile(r"ai_chat:[^:]+:personal:[0-9a-f]{64}")


async def candidates(archived=False, *, require_proof=False):
    """只列出确实登记在旧 Agent 场景下且 ID 归属一致的本地会话。"""
    from ._sessions import ConversationConflict, scene_key

    rows = await AIChatConversation.filter(
        scene_id__contains=":personal:", archived=archived
    ).exclude(scene_id=shared_agent.SCENE)
    rows = [row for row in rows if LEGACY.fullmatch(row.scene_id)]
    if not rows:
        return []
    scenes = set(
        await AIChatScene.filter(
            scene_id__in={row.scene_id for row in rows}
        ).values_list("scene_id", flat=True)
    )
    from zhenxun.models.ai_agent_run import AIAgentRun

    proven = set()
    for scene in scenes:
        runs = AIAgentRun.filter(
            session_id__in=[r.session_id for r in rows if r.scene_id == scene],
            source__in=["qq", "webui"],
        )
        before = None
        while True:
            page = runs if before is None else runs.filter(id__lt=before)
            batch = await page.order_by("-id").limit(32).values("id", "details")
            if any((r["details"] or {}).get("personal_scene") == scene for r in batch):
                proven.add(scene)
                break
            if len(batch) < 32:
                break
            before = batch[-1]["id"]
    if missing := scenes - proven:
        # 旧开关是服务端核验身份后写入的；不要求当时的 Bot 仍在线。
        for bot in {s.split(":", 2)[1] for s in missing}:
            for settings in await AIChatScene.filter(
                scene_id__startswith=f"ai_chat:{bot}:"
            ).values_list("settings", flat=True):
                entries = (settings or {}).get("_personal_entries", [])
                if isinstance(entries, list):
                    proven.update(
                        s for s in entries if isinstance(s, str) and s in missing
                    )
    trusted = scenes & proven
    eligible = [
        row
        for row in rows
        if row.scene_id in trusted and scene_key(row.session_id) == row.scene_id
    ]
    if require_proof and not eligible:
        raise ConversationConflict("旧 Agent 的场景或使用记录不足，未自动接管。")
    return eligible


async def newest():
    """按已确认对话活动排序，同一时间用稳定的会话 ID 打破平局。"""
    from ._sessions import ConversationConflict

    items = await candidates(require_proof=True)
    if not items and await candidates(archived=True, require_proof=True):
        raise ConversationConflict("旧 Agent 对话已归档，请显式新建或选择。")
    if not items:
        for scene, current in await AIChatScene.filter(
            scene_id__contains=":personal:", current_id__isnull=False
        ).values_list("scene_id", "current_id"):
            if (
                LEGACY.fullmatch(scene)
                and not await AIChatConversation.filter(
                    scene_id=scene, session_id=current
                ).exists()
            ):
                raise ConversationConflict("旧 Agent 的当前指向不可核验，未新建。")
        return None
    if len(items) == 1:
        await idle(items[0].session_id)
        return items[0]
    ranked = [
        (await shared_agent.last_activity(item.session_id), item.session_id, item)
        for item in items
    ]
    for _, _, item in sorted(ranked, key=lambda entry: entry[:2], reverse=True):
        try:
            await idle(item.session_id)
        except ConversationConflict:
            continue
        return item
    raise ConversationConflict("旧 Agent 均在运行或整理记忆，未切换。")


async def idle(*ids, protect_history=False):
    """核验待切换的本地历史、整理任务和实际运行。"""
    from ._memory import Memory
    from ._sessions import ConversationConflict

    try:
        await shared_agent.check_receipts(*ids, protect_history=protect_history)
        shared_agent.check_live(*ids)
    except ValueError as exc:
        raise ConversationConflict(str(exc)) from exc
    if any(
        task and not task.done()
        for sid in ids
        for task in (Memory._session_tasks.get(sid), Memory._summary_tasks.get(sid))
    ):
        raise ConversationConflict("共享会话正在整理记忆，请稍后再切换。")


async def transfer(db, item, source):
    """在选择事务中核对并转移目标对话，保留原历史 ID 和原场景的其他对话。"""
    from ._sessions import ConversationConflict

    if not source or not await AIChatScene.filter(
        id=source.id, revision=source.revision, current_id=source.current_id
    ).using_db(db).update(
        revision=source.revision + 1,
        current_id=None if source.current_id == item.session_id else source.current_id,
    ):
        raise ConversationConflict("旧 Agent 的选择已改变，未接管。")
    if (
        not await AIChatConversation.filter(
            id=item.id,
            scene_id=source.scene_id,
            session_id=item.session_id,
            archived=item.archived,
            name=item.name,
        )
        .using_db(db)
        .update(scene_id=shared_agent.SCENE)
    ):
        raise ConversationConflict("目标对话已变化，未接管。")
