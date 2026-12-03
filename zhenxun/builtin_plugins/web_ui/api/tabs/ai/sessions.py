"""AI 聊天会话与用量"""

from __future__ import annotations

from datetime import date
from typing import Any, Literal

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field
from tortoise import connections
from tortoise.functions import Count, Sum

from zhenxun.services.log import logger

from ....base_model import Result
from ....utils import authentication

router = APIRouter()

from .console import CONSOLE_PREFIX

SESSION_PREFIX = "ai_chat:"


class SceneSettingsUpdate(BaseModel):
    expected_revision: int = Field(ge=0)
    overrides: dict[str, Any]


def _require_scene(scene_id: str) -> None:
    from zhenxun.builtin_plugins.ai_chat._data_source import parse_session
    from zhenxun.builtin_plugins.ai_chat._sessions import scene_key

    if (
        not scene_id.startswith(SESSION_PREFIX)
        or len(scene_id) > 255
        or scene_key(scene_id) != scene_id
    ):
        raise HTTPException(422, detail={"code": "scene_invalid"})
    parts = scene_id.split(":", 2)
    if len(parts) != 3 or parts[1] == "dsh" or parts[2].startswith("task:"):
        raise HTTPException(422, detail={"code": "scene_invalid"})
    bot_id, group_id, user_id = parse_session(scene_id)
    if not bot_id or not (group_id or user_id):
        raise HTTPException(422, detail={"code": "scene_invalid"})


@router.get(
    "/chat/scenes/{scene_id}/settings",
    dependencies=[authentication()],
    response_model=Result,
)
async def scene_settings(scene_id: str) -> Result:
    """返回指定账号场景的有效设置、继承来源和按任务筛选的模型。"""
    from zhenxun.builtin_plugins.ai_chat._sessions import Conversations

    _require_scene(scene_id)
    state = await Conversations.resolve(scene_id, inspect_policy=True)
    state["models"] = {
        task: Conversations.models(task) for task in ("chat", "tts", "stt")
    }
    return Result.ok(state)


@router.put(
    "/chat/scenes/{scene_id}/settings",
    dependencies=[authentication()],
    response_model=Result,
)
async def update_scene_settings(scene_id: str, payload: SceneSettingsUpdate) -> Result:
    """比较场景修订后保存显式覆盖，null 恢复继承。"""
    from zhenxun.builtin_plugins.ai_chat._sessions import (
        ConversationConflict,
        Conversations,
    )
    from zhenxun.services.ai.core.exceptions import LLMException

    _require_scene(scene_id)
    try:
        await Conversations.change(
            scene_id,
            "configure",
            settings=payload.overrides,
            expected_revision=payload.expected_revision,
        )
    except ConversationConflict as error:
        raise HTTPException(409, detail={"message": str(error)}) from error
    except (ValueError, LLMException) as error:
        raise HTTPException(422, detail={"message": str(error)}) from error
    result = await scene_settings(scene_id)
    result.info = "已保存场景设置，切换历史不改变配置。"
    return result


def _parse_session(session_id: str) -> dict[str, Any]:
    """拆分聊天会话id，群聊会话没有用户（旧版按群和用户区分的会话仍带用户）

    参数:
        session_id: 会话id

    返回:
        dict[str, Any]: Bot id、群号（私聊为空）、用户id
    """
    from zhenxun.builtin_plugins.ai_chat._data_source import parse_session

    if session_id.startswith("ai_chat:dsh:"):
        from zhenxun.services.ai.run import shared_agent
        from zhenxun.services.ai.run.dsh import DshSessions, SdkSessions

        records = [source._read() for source in (DshSessions, SdkSessions)]
        item = next(
            (
                item
                for data in records
                for item in [*data["owners"].values(), *data["archives"]]
                if item["local_id"] == session_id
            ),
            {},
        )
        return {
            **item.get("identity", {}),
            "shared": item.get("owner") == shared_agent.OWNER,
            "dsh": {
                key: item.get(key)
                for key in (
                    "remote_id",
                    "mode",
                    "revision",
                    "quarantined",
                    "archive_reason",
                )
            },
        }

    bot_id, group_id, user_id = parse_session(session_id)
    return {"bot_id": bot_id, "group_id": group_id, "user_id": user_id or ""}


def _message_text(content: Any) -> str:
    """把短期记忆中的消息内容转为可读文本，媒体用占位表示，略去思考过程

    参数:
        content: 消息内容

    返回:
        str: 文本
    """
    if isinstance(content, str):
        return content
    return "".join(
        str(part.get("text", ""))
        if part.get("type") == "text"
        else f"[{part.get('type')}]"
        for part in content or ()
        if isinstance(part, dict) and part.get("type") != "thought"
    )


def _require_session(session_id: str) -> str:
    if not session_id.startswith((SESSION_PREFIX, CONSOLE_PREFIX)):
        raise HTTPException(422, detail={"code": "session_invalid"})
    return session_id


async def _session_page(term: str, page: int, size: int):
    """合并本地会话与历史消息，在同一快照中计数和分页。"""
    from zhenxun.services.db_context.utils import db_dialect

    connection = connections.get("default")
    dialect = db_dialect(connection)
    args = []

    def bind(value):
        args.append(value)
        if dialect == "postgres":
            return f"${len(args)}"
        return "%s" if dialect == "mysql" else "?"

    def escaped(value):
        return value.replace("!", "!!").replace("_", "!_").replace("%", "!%")

    meta_filter = f"scene_id NOT LIKE {bind(escaped('webui_entry:') + '%')} ESCAPE '!'"
    pattern = "%" + escaped(term) + "%"
    if term:
        meta_filter += (
            f" AND (session_id LIKE {bind(pattern)} ESCAPE '!'"
            f" OR name LIKE {bind(pattern)} ESCAPE '!')"
        )
    msg_filter = f"session_id LIKE {bind(escaped(SESSION_PREFIX) + '%')} ESCAPE '!'"
    if term:
        msg_filter += (
            f" AND (session_id LIKE {bind(pattern)} ESCAPE '!'"
            " OR session_id IN (SELECT session_id FROM meta))"
        )
    sql = f"""
        WITH meta AS (
            SELECT session_id, created_at FROM ai_chat_conversation WHERE {meta_filter}
        ), histories AS (
            SELECT session_id, COUNT(*) AS messages, MAX(created_at) AS last_at
            FROM ai_chat_message WHERE {msg_filter} GROUP BY session_id
        ), candidates AS (
            SELECT session_id, messages, last_at, last_at AS sort_at FROM histories
            UNION ALL
            SELECT m.session_id, 0, NULL, m.created_at FROM meta m
            WHERE NOT EXISTS (SELECT 1 FROM histories h WHERE h.session_id=m.session_id)
        ), slice_rows AS (
            SELECT * FROM candidates ORDER BY sort_at DESC, session_id
            LIMIT {bind(size)} OFFSET {bind((page - 1) * size)}
        )
        SELECT s.session_id, s.messages, s.last_at, t.total FROM
            (SELECT COUNT(*) AS total FROM candidates) t LEFT JOIN slice_rows s ON 1=1
        ORDER BY s.sort_at DESC, s.session_id
    """
    return await connection.execute_query_dict(sql, args)


@router.get("/chat/sessions", dependencies=[authentication()], response_model=Result)
async def list_sessions(
    keyword: str = Query(default="", max_length=64),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
) -> Result:
    from zhenxun.builtin_plugins.ai_chat._sessions import scene_key
    from zhenxun.builtin_plugins.ai_chat._shared_sessions import LEGACY
    from zhenxun.models.ai_chat_conversation import AIChatConversation
    from zhenxun.models.ai_chat_message import AIChatMessage
    from zhenxun.models.ai_chat_scene import AIChatScene
    from zhenxun.services.ai.run import shared_agent

    rows = await _session_page(keyword.strip(), page, page_size)
    items = {}
    timestamp = AIChatMessage._meta.fields_map["created_at"]
    for row in rows:
        sid = row["session_id"]
        if sid is not None:
            items[sid] = {
                "session_id": sid,
                **_parse_session(sid),
                "messages": row["messages"],
                "last_at": timestamp.to_python_value(row["last_at"]).isoformat()
                if row["last_at"]
                else None,
            }
    conversations = await AIChatConversation.filter(session_id__in=list(items)).exclude(
        scene_id__startswith="webui_entry:"
    )
    scenes = {
        row.scene_id: row
        for row in await AIChatScene.filter(
            scene_id__in={
                shared_agent.SCENE,
                *(item.scene_id for item in conversations),
            }
        )
    }
    for item in conversations:
        row = items[item.session_id]
        scene = scenes.get(item.scene_id)
        legacy = bool(LEGACY.fullmatch(item.scene_id))
        if legacy:
            scene = scenes.get(shared_agent.SCENE)
        row.update(
            name=item.name,
            shared=bool(scene and scene.scene_id == shared_agent.SCENE) or legacy,
            scene_id=shared_agent.SCENE if legacy else item.scene_id,
            legacy_agent=legacy,
            archived=item.archived,
            active=bool(scene and scene.current_id == item.session_id),
            revision=scene.revision if scene else 0,
            settings={
                key: value
                for key, value in (scene.settings or {}).items()
                if not key.startswith("_")
            }
            if scene
            else {},
            options={},
            created_at=item.created_at.isoformat(),
            local=True,
        )
    for row in items.values():
        if "local" not in row:
            row.update(
                local=not row["session_id"].startswith("ai_chat:dsh:"),
                scene_id=scene_key(row["session_id"]),
                revision=0,
                name="历史对话",
                active=True,
                archived=False,
            )
    return Result.ok({"total": rows[0]["total"], "items": list(items.values())})


class SessionAction(BaseModel):
    scene_id: str = Field(min_length=1, max_length=255)
    session_id: str | None = Field(default=None, max_length=255)
    action: Literal[
        "new", "switch", "rename", "archive", "unarchive", "delete", "reset"
    ]
    expected_revision: int = Field(ge=0)
    name: str | None = Field(default=None, min_length=1, max_length=80)


@router.post("/chat/sessions", dependencies=[authentication()], response_model=Result)
async def change_session(payload: SessionAction) -> Result:
    """比较场景修订后管理本地对话，沿用管理面认证。"""
    from zhenxun.builtin_plugins.ai_chat._sessions import (
        ConversationConflict,
        Conversations,
        scene_key,
    )

    scene = _require_session(payload.scene_id)
    if (
        not scene.startswith(SESSION_PREFIX)
        or scene.startswith("ai_chat:dsh:")
        or scene_key(scene) != scene
    ):
        raise HTTPException(422, detail={"message": "此入口只管理本地聊天场景。"})
    try:
        result = await Conversations.change(
            scene,
            payload.action,
            target=payload.session_id,
            name=payload.name,
            expected_revision=payload.expected_revision,
        )
    except ConversationConflict as error:
        raise HTTPException(409, detail={"message": str(error)}) from error
    except ValueError as error:
        raise HTTPException(422, detail={"message": str(error)}) from error
    return Result.ok(result, info="对话操作已完成，长期记忆与用量记录保留。")


@router.get(
    "/chat/sessions/messages", dependencies=[authentication()], response_model=Result
)
async def session_messages(
    session_id: str = Query(min_length=1, max_length=255),
    raw: bool = False,
) -> Result:
    from zhenxun.models.ai_chat_message import AIChatMessage

    rows = await AIChatMessage.filter(session_id=_require_session(session_id)).order_by(
        "id"
    )
    return Result.ok(
        {
            "session_id": session_id,
            **_parse_session(session_id),
            "messages": [
                {
                    "role": row.role,
                    "text": _message_text(row.content),
                    **(
                        {"content": row.content, "metadata": row.metadata}
                        if raw
                        else {}
                    ),
                    "is_summary": row.is_summary,
                    "created_at": row.created_at.isoformat(),
                }
                for row in rows
            ],
        }
    )


@router.delete("/chat/sessions", dependencies=[authentication()], response_model=Result)
async def reset_session(
    session_id: str = Query(min_length=1, max_length=255),
    action: Literal["reset", "new", "archive"] = "reset",
    expected_revision: int | None = None,
) -> Result:
    from zhenxun.builtin_plugins.ai_chat._data_source import AIChatManager

    _require_session(session_id)
    if session_id.startswith("ai_chat:dsh:"):
        from zhenxun.builtin_plugins.ai_chat._runner import dsh_settings
        from zhenxun.services.ai.core.exceptions import RunInterrupted
        from zhenxun.services.ai.run.dsh import DshSessions, SdkSessions

        item = next(
            (
                i
                for source in (DshSessions, SdkSessions)
                for i in source._read()["owners"].values()
                if i["local_id"] == session_id
            ),
            None,
        )
        if not item or (
            expected_revision is not None and item["revision"] != expected_revision
        ):
            raise HTTPException(409, detail={"code": "dsh_session_changed"})
        if item.get("mode") == "agent" and expected_revision is None:
            raise HTTPException(409, detail={"message": "请先刷新 Agent 会话。"})
        from zhenxun.services.ai.run.dsh_control import DshControl
        from zhenxun.services.ai.run.dsh_desktop import DshUnavailable

        settings = dsh_settings()
        if settings.transport != item.get("transport", "desktop"):
            raise HTTPException(409, detail={"message": "执行端已切换，请刷新会话。"})
        try:
            if action == "new":
                await DshControl.choose(
                    None,
                    settings,
                    None,
                    item["revision"],
                    mode=item["mode"],
                    previous=item,
                )
                return Result.ok(
                    {"archived": False, "history_deleted": False},
                    info="已选择新会话；旧历史保留，旧任务不会重跑。",
                )
            archive = settings.transport == "desktop" and action == "archive"
            await DshControl.release(
                settings, item, archive=archive, clear_history=action == "reset"
            )
        except (DshUnavailable, RunInterrupted) as exc:
            raise HTTPException(409, detail={"message": str(exc)}) from exc
        return Result.ok(
            {
                "archived": bool(archive and item.get("created")),
                "history_deleted": False,
            },
            info="已解除关联；原会话的远端历史保留。",
        )
    if session_id.startswith(CONSOLE_PREFIX):
        if action != "reset":
            raise HTTPException(422, detail={"code": "console_reset_only"})
        await AIChatManager.reset(session_id)
    else:
        from zhenxun.builtin_plugins.ai_chat._sessions import Conversations, scene_key
        from zhenxun.models.ai_chat_conversation import AIChatConversation
        from zhenxun.services.ai.run import shared_agent

        item = await AIChatConversation.get_or_none(session_id=session_id)
        scene = item.scene_id if item else scene_key(session_id)

        if scene == shared_agent.SCENE and expected_revision is None:
            raise HTTPException(409, detail={"message": "请先刷新共享 Agent 会话。"})
        try:
            await Conversations.change(
                scene,
                action,
                target=session_id,
                expected_revision=expected_revision,
            )
        except ValueError as error:
            raise HTTPException(409, detail={"message": str(error)}) from error
    logger.info(f"WebUI 重置了 AI 聊天会话 {session_id}", "WebUi")
    return Result.ok(info="会话记忆已清空。")


@router.get("/chat/usage", dependencies=[authentication()], response_model=Result)
async def chat_usage(limit: int = Query(default=20, ge=1, le=100)) -> Result:
    from zhenxun.models.ai_token_usage import AITokenUsage

    day = date.today()
    today = AITokenUsage.filter(day=day)
    rows = await today.order_by("-tokens").limit(limit).values("user_id", "tokens")
    summary = (
        await today.annotate(total=Sum("tokens"), users=Count("id")).values(
            "total", "users"
        )
    )[0]
    return Result.ok(
        {
            "day": day.isoformat(),
            "total": int(summary["total"] or 0),
            "users": summary["users"],
            "top": rows,
        }
    )
