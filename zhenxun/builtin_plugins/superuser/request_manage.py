import asyncio

from arclet.alconna import Args, Option
from arclet.alconna.typing import CommandMeta
from nonebot.adapters import Bot, Event
from nonebot.permission import SUPERUSER
from nonebot.plugin import PluginMetadata
from nonebot.rule import to_me
from nonebot_plugin_alconna import (
    Alconna,
    AlconnaQuery,
    Arparma,
    Match,
    Query,
    Reply,
    on_alconna,
    store_true,
)
from nonebot_plugin_alconna.uniseg.tools import reply_fetch
from nonebot_plugin_uninfo import Uninfo

from zhenxun import ui
from zhenxun.configs.config import BotConfig
from zhenxun.configs.utils import PluginExtraData
from zhenxun.models.fg_request import FgRequest
from zhenxun.services.avatar_service import avatar_service
from zhenxun.services.log import logger
from zhenxun.utils.enum import PluginType, RequestHandleType, RequestType
from zhenxun.utils.exception import NotFoundError, RequestHandledError
from zhenxun.utils.message import MessageUtils

usage = """
查看请求
清空请求
同意请求 [id]
拒绝请求 [id]
忽略请求 [id]

特别的，在引用消息时，可以不指定id
/引用消息 同意请求
/引用消息 拒绝请求
/引用消息 忽略请求
""".strip()


__plugin_meta__ = PluginMetadata(
    name="请求处理",
    description="好友与邀请群组请求处理",
    usage=usage,
    extra=PluginExtraData(
        author="HibiKier",
        version="0.1",
        plugin_type=PluginType.SUPERUSER,
        superuser_guide={
            "请求与黑名单": [
                ("待办请求", "查看请求"),
                ("同意请求", "同意请求 〈编号〉"),
                ("拒绝请求", "拒绝请求 〈编号〉"),
            ]
        },
    ).to_dict(),
)


_req_matcher = on_alconna(
    Alconna(
        "请求处理",
        Args["handle", ["a", "r", "i"]]["id?", int],
        meta=CommandMeta(
            description="请求处理",
            usage=usage,
            example="同意请求 20",
            compact=True,
        ),
    ),
    permission=SUPERUSER,
    priority=1,
    rule=to_me(),
    block=True,
)

_read_matcher = on_alconna(
    Alconna(
        "查看请求",
        Option("-f|--friend", action=store_true, help_text="查看好友请求"),
        Option("-g|--group", action=store_true, help_text="查看群组请求"),
        meta=CommandMeta(
            description="查看所有请求或好友群组请求",
            usage="查看请求\n查看请求 -f\n查看请求-g",
            example="查看请求 -f",
            compact=True,
        ),
    ),
    permission=SUPERUSER,
    priority=1,
    rule=to_me(),
    block=True,
)

_clear_matcher = on_alconna(
    Alconna(
        "清空请求",
        Option("-f|--friend", action=store_true, help_text="清空好友请求"),
        Option("-g|--group", action=store_true, help_text="清空群组请求"),
        meta=CommandMeta(
            description="清空请求",
            usage="清空请求\n清空请求 -f\n清空请求-g",
            example="清空请求 -f",
            compact=True,
        ),
    ),
    permission=SUPERUSER,
    priority=1,
    rule=to_me(),
    block=True,
)

reg_arg_list = [
    (r"同意请求\s*(?P<id>\d*)", ["a", "{id}"]),
    (r"拒绝请求\s*(?P<id>\d*)", ["r", "{id}"]),
    (r"忽略请求\s*(?P<id>\d*)", ["i", "{id}"]),
]

for r in reg_arg_list:
    _req_matcher.shortcut(
        r[0],
        command="请求处理",
        arguments=r[1],
        prefix=True,
    )


@_req_matcher.handle()
async def _(
    bot: Bot,
    event: Event,
    session: Uninfo,
    handle: str,
    id: Match[int],
    arparma: Arparma,
):
    reply: Reply | None = None
    type_dict = {
        "a": RequestHandleType.APPROVE,
        "r": RequestHandleType.REFUSED,
        "i": RequestHandleType.IGNORE,
    }
    if not id.available:
        reply = await reply_fetch(event, bot)
        if not reply:
            await MessageUtils.build_message("请引用消息处理或添加处理Id.").finish()
    handle_id = id.result
    if reply:
        reply_id = str(reply.id)
        db_data = next(
            (
                req
                for req in await FgRequest.filter(
                    message_ids__contains=reply_id
                ).order_by("-id")
                if reply_id in (req.message_ids or "").split(",")
            ),
            None,
        )
        if not db_data:
            await MessageUtils.build_message(
                "未发现此消息的Id，请使用Id进行处理..."
            ).finish(reply_to=True)
        handle_id = db_data.id
    req = None
    handle_type = type_dict[handle]
    try:
        if handle_type == RequestHandleType.APPROVE:
            req = await FgRequest.approve(bot, handle_id)
        if handle_type == RequestHandleType.REFUSED:
            req = await FgRequest.refused(bot, handle_id)
        if handle_type == RequestHandleType.IGNORE:
            req = await FgRequest.ignore(handle_id)
    except NotFoundError:
        await MessageUtils.build_message("未发现此id的请求...").finish(reply_to=True)
    except RequestHandledError:
        await MessageUtils.build_message("该请求已被处理或已过期...").finish(
            reply_to=True
        )
    except Exception as e:
        logger.error(f"处理请求失败 ID: {handle_id}", session=session, e=e)
        await MessageUtils.build_message(f"其他错误, 可能flag已失效...: {e}").finish(
            reply_to=True
        )
    logger.info(
        f"处理请求 Id: {req.id if req else ''}", arparma.header_result, session=session
    )
    result = "成功处理请求!"
    if req and req.id != handle_id:
        result += f"\n原请求已被新的申请替代，已处理最新请求 ID：{req.id}"
    if req and req.blacklisted:
        target = "该用户" if req.request_type == RequestType.FRIEND else "该群组"
        result += f"\n{target}已多次被拒绝，已加入永久黑名单，之后的请求将自动拒绝"
    await MessageUtils.build_message(result).send(reply_to=True)
    if (
        req
        and req.request_type == RequestType.GROUP
        and handle_type == RequestHandleType.APPROVE
    ):
        try:
            await bot.send_private_msg(
                user_id=req.user_id,
                message=f"管理员已同意此次群组邀请，请不要让{BotConfig.self_nickname}受委屈哦（狠狠监控）"
                "\n在群组中 群组管理员与群主 允许使用管理员帮助"
                "（包括ban与功能开关等）\n请在群组中发送 '管理员帮助'",
            )
        except Exception as e:
            logger.warning("通知邀请人失败", session=req.user_id, e=e)


async def _request_row(req: FgRequest) -> dict:
    """整理一条待处理请求的展示内容

    参数:
        req: 好友或群组请求

    返回:
        dict: 模板数据
    """
    avatar = await avatar_service.get_avatar_path(req.platform, req.user_id)
    is_group = req.request_type == RequestType.GROUP
    return {
        "id": req.id,
        "name": req.nickname,
        "avatar": avatar.as_uri() if avatar else "",
        "platform": req.platform,
        "user_id": req.user_id,
        "label": "群组" if is_group else "留言",
        "text": req.group_id if is_group else req.comment,
    }


@_read_matcher.handle()
async def _(
    session: Uninfo,
    arparma: Arparma,
    is_friend: Query[bool] = AlconnaQuery("friend.value", False),
    is_group: Query[bool] = AlconnaQuery("group.value", False),
):
    requests = await FgRequest.filter(handle_type__isnull=True).order_by("-id")
    sections = []
    for title, request_type, hidden in (
        ("好友请求", RequestType.FRIEND, is_group.result and not is_friend.result),
        ("群组请求", RequestType.GROUP, is_friend.result),
    ):
        rows = [req for req in requests if req.request_type == request_type]
        if rows and not hidden:
            sections.append(
                {"title": title, "rows": await asyncio.gather(*map(_request_row, rows))}
            )
    if not sections:
        await MessageUtils.build_message("没有任何请求喔...").finish(reply_to=True)
    image = await ui.render_template(
        "pages/builtin/request_list", data={"sections": sections}
    )
    logger.info("查看请求", arparma.header_result, session=session)
    await MessageUtils.build_message(image).finish()


@_clear_matcher.handle()
async def _(
    session: Uninfo,
    arparma: Arparma,
    is_friend: Query[bool] = AlconnaQuery("friend.value", False),
    is_group: Query[bool] = AlconnaQuery("group.value", False),
):
    _type = ""
    if is_friend.result:
        _type = "好友"
        await FgRequest.filter(
            handle_type__isnull=True, request_type=RequestType.FRIEND
        ).update(handle_type=RequestHandleType.IGNORE)
    elif is_group.result:
        _type = "群组"
        await FgRequest.filter(
            handle_type__isnull=True, request_type=RequestType.GROUP
        ).update(handle_type=RequestHandleType.IGNORE)
    else:
        _type = "所有"
        await FgRequest.filter(handle_type__isnull=True).update(
            handle_type=RequestHandleType.IGNORE
        )
    logger.info(f"清空{_type}请求", arparma.header_result, session=session)
    await MessageUtils.build_message(f"已清空{_type}请求!").finish()
