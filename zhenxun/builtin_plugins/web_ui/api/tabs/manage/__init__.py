from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import JSONResponse
import nonebot
from nonebot.adapters.onebot.v11 import ActionFailed

from zhenxun.models.fg_request import FgRequest
from zhenxun.models.group_console import GroupConsole
from zhenxun.services.log import logger
from zhenxun.services.plugin_policy import PluginPolicyError
from zhenxun.utils.enum import RequestHandleType, RequestType
from zhenxun.utils.exception import NotFoundError, RequestHandledError
from zhenxun.utils.platform import PlatformUtils

from ....base_model import Result
from ....config import AVA_URL, GROUP_AVA_URL
from ....utils import DB_BUSY_MESSAGE, authentication
from .data_source import ApiDataSource
from .model import (
    ClearRequest,
    DeleteFriend,
    Friend,
    GroupDetail,
    GroupResult,
    HandleRequest,
    LeaveGroup,
    ReqResult,
    SendMessageParam,
    UpdateGroup,
    UserDetail,
)

router = APIRouter(prefix="/manage")


@router.get("/chat/history", dependencies=[authentication()], response_model=Result)
async def recent_messages(
    bot_id: str, group_id: str, limit: int = Query(default=50, ge=1, le=50)
) -> Result:
    """按账号、平台和群读取有限的已存聊天历史。"""
    try:
        return Result.ok(await ApiDataSource.recent_messages(bot_id, group_id, limit))
    except KeyError as error:
        raise HTTPException(409, "指定 Bot 当前未连接，请重新选择账号。") from error
    except ValueError as error:
        raise HTTPException(422, str(error)) from error
    except Exception as error:
        logger.warning("群消息历史读取失败", "WebUi", e=error)
        raise HTTPException(
            503, "历史消息暂不可用，可稍后重试；实时消息仍会显示。"
        ) from error


@router.get(
    "/get_group_list",
    dependencies=[authentication()],
    response_model=Result[list[GroupResult]],
    response_class=JSONResponse,
    description="获取群组列表",
)
async def _(bot_id: str) -> Result:
    """
    获取群信息
    """
    group_list_result = []
    try:
        bot = nonebot.get_bot(bot_id)
        group_list, _ = await PlatformUtils.get_group_list(bot)
        for g in group_list:
            ava_url = GROUP_AVA_URL.format(g.group_id, g.group_id)
            group_list_result.append(
                GroupResult(
                    group_id=g.group_id, group_name=g.group_name, ava_url=ava_url
                )
            )
    except (ValueError, KeyError):
        return Result.warning_("指定Bot未连接...")
    except Exception as e:
        logger.error(f"{router.prefix}/get_group_list 调用错误", "WebUi", e=e)
        return Result.fail(f"{type(e)}: {e}")
    return Result.ok(group_list_result, "拿到了新鲜出炉的数据!")


@router.post(
    "/update_group",
    dependencies=[authentication()],
    response_model=Result[str],
    response_class=JSONResponse,
    description="修改群组信息",
)
async def _(group: UpdateGroup) -> Result[str]:
    try:
        await ApiDataSource.update_group(group)
        return Result.ok(info="已完成记录!")
    except PluginPolicyError as error:
        from ..plugin_policy import _raise_api_error

        _raise_api_error(error)
    except Exception as e:
        logger.error(f"{router.prefix}/update_group 调用错误", "WebUi", e=e)
        return Result.fail(f"发生了一点错误捏 {type(e)}: {e}")


@router.get(
    "/get_friend_list",
    dependencies=[authentication()],
    response_model=Result[list[Friend]],
    response_class=JSONResponse,
    description="获取好友列表",
)
async def _(bot_id: str) -> Result[list[Friend]]:
    try:
        bot = nonebot.get_bot(bot_id)
        profiles, _ = await PlatformUtils.get_friend_profiles(bot)
        result_list = [
            Friend(
                user_id=f.id,
                nickname=f.name or "",
                remark=f.nick or "",
                ava_url=AVA_URL.format(f.id),
            )
            for f in profiles
        ]
        return Result.ok(
            result_list,
            "拿到了新鲜出炉的数据!",
        )
    except (ValueError, KeyError):
        return Result.warning_("指定Bot未连接...")
    except Exception as e:
        logger.error("调用API错误", "/get_friend_list", e=e)
        return Result.fail(f"{type(e)}: {e}")


@router.get(
    "/get_request_count",
    dependencies=[authentication()],
    response_model=Result[dict[str, int]],
    response_class=JSONResponse,
    description="获取请求数量",
)
async def _() -> Result[dict[str, int]]:
    try:
        f_count = await FgRequest.filter(
            request_type=RequestType.FRIEND, handle_type__isnull=True
        ).count()
        g_count = await FgRequest.filter(
            request_type=RequestType.GROUP, handle_type__isnull=True
        ).count()
        data = {
            "friend_count": f_count,
            "group_count": g_count,
        }
        return Result.ok(data, "拿到了新鲜出炉的数据!")
    except Exception as e:
        logger.error("调用API错误", "/get_request_count", e=e)
        return Result.fail(f"{type(e)}: {e}")


@router.get(
    "/get_request_list",
    dependencies=[authentication()],
    response_model=Result[ReqResult],
    response_class=JSONResponse,
    description="获取请求列表",
)
async def _() -> Result[ReqResult]:
    try:
        return Result.ok(await ApiDataSource.get_request_list(), "拿到信息啦!")
    except Exception as e:
        logger.error(f"{router.prefix}/get_request_list 调用错误", "WebUi", e=e)
        return Result.fail(f"发生了一点错误捏 {type(e)}: {e}")


@router.post(
    "/clear_request",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="清空请求列表",
)
async def _(cr: ClearRequest) -> Result:
    await FgRequest.filter(
        handle_type__isnull=True, request_type=cr.request_type
    ).update(handle_type=RequestHandleType.IGNORE)
    return Result.ok(info="已忽略全部未处理请求")


@router.post(
    "/refuse_request",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="拒绝请求",
)
async def _(param: HandleRequest) -> Result:
    try:
        bot = nonebot.get_bot(param.bot_id)
        try:
            req = await FgRequest.refused(bot, param.id)
        except ActionFailed:
            await FgRequest.expire(param.id)
            return Result.warning_("请求失败，可能该请求已失效或请求数据错误...")
        except NotFoundError:
            return Result.warning_("未找到此Id请求...")
        except RequestHandledError:
            return Result.warning_("该请求已被处理或已过期...")
        if req.blacklisted:
            return Result.ok(info="已拒绝，多次被拒绝的对象已加入永久黑名单")
        return Result.ok(info="成功处理了请求!")
    except (ValueError, KeyError):
        return Result.warning_("指定Bot未连接...")
    except Exception as e:
        logger.error(f"{router.prefix}/refuse_request 调用错误", "WebUi", e=e)
        return Result.fail(f"{type(e)}: {e}")


@router.post(
    "/delete_request",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="忽略请求",
)
async def _(param: HandleRequest) -> Result:
    try:
        await FgRequest.ignore(param.id)
    except NotFoundError:
        return Result.warning_("未找到此Id请求...")
    except RequestHandledError:
        return Result.warning_("该请求已被处理或已过期...")
    return Result.ok(info="成功处理了请求!")


@router.post(
    "/approve_request",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="同意请求",
)
async def _(param: HandleRequest) -> Result:
    try:
        bot = nonebot.get_bot(param.bot_id)
        if not (req := await FgRequest.get_or_none(id=param.id)):
            return Result.warning_("未找到此Id请求...")
        if req.request_type == RequestType.GROUP:
            if group := await GroupConsole.get_group_db(group_id=req.group_id):
                group.group_flag = 1
                await group.save(update_fields=["group_flag"])
            else:
                await GroupConsole.get_or_create_root_group(
                    group_id=req.group_id,
                    defaults={"group_flag": 1},
                    update_defaults=True,
                )
        try:
            await FgRequest.approve(bot, param.id)
            return Result.ok(info="成功处理了请求!")
        except ActionFailed:
            await FgRequest.expire(param.id)
            return Result.warning_("请求失败，可能该请求已失效或请求数据错误...")
        except RequestHandledError:
            return Result.warning_("该请求已被处理或已过期...")
    except (ValueError, KeyError):
        return Result.warning_("指定Bot未连接...")
    except Exception as e:
        logger.error(f"{router.prefix}/approve_request 调用错误", "WebUi", e=e)
        return Result.fail(f"{type(e)}: {e}")


@router.post(
    "/leave_group",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="退群",
)
async def _(param: LeaveGroup) -> Result:
    try:
        bot = nonebot.get_bot(param.bot_id)
        if PlatformUtils.get_platform_scope(bot) != "qq_client":
            return Result.warning_("该平台不支持退群操作...")
        group_list, _ = await PlatformUtils.get_group_list(bot)
        if param.group_id not in [g.group_id for g in group_list]:
            return Result.warning_("Bot未在该群聊中...")
        await bot.set_group_leave(group_id=param.group_id)
        return Result.ok(info="已退出群聊")
    except (ValueError, KeyError):
        return Result.warning_("指定Bot未连接...")
    except Exception as e:
        logger.error(f"{router.prefix}/leave_group 调用错误", "WebUi", e=e)
        return Result.fail(f"{type(e)}: {e}")


@router.post(
    "/delete_friend",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="删除好友",
)
async def _(param: DeleteFriend) -> Result:
    try:
        bot = nonebot.get_bot(param.bot_id)
        if PlatformUtils.get_platform_scope(bot) != "qq_client":
            return Result.warning_("该平台不支持删除好友操作...")
        friend_list, _ = await PlatformUtils.get_friend_list(bot)
        if param.user_id not in [f.user_id for f in friend_list]:
            return Result.warning_("Bot未有其好友...")
        await bot.delete_friend(user_id=param.user_id)
        return Result.ok(info="已删除好友")
    except (ValueError, KeyError):
        return Result.warning_("指定Bot未连接...")
    except Exception as e:
        logger.error(f"{router.prefix}/delete_friend 调用错误", "WebUi", e=e)
        return Result.fail(f"{type(e)}: {e}")


@router.get(
    "/get_friend_detail",
    dependencies=[authentication()],
    response_model=Result[UserDetail],
    response_class=JSONResponse,
    description="获取好友详情",
)
async def _(bot_id: str, user_id: str) -> Result[UserDetail]:
    try:
        result = await ApiDataSource.get_friend_detail(bot_id, user_id)
        return (
            Result.ok(result, "拿到信息啦!")
            if result
            else Result.warning_("未找到该好友...")
        )
    except TimeoutError:
        return Result.fail(DB_BUSY_MESSAGE)
    except (ValueError, KeyError):
        return Result.warning_("指定Bot未连接...")
    except Exception as e:
        logger.error(f"{router.prefix}/get_friend_detail 调用错误", "WebUi", e=e)
        return Result.fail(f"发生了一点错误捏 {type(e)}: {e}")


@router.get(
    "/get_group_detail",
    dependencies=[authentication()],
    response_model=Result[GroupDetail],
    response_class=JSONResponse,
    description="获取群组详情",
)
async def _(group_id: str, bot_id: str | None = None) -> Result[GroupDetail]:
    try:
        result = await ApiDataSource.get_group_detail(group_id, bot_id)
        return (
            Result.ok(result, "拿到信息啦!")
            if result
            else Result.warning_("未找到该群资料...")
        )
    except TimeoutError:
        return Result.fail(DB_BUSY_MESSAGE)
    except Exception as e:
        logger.error(f"{router.prefix}/get_group_detail 调用错误", "WebUi", e=e)
        return Result.fail(f"发生了一点错误捏 {type(e)}: {e}")


@router.post(
    "/send_message",
    dependencies=[authentication()],
    response_model=Result,
    response_class=JSONResponse,
    description="发送消息",
)
async def _(param: SendMessageParam) -> Result:
    try:
        bot = nonebot.get_bot(param.bot_id)
        receipt = await PlatformUtils.send_message(
            bot, param.user_id, param.group_id, param.message
        )
        if receipt is None:
            return Result.warning_("未取得发送回执，请核对会话，不要重复发送。")
        if isinstance(receipt, dict):
            message_id = receipt.get("message_id") or receipt.get("id")
        else:
            try:
                reply = receipt.get_reply(0)
                message_id = reply.id if reply else None
            except Exception as error:
                logger.warning(
                    f"消息已发送但回执标识无法解析: {type(error).__name__}", "WebUi"
                )
                message_id = None
        return Result.ok(
            data={
                "message_id": str(message_id) if message_id is not None else None,
                "bot_id": str(bot.self_id),
                "sent_at": datetime.now(timezone.utc).isoformat(),
            },
            info="发送成功!",
        )
    except (ValueError, KeyError):
        return Result.warning_("指定Bot未连接...")
    except Exception as e:
        logger.error(f"{router.prefix}/send_message 调用错误", "WebUi", e=e)
        return Result.fail(f"发生了一点错误捏 {type(e)}: {e}")
