from nonebot import on_message
from nonebot.adapters import Bot, Event
from nonebot.adapters.qq.event import Event as QQEvent
from nonebot.permission import SUPERUSER
from nonebot.plugin import PluginMetadata
from nonebot.rule import is_type
from nonebot_plugin_alconna import (
    Alconna,
    Args,
    Match,
    MultiVar,
    Subcommand,
    on_alconna,
)
from nonebot_plugin_uninfo import Uninfo

from zhenxun.configs.config import Config
from zhenxun.configs.utils import PluginExtraData, RegisterConfig
from zhenxun.services.log import logger
from zhenxun.utils.dispatch import EventUninfo
from zhenxun.utils.enum import PluginType
from zhenxun.utils.platform import PlatformUtils

from ._data_source import (
    LOG_MODULE,
    LinkRequest,
    QQLinkError,
    QQLinkManage,
    Requests,
    notify_channel,
    notify_superusers,
    reply_request,
)
from ._match import AutoBinder, Logins, start_scan

__plugin_meta__ = PluginMetadata(
    name="QQ关联",
    description="通过群管理扫码把 QQ 官方机器人用户关联到 QQ 号",
    usage="""
    群主或管理员私聊机器人：
        qq关联 申请 [群号]     超级用户同意后收到登录二维码，扫码结果再经超级用户审批
        qq关联 撤销            撤销自己扫码产生的全部关联（仅 QQ 私聊）
        qq关联 注销            删除自己的扫码登录，停止自动绑定（仅 QQ 私聊）
    超级用户：
        qq关联 同意/拒绝 [编号]  审批扫码申请或扫码结果批次
        qq关联 登录 ?[群号]     直接获取登录二维码
        qq关联 撤销 [QQ号]      撤销该 QQ 号扫码产生的全部关联
        qq关联 注销 [QQ号]      删除该 QQ 号的扫码登录
        qq关联 解绑 [QQ号]      解除该 QQ 号的成员绑定
        qq关联 列表             查看待审批的申请、批次与扫码登录
    """.strip(),
    extra=PluginExtraData(
        author="HibiKier",
        version="0.1",
        plugin_type=PluginType.HIDDEN,
        configs=[
            RegisterConfig(
                key="ENABLED",
                value=False,
                help="开启 QQ 官方用户与 QQ 号关联",
                default_value=False,
                type=bool,
            ),
            RegisterConfig(
                key="GROUP_QR",
                value=False,
                help="允许超级用户在群内获取登录二维码，扫码账号须为超级用户",
                default_value=False,
                type=bool,
            ),
            RegisterConfig(
                key="AUTO_BIND",
                value=True,
                help="扫码登录有效期间自动绑定已配对群中新发言的成员",
                default_value=True,
                type=bool,
            ),
            RegisterConfig(
                key="AUTO_BIND_APPROVAL",
                value=True,
                help="自动绑定的成员需超级用户同意后生效",
                default_value=True,
                type=bool,
            ),
            RegisterConfig(
                key="MATCH_WINDOW",
                value=3,
                help="官方消息时间与 QQ 最后发言时间允许相差的秒数",
                default_value=3,
                type=int,
            ),
            RegisterConfig(
                key="HISTORY_DAYS",
                value=30,
                help="匹配时读取多少天内的聊天记录",
                default_value=30,
                type=int,
            ),
        ],
    ).to_dict(),
)

_matcher = on_alconna(
    Alconna(
        "qq关联",
        Subcommand("申请", Args["groups", MultiVar(str)]),
        Subcommand("同意", Args["code", str]),
        Subcommand("拒绝", Args["code", str]),
        Subcommand("登录", Args["groups?", MultiVar(str)]),
        Subcommand("撤销", Args["uin?", str]),
        Subcommand("注销", Args["uin?", str]),
        Subcommand("解绑", Args["uin", str]),
        Subcommand("列表"),
    ),
    priority=5,
    block=True,
)


def _enabled() -> bool:
    return bool(Config.get_config("qq_link", "ENABLED"))


def _request(bot: Bot, event: Event, session: Uninfo, groups: list[str]):
    from zhenxun.adapters.qq_official.context import event_official_context

    return LinkRequest(
        id="",
        bot_id=str(bot.self_id),
        scope=PlatformUtils.get_platform_scope(bot),
        user_id=str(session.user.id),
        nickname=str(session.user.nick or session.user.name or ""),
        group_ids=groups,
        context=event_official_context(event),
        group_id=None if session.scene.is_private else str(session.scene.id),
    )


def _groups(value: Match[tuple[str, ...]]) -> list[str] | None:
    if not value.available:
        return []
    groups = [g.strip() for g in value.result if g.strip()]
    return groups if all(g.isdecimal() for g in groups) else None


def _self_uin(bot: Bot, session: Uninfo) -> str | None:
    if PlatformUtils.get_platform_scope(bot) == "qq_client":
        return str(session.user.id)
    return None


def _operator(bot: Bot, session: Uninfo) -> str:
    return f"{PlatformUtils.get_platform_scope(bot)}:{session.user.id}"


async def _guard(bot: Bot, event: Event, superuser: bool = False):
    if not _enabled():
        await _matcher.finish("QQ关联功能未开启")
    if superuser and not await SUPERUSER(bot, event):
        await _matcher.finish("只有超级用户可以执行该操作")


@_matcher.assign("申请")
async def _(bot: Bot, event: Event, session: Uninfo, groups: Match[tuple[str, ...]]):
    await _guard(bot, event)
    if not session.scene.is_private:
        await _matcher.finish("请私聊机器人申请")
    if not await SUPERUSER(bot, event):
        from zhenxun.models.ban_console import BanConsole

        if await BanConsole.is_ban(str(session.user.id)):
            await _matcher.finish("当前账号已被限制，无法申请")
    if not notify_channel():
        await _matcher.finish("当前没有能联系超级用户的渠道，暂不能申请")
    if not (group_ids := _groups(groups)):
        await _matcher.finish("请填写要关联的群号")
    try:
        request = Requests.add(_request(bot, event, session, group_ids))
    except QQLinkError as e:
        await _matcher.finish(str(e))
    who = f"{request.nickname}（{request.user_id}）"
    if request.scope == "qq_api":
        who = f"官方机器人用户 {request.nickname or request.user_id[:8]}"
    sent = await notify_superusers(
        f"QQ关联申请 {request.id}\n申请人：{who}\n群：{'、'.join(group_ids)}\n"
        f"发送“qq关联 同意 {request.id}”发出登录二维码，"
        f"“qq关联 拒绝 {request.id}”拒绝"
    )
    if not sent:
        Requests.pop(request.id)
        await _matcher.finish("通知超级用户失败，请稍后再试")
    await _matcher.finish("申请已提交，超级用户同意后会发来登录二维码")


@_matcher.assign("同意")
async def _(bot: Bot, event: Event, session: Uninfo, code: str):
    await _guard(bot, event, True)
    if request := Requests.pop(code.strip()):
        expect = request.user_id if request.scope == "qq_client" else None
        if not await start_scan(request, "apply", expect):
            Requests.add(request, check_cooldown=False)
            await _matcher.finish("登录二维码未能发给申请人，申请已保留，可稍后重试")
        await _matcher.finish(f"已同意申请 {request.id}，二维码已发给申请人")
    try:
        batch = await QQLinkManage.find_pending(code.strip())
        result = await QQLinkManage.approve(batch.id, _operator(bot, session))
    except QQLinkError as e:
        await _matcher.finish(str(e))
    Logins.activate(batch.id)
    AutoBinder.reset()
    await _matcher.finish(
        f"批次 {batch.id[:8]} 已生效：配对 {result['groups']} 个群，"
        f"绑定 {result['members']} 人，因冲突放弃 {result['dropped']} 人"
    )


@_matcher.assign("拒绝")
async def _(bot: Bot, event: Event, session: Uninfo, code: str):
    await _guard(bot, event, True)
    if request := Requests.pop(code.strip()):
        await reply_request(request, "你的 QQ 关联申请未通过")
        await _matcher.finish(f"已拒绝申请 {request.id}")
    try:
        batch = await QQLinkManage.find_pending(code.strip())
        await QQLinkManage.reject(batch.id, _operator(bot, session))
    except QQLinkError as e:
        await _matcher.finish(str(e))
    Logins.discard_batch(batch.id)
    await _matcher.finish(f"已拒绝批次 {batch.id[:8]}")


@_matcher.assign("登录")
async def _(bot: Bot, event: Event, session: Uninfo, groups: Match[tuple[str, ...]]):
    await _guard(bot, event, True)
    in_group = not session.scene.is_private
    if in_group and not Config.get_config("qq_link", "GROUP_QR"):
        await _matcher.finish("请私聊机器人获取登录二维码")
    if (group_ids := _groups(groups)) is None:
        await _matcher.finish("群号格式不正确")
    request = _request(bot, event, session, group_ids)
    if not await start_scan(request, "login", superuser_only=in_group):
        await _matcher.finish("获取登录二维码失败")


@_matcher.assign("撤销")
async def _(bot: Bot, event: Event, session: Uninfo, uin: Match[str]):
    await _guard(bot, event)
    is_superuser = await SUPERUSER(bot, event)
    if uin.available:
        if not is_superuser:
            await _matcher.finish("只有超级用户可以撤销其他人的关联")
        target = uin.result.strip()
        if not target.isdecimal():
            await _matcher.finish("QQ 号格式不正确")
    else:
        if not session.scene.is_private:
            await _matcher.finish("请用 QQ 私聊撤销，或联系超级用户撤销")
        target = _self_uin(bot, session)
        if not target or not target.isdecimal():
            await _matcher.finish("请用 QQ 私聊撤销，或联系超级用户撤销")
    operator = _operator(bot, session)
    result = await QQLinkManage.revoke(target, operator)
    Logins.remove(target)
    AutoBinder.reset()
    text = (
        f"已撤销 {target} 的 {result['revoked']} 个授权，取消待审批 "
        f"{result['cancelled']} 个，恢复 {result['changed']} 个身份映射"
    )
    if not is_superuser:
        await notify_superusers(f"QQ关联：{target} 撤销了自己的授权\n{text}")
    await _matcher.finish(text)


@_matcher.assign("注销")
async def _(bot: Bot, event: Event, session: Uninfo, uin: Match[str]):
    await _guard(bot, event)
    if uin.available:
        if not await SUPERUSER(bot, event):
            await _matcher.finish("只有超级用户可以注销其他人的登录")
        target = uin.result.strip()
        if not target.isdecimal():
            await _matcher.finish("QQ 号格式不正确")
    else:
        if not session.scene.is_private:
            await _matcher.finish("请用 QQ 私聊注销，或联系超级用户注销")
        target = _self_uin(bot, session)
        if not target:
            await _matcher.finish("请用 QQ 私聊注销，或联系超级用户注销")
    if not Logins.remove(target):
        await _matcher.finish("没有可注销的扫码登录")
    await _matcher.finish(f"已注销 {target} 的扫码登录，自动绑定随之停止")


@_matcher.assign("解绑")
async def _(bot: Bot, event: Event, session: Uninfo, uin: str):
    await _guard(bot, event, True)
    count = await QQLinkManage.unbind(uin.strip(), _operator(bot, session))
    AutoBinder.reset()
    await _matcher.finish(
        f"已解除 {uin} 的 {count} 条绑定" if count else "没有该 QQ 号的绑定"
    )


@_matcher.assign("列表")
async def _(bot: Bot, event: Event):
    await _guard(bot, event, True)
    lines = [
        f"申请 {r.id}：{r.user_id[:12]} 群 {'、'.join(r.group_ids)}"
        for r in Requests.all()
    ]
    lines += [
        f"批次 {b.id[:8]}：{b.uin}（{b.source}）匹配 {b.summary.get('members', 0)} 人"
        for b in await QQLinkManage.pending()
    ]
    lines += [f"扫码登录：{c.uin}" for c in Logins.all()]
    await _matcher.finish("\n".join(lines) or "没有待处理的申请、批次或扫码登录")


async def _observe_rule(bot: Bot, session: EventUninfo) -> bool:
    return (
        _enabled()
        and PlatformUtils.get_platform_scope(bot) == "qq_api"
        and not session.scene.is_private
    )


_observer = on_message(rule=is_type(QQEvent) & _observe_rule, priority=1, block=False)


@_observer.handle()
async def _(event: Event):
    from zhenxun.adapters.qq_official.context import event_official_context

    context = event_official_context(event)
    if context is None or context.scene != "group":
        return
    try:
        await AutoBinder.observe(
            context.app_id,
            context.group_openid,
            context.actor_openid,
            context.received_at.timestamp(),
        )
    except Exception as e:
        logger.warning("记录官方群发言失败", LOG_MODULE, e=e)
