"""DSH 共享 Agent 的旧映射认领；每次切换核对目标的完整本地收据。"""

import re

from . import shared_agent
from .context import CallerIdentity
from .dsh_desktop import DshUnavailable


def records_for(data, remote_id):
    """取出目标的归属与归档；归档顺序早于当前映射。"""
    return [
        row
        for row in [*data["archives"], *data["owners"].values()]
        if row.get("remote_id") == remote_id
    ]


def verified(records, row):
    """核对原始发起身份与持久所有者键，不以当前登录者冒充旧所有者。"""
    owner = row.get("owner")
    origin = row.get("origin_owner", owner)
    if (
        row.get("mode") != "agent"
        or row.get("transport", "desktop") != records.TRANSPORT
        or not isinstance(owner, str)
        or not isinstance(origin, str)
        or not re.fullmatch(r"[0-9a-f]{64}", origin)
        or not re.fullmatch(
            rf"ai_chat:dsh:{origin}:[0-9a-f]{{32}}", str(row.get("local_id"))
        )
        or owner not in {origin, shared_agent.OWNER}
    ):
        return False
    if origin == shared_agent.OWNER:
        return True
    who = row.get("identity") or {}
    if not isinstance(who, dict) or who.get("source") not in {"qq", "webui"}:
        return False
    if (
        not who.get("platform")
        or not who.get("user_id")
        or (who["source"] == "qq" and not who.get("bot_id"))
    ):
        return False
    caller = CallerIdentity(
        who["source"], who["platform"], who.get("bot_id", ""), who["user_id"], None
    )
    return origin == records.actor_key(caller, "agent")


def blocked(row):
    """区分仍挂在映射上的请求和已结束轮次的投递标记。"""
    return bool(
        row.get("inflight")
        or row.get("unresolved_run")
        or row.get("quarantined")
        not in (
            None,
            "interrupted",
            "delivery_or_filter_changed",
            "context_overflow",
            "context_overflow_effect_unknown",
            "settlement_unconfirmed",
        )
    )


def replaceable(row):
    """明确托管或手工选定且无未决收据的映射可在确认损坏后换新。"""
    return (row.get("origin"), bool(row.get("inherited"))) in {
        ("managed", False),
        ("selected", True),
    } and not blocked(row)


def target(records, rows):
    """同一个远端 ID 的全部记录都必须属于可确认的 Agent。"""
    if (
        any(not verified(records, row) or blocked(row) for row in rows)
        or len({row.get("origin_owner", row["owner"]) for row in rows}) > 1
        or len({row["owner"] for row in rows if not row.get("archive_reason")}) > 1
    ):
        raise DshUnavailable("目标归属或旧运行收据待核验，未接管。")
    if rows:
        return rows[-1]
    return None


async def candidates(records, data):
    """按最近已确认活动排列旧 Agent；有旧记录却不可认领时不创建替代会话。"""
    if any(
        not isinstance(row, dict) or row.get("mode") not in {"chat", "agent"}
        for row in data["archives"]
    ):
        raise DshUnavailable("历史映射的模式不可核验，未新建或接管。")
    agents = [
        row
        for row in [*data["archives"], *data["owners"].values()]
        if row.get("mode") == "agent"
    ]
    if not agents:
        return []
    # 显式解除映射不应在下一次提问时被自动撤销。
    if any(row["owner"] == shared_agent.OWNER for row in agents):
        raise DshUnavailable("共享 Agent 已解除关联，请选择会话或显式新建。")
    eligible = []
    for rid in dict.fromkeys(row["remote_id"] for row in agents):
        rows = records_for(data, rid)
        try:
            item = target(records, rows)
        except DshUnavailable:
            continue
        if (
            not item
            or item.get("archive_reason") not in {None, "selection_changed"}
            or item.get("created") is not True
        ):
            continue
        eligible.append(rows)
    if not eligible:
        raise DshUnavailable("有旧 Agent 会话，但无法安全接管，请在会话管理中选择。")
    if len(eligible) == 1:
        return eligible
    ranked = [
        (
            await shared_agent.last_activity(rows[-1]["local_id"]),
            rows[-1]["remote_id"],
            rows,
        )
        for rows in eligible
    ]
    return [
        rows for _, _, rows in sorted(ranked, key=lambda row: row[:2], reverse=True)
    ]


def adopt(data, rows, before, records):
    """在同一次文件写入内保存原映射、转移当前指向；调用方已验证宿主和空闲。"""
    item = target(records, rows)
    remote = item["remote_id"]
    if rows != records_for(data, remote):
        raise DshUnavailable("目标会话在核验期间已变化。")
    if before and before["remote_id"] == remote:
        return dict(before)
    if before:
        data["archives"].append({**before, "archive_reason": "selection_changed"})
    previous = data["owners"].get(item["owner"])
    if previous and previous["remote_id"] == remote:
        data["archives"].append({**previous, "archive_reason": "adopted"})
        del data["owners"][item["owner"]]
    revision = 1 + max(
        [
            item["revision"],
            (before or {}).get("revision", 0),
            *(
                r["revision"]
                for r in data["archives"]
                if r["owner"] == shared_agent.OWNER
            ),
        ]
    )
    binding = {
        **item,
        "owner": shared_agent.OWNER,
        "revision": revision,
        "origin_owner": item.get("origin_owner", item["owner"]),
    }
    binding.pop("archive_reason", None)
    data["owners"][shared_agent.OWNER] = binding
    return dict(binding)


def seen(row, input_id):
    """新收据带平台和 Bot；旧三段收据只在原可信账号内比较。"""
    if not input_id:
        return False
    keys = [input_id]
    who = row.get("identity") or {}
    if len(input_id) == 5 and [who.get("platform"), who.get("bot_id")] == input_id[:2]:
        keys.append(input_id[-3:])
    return any(
        value in keys
        for value in (
            (row.get("inflight") or {}).get("input_id"),
            (row.get("unresolved_run") or {}).get("input_id"),
            row.get("overflow_input"),
        )
    )


def check_input(data, owner, mode, input_id):
    """按完整输入身份核对现行和归档收据，覆盖接管前仍留在旧所有者下的运行。"""
    if not input_id:
        return
    for rows in (data["owners"].values(), data["archives"]):
        for row in rows:
            if row.get("owner") == owner or (
                mode == "agent" and row.get("mode") == mode
            ):
                if seen(row, input_id):
                    raise DshUnavailable("这条输入已有运行收据，未重复提交。")
