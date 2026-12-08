"""qun.qq.com 扫码登录与群成员查询"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import random
import re
import time
from typing import Any

import httpx

XLOGIN = (
    "https://xui.ptlogin2.qq.com/cgi-bin/xlogin"
    "?appid=715030901&daid=73&style=20&hide_title_bar=1&low_login=0"
    "&qlogin_auto_login=1&no_verifyimg=1&link_target=blank&proj_self_def=1"
    "&s_url=https%3A%2F%2Fqun.qq.com%2F"
)
PTQRSHOW = "https://ssl.ptlogin2.qq.com/ptqrshow"
PTQRLOGIN = "https://ssl.ptlogin2.qq.com/ptqrlogin"
GROUP_LIST = "https://qun.qq.com/cgi-bin/qun_mgr/get_group_list"
MEMBERS = "https://qun.qq.com/cgi-bin/qun_mgr/search_group_members"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36"
)
PAGE_SIZE = 40
MAX_MEMBERS = 3000
QR_TIMEOUT = 120


class QunError(RuntimeError):
    """群管理接口返回错误"""


class QunLoginExpired(QunError):
    """登录已失效"""


class QunPermissionDenied(QunError):
    """扫码账号不是该群群主或管理员"""


def _hash33(text: str, start: int = 0) -> int:
    value = start
    for char in text:
        value += (value << 5) + ord(char)
    return value & 2147483647


@dataclass(slots=True)
class QunCredential:
    uin: str
    skey: str
    p_skey: str
    created_at: float = field(default_factory=time.time)


@dataclass(slots=True)
class QunGroup:
    group_id: str
    name: str
    role: int
    """0 群主，1 管理员，2 成员"""


@dataclass(slots=True)
class QunMember:
    uin: str
    nick: str
    card: str
    role: int
    last_speak_time: int


class QunLogin:
    """一次扫码登录，二维码有效期内轮询结果"""

    def __init__(self) -> None:
        self.client = httpx.AsyncClient(headers={"User-Agent": USER_AGENT}, timeout=15)
        self.login_sig = ""
        self.qrsig = ""

    def _cookie(self, name: str) -> str:
        return next(
            (c.value for c in self.client.cookies.jar if c.name == name and c.value),
            "",
        )

    async def create(self) -> bytes:
        """获取登录二维码

        返回:
            bytes: 二维码 PNG

        异常:
            QunError: 网络错误或未取得二维码，此时已关闭连接
        """
        try:
            await self.client.get(XLOGIN, headers={"Referer": "https://qun.qq.com/"})
            self.login_sig = self._cookie("pt_login_sig")
            response = await self.client.get(
                PTQRSHOW,
                params={
                    "appid": "715030901",
                    "e": "2",
                    "l": "M",
                    "s": "3",
                    "d": "72",
                    "v": "4",
                    "t": str(random.random()),
                    "daid": "73",
                    "pt_3rd_aid": "0",
                    "u1": "https://qun.qq.com/",
                },
                headers={"Referer": XLOGIN},
            )
        except httpx.HTTPError as e:
            await self.close()
            raise QunError("获取登录二维码失败") from e
        self.qrsig = self._cookie("qrsig")
        if not response.content.startswith(b"\x89PNG") or not self.qrsig:
            await self.close()
            raise QunError("获取登录二维码失败")
        return response.content

    async def wait(self, timeout: float = QR_TIMEOUT) -> QunCredential | None:
        """等待扫码确认

        参数:
            timeout: 最长等待秒数

        返回:
            QunCredential | None: 登录凭证，过期或取消时为 None
        """
        try:
            deadline = time.monotonic() + timeout
            failures = 0
            while time.monotonic() < deadline:
                await asyncio.sleep(2)
                try:
                    args = await self._poll()
                    failures = 0
                except httpx.HTTPError as e:
                    failures += 1
                    if failures >= 3:
                        raise QunError(f"轮询扫码状态失败：{type(e).__name__}") from e
                    continue
                code = args[0] if args else ""
                if code in {"65", "68"}:
                    return None
                if code == "0" and len(args) > 2:
                    return await self._finish(args[2])
            return None
        finally:
            await self.close()

    async def _poll(self) -> list[str]:
        response = await self.client.get(
            PTQRLOGIN,
            params={
                "u1": "https://qun.qq.com/",
                "ptqrtoken": str(_hash33(self.qrsig)),
                "ptredirect": "1",
                "h": "1",
                "t": "1",
                "g": "1",
                "from_ui": "1",
                "ptlang": "2052",
                "action": f"0-0-{int(time.time() * 1000)}",
                "js_ver": "26111016",
                "js_type": "1",
                "login_sig": self.login_sig,
                "pt_uistyle": "40",
                "aid": "715030901",
                "daid": "73",
                "has_onekey": "1",
            },
            headers={"Referer": XLOGIN},
        )
        return [
            item.replace("\\'", "'")
            for item in re.findall(r"'((?:\\'|[^'])*)'", response.text)
        ]

    async def _finish(self, url: str) -> QunCredential:
        from urllib.parse import urlsplit

        parsed = urlsplit(url)
        host = (parsed.hostname or "").lower()
        if parsed.scheme != "https" or not (
            host == "qq.com" or host.endswith(".qq.com")
        ):
            raise QunError("扫码回调地址异常，已放弃登录")
        response = await self.client.get(
            url,
            follow_redirects=False,
            headers={"Referer": "https://xui.ptlogin2.qq.com/"},
        )
        found: dict[str, str] = {}
        for raw in response.headers.get_list("set-cookie"):
            if (match := re.match(r"^\s*([^=;\s]+)=([^;]*)", raw)) and match[2]:
                found[match[1]] = match[2]
        for name in ("skey", "p_skey", "uin", "p_uin"):
            found.setdefault(name, self._cookie(name))
        uin = (found["uin"] or found["p_uin"]).lstrip("o").lstrip("0")
        if not uin.isdecimal() or not (found["skey"] or found["p_skey"]):
            raise QunError("扫码成功但未取得登录凭证")
        return QunCredential(uin, found["skey"], found["p_skey"])

    async def close(self):
        await self.client.aclose()


class QunClient:
    """使用扫码凭证访问群管理接口"""

    def __init__(
        self,
        credential: QunCredential,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.credential = credential
        self.transport = transport
        uin = credential.uin
        parts = [f"uin=o{uin}", f"p_uin=o{uin}"]
        parts += [
            f"{name}={value}"
            for name, value in (
                ("skey", credential.skey),
                ("p_skey", credential.p_skey),
            )
            if value
        ]
        self.cookie = "; ".join(parts)
        self.bkns = list(
            dict.fromkeys(
                _hash33(value, 5381)
                for value in (credential.skey, credential.p_skey)
                if value
            )
        )

    async def _post(
        self,
        url: str,
        form: dict[str, str],
        client: httpx.AsyncClient | None = None,
    ) -> dict[str, Any]:
        async def _send(http: httpx.AsyncClient) -> dict[str, Any]:
            data: dict[str, Any] = {}
            for bkn in self.bkns:
                try:
                    response = await http.post(
                        url,
                        params={**form, "bkn": str(bkn)},
                        data={**form, "bkn": str(bkn)},
                        headers={
                            "Cookie": self.cookie,
                            "Referer": "https://qun.qq.com/",
                            "Origin": "https://qun.qq.com",
                        },
                    )
                    data = response.json()
                except (httpx.HTTPError, ValueError) as e:
                    raise QunError(f"群管理接口请求失败：{type(e).__name__}") from e
                if not isinstance(data, dict):
                    raise QunError("群管理接口返回格式错误")
                if data.get("ec") in (0, None):
                    return data
                if data.get("ec") != 4:
                    break
            if data.get("ec") == 4:
                raise QunLoginExpired("扫码登录已失效")
            if data.get("ec") == 7:
                raise QunPermissionDenied("不是该群的群主或管理员")
            raise QunError(f"群管理接口错误 {data.get('ec')}")

        if client is not None:
            return await _send(client)
        async with httpx.AsyncClient(
            timeout=15,
            headers={"User-Agent": "Mozilla/5.0"},
            transport=self.transport,
        ) as http:
            return await _send(http)

    async def groups(self) -> list[QunGroup]:
        """获取扫码账号所在的群

        返回:
            list[QunGroup]: 群列表
        """
        data = await self._post(GROUP_LIST, {})
        result: dict[str, QunGroup] = {}
        for key, role in (("join", 2), ("manage", 1), ("create", 0)):
            for item in data.get(key) or []:
                if isinstance(item, dict) and item.get("gc"):
                    group_id = str(item["gc"])
                    result[group_id] = QunGroup(
                        group_id, str(item.get("gn") or ""), role
                    )
        return list(result.values())

    async def members(self, group_id: str) -> list[QunMember]:
        """获取群成员，扫码账号须为群主或管理员

        参数:
            group_id: 群号

        返回:
            list[QunMember]: 群成员
        """
        start, result = 0, []
        async with httpx.AsyncClient(
            timeout=15,
            headers={"User-Agent": "Mozilla/5.0"},
            transport=self.transport,
        ) as client:
            while start < MAX_MEMBERS:
                data = await self._post(
                    MEMBERS,
                    {
                        "gc": group_id,
                        "st": str(start),
                        "end": str(start + PAGE_SIZE - 1),
                        "sort": "0",
                    },
                    client=client,
                )
                page = [m for m in data.get("mems") or [] if isinstance(m, dict)]
                result += [
                    QunMember(
                        str(m.get("uin") or ""),
                        str(m.get("nick") or ""),
                        str(m.get("card") or ""),
                        int(m.get("role", 2)),
                        int(m.get("last_speak_time") or 0),
                    )
                    for m in page
                    if m.get("uin")
                ]
                start += PAGE_SIZE
                if len(page) < PAGE_SIZE or start >= int(data.get("count") or 0):
                    break
                await asyncio.sleep(0.3)
        return result
