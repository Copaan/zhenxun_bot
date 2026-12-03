from __future__ import annotations

import ipaddress
import json
from pathlib import Path
import re
from typing import Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, Field

from zhenxun.utils.network import InterfaceSnapshot, local_access_urls

DISPLAY_FILE = Path("data/web_ui/display-address.json")


def public_origin(value: str) -> str:
    """规范化管理员填写的对外入口，不解析 DNS。"""
    value = value.strip()
    if (
        not value
        or any(c in value for c in "\\?#@")
        or any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in value)
    ):
        raise ValueError("请填写不含凭据、路径、查询或片段的 HTTP(S) 地址")
    parsed = urlsplit(value if "://" in value else "https://" + value)
    host = parsed.hostname or ""
    if parsed.scheme not in {"https", "http"} or parsed.path not in {"", "/"}:
        raise ValueError("仅支持 HTTP(S) 入口，不支持子路径")
    if not host or parsed.netloc.endswith(":") or "%" in host:
        raise ValueError("主机或端口无效")
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        host = host.encode("idna").decode().lower()
        if (
            not all(
                re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", s)
                for s in host.split(".")
            )
            or len(host) > 253
            or host.split(".")[-1].isdigit()
        ):
            raise ValueError("域名格式无效") from None
    else:
        if ip.is_unspecified or ip.is_multicast:
            raise ValueError("不可使用通配或组播地址")
        host = f"[{ip}]" if ip.version == 6 else str(ip)
    port = parsed.port
    if port == 0 or (
        parsed.netloc.startswith("[")
        and not re.fullmatch(r"\[[^\]]+\](?::[0-9]+)?", parsed.netloc)
    ):
        raise ValueError("主机或端口无效")
    suffix = (
        f":{port}" if port and port != (443 if parsed.scheme == "https" else 80) else ""
    )
    return f"{parsed.scheme}://{host}{suffix}"


class DisplayAddress(BaseModel):
    mode: Literal["auto", "interface", "custom"] = "auto"
    interface: str = Field(default="", max_length=256)
    family: Literal[4, 6] = 4
    address: str = Field(default="", max_length=64)
    origin: str = Field(default="", max_length=2048)

    def normalized(self, host: str, snapshot: InterfaceSnapshot) -> DisplayAddress:
        if self.mode == "custom":
            return DisplayAddress(mode="custom", origin=public_origin(self.origin))
        if self.mode == "interface":
            if (self.interface, self.family, self.address) not in snapshot.covered(
                host
            ):
                raise ValueError("所选网卡地址已不可用，请刷新后重新选择")
            return self.model_copy(update={"origin": ""})
        return DisplayAddress()

    def document(self):
        return DISPLAY_FILE, self.model_dump_json().encode()

    @staticmethod
    def _authority(host):
        return f"[{host}]" if ":" in host else host

    def resolve(self, host, port, scheme, snapshot):
        if self.mode == "custom":
            return public_origin(self.origin)
        if self.mode == "auto":
            targets = local_access_urls(host, port, scheme, snapshot=snapshot)
            return next(
                (t.url for t in targets if t.label == "Network"),
                targets[0].url
                if targets
                else f"{scheme}://{self._authority(host)}:{port}",
            )
        matches = [
            a
            for n, f, a in snapshot.covered(host)
            if n == self.interface and f == self.family
        ]
        addr = (
            self.address
            if self.address in matches
            else matches[0]
            if len(matches) == 1
            else None
        )
        return f"{scheme}://{self._authority(addr)}:{port}" if addr else None


def read_display():
    """读取启动地址偏好，未配置时使用自动模式。"""
    if not DISPLAY_FILE.exists():
        return DisplayAddress()
    return DisplayAddress.model_validate(json.loads(DISPLAY_FILE.read_bytes()))


def display_status(settings, preference=None, *, all_interfaces=False, snapshot=None):
    snapshot = snapshot or InterfaceSnapshot()
    pref = preference or read_display()
    return {
        "preference": pref.model_dump(),
        "host": settings.host,
        "port": settings.port,
        "scheme": settings.scheme,
        "auto_url": DisplayAddress().resolve(
            settings.host, settings.port, settings.scheme, snapshot
        ),
        "url": pref.resolve(settings.host, settings.port, settings.scheme, snapshot),
        "interfaces": [
            {"interface": n, "family": f, "address": a}
            for n, f, a in (
                snapshot.entries if all_interfaces else snapshot.covered(settings.host)
            )
        ],
    }
