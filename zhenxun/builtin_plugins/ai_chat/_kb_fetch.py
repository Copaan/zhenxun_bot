"""授权来源的公网读取、栏目发现及正文抽取。"""

import asyncio
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
import ipaddress
import os
from pathlib import Path
import posixpath
import re
import socket
import stat
import time
from urllib.parse import parse_qsl, unquote, urldefrag, urljoin, urlsplit
from xml.etree import ElementTree as ET

import aiohttp
from aiohttp.abc import AbstractResolver

AGENT = "ZhenxunKnowledge/1.0"
MAX_BYTES = 4 * 1024 * 1024
VOID = set(
    "area base br col embed hr img input link meta param source track wbr".split()
)
SKIP = {
    "script",
    "style",
    "noscript",
    "header",
    "footer",
    "nav",
    "aside",
    "form",
    "template",
    "svg",
    "iframe",
    "button",
}
BLOCK = {"p", "br", "li", "div", "tr", "section", "h1", "h2", "h3", "h4", "dt", "dd"}


def safe_url(value: str) -> str:
    """仅接受无凭据、无歧义路径的公网 HTTP 入口。"""
    if not value or len(value) > 2048 or re.search(r"[\s\\\x00-\x1f]", value):
        raise ValueError("来源地址无效。")
    url = urldefrag(value)[0]
    p = urlsplit(url)
    if p.scheme not in {"https", "http"} or not p.hostname or p.username is not None:
        raise ValueError("只接受公开 HTTP(S) 地址，不允许内嵌凭据。")
    if p.port not in {None, 80, 443}:
        raise ValueError("来源只支持标准 Web 端口。")
    if any(
        k.lower()
        in {
            "access_token",
            "token",
            "api_key",
            "apikey",
            "password",
            "signature",
            "authorization",
        }
        for k, _ in parse_qsl(p.query)
    ):
        raise ValueError("来源 URL 不可包含凭据。")
    path = unquote(p.path)
    if "\\" in path or "%" in path or any(x in {".", ".."} for x in path.split("/")):
        raise ValueError("栏目路径不明确。")
    try:
        ip = ipaddress.ip_address(p.hostname)
    except ValueError:
        pass
    else:
        if not ip.is_global or ip.is_multicast:
            raise ValueError("不允许非公网地址。")
    return url


def within(url: str, scope: str) -> bool:
    try:
        a, b = urlsplit(safe_url(url)), urlsplit(safe_url(scope))
    except ValueError:
        return False
    base = unquote(b.path).rstrip("/")
    path = unquote(a.path)
    if not set(parse_qsl(b.query, keep_blank_values=True)).issubset(
        parse_qsl(a.query, keep_blank_values=True)
    ):
        return False
    return (a.scheme, a.netloc.lower()) == (b.scheme, b.netloc.lower()) and (
        path == base or path.startswith(base + "/")
    )


class _Resolver(AbstractResolver):
    async def resolve(self, host, port=0, family=socket.AF_INET):
        rows = await asyncio.get_running_loop().getaddrinfo(
            host, port, family=family, type=socket.SOCK_STREAM
        )
        result = []
        for af, _, proto, _, addr in rows:
            ip = ipaddress.ip_address(addr[0])
            if not ip.is_global or ip.is_multicast:
                raise ValueError("来源解析到非公网地址。")
            result.append(
                {
                    "hostname": host,
                    "host": str(ip),
                    "port": port,
                    "family": af,
                    "proto": proto,
                    "flags": socket.AI_NUMERICHOST,
                }
            )
        if not result:
            raise ValueError("来源域名未解析。")
        return result

    async def close(self):
        pass


class Withdrawn(ValueError):
    """来源明确撤稿或不再允许收录。"""


class Backoff(ValueError):
    """服务端暂缓处理本来源。"""

    def __init__(self, value):
        try:
            self.seconds = max(60, int(value))
        except (TypeError, ValueError):
            try:
                self.seconds = max(
                    60, int(parsedate_to_datetime(value).timestamp() - time.time())
                )
            except (ValueError, TypeError, OverflowError):
                self.seconds = 900
        self.seconds = min(self.seconds, 365 * 86400)
        super().__init__(f"来源限流，至少等待 {self.seconds} 秒。")


class Robots:
    """使用匹配的代理分组及最长路径规则，等长时允许项优先。"""

    def __init__(self, text):
        groups = []
        agents = []
        rules = []
        for line in text.splitlines():
            field, sep, value = line.partition("#")[0].partition(":")
            field, value = field.strip().lower(), value.strip()
            if not sep:
                continue
            if field == "user-agent":
                if rules:
                    groups.append((agents, rules))
                    agents, rules = [], []
                agents.append(value.lower())
            elif agents and field in {
                "allow",
                "disallow",
                "crawl-delay",
                "request-rate",
            }:
                rules.append((field, value))
        groups.append((agents, rules))
        relevant = [
            rules
            for agents, rules in groups
            if any(a and a != "*" and a in AGENT.lower() for a in agents)
        ]
        if not relevant:
            relevant = [rules for agents, rules in groups if "*" in agents]
        self.patterns = []
        self.delay = 0.0
        for group in relevant:
            for field, pattern in group:
                if not pattern:
                    continue
                if field in {"crawl-delay", "request-rate"}:
                    try:
                        seconds = (
                            float(pattern)
                            if field == "crawl-delay"
                            else float(pattern.split("/")[1])
                            / float(pattern.split("/")[0])
                        )
                        self.delay = max(self.delay, seconds)
                    except (ValueError, IndexError, ZeroDivisionError):
                        raise ValueError("无法核实网站读取频率。") from None
                    continue
                self.patterns.append((pattern, field == "allow"))

    def allowed(self, url):
        import fnmatch

        p = urlsplit(url)
        path = unquote(p.path or "/") + ("?" + p.query if p.query else "")
        best = (0, True)
        for pattern, allow in self.patterns:
            pattern = unquote(pattern)
            exact = pattern.endswith("$")
            pattern = pattern.removesuffix("$").replace("[", "[[]").replace("?", "[?]")
            if fnmatch.fnmatchcase(path, pattern if exact else pattern + "*"):
                weight = len(pattern.replace("*", ""))
                best = max(best, (weight, allow))
        return best[1]


class Reader:
    """连接时校验地址，独立匿名会话，不复用 Bot 的代理、Cookie 或授权头。"""

    def __init__(self):
        self.rules = {}
        self.last = {}

    async def __aenter__(self):
        self.client = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(resolver=_Resolver(), use_dns_cache=False),
            cookie_jar=aiohttp.DummyCookieJar(),
            trust_env=False,
            headers={"User-Agent": AGENT},
            timeout=aiohttp.ClientTimeout(total=18),
        )
        return self

    async def __aexit__(self, *_):
        await self.client.close()

    async def raw(self, url, headers=None):
        async with self.client.get(
            safe_url(url), headers=headers, allow_redirects=False
        ) as r:
            body = bytearray()
            async for part in r.content.iter_chunked(65536):
                if len(body) + len(part) > MAX_BYTES:
                    raise ValueError("响应超过来源大小限制。")
                body.extend(part)
            return r.status, r.headers, bytes(body)

    async def robots(self, url):
        p = urlsplit(url)
        root = f"{p.scheme}://{p.netloc}"
        if root not in self.rules:
            status, _, body = await self.raw(root + "/robots.txt")
            if status not in {200, 404, 410} or (
                status == 200 and body.lstrip().startswith(b"<")
            ):
                raise ValueError("无法核实站点的 robots 规则。")
            self.rules[root] = Robots(
                body.decode("utf-8-sig", "replace") if status == 200 else ""
            )
        return self.rules[root]

    async def get(self, url, scope, headers=None):
        for _ in range(4):
            if not within(url, scope):
                raise ValueError("目标超出授权范围。")
            rules = await self.robots(url)
            if not rules.allowed(url):
                raise Withdrawn("站点禁止读取。")
            origin = urlsplit(url).netloc
            if rules.delay > 30:
                raise ValueError("站点要求更长的访问间隔，当前连接器未启用。")
            elapsed = time.monotonic() - self.last.get(origin, 0.0)
            await asyncio.sleep(max(0.0, max(0.3, rules.delay) - elapsed))
            self.last[origin] = time.monotonic()
            status, h, data = await self.raw(url, headers)
            if status in {301, 302, 303, 307, 308}:
                url = urljoin(url, h.get("Location", ""))
                headers = None
                continue
            if status == 410:
                raise Withdrawn("来源已撤稿。")
            if status in {429, 503}:
                raise Backoff(h.get("Retry-After"))
            if status not in {200, 304}:
                raise ValueError(f"来源返回 HTTP {status}，未覆盖旧资料。")
            if re.search(r"noindex|noarchive|none\b", h.get("X-Robots-Tag", ""), re.I):
                raise Withdrawn("页面不允许索引或归档。")
            return status, h, data, url
        raise ValueError("来源重定向过多。")


@dataclass
class Page:
    title: str = ""
    body: str = ""
    links: list[tuple[str, str]] = field(default_factory=list)


class _HTML(HTMLParser):
    def __init__(self):
        super().__init__()
        self.root = ET.Element("root")
        self.stack = [self.root]
        self.count = 0

    def handle_starttag(self, tag, attrs):
        self.count += 1
        if self.count > 80000 or len(self.stack) > 200:
            raise ValueError("网页结构过大。")
        node = ET.SubElement(self.stack[-1], tag, {k: v or "" for k, v in attrs})
        if tag not in VOID:
            self.stack.append(node)

    def handle_endtag(self, tag):
        for i in range(len(self.stack) - 1, 0, -1):
            if self.stack[i].tag == tag:
                del self.stack[i:]
                break

    def handle_data(self, data):
        node = self.stack[-1]
        if len(node):
            node[-1].tail = (node[-1].tail or "") + data
        else:
            node.text = (node.text or "") + data


def extract(data: bytes, url: str, scope: str) -> Page:
    """发现索引和栏目中的链接；只把有实质正文的页面用作资料。"""
    if b"<!entity" in data.lower():
        raise ValueError("不支持带自定义实体的 XML。")
    if re.match(
        rb"\s*(?:<\?xml[^>]*>\s*)?<(?:urlset|sitemapindex|rss|feed)\b",
        data.lstrip(b"\xef\xbb\xbf"),
        re.I,
    ):
        root = ET.fromstring(data)
        links = []
        for item in root.iter():
            tag = item.tag.split("}")[-1]
            if tag in {"loc", "link"}:
                target = urljoin(url, (item.get("href") or item.text or "").strip())
                if within(target, scope):
                    links.append((target, posixpath.basename(urlsplit(target).path)))
        return Page(links=links)
    parser = _HTML()
    parser.feed(data.decode("utf-8-sig", "replace"))
    root = parser.root
    for node in root.iter("meta"):
        if node.get("name", "").lower() in {"robots", "zhenxunknowledge"} and re.search(
            r"noindex|noarchive|none\b", node.get("content", ""), re.I
        ):
            raise Withdrawn("页面不允许索引或归档。")
    article = next(root.iter("article"), None)
    if article is None:
        article = next(root.iter("main"), None)
    if article is None:
        article = root
    links = []
    lines = []
    narrative = []

    def walk(n, linked=False):
        if n.tag == "nav":
            for anchor in n.iter("a"):
                target = urldefrag(urljoin(url, anchor.get("href", "")))[0]
                if anchor.get("href") and within(target, scope):
                    links.append(
                        (target, " ".join("".join(anchor.itertext()).split())[:255])
                    )
            return
        if n.tag in SKIP or re.search(
            r"(?:^|[-_\s])(comment[s]?|footer|advert)(?:$|[-_\s])",
            n.get("id", "") + " " + n.get("class", ""),
            re.I,
        ):
            return
        if n.tag == "a":
            target = urldefrag(urljoin(url, n.get("href", "")))[0]
            if n.get("href") and within(target, scope):
                links.append((target, " ".join("".join(n.itertext()).split())[:255]))
        if n.tag in BLOCK:
            lines.append("\n")
        if n.tag in {"td", "th"}:
            lines.append(" | ")
        if not linked and n.tag not in {"a", "title", "h1", "h2", "h3", "h4"}:
            narrative.append((n.text or "").strip())
        lines.append(n.text or "")
        for child in n:
            walk(child, linked or n.tag == "a")
            if not linked and n.tag != "a":
                narrative.append((child.tail or "").strip())
            lines.append(child.tail or "")
        if n.tag in BLOCK:
            lines.append("\n")

    walk(article)
    h1 = next(article.iter("h1"), None)
    title = (
        "".join(h1.itertext()).strip()
        if h1 is not None
        else root.findtext(".//title", "")
    )
    lines = [" ".join(s.split()) for s in "".join(lines).splitlines()]
    end = next(
        (i for i, s in enumerate(lines) if s in {"评论", "全部评论", "相关推荐"}),
        len(lines),
    )
    body = "\n".join(s for s in lines[:end] if s)
    title = " ".join(title.split())
    if title.casefold() in {
        "sina visitor system",
        "just a moment...",
        "安全验证",
        "访问验证",
        "人机验证",
        "访问受限",
    } or any(n.get("type", "").lower() == "password" for n in article.iter("input")):
        raise ValueError("来源返回登录或验证页面，未取得正文。")
    if h1 is not None and title in lines[:end]:
        body = "\n".join(s for s in lines[lines.index(title) : end] if s)
    if len("".join(narrative)) < 24 or (
        article is root and next(root.iter("p"), None) is None
    ):
        body = ""
    return Page(
        title[:255], body if len(body) >= 45 else "", list(dict.fromkeys(links))
    )


def folder_path(root: Path, rel: str) -> Path:
    """目录入口只接受相对路径，每一层排除链接及 Windows 重解析点。"""
    p = Path(rel)
    if (
        p.is_absolute()
        or p.drive
        or ".." in p.parts
        or any(x.startswith(".") or ":" in x for x in p.parts)
    ):
        raise ValueError("不允许此资料路径。")
    cur = root
    for name in ("", *p.parts):
        cur = cur / name
        st = cur.lstat()
        if (
            stat.S_ISLNK(st.st_mode)
            or getattr(st, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
        ):
            raise ValueError("不跟踪符号链接或目录联接。")
    if not cur.resolve().is_relative_to(root.resolve()):
        raise ValueError("超出资料根目录。")
    return cur


def read_folder_file(root: Path, rel: str) -> bytes:
    """在已核验的根目录内打开普通文件，再根据实际文件句柄校验后读取。"""
    path = folder_path(root, rel)
    if not path.is_file():
        raise ValueError("不是普通资料文件。")
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes
        import msvcrt

        file = path.open("rb")
        try:
            name = ctypes.create_unicode_buffer(32768)
            get_name = ctypes.windll.kernel32.GetFinalPathNameByHandleW
            size = get_name(
                wintypes.HANDLE(msvcrt.get_osfhandle(file.fileno())), name, len(name), 0
            )
            if not 0 < size < len(name):
                raise ValueError("无法核验已打开的资料文件。")
            actual = name.value.removeprefix("\\\\?\\")
            if actual.startswith("UNC\\"):
                actual = "\\\\" + actual[4:]
            if os.path.normcase(actual) != os.path.normcase(str(path.absolute())):
                raise ValueError("资料文件路径发生变化。")
        except BaseException:
            file.close()
            raise
    else:
        flags = os.O_RDONLY | os.O_NOFOLLOW
        fd = os.open(root, flags | os.O_DIRECTORY)
        try:
            parts = path.relative_to(root).parts
            for part in parts[:-1]:
                child = os.open(part, flags | os.O_DIRECTORY, dir_fd=fd)
                os.close(fd)
                fd = child
            file = os.fdopen(os.open(parts[-1], flags | os.O_NONBLOCK, dir_fd=fd), "rb")
        finally:
            os.close(fd)
    with file:
        info = os.fstat(file.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("不跟踪设备或硬链接。")
        data = file.read(MAX_BYTES + 1)
        if len(data) > MAX_BYTES:
            raise ValueError("资料超过单条同步上限。")
        if (info.st_size, info.st_mtime_ns) != (
            len(data),
            os.fstat(file.fileno()).st_mtime_ns,
        ):
            raise ValueError("资料正在写入，等待下次同步。")
        return data
