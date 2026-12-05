"""知识库资料来源抓取：网页 / 游戏 Wiki 正文与链接抽取、RSS/JSON 榜单解析与目录读取。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
import ipaddress
import json
from pathlib import Path
import posixpath
import re
import time
from urllib.parse import parse_qsl, unquote, urldefrag, urljoin, urlsplit
from xml.etree import ElementTree as ET

import aiohttp

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
MAX_BYTES = 6 * 1024 * 1024
VOID = set(
    "area base br col embed hr img input link meta param source track wbr".split()
)
SKIP = {
    "script",
    "style",
    "noscript",
    "footer",
    "aside",
    "form",
    "template",
    "svg",
    "iframe",
    "button",
}
BLOCK = {"p", "br", "li", "div", "tr", "section", "dt", "dd"}
HEADINGS = {"h1": "# ", "h2": "## ", "h3": "### ", "h4": "#### "}
CONTENT_IDS = {"mw-content-text", "wiki-content", "article-content", "content"}
CONTENT_CLASSES = {
    "mw-parser-output",
    "wiki-content",
    "article-content",
    "content-detail",
    "doc-content",
    "markdown-body",
}
SKIP_EXTENSIONS = {
    ".png",
    ".jpg",
    ".jpeg",
    ".gif",
    ".webp",
    ".svg",
    ".ico",
    ".css",
    ".js",
    ".woff",
    ".woff2",
    ".ttf",
    ".mp4",
    ".mp3",
    ".zip",
    ".rar",
    ".7z",
    ".exe",
}
WIKI_SKIP_PREFIXES = (
    "special:",
    "file:",
    "image:",
    "media:",
    "user:",
    "user_talk:",
    "talk:",
    "template:",
    "template_talk:",
    "module:",
    "help:",
    "特殊:",
    "文件:",
    "用户:",
    "讨论:",
    "模板:",
)


def safe_url(value: str) -> str:
    """校验 HTTP(S) 来源地址，屏蔽内嵌凭据与云元数据地址。"""
    value = (value or "").strip()
    if not value or len(value) > 2048 or re.search(r"[\s\\\x00-\x1f]", value):
        raise ValueError("来源地址无效。")
    url = urldefrag(value)[0]
    p = urlsplit(url)
    if p.scheme not in {"https", "http"} or not p.hostname or p.username is not None:
        raise ValueError("只接受 HTTP(S) 地址，不允许内嵌凭据。")
    if any(
        k.lower() in {"password", "secret", "authorization"}
        for k, _ in parse_qsl(p.query)
    ):
        raise ValueError("来源 URL 不可包含敏感凭据。")
    try:
        ip = ipaddress.ip_address(p.hostname)
    except ValueError:
        pass
    else:
        if ip.is_link_local or ip.is_unspecified or ip.is_multicast:
            raise ValueError("不允许访问链路本地或保留地址。")
    return url


def within(url: str, scope: str) -> bool:
    """判断目标 URL 是否在授权的同站路径范围内。"""
    try:
        a, b = urlsplit(safe_url(url)), urlsplit(safe_url(scope))
    except ValueError:
        return False
    if (a.scheme, a.netloc.lower()) != (b.scheme, b.netloc.lower()):
        return False
    base = unquote(b.path).rstrip("/")
    path = unquote(a.path)
    if base and not (path == base or path.startswith(base + "/")):
        return False
    return set(parse_qsl(b.query, keep_blank_values=True)).issubset(
        parse_qsl(a.query, keep_blank_values=True)
    )


def _skip_link(url: str) -> bool:
    """过滤非正文页面（编辑页、历史对比、图片/静态资源、MediaWiki 特殊命名空间）。"""
    p = urlsplit(url)
    path_lower = unquote(p.path).lower()
    if Path(path_lower).suffix in SKIP_EXTENSIONS:
        return True
    base = posixpath.basename(path_lower.rstrip("/"))
    if any(base.startswith(prefix) for prefix in WIKI_SKIP_PREFIXES):
        return True
    params = dict(parse_qsl(p.query))
    if params.get("action") in {"edit", "history", "raw", "info", "purge"}:
        return True
    if "oldid" in params or "diff" in params or "veaction" in params:
        return True
    title = params.get("title", "").lower()
    return any(title.startswith(prefix) for prefix in WIKI_SKIP_PREFIXES)


class Withdrawn(ValueError):
    """来源已下线或返回 410。"""


class Backoff(ValueError):
    """服务端限流，等待指定秒数后重试。"""

    def __init__(self, value):
        try:
            self.seconds = max(60, int(value))
        except (TypeError, ValueError):
            try:
                self.seconds = max(
                    60, int(parsedate_to_datetime(value).timestamp() - time.time())
                )
            except (ValueError, TypeError, OverflowError):
                self.seconds = 600
        self.seconds = min(self.seconds, 86400)
        super().__init__(f"来源限流，至少等待 {self.seconds} 秒。")


class Reader:
    """HTTP 抓取器：走系统代理、温和限速、支持条件请求与常见站点头。"""

    def __init__(self):
        self.last: dict[str, float] = {}

    async def __aenter__(self):
        self.client = aiohttp.ClientSession(
            trust_env=True,
            headers={
                "User-Agent": USER_AGENT,
                "Accept": (
                    "text/html,application/xhtml+xml,application/xml,"
                    "application/json;q=0.9,*/*;q=0.8"
                ),
                "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
            },
            timeout=aiohttp.ClientTimeout(total=20),
        )
        return self

    async def __aexit__(self, *_):
        await self.client.close()

    async def raw(self, url: str, headers: dict | None = None):
        async with self.client.get(
            safe_url(url), headers=headers, allow_redirects=False
        ) as r:
            body = bytearray()
            async for part in r.content.iter_chunked(65536):
                if len(body) + len(part) > MAX_BYTES:
                    raise ValueError("响应超过大小限制。")
                body.extend(part)
            return r.status, r.headers, bytes(body)

    async def get(self, url: str, scope: str, headers: dict | None = None):
        for _ in range(5):
            if scope and not within(url, scope):
                raise ValueError("目标超出设定范围。")
            origin = urlsplit(url).netloc
            elapsed = time.monotonic() - self.last.get(origin, 0.0)
            if elapsed < 0.4:
                await asyncio.sleep(0.4 - elapsed)
            self.last[origin] = time.monotonic()
            status, h, data = await self.raw(url, headers)
            if status in {301, 302, 303, 307, 308}:
                location = h.get("Location", "")
                if not location:
                    raise ValueError("来源返回空重定向。")
                url = urljoin(url, location)
                headers = None
                continue
            if status == 410:
                raise Withdrawn("页面已删除（HTTP 410）。")
            if status in {429, 503}:
                raise Backoff(h.get("Retry-After"))
            if status not in {200, 304}:
                raise ValueError(f"来源返回 HTTP {status}，未覆盖旧资料。")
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
        if self.count > 120000 or len(self.stack) > 250:
            return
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


def _find_content_root(root: ET.Element) -> ET.Element:
    """优先定位游戏 Wiki 与文档站的正文容器。"""
    for node in root.iter():
        if node.get("id", "").lower() in CONTENT_IDS:
            return node
        classes = set(node.get("class", "").lower().split())
        if classes & CONTENT_CLASSES:
            return node
    for tag in ("article", "main"):
        if found := next(root.iter(tag), None):
            return found
    return next(root.iter("body"), root)


def _xml_text(node: ET.Element, *names: str) -> str:
    for child in node:
        tag = child.tag.split("}")[-1].lower()
        if tag in names:
            text = (child.text or "").strip()
            if text:
                return text
    return ""


def _xml_link(node: ET.Element, base_url: str) -> str:
    for child in node:
        tag = child.tag.split("}")[-1].lower()
        if tag == "link":
            href = (child.get("href") or child.text or "").strip()
            if href:
                return urljoin(base_url, href)
    return ""


def extract(data: bytes, url: str, scope: str) -> Page:
    """抽取 Sitemap、RSS/Atom 或游戏 Wiki/文档网页的正文与同范围链接。"""
    if b"<!entity" in data.lower():
        raise ValueError("不支持带自定义实体的 XML。")
    head = data.lstrip(b"\xef\xbb\xbf")
    if re.match(
        rb"\s*(?:<\?xml[^>]*>\s*)?<(?:urlset|sitemapindex|rss|feed)\b",
        head,
        re.I,
    ):
        root = ET.fromstring(head)
        tag_name = root.tag.split("}")[-1].lower()
        if tag_name in {"urlset", "sitemapindex"}:
            links = []
            for item in root.iter():
                if item.tag.split("}")[-1].lower() == "loc":
                    target = urljoin(url, (item.text or "").strip())
                    if within(target, scope) and not _skip_link(target):
                        links.append(
                            (target, unquote(posixpath.basename(urlsplit(target).path)))
                        )
            return Page(links=list(dict.fromkeys(links)))
        # RSS / Atom
        items_text = []
        links = []
        feed_title = _xml_text(root, "title")
        for node in root.iter():
            t = node.tag.split("}")[-1].lower()
            if t in {"item", "entry"}:
                title = _xml_text(node, "title")
                link = _xml_link(node, url)
                desc = _xml_text(node, "description", "summary", "content")
                if link and within(link, scope) and not _skip_link(link):
                    links.append((link, title[:255] or link))
                if title:
                    line = f"## {title}"
                    if desc:
                        plain = re.sub(r"<[^>]+>", " ", desc)
                        plain = " ".join(plain.split())[:600]
                        if plain:
                            line += f"\n{plain}"
                    items_text.append(line)
        return Page(
            title=feed_title[:255],
            body="\n\n".join(items_text),
            links=list(dict.fromkeys(links)),
        )

    parser = _HTML()
    parser.feed(data.decode("utf-8-sig", "replace"))
    root = parser.root
    article = _find_content_root(root)

    links: list[tuple[str, str]] = []
    # 从整页提取同范围链接（Wiki 导航栏和分类表通常在正文容器外）
    for anchor in root.iter("a"):
        href = anchor.get("href", "").strip()
        if not href or href.startswith(("#", "javascript:", "mailto:")):
            continue
        target = urldefrag(urljoin(url, href))[0]
        if within(target, scope) and not _skip_link(target):
            label = " ".join("".join(anchor.itertext()).split())[:255]
            links.append((target, label or unquote(posixpath.basename(target))))

    lines: list[str] = []

    def walk(n: ET.Element):
        if n.tag in SKIP or re.search(
            r"(?:^|[-_\s])(comment[s]?|footer|advert|navbox-edit|mw-editsection)(?:$|[-_\s])",
            n.get("id", "") + " " + n.get("class", ""),
            re.I,
        ):
            return
        if n.tag in HEADINGS:
            lines.append("\n" + HEADINGS[n.tag])
        elif n.tag in BLOCK:
            lines.append("\n")
        if n.tag in {"td", "th"}:
            lines.append(" | ")
        lines.append(n.text or "")
        for child in n:
            walk(child)
            lines.append(child.tail or "")
        if n.tag in BLOCK or n.tag in HEADINGS:
            lines.append("\n")

    walk(article)
    h1 = next(article.iter("h1"), None) or next(root.iter("h1"), None)
    title = (
        "".join(h1.itertext()).strip()
        if h1 is not None
        else root.findtext(".//title", "")
    )
    cleaned = [" ".join(s.split()) for s in "".join(lines).splitlines()]
    body = "\n".join(s for s in cleaned if s)
    title = " ".join(title.split())
    if title.casefold() in {
        "just a moment...",
        "安全验证",
        "访问验证",
        "人机验证",
        "访问受限",
    } or any(n.get("type", "").lower() == "password" for n in article.iter("input")):
        raise ValueError("来源返回登录或验证页面，未取得正文。")
    return Page(
        title=title[:255],
        body=body if len(body) >= 20 else "",
        links=list(dict.fromkeys(links)),
    )


def parse_feed(data: bytes, base_url: str = "") -> dict:
    """解析 RSS / Atom XML 或常见 JSON 格式的榜单与资讯源

    参数:
        data: 响应字节
        base_url: 源地址，用于补全相对链接

    返回:
        dict: {"as_of": int, "items": [{"rank": int, "title": str, "url": str}]}
    """
    head = data.lstrip(b"\xef\xbb\xbf")
    now_ts = int(time.time())
    # 1. RSS / Atom XML
    if re.match(rb"\s*(?:<\?xml[^>]*>\s*)?<(?:rss|feed)\b", head, re.I):
        if b"<!entity" in head.lower():
            raise ValueError("不支持带自定义实体的 XML。")
        try:
            root = ET.fromstring(head)
        except ET.ParseError as ex:
            raise ValueError("RSS/Atom 格式无效。") from ex
        rows = []
        for node in root.iter():
            if node.tag.split("}")[-1].lower() in {"item", "entry"}:
                title = " ".join(_xml_text(node, "title").split())
                if not title:
                    continue
                link = _xml_link(node, base_url)
                rows.append({"rank": len(rows) + 1, "title": title[:200], "url": link})
                if len(rows) >= 100:
                    break
        if not rows:
            raise ValueError("RSS/Atom 源中没有可用条目。")
        return {"as_of": now_ts, "items": rows}

    # 2. JSON 榜单/资讯（兼容 items / data / list / 顶层数组）
    try:
        value = json.loads(head.decode("utf-8-sig"))
    except (ValueError, UnicodeDecodeError) as ex:
        raise ValueError("资讯/榜单源必须是有效的 RSS/Atom XML 或 JSON。") from ex

    at = now_ts
    raw_items: list = []
    if isinstance(value, list):
        raw_items = value
    elif isinstance(value, dict):
        if isinstance(value.get("as_of"), int) and value["as_of"] > 0:
            at = value["as_of"]
        for key_name in ("items", "data", "list", "results", "hot", "realtime"):
            candidate = value.get(key_name)
            if isinstance(candidate, list):
                raw_items = candidate
                break
            if isinstance(candidate, dict):
                for sub in ("items", "list", "realtime"):
                    if isinstance(candidate.get(sub), list):
                        raw_items = candidate[sub]
                        break
                if raw_items:
                    break
    rows = []
    for row in raw_items[:100]:
        if isinstance(row, str) and row.strip():
            rows.append({"rank": len(rows) + 1, "title": row.strip()[:200], "url": ""})
            continue
        if not isinstance(row, dict):
            continue
        title = ""
        for field_name in ("title", "name", "keyword", "word", "note", "desc"):
            val = row.get(field_name)
            if isinstance(val, str) and val.strip():
                title = " ".join(val.split())
                break
        if not title:
            continue
        link = ""
        for url_field in ("url", "link", "href", "mobileUrl"):
            val = row.get(url_field)
            if isinstance(val, str) and val.strip():
                link = urljoin(base_url, val.strip()) if base_url else val.strip()
                break
        rows.append({"rank": len(rows) + 1, "title": title[:200], "url": link})
    if not rows:
        raise ValueError("JSON 源中没有解析出有效的榜单条目。")
    return {"as_of": at, "items": rows}


def folder_path(root: Path, rel: str) -> Path:
    """解析根目录内的相对路径并防止目录穿越。"""
    p = Path(rel)
    if p.is_absolute() or p.drive or ".." in p.parts:
        raise ValueError("资料路径必须为根目录内的相对路径。")
    root_resolved = root.expanduser().resolve()
    target = (root_resolved / p).resolve()
    if not target.is_relative_to(root_resolved):
        raise ValueError("路径超出资料根目录。")
    if not target.exists():
        raise ValueError("资料路径不存在。")
    return target


def read_folder_file(root: Path, rel: str) -> bytes:
    """读取已核验根目录内的资料文件。"""
    path = folder_path(root, rel)
    if not path.is_file():
        raise ValueError("不是普通资料文件。")
    if path.stat().st_size > MAX_BYTES * 5:
        raise ValueError("文件超过单文件大小限制。")
    return path.read_bytes()
