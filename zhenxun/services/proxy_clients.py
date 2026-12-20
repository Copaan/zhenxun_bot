"""Reversible proxy routing at supported third-party client request boundaries."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from contextlib import contextmanager
from contextvars import ContextVar, copy_context
from functools import wraps
import importlib
import importlib.abc
from importlib.machinery import ModuleSpec
import importlib.util
import inspect
import ssl
import sys
from threading import RLock
from types import ModuleType
from typing import Any
from urllib.parse import urlsplit

from .network_proxy import ProxyPolicyError, proxy_runtime, request_owner

_scope = ContextVar("third_party_proxy_scope", default=None)
_patches = []
_lock = RLock()
coverage = {}
_ytdlp_adapter = None
_pending_imports: dict[str, Callable[[], None]] = {}
_import_finder: _LazyPatchFinder | None = None


class _PostImportLoader(importlib.abc.Loader):
    """在目标第三方库首次加载完毕后自动应用代理补丁"""

    def __init__(self, wrapped: Any, name: str, setup: Callable[[], None]) -> None:
        self._wrapped = wrapped
        self._name = name
        self._setup = setup

    def create_module(self, spec: ModuleSpec) -> ModuleType | None:
        create = getattr(self._wrapped, "create_module", None)
        return create(spec) if callable(create) else None  # type: ignore[return-value]

    def exec_module(self, module: ModuleType) -> None:
        self._wrapped.exec_module(module)
        with _lock:
            setup = _pending_imports.pop(self._name, None)
            if setup is not None:
                setup()


class _LazyPatchFinder(importlib.abc.MetaPathFinder):
    """拦截尚未导入的第三方 HTTP 库并在其首次加载时延迟注入代理补丁"""

    def __init__(self) -> None:
        self._in_progress: set[str] = set()

    def find_spec(
        self,
        fullname: str,
        path: Sequence[str] | None,
        target: ModuleType | None = None,
    ) -> ModuleSpec | None:
        if fullname not in _pending_imports or fullname in self._in_progress:
            return None
        self._in_progress.add(fullname)
        try:
            for finder in list(sys.meta_path):
                if finder is self:
                    continue
                find_spec = getattr(finder, "find_spec", None)
                if not callable(find_spec):
                    continue
                spec: Any = find_spec(fullname, path, target)
                if isinstance(spec, ModuleSpec) and spec.loader is not None:
                    setup = _pending_imports.get(fullname)
                    if setup is not None:
                        spec.loader = _PostImportLoader(spec.loader, fullname, setup)
                    return spec
            return None
        finally:
            self._in_progress.discard(fullname)


class _PrivateProxy(str):
    def __repr__(self):
        return "<proxy>"


@contextmanager
def request_scope():
    token = None
    if _scope.get() is None:
        token = _scope.set((proxy_runtime.policy_snapshot(), request_owner()))
    try:
        yield
    finally:
        if token is not None:
            _scope.reset(token)


def route(url):
    policy, owner = _scope.get() or (proxy_runtime.policy_snapshot(), request_owner())
    if not policy.selected(owner):
        return False, None
    if proxy_runtime.stopping:
        raise ProxyPolicyError("proxy_runtime_stopping")
    parsed = urlsplit(str(url))
    if parsed.scheme not in {"http", "https", "ws", "wss"}:
        raise ProxyPolicyError("proxy_protocol_unmanaged")
    if policy.bypasses(parsed.hostname or ""):
        return True, None
    if not policy.proxy:
        raise ProxyPolicyError("proxy_configuration_unavailable")
    return True, _PrivateProxy(policy.proxy)


def _patch(target, name, wrapped):
    original = getattr(target, name)
    _patches.append((target, name, original, wrapped))
    setattr(target, name, wrapped)


def _require_verified_context(value):
    if isinstance(value, ssl.SSLContext) and (
        value.verify_mode != ssl.CERT_REQUIRED or not value.check_hostname
    ):
        raise ProxyPolicyError("proxy_tls_verification_required")


def _requests():
    import requests

    original = requests.Session.send

    @wraps(original)
    def send(client, request, **kwargs):
        with request_scope():
            managed, proxy = route(request.url)
            if managed:
                # requests.rebuild_proxies may leave proxy credentials on a
                # redirected request even when the next hop bypasses the proxy.
                request.headers.pop("Proxy-Authorization", None)
                adapter = client.get_adapter(request.url)
                if type(adapter) not in {requests.adapters.HTTPAdapter, _ytdlp_adapter}:
                    raise ProxyPolicyError("proxy_custom_transport_unmanaged")
                if type(adapter) is _ytdlp_adapter:
                    contexts = [
                        adapter._pm_args.get("ssl_context"),
                        adapter._proxy_ssl_context,
                    ]
                    if any(
                        context is not None
                        and (
                            context.verify_mode != ssl.CERT_REQUIRED
                            or not context.check_hostname
                        )
                        for context in contexts
                    ):
                        raise ProxyPolicyError("proxy_tls_verification_required")
                kwargs["proxies"] = {"http": proxy, "https": proxy}
                kwargs["verify"] = kwargs.get("verify") or True
            try:
                response = original(client, request, **kwargs)
                if managed and proxy and response.status_code == 407:
                    response.close()
                    raise ProxyPolicyError("proxy_auth_failed")
                return response
            except requests.RequestException as error:
                if managed and proxy:
                    if isinstance(error, requests.exceptions.InvalidSchema):
                        raise ProxyPolicyError(
                            "proxy_requests_transport_unavailable"
                        ) from error
                    code = (
                        "proxy_timeout"
                        if isinstance(error, requests.Timeout)
                        else "proxy_request_failed"
                    )
                    raise ProxyPolicyError.from_error(code, error) from error
                raise

    _patch(requests.Session, "send", send)


def _httpx(client_type, transport_type, asynchronous):
    import httpx

    init = client_type.__init__
    select = client_type._transport_for_url
    close = client_type.aclose if asynchronous else client_type.close
    send = client_type.send
    signature = inspect.signature(init)

    @wraps(init)
    def initialize(client, *args, **kwargs):
        bound = signature.bind(client, *args, **kwargs)
        options = bound.arguments
        client._zx_proxy_custom = bool(
            options.get("transport") or options.get("mounts")
        )
        client._zx_proxy_options = {
            key: options[key]
            for key in ("verify", "cert", "http1", "http2", "limits")
            if key in options
        }
        if client._zx_proxy_options.get("verify") is False:
            client._zx_proxy_options["verify"] = True
        client._zx_proxy_transports = {}
        init(client, *args, **kwargs)

    @wraps(select)
    def transport(client, url):
        from .network_proxy import ManagedAsyncClient

        if isinstance(client, ManagedAsyncClient):
            return select(client, url)
        managed, proxy = route(url)
        if not managed:
            return select(client, url)
        if getattr(client, "_zx_proxy_custom", True):
            raise ProxyPolicyError("proxy_custom_transport_unmanaged")
        _require_verified_context(client._zx_proxy_options.get("verify"))
        with _lock:
            pools = client._zx_proxy_transports
            if proxy not in pools:
                try:
                    pools[proxy] = transport_type(
                        proxy=proxy, trust_env=False, **client._zx_proxy_options
                    )
                except (ImportError, ValueError):
                    raise ProxyPolicyError("proxy_transport_unavailable") from None
            return pools[proxy]

    @wraps(send)
    def sync_send(client, request, **kwargs):
        with request_scope():
            try:
                return send(client, request, **kwargs)
            except httpx.RequestError as error:
                if route(request.url)[1]:
                    raise ProxyPolicyError.from_error(
                        "proxy_request_failed", error
                    ) from error
                raise

    @wraps(send)
    async def async_send(client, request, **kwargs):
        from .network_proxy import ManagedAsyncClient

        if isinstance(client, ManagedAsyncClient):
            return await send(client, request, **kwargs)
        with request_scope():
            try:
                return await send(client, request, **kwargs)
            except httpx.RequestError as error:
                if route(request.url)[1]:
                    raise ProxyPolicyError.from_error(
                        "proxy_request_failed", error
                    ) from error
                raise

    @wraps(close)
    def sync_close(client):
        try:
            for pool in getattr(client, "_zx_proxy_transports", {}).values():
                pool.close()
        finally:
            close(client)

    @wraps(close)
    async def async_close(client):
        try:
            for pool in getattr(client, "_zx_proxy_transports", {}).values():
                await pool.aclose()
        finally:
            await close(client)

    _patch(client_type, "__init__", initialize)
    _patch(client_type, "_transport_for_url", transport)
    _patch(client_type, "send", async_send if asynchronous else sync_send)
    _patch(
        client_type,
        "aclose" if asynchronous else "close",
        async_close if asynchronous else sync_close,
    )


def _aiohttp():
    import aiohttp
    from yarl import URL

    request_init = aiohttp.ClientRequest.__init__
    request = aiohttp.ClientSession._request

    @wraps(request_init)
    def initialize(client, method, url, **kwargs):
        managed, proxy = route(url)
        if managed:
            _require_verified_context(kwargs.get("ssl"))
            if proxy and urlsplit(proxy).scheme not in {"http", "https"}:
                raise ProxyPolicyError("proxy_aiohttp_protocol_unsupported")
            kwargs.update(
                proxy=URL(proxy) if proxy else None,
                proxy_auth=None,
                proxy_headers=None,
                trust_env=False,
            )
            if kwargs.get("ssl") is False:
                kwargs["ssl"] = True
        request_init(client, method, url, **kwargs)

    @wraps(request)
    async def send(client, method, url, **kwargs):
        with request_scope():
            managed, proxy = route(client._build_url(url))
            if managed and (
                type(client.connector) is not aiohttp.TCPConnector
                or client._request_class is not aiohttp.ClientRequest
            ):
                raise ProxyPolicyError("proxy_custom_transport_unmanaged")
            if managed:
                if client.connector._ssl is False:
                    raise ProxyPolicyError("proxy_tls_verification_required")
                _require_verified_context(client.connector._ssl)
            try:
                return await request(client, method, url, **kwargs)
            except aiohttp.ClientError as error:
                if managed and proxy:
                    raise ProxyPolicyError.from_error(
                        "proxy_request_failed", error
                    ) from error
                raise

    _patch(aiohttp.ClientRequest, "__init__", initialize)
    _patch(aiohttp.ClientSession, "_request", send)


def _ytdlp():
    global _ytdlp_adapter

    from yt_dlp import YoutubeDL
    from yt_dlp.networking.common import RequestDirector

    if importlib.util.find_spec("requests") is not None:
        from yt_dlp.networking._requests import RequestsHTTPAdapter

        _ytdlp_adapter = RequestsHTTPAdapter

    direct = RequestDirector.send

    @wraps(direct)
    def dispatch(director, request):
        if route(request.url)[0]:
            handler = director.handlers.get("Requests")
            if handler is None:
                raise ProxyPolicyError("proxy_ytdlp_requests_unavailable")
            # curl/urllib fallback would escape request-boundary redirect policy.
            handler.validate(request)
            return handler.send(request)
        return direct(director, request)

    _patch(RequestDirector, "send", dispatch)

    original = YoutubeDL.urlopen

    @wraps(original)
    def urlopen(client, request):
        with request_scope():
            from yt_dlp.networking import Request

            if isinstance(request, str):
                request = Request(request)
            url = getattr(request, "url", None) or request.full_url
            managed, proxy = route(url)
            if managed:
                if not isinstance(request, Request):
                    raise ProxyPolicyError("proxy_ytdlp_request_unsupported")
                request = request.copy()
                request.proxies = {"all": proxy or ""}
            return original(client, request)

    _patch(YoutubeDL, "urlopen", urlopen)


def install():
    global _import_finder

    if _patches:
        return
    from concurrent.futures import ThreadPoolExecutor

    import httpx

    try:
        _httpx(httpx.Client, httpx.HTTPTransport, False)
        _httpx(httpx.AsyncClient, httpx.AsyncHTTPTransport, True)
        coverage["httpx"] = "enabled"
        coverage["httpx_socks"] = (
            "enabled" if importlib.util.find_spec("socksio") else "not_installed"
        )
        coverage["requests_socks"] = (
            "enabled" if importlib.util.find_spec("socks") else "not_installed"
        )
        for name, setup in (
            ("requests", _requests),
            ("aiohttp", _aiohttp),
            ("yt_dlp", _ytdlp),
        ):
            if name in sys.modules:
                setup()
                coverage[name] = "enabled"
            elif importlib.util.find_spec(name) is None:
                coverage[name] = "not_installed"
            else:
                _pending_imports[name] = setup
                coverage[name] = "enabled"
        if _pending_imports and _import_finder is None:
            _import_finder = _LazyPatchFinder()
            sys.meta_path.insert(0, _import_finder)
        submit = ThreadPoolExecutor.submit

        @wraps(submit)
        def contextual_submit(pool, function, /, *args, **kwargs):
            return submit(pool, copy_context().run, function, *args, **kwargs)

        _patch(ThreadPoolExecutor, "submit", contextual_submit)
    except BaseException:
        restore()
        raise


def restore():
    global _ytdlp_adapter, _import_finder

    if _import_finder is not None:
        if _import_finder in sys.meta_path:
            sys.meta_path.remove(_import_finder)
        _import_finder = None
    _pending_imports.clear()
    for target, name, original, wrapped in reversed(_patches):
        if getattr(target, name) is wrapped:
            setattr(target, name, original)
    _patches.clear()
    coverage.clear()
    _ytdlp_adapter = None
