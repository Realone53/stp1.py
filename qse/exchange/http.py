"""Standard-library HTTP client with connection pooling (no compiled dependencies).

Blocking ``http.client`` keep-alive connections are pooled per (thread, scheme, host, port) and
driven from asyncio through a small thread pool, so the event loop never blocks. When an HTTP(S)
proxy is configured in the environment the request goes through ``urllib`` (which honours
proxies). TLS uses ``SSL_CERT_FILE`` if set, otherwise ``certifi`` when installed (useful on
Android / Pydroid, whose Python may not find system CA certificates), otherwise system defaults.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import os
import ssl
import threading
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

_SSL_CTX: ssl.SSLContext | None = None


def ssl_context() -> ssl.SSLContext:
    global _SSL_CTX
    if _SSL_CTX is None:
        if os.environ.get("SSL_CERT_FILE"):
            _SSL_CTX = ssl.create_default_context(cafile=os.environ["SSL_CERT_FILE"])
        else:
            try:
                import certifi

                _SSL_CTX = ssl.create_default_context(cafile=certifi.where())
            except ImportError:
                _SSL_CTX = ssl.create_default_context()
    return _SSL_CTX


class HttpError(OSError):
    """Network-level failure (connection, TLS, timeout). HTTP status codes are returned, not raised."""


@dataclass
class HttpResponse:
    status: int
    headers: dict[str, str]
    body: bytes

    def json(self) -> Any:
        return json.loads(self.body.decode("utf-8")) if self.body else None

    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")


def _proxy_for(scheme: str, host: str) -> bool:
    proxies = urllib.request.getproxies()
    if scheme not in proxies:
        return False
    return not urllib.request.proxy_bypass(host)


class HttpClient:
    def __init__(self, timeout: float = 10.0, max_workers: int = 8, headers: dict[str, str] | None = None) -> None:
        self.timeout = timeout
        self.headers = {"User-Agent": "qse-signal-engine/1.0", "Accept-Encoding": "identity"} | dict(headers or {})
        self._ex = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="http")
        self._local = threading.local()
        self._all: list[http.client.HTTPConnection] = []
        self._lock = threading.Lock()
        self.closed = False

    async def request(self, method: str, url: str, params: dict[str, Any] | None = None, json_body: Any = None,
                      headers: dict[str, str] | None = None) -> HttpResponse:
        if self.closed:
            raise HttpError("client closed")
        if params:
            url = url + ("&" if "?" in url else "?") + urllib.parse.urlencode(params)
        body = None
        hdrs = dict(self.headers)
        if headers:
            hdrs.update(headers)
        if json_body is not None:
            body = json.dumps(json_body).encode("utf-8")
            hdrs["Content-Type"] = "application/json"
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._ex, self._blocking, method, url, body, hdrs)

    async def get(self, url: str, params: dict[str, Any] | None = None) -> HttpResponse:
        return await self.request("GET", url, params)

    async def close(self) -> None:
        self.closed = True
        with self._lock:
            for c in self._all:
                try:
                    c.close()
                except OSError:
                    pass
            self._all.clear()
        self._ex.shutdown(wait=False)

    # ------------------------------------------------------------------ blocking side (worker threads)
    def _conn(self, scheme: str, host: str, port: int | None) -> http.client.HTTPConnection:
        pool = getattr(self._local, "pool", None)
        if pool is None:
            pool = self._local.pool = {}
        key = (scheme, host, port)
        c = pool.get(key)
        if c is None:
            if scheme == "https":
                c = http.client.HTTPSConnection(host, port, timeout=self.timeout, context=ssl_context())
            else:
                c = http.client.HTTPConnection(host, port, timeout=self.timeout)
            pool[key] = c
            with self._lock:
                self._all.append(c)
        return c

    def _drop(self, scheme: str, host: str, port: int | None) -> None:
        pool = getattr(self._local, "pool", {})
        c = pool.pop((scheme, host, port), None)
        if c is not None:
            try:
                c.close()
            except OSError:
                pass

    def _blocking(self, method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HttpResponse:
        u = urllib.parse.urlsplit(url)
        if _proxy_for(u.scheme, u.hostname or ""):
            return self._via_urllib(method, url, body, headers)
        path = (u.path or "/") + (f"?{u.query}" if u.query else "")
        last: Exception | None = None
        for attempt in range(2):  # a pooled keep-alive connection may have been closed by the server
            c = self._conn(u.scheme, u.hostname or "", u.port)
            try:
                c.request(method, path, body=body, headers=headers)
                r = c.getresponse()
                data = r.read()
                hdrs = {k.lower(): v for k, v in r.getheaders()}
                if hdrs.get("connection", "").lower() == "close":
                    self._drop(u.scheme, u.hostname or "", u.port)
                return HttpResponse(r.status, hdrs, data)
            except (http.client.RemoteDisconnected, BrokenPipeError, ConnectionResetError, http.client.CannotSendRequest,
                    http.client.ResponseNotReady) as e:
                last = e
                self._drop(u.scheme, u.hostname or "", u.port)
                continue
            except (OSError, http.client.HTTPException) as e:
                self._drop(u.scheme, u.hostname or "", u.port)
                raise HttpError(f"{method} {u.hostname}: {e!r}") from e
        raise HttpError(f"{method} {u.hostname}: {last!r}")

    def _via_urllib(self, method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HttpResponse:
        req = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout, context=ssl_context()) as r:
                return HttpResponse(r.status, {k.lower(): v for k, v in r.headers.items()}, r.read())
        except urllib.error.HTTPError as e:
            return HttpResponse(e.code, {k.lower(): v for k, v in (e.headers or {}).items()}, e.read() or b"")
        except (urllib.error.URLError, OSError, http.client.HTTPException) as e:
            raise HttpError(f"{method} {urllib.parse.urlsplit(url).hostname}: {e!r}") from e


def blocking_request(method: str, url: str, json_body: Any = None, timeout: float = 15.0) -> HttpResponse:
    """One-off synchronous request (setup wizard / diagnostics)."""
    body = json.dumps(json_body).encode("utf-8") if json_body is not None else None
    headers = {"User-Agent": "qse-signal-engine/1.0"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=ssl_context()) as r:
            return HttpResponse(r.status, {k.lower(): v for k, v in r.headers.items()}, r.read())
    except urllib.error.HTTPError as e:
        return HttpResponse(e.code, {}, e.read() or b"")
    except (urllib.error.URLError, OSError) as e:
        raise HttpError(repr(e)) from e
