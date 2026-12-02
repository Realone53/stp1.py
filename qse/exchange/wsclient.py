"""Minimal RFC 6455 WebSocket client on asyncio streams (standard library only).

Used when the ``websockets`` package is not installed (e.g. Android / Pydroid 3). It supports
ws:// and wss://, text/binary/continuation frames, automatic pong replies, close handshake,
client keep-alive pings and a maximum message size. It intentionally implements only what the
engine needs (no compression, no HTTP proxies).
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import struct
import urllib.parse

from qse.exchange.http import ssl_context

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class ConnectionClosed(Exception):
    def __init__(self, code: int = 1006, reason: str = "") -> None:
        super().__init__(f"websocket closed ({code}) {reason}".strip())
        self.code = code
        self.reason = reason


class MiniWebSocket:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, max_size: int) -> None:
        self.reader = reader
        self.writer = writer
        self.max_size = max_size
        self._send_lock = asyncio.Lock()
        self.closed = False
        self._ping_task: asyncio.Task | None = None

    # ------------------------------------------------------------------ connect
    @classmethod
    async def open(cls, url: str, open_timeout: float = 15.0, max_size: int = 2**24, ping_interval: float | None = 30.0,
                   user_agent: str = "qse-signal-engine/1.0") -> "MiniWebSocket":
        u = urllib.parse.urlsplit(url)
        if u.scheme not in ("ws", "wss"):
            raise ValueError(f"unsupported websocket URL: {url}")
        secure = u.scheme == "wss"
        host = u.hostname or ""
        port = u.port or (443 if secure else 80)
        path = (u.path or "/") + (f"?{u.query}" if u.query else "")
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=ssl_context() if secure else None, server_hostname=host if secure else None,
                                    limit=2**20),
            open_timeout,
        )
        key = base64.b64encode(os.urandom(16)).decode()
        host_hdr = host if u.port is None else f"{host}:{port}"
        req = (f"GET {path} HTTP/1.1\r\nHost: {host_hdr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
               f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\nUser-Agent: {user_agent}\r\n\r\n")
        writer.write(req.encode())
        await writer.drain()
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), open_timeout)
        lines = head.decode("latin-1").split("\r\n")
        status = lines[0].split(" ", 2)
        if len(status) < 2 or status[1] != "101":
            writer.close()
            raise ConnectionError(f"websocket handshake failed: {lines[0]}")
        headers = {}
        for ln in lines[1:]:
            if ":" in ln:
                k, v = ln.split(":", 1)
                headers[k.strip().lower()] = v.strip()
        expect = base64.b64encode(hashlib.sha1((key + GUID).encode()).digest()).decode()
        if headers.get("sec-websocket-accept") != expect:
            writer.close()
            raise ConnectionError("websocket handshake: bad Sec-WebSocket-Accept")
        ws = cls(reader, writer, max_size)
        if ping_interval:
            ws._ping_task = asyncio.create_task(ws._keepalive(ping_interval))
        return ws

    # ------------------------------------------------------------------ frames
    async def _send_frame(self, opcode: int, payload: bytes) -> None:
        if self.closed and opcode != 0x8:
            raise ConnectionClosed(1006, "send on closed socket")
        n = len(payload)
        head = bytes([0x80 | opcode])
        if n < 126:
            head += bytes([0x80 | n])
        elif n < 65536:
            head += bytes([0x80 | 126]) + struct.pack("!H", n)
        else:
            head += bytes([0x80 | 127]) + struct.pack("!Q", n)
        mask = os.urandom(4)
        masked = _xor_mask(payload, mask)
        async with self._send_lock:
            self.writer.write(head + mask + masked)
            await self.writer.drain()

    async def _read_frame(self) -> tuple[bool, int, bytes]:
        try:
            b1, b2 = await self.reader.readexactly(2)
            fin = bool(b1 & 0x80)
            opcode = b1 & 0x0F
            masked = bool(b2 & 0x80)
            n = b2 & 0x7F
            if n == 126:
                (n,) = struct.unpack("!H", await self.reader.readexactly(2))
            elif n == 127:
                (n,) = struct.unpack("!Q", await self.reader.readexactly(8))
            if n > self.max_size:
                raise ConnectionClosed(1009, "message too big")
            mask = await self.reader.readexactly(4) if masked else b""
            data = await self.reader.readexactly(n) if n else b""
        except (asyncio.IncompleteReadError, ConnectionError) as e:
            self.closed = True
            raise ConnectionClosed(1006, repr(e)) from e
        if masked:
            data = _xor_mask(data, mask)
        return fin, opcode, data

    async def recv(self) -> str | bytes:
        parts: list[bytes] = []
        first_op = None
        while True:
            fin, op, data = await self._read_frame()
            if op == 0x9:  # ping -> pong
                await self._send_frame(0xA, data)
                continue
            if op == 0xA:  # pong
                continue
            if op == 0x8:  # close
                code = struct.unpack("!H", data[:2])[0] if len(data) >= 2 else 1005
                if not self.closed:
                    try:
                        await self._send_frame(0x8, data[:2])
                    except (ConnectionError, ConnectionClosed):
                        pass
                self.closed = True
                raise ConnectionClosed(code, data[2:].decode("utf-8", errors="replace"))
            if op in (0x1, 0x2):
                first_op = op
                parts = [data]
            elif op == 0x0:
                parts.append(data)
            if sum(len(p) for p in parts) > self.max_size:
                raise ConnectionClosed(1009, "message too big")
            if fin and first_op is not None:
                msg = b"".join(parts)
                return msg.decode("utf-8") if first_op == 0x1 else msg

    async def send(self, data: str | bytes) -> None:
        if isinstance(data, str):
            await self._send_frame(0x1, data.encode("utf-8"))
        else:
            await self._send_frame(0x2, data)

    async def close(self, code: int = 1000) -> None:
        if self._ping_task is not None:
            self._ping_task.cancel()
        if not self.closed:
            self.closed = True
            try:
                await asyncio.wait_for(self._send_frame(0x8, struct.pack("!H", code)), 2.0)
            except (ConnectionError, ConnectionClosed, asyncio.TimeoutError, OSError):
                pass
        try:
            self.writer.close()
        except OSError:
            pass

    async def _keepalive(self, interval: float) -> None:
        while not self.closed:
            await asyncio.sleep(interval)
            try:
                await self._send_frame(0x9, b"qse")
            except (ConnectionError, ConnectionClosed, OSError):
                return

    async def __aenter__(self) -> "MiniWebSocket":
        return self

    async def __aexit__(self, *exc) -> None:
        await self.close()


def _xor_mask(data: bytes, mask: bytes) -> bytes:
    n = len(data)
    if n == 0:
        return data
    m = (mask * (n // 4 + 1))[:n]
    return (int.from_bytes(data, "big") ^ int.from_bytes(m, "big")).to_bytes(n, "big")


class _Connect:
    """``async with ws_connect(...) as ws`` for the built-in client."""

    def __init__(self, url: str, **kw) -> None:
        self.url = url
        self.kw = kw
        self.ws: MiniWebSocket | None = None

    async def __aenter__(self) -> MiniWebSocket:
        self.ws = await MiniWebSocket.open(self.url, **self.kw)
        return self.ws

    async def __aexit__(self, *exc) -> None:
        if self.ws is not None:
            await self.ws.close()


def ws_connect(url: str, client: str = "auto", open_timeout: float = 15.0, ping_interval: float = 60.0,
               max_size: int = 2**24):
    """Open a WebSocket with the ``websockets`` package when available, else the built-in client."""
    if client in ("auto", "websockets"):
        try:
            import websockets

            return websockets.connect(url, open_timeout=open_timeout, ping_interval=ping_interval, ping_timeout=ping_interval,
                                      max_size=max_size, close_timeout=5)
        except ImportError:
            if client == "websockets":
                raise
    return _Connect(url, open_timeout=open_timeout, ping_interval=ping_interval, max_size=max_size)
