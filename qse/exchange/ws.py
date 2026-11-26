"""WebSocket Manager — Binance USDT-M routed market streams.

Binance retired the legacy ``/ws`` and ``/stream`` paths (2026-04-23); streams are served on
routed endpoints:
  wss://fstream.binance.com/public/stream?streams=...  -> depth, bookTicker
  wss://fstream.binance.com/market/stream?streams=...  -> aggTrade, kline, markPrice, ticker, forceOrder

Features: stream multiplexing over a few connections (<= ws_max_streams_per_conn each),
live SUBSCRIBE/UNSUBSCRIBE (rate limited below Binance's 10 msg/s), ping/pong keep-alive,
stale-data detection, exponential back-off reconnects with jitter, proactive reconnect before
the 24h connection limit, automatic re-subscription, reconnect callbacks (consumers resync
order books / backfill klines) and graceful shutdown.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Awaitable, Callable

import websockets

from qse.config import BinanceConfig

try:
    import orjson

    def _loads(b):  # type: ignore[no-redef]
        return orjson.loads(b)
except ImportError:  # pragma: no cover
    def _loads(b):  # type: ignore[no-redef]
        return json.loads(b)

log = logging.getLogger(__name__)

Handler = Callable[[str, dict], None]
ReconnectCb = Callable[[str, set[str]], Awaitable[None] | None]

PUBLIC_SUFFIXES = ("@depth", "@bookTicker", "!bookTicker")


def route_of(stream: str) -> str:
    return "public" if any(x in stream for x in PUBLIC_SUFFIXES) else "market"


@dataclass
class ConnStats:
    connected: bool = False
    connects: int = 0
    reconnects: int = 0
    messages: int = 0
    last_msg_mono: float = 0.0
    connected_since: float = 0.0
    last_error: str = ""
    subscribed: int = 0


@dataclass
class WSConnection:
    name: str
    route: str
    url_base: str
    streams: set[str] = field(default_factory=set)
    stats: ConnStats = field(default_factory=ConnStats)
    pending_sub: set[str] = field(default_factory=set)
    pending_unsub: set[str] = field(default_factory=set)
    task: asyncio.Task | None = None
    ws: object | None = None
    req_id: int = 0


class WSManager:
    def __init__(self, cfg: BinanceConfig, on_message: Handler) -> None:
        self.cfg = cfg
        self.on_message = on_message
        self.conns: list[WSConnection] = []
        self.reconnect_callbacks: list[ReconnectCb] = []
        self._stop = asyncio.Event()
        self._ctl_lock = asyncio.Lock()

    # ------------------------------------------------------------------ public API
    def stream_conn(self, stream: str) -> WSConnection | None:
        for c in self.conns:
            if stream in c.streams:
                return c
        return None

    async def subscribe(self, streams: list[str]) -> None:
        async with self._ctl_lock:
            by_route: dict[str, list[str]] = defaultdict(list)
            for s in streams:
                if self.stream_conn(s) is None:
                    by_route[route_of(s)].append(s)
            for route, ss in by_route.items():
                for s in ss:
                    conn = self._conn_with_room(route)
                    conn.streams.add(s)
                    conn.pending_sub.add(s)
                    conn.pending_unsub.discard(s)

    async def unsubscribe(self, streams: list[str]) -> None:
        async with self._ctl_lock:
            for s in streams:
                c = self.stream_conn(s)
                if c is not None:
                    c.streams.discard(s)
                    c.pending_unsub.add(s)
                    c.pending_sub.discard(s)

    def all_streams(self) -> set[str]:
        out: set[str] = set()
        for c in self.conns:
            out |= c.streams
        return out

    async def start(self) -> None:
        for c in self.conns:
            if c.task is None:
                c.task = asyncio.create_task(self._run(c), name=f"ws-{c.name}")

    async def stop(self) -> None:
        self._stop.set()
        for c in self.conns:
            if c.ws is not None:
                try:
                    await c.ws.close()  # type: ignore[attr-defined]
                except Exception as e:  # closing an already-broken socket during shutdown
                    log.debug("ws close during shutdown failed: %r", e)
        tasks = [c.task for c in self.conns if c.task is not None]
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def health(self) -> dict:
        now = time.monotonic()
        return {c.name: {"route": c.route, "connected": c.stats.connected, "streams": len(c.streams),
                         "msgs": c.stats.messages, "reconnects": c.stats.reconnects,
                         "last_msg_age_s": round(now - c.stats.last_msg_mono, 1) if c.stats.last_msg_mono else None,
                         "last_error": c.stats.last_error} for c in self.conns}

    # ------------------------------------------------------------------ internals
    def _conn_with_room(self, route: str) -> WSConnection:
        for c in self.conns:
            if c.route == route and len(c.streams) < self.cfg.ws_max_streams_per_conn:
                return c
        base = self.cfg.ws_public_url if route == "public" else self.cfg.ws_market_url
        c = WSConnection(name=f"{route}-{sum(1 for x in self.conns if x.route == route)}", route=route, url_base=base.rstrip("/"))
        self.conns.append(c)
        if not self._stop.is_set() and any(x.task is not None for x in self.conns):
            c.task = asyncio.create_task(self._run(c), name=f"ws-{c.name}")
        return c

    async def _run(self, c: WSConnection) -> None:
        backoff = 1.0
        while not self._stop.is_set():
            if not c.streams:
                await asyncio.sleep(1.0)
                continue
            initial = sorted(c.streams)[:50]  # keep the URL short; the rest is subscribed in-band
            url = f"{c.url_base}/stream?streams=" + "/".join(initial)
            try:
                async with websockets.connect(url, open_timeout=self.cfg.ws_open_timeout_s, ping_interval=self.cfg.ws_ping_interval_s,
                                              ping_timeout=self.cfg.ws_ping_interval_s, max_size=2**24, close_timeout=5) as ws:
                    c.ws = ws
                    first = c.stats.connects > 0
                    c.stats.connects += 1
                    if first:
                        c.stats.reconnects += 1
                    c.stats.connected = True
                    c.stats.connected_since = time.monotonic()
                    c.stats.last_msg_mono = time.monotonic()
                    c.pending_sub = set(c.streams) - set(initial)
                    c.pending_unsub.clear()
                    backoff = 1.0
                    log.info("ws connected", extra={"data": {"conn": c.name, "streams": len(c.streams), "reconnect": first}})
                    if first:
                        await self._fire_reconnect(c)
                    await self._session(c, ws)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # network errors, handshake failures, protocol errors
                c.stats.last_error = repr(e)[:200]
                if not self._stop.is_set():
                    log.warning("ws error on %s: %s", c.name, c.stats.last_error, extra={"data": {"conn": c.name}})
            finally:
                c.stats.connected = False
                c.ws = None
            if self._stop.is_set():
                break
            await asyncio.sleep(backoff * (0.5 + random.random()))
            backoff = min(self.cfg.ws_max_backoff_s, backoff * 2)

    async def _session(self, c: WSConnection, ws) -> None:
        ctl = asyncio.create_task(self._control_loop(c, ws))
        try:
            while not self._stop.is_set():
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=self.cfg.ws_stale_timeout_s)
                except asyncio.TimeoutError:
                    log.warning("ws stale: no data", extra={"data": {"conn": c.name, "timeout_s": self.cfg.ws_stale_timeout_s}})
                    return
                c.stats.messages += 1
                c.stats.last_msg_mono = time.monotonic()
                try:
                    msg = _loads(raw)
                except ValueError:
                    continue
                if "stream" in msg and "data" in msg:
                    try:
                        self.on_message(msg["stream"], msg["data"])
                    except Exception:
                        log.exception("ws handler failed for %s", msg.get("stream"))
                elif "result" in msg or "error" in msg:
                    if msg.get("error"):
                        log.warning("ws control error", extra={"data": {"conn": c.name, "msg": msg}})
                if time.monotonic() - c.stats.connected_since > self.cfg.ws_proactive_reconnect_s:
                    log.info("ws proactive reconnect (24h limit)", extra={"data": {"conn": c.name}})
                    return
        finally:
            ctl.cancel()
            await asyncio.gather(ctl, return_exceptions=True)

    async def _control_loop(self, c: WSConnection, ws) -> None:
        """Send SUBSCRIBE / UNSUBSCRIBE batches, spaced to stay under the incoming-message limit."""
        gap = 1.0 / max(0.5, self.cfg.ws_max_msgs_per_sec)
        while True:
            sent = False
            if c.pending_unsub:
                batch = sorted(c.pending_unsub)[:100]
                c.req_id += 1
                await ws.send(json.dumps({"method": "UNSUBSCRIBE", "params": batch, "id": c.req_id}))
                c.pending_unsub -= set(batch)
                sent = True
            elif c.pending_sub:
                batch = sorted(c.pending_sub)[:100]
                c.req_id += 1
                await ws.send(json.dumps({"method": "SUBSCRIBE", "params": batch, "id": c.req_id}))
                c.pending_sub -= set(batch)
                sent = True
            c.stats.subscribed = len(c.streams)
            await asyncio.sleep(gap if sent else 0.5)

    async def _fire_reconnect(self, c: WSConnection) -> None:
        for cb in self.reconnect_callbacks:
            try:
                r = cb(c.route, set(c.streams))
                if asyncio.iscoroutine(r):
                    await r
            except Exception:
                log.exception("reconnect callback failed")
