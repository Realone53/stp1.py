"""A local fake of the Binance USDT-M public API, driven by real archive klines.

Used only by tests to exercise the *live* code path (REST backfill, routed WebSocket streams,
SUBSCRIBE handling, order-book snapshot + diff sequencing incl. an injected sequence gap,
kline closes, trades, tickers, mark price) and a fake Telegram Bot API, because the real
exchange is not reachable from CI sandboxes. Trades and depth are *synthetic test fixtures*
derived from real 1m bars (clearly not market data).
"""

from __future__ import annotations

import asyncio
import json
import random

import numpy as np
from aiohttp import WSMsgType, web

from qse.models import Timeframe

TF_LIST = [Timeframe.M1, Timeframe.M5, Timeframe.M15, Timeframe.H1, Timeframe.H4]


class FakeBinance:
    def __init__(self, data: dict, symbols: list[str], start_ms: int, speed_min_per_s: float = 30.0) -> None:
        self.data = data
        self.symbols = symbols
        self.t = start_ms  # simulated time (ms), always on a minute boundary
        self.speed = speed_min_per_s
        self.subs: list[tuple[web.WebSocketResponse, set[str], str]] = []
        self.update_id = {s: 1000 for s in symbols}
        self.depth_snapshots = 0
        self.inject_gap_at: dict[str, int] = {}
        self.telegram: list[dict] = []
        self.msg_id = 0
        self._task: asyncio.Task | None = None
        self.runner: web.AppRunner | None = None
        self.port = 0

    # ------------------------------------------------------------------ data helpers
    def bars(self, sym: str, tf: Timeframe) -> np.ndarray:
        return self.data[f"{sym}_{tf.value}"]

    def closed_until(self, sym: str, tf: Timeframe, t: int) -> np.ndarray:
        a = self.bars(sym, tf)
        return a[a[:, 0] + tf.ms <= t]

    def price(self, sym: str) -> float:
        a = self.closed_until(sym, Timeframe.M1, self.t)
        return float(a[-1, 4])

    # ------------------------------------------------------------------ REST
    async def h_time(self, req):
        return web.json_response({"serverTime": self.t})

    async def h_ping(self, req):
        return web.json_response({})

    async def h_exinfo(self, req):
        syms = []
        for s in self.symbols:
            tick = "0.10" if s.startswith("BTC") else "0.01"
            syms.append({"symbol": s, "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDT", "underlyingType": "COIN",
                         "onboardDate": 1_500_000_000_000, "pricePrecision": 2, "quantityPrecision": 3,
                         "filters": [{"filterType": "PRICE_FILTER", "tickSize": tick}, {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                     {"filterType": "MIN_NOTIONAL", "notional": "5"}]})
        return web.json_response({"symbols": syms})

    async def h_klines(self, req):
        sym = req.query["symbol"]
        tf = next(t for t in TF_LIST if t.value == req.query["interval"])
        limit = int(req.query.get("limit", 500))
        a = self.closed_until(sym, tf, self.t)
        if "startTime" in req.query:
            a = a[a[:, 0] >= int(req.query["startTime"])][:limit]
        else:
            a = a[-limit:]
        out = [[int(r[0]), f"{r[1]}", f"{r[2]}", f"{r[3]}", f"{r[4]}", f"{r[5]}", int(r[0]) + tf.ms - 1, f"{r[6]}", int(r[7]),
                f"{r[8]}", f"{r[9]}", "0"] for r in a]
        return web.json_response(out)

    def _book(self, sym: str) -> tuple[list, list]:
        p = self.price(sym)
        tick = 0.1 if sym.startswith("BTC") else 0.01
        q = 2.0 if sym.startswith("BTC") else 60.0
        bids = [[f"{p - tick * (i + 1):.2f}", f"{q * (9 if i == 12 else 1):.3f}"] for i in range(60)]
        asks = [[f"{p + tick * (i + 1):.2f}", f"{q:.3f}"] for i in range(60)]
        return bids, asks

    async def h_depth(self, req):
        sym = req.query["symbol"]
        self.depth_snapshots += 1
        bids, asks = self._book(sym)
        return web.json_response({"lastUpdateId": self.update_id[sym], "bids": bids, "asks": asks})

    def _ticker(self, sym: str) -> dict:
        a = self.closed_until(sym, Timeframe.M1, self.t)[-1440:]
        return {"symbol": sym, "lastPrice": f"{a[-1, 4]}", "openPrice": f"{a[0, 1]}", "highPrice": f"{a[:, 2].max()}",
                "lowPrice": f"{a[:, 3].min()}", "quoteVolume": f"{a[:, 6].sum()}", "volume": f"{a[:, 5].sum()}",
                "count": int(a[:, 7].sum()), "priceChangePercent": f"{(a[-1, 4] / a[0, 1] - 1) * 100:.3f}"}

    async def h_t24(self, req):
        return web.json_response([self._ticker(s) for s in self.symbols])

    async def h_book_ticker(self, req):
        out = []
        for s in self.symbols:
            p = self.price(s)
            out.append({"symbol": s, "bidPrice": f"{p - 0.01:.2f}", "askPrice": f"{p + 0.01:.2f}", "bidQty": "5", "askQty": "5"})
        return web.json_response(out)

    async def h_futures_data(self, req):
        sym = req.query["symbol"]
        m = self.data.get(f"{sym}_metrics")
        rows = [] if m is None else m[m[:, 0] <= self.t][-int(req.query.get("limit", 30)):]
        name = req.match_info["name"]
        if name == "openInterestHist":
            return web.json_response([{"timestamp": int(r[0]), "sumOpenInterest": f"{r[1]}", "sumOpenInterestValue": f"{r[2]}"} for r in rows])
        col = 3 if name == "topLongShortPositionRatio" else 4
        return web.json_response([{"timestamp": int(r[0]), "longShortRatio": f"{r[col]}"} for r in rows])

    # ------------------------------------------------------------------ Telegram
    async def h_tg(self, req):
        method = req.match_info["method"]
        body = await req.json()
        self.telegram.append({"method": method, **body})
        if method == "sendMessage":
            self.msg_id += 1
            return web.json_response({"ok": True, "result": {"message_id": self.msg_id}})
        return web.json_response({"ok": True, "result": True})

    # ------------------------------------------------------------------ WebSocket
    async def h_ws(self, req):
        route = req.match_info["route"]
        ws = web.WebSocketResponse(heartbeat=30)
        await ws.prepare(req)
        streams = set(filter(None, req.query.get("streams", "").split("/")))
        entry = (ws, streams, route)
        self.subs.append(entry)
        try:
            async for msg in ws:
                if msg.type == WSMsgType.TEXT:
                    d = json.loads(msg.data)
                    if d.get("method") == "SUBSCRIBE":
                        streams |= set(d["params"])
                    elif d.get("method") == "UNSUBSCRIBE":
                        streams -= set(d["params"])
                    await ws.send_str(json.dumps({"result": None, "id": d.get("id")}))
        finally:
            self.subs.remove(entry)
        return ws

    async def _push(self, stream: str, data) -> None:
        for ws, streams, route in list(self.subs):
            if stream in streams and not ws.closed:
                try:
                    await ws.send_str(json.dumps({"stream": stream, "data": data}))
                except ConnectionResetError:
                    pass

    async def _tick_minute(self) -> None:
        """Advance one simulated minute: trades, depth diffs, book ticker, then kline closes."""
        t_new = self.t + 60_000
        rnd = random.Random(t_new)
        for sym in self.symbols:
            a = self.bars(sym, Timeframe.M1)
            row = a[a[:, 0] == self.t]
            if row.size == 0:
                continue
            o, h, l, c, v, tbv = row[0, 1], row[0, 2], row[0, 3], row[0, 4], row[0, 5], row[0, 8]
            s = sym.lower()
            path = [o, l, h, c] if c >= o else [o, h, l, c]
            for k, p in enumerate(path):
                buy = rnd.random() < (tbv / v if v > 0 else 0.5)
                await self._push(f"{s}@aggTrade", {"e": "aggTrade", "E": self.t + k * 10_000, "s": sym, "a": int(self.t / 1000) + k,
                                                   "p": f"{p}", "q": f"{v / 4:.3f}", "T": self.t + k * 10_000 + 1, "m": not buy})
            # depth diff with correct U/u/pu sequencing (optionally an injected gap)
            pu = self.update_id[sym]
            u = pu + 5
            U = pu + 1
            if self.inject_gap_at.get(sym) == self.t:
                pu, U = pu + 100, pu + 101  # breaks pu == previous u -> client must resync
                u = U + 4
            self.update_id[sym] = u
            diff = {"e": "depthUpdate", "E": t_new - 1, "T": t_new - 1, "s": sym, "U": U, "u": u,
                    "pu": pu, "b": [[f"{c - 0.05:.2f}", "2.0"]], "a": [[f"{c + 0.05:.2f}", "2.0"]]}
            for speed in ("100ms", "250ms", "500ms"):  # whichever update speed the client subscribed to
                await self._push(f"{s}@depth@{speed}", diff)
            await self._push(f"{s}@bookTicker", {"e": "bookTicker", "u": u, "s": sym, "b": f"{c - 0.01:.2f}", "B": "3", "a": f"{c + 0.01:.2f}",
                                                 "A": "3", "T": t_new - 1, "E": t_new - 1})
        self.t = t_new
        await self._push("!ticker@arr", [{"e": "24hrTicker", "E": self.t, "s": s, "c": t["lastPrice"], "o": t["openPrice"], "h": t["highPrice"],
                                          "l": t["lowPrice"], "q": t["quoteVolume"], "v": t["volume"], "n": t["count"],
                                          "P": t["priceChangePercent"]} for s in self.symbols for t in [self._ticker(s)]])
        await self._push("!markPrice@arr@1s", [{"e": "markPriceUpdate", "E": self.t, "s": s, "p": f"{self.price(s)}", "r": "0.0001",
                                                "T": (self.t // 28_800_000 + 1) * 28_800_000} for s in self.symbols])
        for sym in self.symbols:
            s = sym.lower()
            for tf in TF_LIST:
                a = self.bars(sym, tf)
                row = a[a[:, 0] + tf.ms == self.t]
                if row.size == 0:
                    continue
                r = row[0]
                k = {"t": int(r[0]), "T": int(r[0]) + tf.ms - 1, "s": sym, "i": tf.value, "o": f"{r[1]}", "h": f"{r[2]}", "l": f"{r[3]}",
                     "c": f"{r[4]}", "v": f"{r[5]}", "n": int(r[7]), "x": True, "q": f"{r[6]}", "V": f"{r[8]}", "Q": f"{r[9]}"}
                await self._push(f"{s}@kline_{tf.value}", {"e": "kline", "E": self.t, "s": sym, "k": k})

    async def _clock(self) -> None:
        while True:
            await asyncio.sleep(1.0 / self.speed)
            await self._tick_minute()

    # ------------------------------------------------------------------ server
    async def start(self) -> int:
        app = web.Application()
        app.router.add_get("/fapi/v1/time", self.h_time)
        app.router.add_get("/fapi/v1/ping", self.h_ping)
        app.router.add_get("/fapi/v1/exchangeInfo", self.h_exinfo)
        app.router.add_get("/fapi/v1/klines", self.h_klines)
        app.router.add_get("/fapi/v1/depth", self.h_depth)
        app.router.add_get("/fapi/v1/ticker/24hr", self.h_t24)
        app.router.add_get("/fapi/v1/ticker/bookTicker", self.h_book_ticker)
        app.router.add_get("/futures/data/{name}", self.h_futures_data)
        app.router.add_post("/bot{token}/{method}", self.h_tg)
        app.router.add_get("/{route}/stream", self.h_ws)
        self.runner = web.AppRunner(app, access_log=None)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await site.start()
        self.port = site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
        return self.port

    def start_clock(self) -> None:
        self._task = asyncio.create_task(self._clock())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        for ws, _, _ in list(self.subs):
            await ws.close()
        if self.runner:
            await self.runner.cleanup()
