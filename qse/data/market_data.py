"""Market Data Engine (live).

Owns per-symbol SymbolData, REST backfill, WebSocket dispatch, kline gap repair, local order
books (+ wall tracking), trade-flow aggregation, mark price / funding, liquidations, open
interest polling and data-integrity bookkeeping. A failure on one symbol never stops others:
it marks that symbol as degraded until repaired.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable

from qse.config import AppConfig
from qse.data.normalize import (parse_agg_trade, parse_book_ticker, parse_force_order, parse_kline, parse_mark_price,
                                 parse_ticker_24h)
from qse.data.bars import AppendResult
from qse.data.flow import footprint_step
from qse.data.order_book import LocalOrderBook, WallTracker
from qse.data.symbol_data import SymbolData
from qse.exchange.rest import BinanceRest
from qse.exchange.ws import WSManager
from qse.models import ANALYSIS_TFS, Bar, SymbolInfo, Timeframe, Trade
from qse.utils.platform import is_android

log = logging.getLogger(__name__)

BarCb = Callable[[str, Timeframe, Bar], Awaitable[None] | None]
TradeCb = Callable[[str, Trade], None]
TF_BY_VALUE = {tf.value: tf for tf in ANALYSIS_TFS}


class MarketDataEngine:
    def __init__(self, cfg: AppConfig, rest: BinanceRest) -> None:
        self.cfg = cfg
        self.rest = rest
        self.ws = WSManager(cfg.binance, self._on_ws)
        self.ws.reconnect_callbacks.append(self._on_reconnect)
        self.infos: dict[str, SymbolInfo] = {}
        self.symbols: dict[str, SymbolData] = {}
        self.books: dict[str, LocalOrderBook] = {}
        self.walls: dict[str, WallTracker] = {}
        self.tickers: dict[str, dict] = {}
        self.marks: dict[str, tuple[float, float, int]] = {}
        self.bar_callbacks: list[BarCb] = []
        self.trade_callbacks: list[TradeCb] = []
        self.degraded: dict[str, str] = {}
        self._tasks: list[asyncio.Task] = []
        self._resync_q: asyncio.Queue[tuple[str, str]] = asyncio.Queue()
        self._resync_pending: set[tuple[str, str]] = set()
        self._stop = asyncio.Event()
        self.started_mono = time.monotonic()
        b = cfg.binance
        # lite streams: best bid/ask from the local L2 book instead of a bookTicker stream, slower depth diffs
        self.lite = b.use_l2_book and (b.lite_streams == "on" or (b.lite_streams == "auto" and is_android()))
        self.depth_speed = "500ms" if self.lite else b.depth_stream_speed

    # ------------------------------------------------------------------ lifecycle
    async def start(self) -> None:
        self.infos = await self.rest.exchange_info()
        await self.rest.server_time()
        await self.ws.subscribe(["!ticker@arr", "!markPrice@arr@1s", "!forceOrder@arr"])
        await self.ws.start()
        self._tasks += [
            asyncio.create_task(self._resync_worker(), name="md-resync"),
            asyncio.create_task(self._wall_loop(), name="md-walls"),
            asyncio.create_task(self._derivatives_loop(), name="md-derivatives"),
            asyncio.create_task(self._exchange_info_loop(), name="md-exinfo"),
        ]

    async def stop(self) -> None:
        self._stop.set()
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await self.ws.stop()

    def streams_for(self, sym: str) -> list[str]:
        s = sym.lower()
        out = [f"{s}@kline_{tf.value}" for tf in ANALYSIS_TFS]
        if self.cfg.binance.use_agg_trades:
            out.append(f"{s}@aggTrade")
        if not self.lite:
            out.append(f"{s}@bookTicker")
        if self.cfg.binance.use_l2_book:
            out.append(f"{s}@depth@{self.depth_speed}")
        return out

    async def add_symbol(self, sym: str) -> bool:
        if sym in self.symbols:
            return True
        info = self.infos.get(sym)
        if info is None:
            log.warning("unknown symbol %s", sym)
            return False
        price_hint = self.tickers.get(sym, {}).get("last", 0.0)
        step = footprint_step(price_hint, self.cfg.analysis.footprint_step_bps, info.tick_size) if price_hint else info.tick_size
        sd = SymbolData.create(info, self.cfg.analysis, with_flow=self.cfg.binance.use_agg_trades, flow_step=step,
                               flow_floor_usd=self.cfg.analysis.large_trade_min_usd)
        self.symbols[sym] = sd
        if self.cfg.binance.use_l2_book:
            self.books[sym] = LocalOrderBook(sym)
            a = self.cfg.analysis
            self.walls[sym] = WallTracker(a.wall_multiple, a.wall_min_usd, a.wall_band_pct)
        # subscribe first so book events are buffered while we backfill / snapshot
        await self.ws.subscribe(self.streams_for(sym))
        try:
            await self._backfill_all(sym)
            await self._poll_derivatives(sym)
        except Exception as e:
            self.degraded[sym] = f"backfill failed: {e!r}"[:200]
            log.exception("backfill failed for %s", sym)
        if self.cfg.binance.use_l2_book:
            self._schedule(sym, "book")
        return True

    async def remove_symbol(self, sym: str) -> None:
        if sym not in self.symbols:
            return
        await self.ws.unsubscribe(self.streams_for(sym))
        self.symbols.pop(sym, None)
        self.books.pop(sym, None)
        self.walls.pop(sym, None)
        self.degraded.pop(sym, None)

    # ------------------------------------------------------------------ backfill / resync
    async def _backfill_all(self, sym: str) -> None:
        sd = self.symbols[sym]
        for tf in ANALYSIS_TFS:
            await self._backfill_tf(sd, tf, full=True)

    async def _backfill_tf(self, sd: SymbolData, tf: Timeframe, full: bool = False) -> None:
        limit = self.cfg.binance.backfill_limits.get(tf.value, 500)
        series = sd.series[tf]
        if full or len(series) == 0:
            bars = await self.rest.klines(sd.symbol, tf.value, limit=min(1500, limit))
            series.reset()
            for b in bars:
                if b.closed:
                    sd.add_bar(tf, b)
        else:
            start = series.last_open_time + tf.ms
            bars = await self.rest.klines(sd.symbol, tf.value, limit=1000, start_ms=start)
            for b in bars:
                if not b.closed:
                    continue
                r = sd.add_bar(tf, b)
                if r == AppendResult.GAP:  # REST itself returned a hole: rebuild from scratch
                    await self._backfill_tf(sd, tf, full=True)
                    return
        sd.needs_resync.discard(tf)

    def _schedule(self, sym: str, kind: str) -> None:
        key = (sym, kind)
        if key not in self._resync_pending:
            self._resync_pending.add(key)
            self._resync_q.put_nowait(key)

    async def _resync_worker(self) -> None:
        while not self._stop.is_set():
            sym, kind = await self._resync_q.get()
            self._resync_pending.discard((sym, kind))
            sd = self.symbols.get(sym)
            if sd is None:
                continue
            try:
                if kind == "book":
                    book = self.books.get(sym)
                    if book is None:
                        continue
                    book.reset()
                    await asyncio.sleep(0.5)  # let a few events buffer
                    snap = await self.rest.depth(sym, self.cfg.binance.depth_snapshot_limit)
                    ok = book.load_snapshot(snap)
                    book.resyncs += 1
                    if not ok:
                        await asyncio.sleep(1.0)
                        self._schedule(sym, "book")
                elif kind.startswith("bars:"):
                    tf = TF_BY_VALUE[kind[5:]]
                    await self._backfill_tf(sd, tf)
                self.degraded.pop(sym, None)
            except Exception as e:
                self.degraded[sym] = f"resync {kind} failed: {e!r}"[:200]
                log.warning("resync failed", extra={"data": {"symbol": sym, "kind": kind, "error": repr(e)[:200]}})
                await asyncio.sleep(5.0)
                self._schedule(sym, kind)

    async def _on_reconnect(self, route: str, streams: set[str]) -> None:
        syms = {s.split("@")[0].upper() for s in streams if "@" in s and not s.startswith("!")}
        for sym in syms:
            sd = self.symbols.get(sym)
            if sd is None:
                continue
            if route == "public":
                self._schedule(sym, "book")
            else:
                if sd.flow is not None:
                    sd.flow.mark_gap()
                for tf in ANALYSIS_TFS:
                    self._schedule(sym, f"bars:{tf.value}")

    # ------------------------------------------------------------------ dispatch
    def _on_ws(self, stream: str, data) -> None:
        if isinstance(data, list):
            if stream.startswith("!ticker"):
                for d in data:
                    t = parse_ticker_24h(d)
                    self.tickers[t["symbol"]] = t
            elif stream.startswith("!markPrice"):
                for d in data:
                    sym, mp, fr, nft = parse_mark_price(d)
                    self.marks[sym] = (mp, fr, nft)
                    sd = self.symbols.get(sym)
                    if sd is not None:
                        sd.mark_price, sd.funding_rate, sd.next_funding_ts = mp, fr, nft
            return
        e = data.get("e")
        if e == "kline":
            sym, interval, bar = parse_kline(data)
            sd = self.symbols.get(sym)
            tf = TF_BY_VALUE.get(interval)
            if sd is None or tf is None:
                return
            sd.last_event_ms = int(data.get("E", 0))
            if not bar.closed:
                sd.series[tf].forming = bar
                return
            r = sd.add_bar(tf, bar)
            if r == AppendResult.GAP:
                self._schedule(sym, f"bars:{tf.value}")
                return
            if r != AppendResult.OK:
                return
            if tf is Timeframe.M1 and sd.flow is not None:
                sd.flow.flush_until(bar.close_time + 1)
            for cb in self.bar_callbacks:
                res = cb(sym, tf, bar)
                if asyncio.iscoroutine(res):
                    asyncio.ensure_future(res)
        elif e == "aggTrade":
            sym, tr = parse_agg_trade(data)
            sd = self.symbols.get(sym)
            if sd is None:
                return
            if sd.flow is not None:
                sd.flow.on_trade(tr)
            sd.last_price = tr.price
            sd.last_price_ts = tr.ts
            for cb in self.trade_callbacks:
                cb(sym, tr)
        elif e == "bookTicker" or ("b" in data and "a" in data and "B" in data and "u" in data and e is None):
            sym, bt = parse_book_ticker(data)
            sd = self.symbols.get(sym)
            if sd is not None:
                sd.book_ticker = bt
        elif e == "depthUpdate":
            sym = data["s"]
            book = self.books.get(sym)
            if book is not None and not book.on_event(data):
                self._schedule(sym, "book")
        elif e == "forceOrder":
            sym, liq = parse_force_order(data)
            sd = self.symbols.get(sym)
            if sd is not None:
                sd.liquidations.append(liq)

    # ------------------------------------------------------------------ periodic jobs
    async def _wall_loop(self) -> None:
        interval = self.cfg.analysis.wall_scan_interval_s
        n = 0
        while not self._stop.is_set():
            await asyncio.sleep(interval)
            n += 1
            now = int(time.time() * 1000)
            for sym, book in list(self.books.items()):
                sd = self.symbols.get(sym)
                wt = self.walls.get(sym)
                if sd is None or wt is None:
                    continue
                try:
                    if self.lite and book.synced and book.bids and book.asks:
                        sd.book_ticker = book.ticker(now)
                    hi, lo = sd.flow.take_poll_range() if sd.flow is not None else (float("-inf"), float("inf"))
                    wt.update(book, now, hi, lo)
                    spread = sd.book_ticker.spread_bps if sd.book_ticker else float("nan")
                    sd.book = wt.features(book, now, spread)
                    if n % 30 == 0:
                        book.prune()
                except Exception:
                    log.exception("wall tracking failed for %s", sym)

    async def _poll_derivatives(self, sym: str) -> None:
        sd = self.symbols.get(sym)
        if sd is None:
            return
        snaps = await self.rest.open_interest_hist(sym, "5m", 60 if sd.derivatives else 300)
        have = {d.ts for d in sd.derivatives}
        for s in snaps:
            if s.ts not in have:
                sd.derivatives.append(s)
        if sd.derivatives:
            ordered = sorted(sd.derivatives, key=lambda x: x.ts)
            sd.derivatives.clear()
            sd.derivatives.extend(ordered)

    async def _derivatives_loop(self) -> None:
        while not self._stop.is_set():
            await asyncio.sleep(self.cfg.binance.derivatives_poll_s)
            for sym in list(self.symbols):
                try:
                    await self._poll_derivatives(sym)
                except Exception as e:
                    log.warning("OI poll failed", extra={"data": {"symbol": sym, "error": repr(e)[:150]}})

    async def _exchange_info_loop(self) -> None:
        """Refresh symbol status hourly (delistings, maintenance -> status != TRADING)."""
        while not self._stop.is_set():
            await asyncio.sleep(3600)
            try:
                infos = await self.rest.exchange_info()
                self.infos.update(infos)
                for sym, sd in self.symbols.items():
                    if sym in infos:
                        sd.info.status = infos[sym].status
            except Exception as e:
                log.warning("exchangeInfo refresh failed", extra={"data": {"error": repr(e)[:150]}})

    # ------------------------------------------------------------------ integrity
    def data_issues(self, sym: str, now_ms: int) -> list[str]:
        sd = self.symbols.get(sym)
        if sd is None:
            return ["not tracked"]
        out = []
        if sym in self.degraded:
            out.append(self.degraded[sym])
        if sd.needs_resync:
            out.append("bars resync pending: " + ",".join(tf.value for tf in sd.needs_resync))
        last1 = sd.series[Timeframe.M1].last_open_time
        if last1 > 0 and now_ms - (last1 + 60_000) > self.cfg.market_risk.stale_data_s * 1000:
            out.append(f"1m klines stale ({(now_ms - last1) / 1000:.0f}s)")
        return out
