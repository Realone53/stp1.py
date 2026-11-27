"""Tick-level trade flow aggregation (REAL_TICK data).

``FlowAggregator`` consumes Binance aggTrades (live WebSocket or historical CSV) and
produces one ``FlowBar`` per minute containing true aggressor volumes, large-trade
statistics and a price-level footprint (buy/sell volume per price bin).

aggTrade ids are sequential per symbol, so gaps in ids reveal dropped messages; such
bars are flagged ``complete=False`` and the order-flow engine discounts them.
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass, field
from typing import Callable

import numpy as np

from qse.models import Trade

MIN_MS = 60_000


@dataclass(slots=True)
class FlowBar:
    open_time: int
    step: float
    buy_qty: float = 0.0
    sell_qty: float = 0.0
    buy_quote: float = 0.0
    sell_quote: float = 0.0
    n_trades: int = 0
    n_buy: int = 0
    n_sell: int = 0
    large_buy_qty: float = 0.0
    large_sell_qty: float = 0.0
    n_large_buy: int = 0
    n_large_sell: int = 0
    max_trade_quote: float = 0.0
    first_price: float = float("nan")
    last_price: float = float("nan")
    high: float = float("-inf")
    low: float = float("inf")
    first_agg_id: int = -1
    last_agg_id: int = -1
    complete: bool = True
    large_threshold_quote: float = 0.0
    fp: dict[int, list[float]] = field(default_factory=dict)  # bin -> [buy_qty, sell_qty]

    @property
    def delta(self) -> float:
        return self.buy_qty - self.sell_qty

    @property
    def volume(self) -> float:
        return self.buy_qty + self.sell_qty

    @property
    def vwap(self) -> float:
        q = self.buy_qty + self.sell_qty
        return (self.buy_quote + self.sell_quote) / q if q > 0 else self.last_price

    @property
    def large_delta(self) -> float:
        return self.large_buy_qty - self.large_sell_qty

    def add(self, t: Trade, large_threshold: float) -> None:
        q = t.qty
        quote = t.price * q
        if self.n_trades == 0:
            self.first_price = t.price
            self.first_agg_id = t.agg_id
        self.last_price = t.price
        if t.price > self.high:
            self.high = t.price
        if t.price < self.low:
            self.low = t.price
        self.n_trades += 1
        is_large = quote >= large_threshold > 0
        b = int(math.floor(t.price / self.step)) if self.step > 0 else 0
        cell = self.fp.get(b)
        if cell is None:
            cell = [0.0, 0.0]
            self.fp[b] = cell
        if t.is_buyer_maker:  # aggressive sell
            self.sell_qty += q
            self.sell_quote += quote
            self.n_sell += 1
            cell[1] += q
            if is_large:
                self.large_sell_qty += q
                self.n_large_sell += 1
        else:
            self.buy_qty += q
            self.buy_quote += quote
            self.n_buy += 1
            cell[0] += q
            if is_large:
                self.large_buy_qty += q
                self.n_large_buy += 1
        if quote > self.max_trade_quote:
            self.max_trade_quote = quote
        self.large_threshold_quote = large_threshold

    def footprint_arrays(self) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """Return (prices, buy_qty, sell_qty) arrays sorted by price."""
        if not self.fp:
            return np.empty(0), np.empty(0), np.empty(0)
        keys = np.fromiter(self.fp.keys(), dtype=np.int64)
        order = np.argsort(keys)
        keys = keys[order]
        vals = np.array([self.fp[int(k)] for k in keys])
        return keys * self.step, vals[:, 0], vals[:, 1]


class LargeTradeThreshold:
    """Dynamic large-trade threshold: percentile of recent trade notionals with a floor."""

    def __init__(self, percentile: float = 99.0, floor_usd: float = 25_000.0, window: int = 20_000,
                 recompute_every: int = 1000) -> None:
        self.percentile = percentile
        self.floor = floor_usd
        self.buf: deque[float] = deque(maxlen=window)
        self.recompute_every = recompute_every
        self._n = 0
        self.value = floor_usd

    def observe(self, notional: float) -> None:
        self.buf.append(notional)
        self._n += 1
        if self._n % self.recompute_every == 0 and len(self.buf) >= 200:
            self.value = max(self.floor, float(np.percentile(np.fromiter(self.buf, float), self.percentile)))


class FlowAggregator:
    """Aggregates a symbol's trade stream into 1-minute FlowBars."""

    def __init__(self, symbol: str, step: float, maxlen: int = 1440, percentile: float = 99.0,
                 floor_usd: float = 25_000.0, on_bar: Callable[[str, FlowBar], None] | None = None) -> None:
        self.symbol = symbol
        self.step = step
        self.bars: deque[FlowBar] = deque(maxlen=maxlen)
        self.current: FlowBar | None = None
        self.threshold = LargeTradeThreshold(percentile, floor_usd)
        self.on_bar = on_bar
        self.last_agg_id = -1
        self.gaps = 0
        self.last_trade_ts = 0
        self.last_price = float("nan")
        # price extremes since the last poll (used by the wall tracker to tell pulled vs consumed)
        self.poll_high = float("-inf")
        self.poll_low = float("inf")

    def on_trade(self, t: Trade) -> None:
        if t.ts < self.last_trade_ts - 5_000:
            return  # stale/out-of-order replay; ignore
        minute = t.ts - (t.ts % MIN_MS)
        if self.current is None or minute > self.current.open_time:
            self._roll(minute)
        cur = self.current
        assert cur is not None
        if self.last_agg_id >= 0 and t.agg_id and t.agg_id != self.last_agg_id + 1 and t.agg_id > self.last_agg_id:
            cur.complete = False
            self.gaps += 1
        if t.agg_id:
            self.last_agg_id = max(self.last_agg_id, t.agg_id)
        cur.add(t, self.threshold.value)
        self.threshold.observe(t.price * t.qty)
        self.last_trade_ts = max(self.last_trade_ts, t.ts)
        self.last_price = t.price
        if t.price > self.poll_high:
            self.poll_high = t.price
        if t.price < self.poll_low:
            self.poll_low = t.price

    def _roll(self, minute: int) -> None:
        if self.current is not None and self.current.n_trades > 0:
            self.bars.append(self.current)
            if self.on_bar is not None:
                self.on_bar(self.symbol, self.current)
        self.current = FlowBar(open_time=minute, step=self.step)

    def flush_until(self, ts: int) -> None:
        """Close the current bar if its minute has ended (called on 1m kline close)."""
        if self.current is not None and self.current.open_time + MIN_MS <= ts:
            self._roll(ts - (ts % MIN_MS))

    def mark_gap(self) -> None:
        """Called by the WS layer after a reconnect: the current minute is incomplete."""
        if self.current is not None:
            self.current.complete = False
        self.last_agg_id = -1

    def take_poll_range(self) -> tuple[float, float]:
        hi, lo = self.poll_high, self.poll_low
        self.poll_high, self.poll_low = float("-inf"), float("inf")
        return hi, lo

    def recent(self, n: int, until_ts: int | None = None) -> list[FlowBar]:
        if until_ts is None:
            return list(self.bars)[-n:]
        out = [b for b in self.bars if b.open_time + MIN_MS <= until_ts + 1]
        return out[-n:]


def footprint_step(price: float, bps: float, tick: float) -> float:
    raw = price * bps / 1e4
    if tick > 0:
        k = max(1, int(round(raw / tick)))
        return k * tick
    return raw


def flow_bars_from_trades(prices: np.ndarray, qtys: np.ndarray, times: np.ndarray, is_buyer_maker: np.ndarray,
                          agg_ids: np.ndarray, step: float, percentile: float = 99.0,
                          floor_usd: float = 25_000.0) -> list[FlowBar]:
    """Vectorised FlowBar construction from historical aggTrades (backtest).

    The large-trade threshold of each minute uses only trades *before* that minute
    (expanding percentile, recomputed hourly) to avoid lookahead.
    """
    if prices.size == 0:
        return []
    minutes = times - (times % MIN_MS)
    notional = prices * qtys
    order = np.argsort(times, kind="stable")
    prices, qtys, times, ibm, agg_ids, minutes, notional = (
        prices[order], qtys[order], times[order], is_buyer_maker[order], agg_ids[order], minutes[order], notional[order]
    )
    uniq, starts = np.unique(minutes, return_index=True)
    ends = np.append(starts[1:], prices.size)
    out: list[FlowBar] = []
    thr = floor_usd
    hour_marker = -1
    for m, s, e in zip(uniq, starts, ends):
        hour = int(m) // 3_600_000
        if hour != hour_marker and s > 500:
            hour_marker = hour
            lo = max(0, s - 50_000)
            thr = max(floor_usd, float(np.percentile(notional[lo:s], percentile)))
        p, q, ib, n = prices[s:e], qtys[s:e], ibm[s:e], notional[s:e]
        fb = FlowBar(open_time=int(m), step=step)
        buy = ~ib
        fb.buy_qty = float(q[buy].sum())
        fb.sell_qty = float(q[ib].sum())
        fb.buy_quote = float(n[buy].sum())
        fb.sell_quote = float(n[ib].sum())
        fb.n_trades = int(e - s)
        fb.n_buy = int(buy.sum())
        fb.n_sell = fb.n_trades - fb.n_buy
        large = n >= thr
        fb.large_buy_qty = float(q[large & buy].sum())
        fb.large_sell_qty = float(q[large & ib].sum())
        fb.n_large_buy = int((large & buy).sum())
        fb.n_large_sell = int((large & ib).sum())
        fb.max_trade_quote = float(n.max())
        fb.first_price, fb.last_price = float(p[0]), float(p[-1])
        fb.high, fb.low = float(p.max()), float(p.min())
        ids = agg_ids[s:e]
        fb.first_agg_id, fb.last_agg_id = int(ids[0]), int(ids[-1])
        fb.complete = bool(ids[-1] - ids[0] + 1 == ids.size)
        fb.large_threshold_quote = thr
        bins = np.floor(p / step).astype(np.int64)
        ub, inv = np.unique(bins, return_inverse=True)
        bq = np.bincount(inv, weights=np.where(buy, q, 0.0), minlength=ub.size)
        sq = np.bincount(inv, weights=np.where(ib, q, 0.0), minlength=ub.size)
        fb.fp = {int(k): [float(a), float(b)] for k, a, b in zip(ub, bq, sq)}
        out.append(fb)
    return out
