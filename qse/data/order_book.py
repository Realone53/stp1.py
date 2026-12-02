"""Local L2 order book with Binance futures sequence validation and wall tracking.

Sync procedure (Binance USDT-M docs): buffer ``depthUpdate`` events, fetch a REST snapshot,
drop events with ``u < lastUpdateId``, the first applied event must satisfy
``U <= lastUpdateId <= u``, and every following event must have ``pu == previous u``;
any gap triggers a resync. Quantities are absolute; 0 removes a level.

The book holds resting *intentions*. Walls are tracked over time and classified when they
disappear: ``consumed`` (price traded through it), ``pulled_near`` (cancelled while price was
close — reported only as spoofing *suspicion*) or ``pulled``.
"""

from __future__ import annotations

import logging
from collections import deque
from dataclasses import dataclass, field

import numpy as np

from qse.analysis.order_flow import BookFeatures, Wall
from qse.models import BookTicker, DataQuality

log = logging.getLogger(__name__)

BANDS = (("0.1%", 0.001), ("0.25%", 0.0025), ("0.5%", 0.005), ("1%", 0.01))


@dataclass
class LocalOrderBook:
    symbol: str
    bids: dict[float, float] = field(default_factory=dict)
    asks: dict[float, float] = field(default_factory=dict)
    last_update_id: int = 0
    synced: bool = False
    buffer: deque = field(default_factory=lambda: deque(maxlen=5000))
    last_event_ms: int = 0
    resyncs: int = 0
    gaps: int = 0
    _first_applied: bool = False

    def reset(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self.synced = False
        self._first_applied = False
        self.last_update_id = 0

    def on_event(self, ev: dict) -> bool:
        """Apply a depthUpdate event. Returns False when a resync is required."""
        self.last_event_ms = int(ev.get("E", 0))
        if not self.synced:
            self.buffer.append(ev)
            return True
        return self._apply(ev)

    def load_snapshot(self, snap: dict) -> bool:
        self.bids = {float(p): float(q) for p, q in snap.get("bids", []) if float(q) > 0}
        self.asks = {float(p): float(q) for p, q in snap.get("asks", []) if float(q) > 0}
        self.last_update_id = int(snap["lastUpdateId"])
        self.synced = True
        self._first_applied = False
        buffered = list(self.buffer)
        self.buffer.clear()
        for ev in buffered:
            if not self._apply(ev):
                return False
        return True

    def _apply(self, ev: dict) -> bool:
        U, u, pu = int(ev["U"]), int(ev["u"]), int(ev.get("pu", -1))
        if u < self.last_update_id:
            return True  # older than snapshot: drop
        if not self._first_applied:
            if not (U <= self.last_update_id <= u):
                self.gaps += 1
                self.synced = False
                return False
            self._first_applied = True
        elif pu != self.last_update_id:
            self.gaps += 1
            self.synced = False
            return False
        for p, q in ev.get("b", []):
            px, qty = float(p), float(q)
            if qty == 0:
                self.bids.pop(px, None)
            else:
                self.bids[px] = qty
        for p, q in ev.get("a", []):
            px, qty = float(p), float(q)
            if qty == 0:
                self.asks.pop(px, None)
            else:
                self.asks[px] = qty
        self.last_update_id = u
        return True

    def best(self) -> tuple[float, float]:
        bb = max(self.bids) if self.bids else float("nan")
        ba = min(self.asks) if self.asks else float("nan")
        return bb, ba

    def ticker(self, now_ms: int) -> BookTicker:
        """Best bid / ask as a BookTicker (lite-stream mode derives the top of book from the L2 book)."""
        bb, ba = max(self.bids), min(self.asks)
        return BookTicker(now_ms, bb, self.bids[bb], ba, self.asks[ba])

    def arrays(self, band: float) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, float]:
        bb, ba = self.best()
        mid = 0.5 * (bb + ba)
        bp = np.fromiter(self.bids.keys(), float, len(self.bids))
        bq = np.fromiter(self.bids.values(), float, len(self.bids))
        ap = np.fromiter(self.asks.keys(), float, len(self.asks))
        aq = np.fromiter(self.asks.values(), float, len(self.asks))
        mb = bp >= mid * (1 - band)
        ma = ap <= mid * (1 + band)
        return bp[mb], bq[mb], ap[ma], aq[ma], mid

    def prune(self, band: float = 0.05) -> None:
        """Drop levels far from mid to bound memory (they are re-sent if they matter)."""
        bb, ba = self.best()
        if not (bb == bb and ba == ba):
            return
        mid = 0.5 * (bb + ba)
        for p in [p for p in self.bids if p < mid * (1 - band)]:
            del self.bids[p]
        for p in [p for p in self.asks if p > mid * (1 + band)]:
            del self.asks[p]


class WallTracker:
    """Detects large resting orders and classifies how they disappear."""

    def __init__(self, multiple: float = 6.0, min_usd: float = 40_000.0, band_pct: float = 1.2, near_bps: float = 15.0) -> None:
        self.multiple = multiple
        self.min_usd = min_usd
        self.band = band_pct / 100.0
        self.near_bps = near_bps
        self.walls: dict[tuple[str, float], Wall] = {}
        self.events: deque[Wall] = deque(maxlen=200)
        self.new_walls: deque[tuple[int, str]] = deque(maxlen=500)

    def update(self, book: LocalOrderBook, now_ms: int, traded_hi: float, traded_lo: float) -> None:
        if not book.synced or not book.bids or not book.asks:
            return
        bp, bq, ap, aq, mid = book.arrays(self.band)
        seen: set[tuple[str, float]] = set()
        for side, px, qty in (("bid", bp, bq), ("ask", ap, aq)):
            if px.size < 5:
                continue
            notional = px * qty
            med = float(np.median(notional))
            thr = max(self.min_usd, self.multiple * med)
            for p, n in zip(px[notional >= thr], notional[notional >= thr]):
                key = (side, float(p))
                seen.add(key)
                w = self.walls.get(key)
                if w is None:
                    self.walls[key] = Wall(float(p), side, float(n), float(n / med) if med > 0 else 0.0, now_ms, now_ms, float(n))
                    self.new_walls.append((now_ms, side))
                else:
                    w.size_usd = float(n)
                    w.peak_usd = max(w.peak_usd, float(n))
                    w.multiple = float(n / med) if med > 0 else 0.0
                    w.last_seen = now_ms
                w2 = self.walls[key]
                w2.distance_bps = abs(w2.price - mid) / mid * 1e4
        for key in [k for k in self.walls if k not in seen]:
            w = self.walls.pop(key)
            traded_through = (w.side == "bid" and traded_lo <= w.price) or (w.side == "ask" and traded_hi >= w.price)
            if traded_through:
                w.status = "consumed"
            elif w.distance_bps <= self.near_bps:
                w.status = "pulled_near"
            else:
                w.status = "pulled"
            w.last_seen = now_ms
            self.events.append(w)

    def features(self, book: LocalOrderBook, now_ms: int, spread_bps: float) -> BookFeatures:
        imb: dict[str, float] = {}
        bd: dict[str, float] = {}
        ad: dict[str, float] = {}
        if book.synced and book.bids and book.asks:
            bp, bq, ap, aq, mid = book.arrays(0.01)
            for label, frac in BANDS:
                b = float((bp[bp >= mid * (1 - frac)] * bq[bp >= mid * (1 - frac)]).sum())
                a = float((ap[ap <= mid * (1 + frac)] * aq[ap <= mid * (1 + frac)]).sum())
                bd[label], ad[label] = b, a
                imb[label] = (b - a) / (b + a) if (b + a) > 0 else 0.0
        else:
            mid = float("nan")
        recent = [w for w in self.events if now_ms - w.last_seen <= 120_000]
        sp_bid = sum(1 for w in recent if w.side == "bid" and w.status == "pulled_near")
        sp_ask = sum(1 for w in recent if w.side == "ask" and w.status == "pulled_near")
        st_bid = sum(1 for t, s in self.new_walls if s == "bid" and now_ms - t <= 60_000)
        st_ask = sum(1 for t, s in self.new_walls if s == "ask" and now_ms - t <= 60_000)
        return BookFeatures(now_ms, DataQuality.REAL_BOOK, mid, spread_bps, imb, bd, ad,
                            walls=[w for w in self.walls.values()], recent_wall_events=recent,
                            spoof_suspect_bid=sp_bid, spoof_suspect_ask=sp_ask, stacking_bid=st_bid, stacking_ask=st_ask,
                            synced=book.synced)

