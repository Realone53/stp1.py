"""Lookahead-free historical replay feed.

Native archive klines for every timeframe are replayed in *close-time* order: at each
1m close T, every higher-timeframe bar whose close time equals T is appended right after
the 1m bar. Derivatives / funding / book-depth snapshots are released only once their
timestamp is <= T (metrics are released one 5m period late to be safe).
"""

from __future__ import annotations

import bisect
from dataclasses import dataclass, field
from typing import Iterator

import numpy as np

from qse.analysis.order_flow import coarse_book_features
from qse.data.bars import bars_from_array
from qse.data.symbol_data import SymbolData
from qse.models import ANALYSIS_TFS, DerivativesSnapshot, Timeframe


@dataclass
class SymbolHistory:
    symbol: str
    klines: dict[Timeframe, np.ndarray]
    metrics: list[DerivativesSnapshot] = field(default_factory=list)
    funding: list[tuple[int, float]] = field(default_factory=list)
    book_depth: list[tuple[int, dict[float, float]]] = field(default_factory=list)

    def time_range(self) -> tuple[int, int]:
        k = self.klines[Timeframe.M1]
        return int(k[0, 0]), int(k[-1, 0]) + 60_000

    def funding_between(self, t0: int, t1: int) -> list[tuple[int, float]]:
        ts = [f[0] for f in self.funding]
        i = bisect.bisect_right(ts, t0)
        j = bisect.bisect_right(ts, t1)
        return self.funding[i:j]


class ReplayFeed:
    """Drives a SymbolData forward one 1m bar at a time."""

    def __init__(self, hist: SymbolHistory, sd: SymbolData, metrics_delay_ms: int = 300_000) -> None:
        self.hist = hist
        self.sd = sd
        self.bars = {tf: bars_from_array(hist.klines[tf], tf) for tf in ANALYSIS_TFS if tf in hist.klines}
        self.ptr = {tf: 0 for tf in self.bars}
        self.metrics_delay = metrics_delay_ms
        self._m_ptr = 0
        self._f_ptr = 0
        self._b_ptr = 0

    def warm_until(self, ts: int) -> None:
        """Append every bar that closed before ``ts`` (bulk warm-up)."""
        for tf, bars in self.bars.items():
            p = self.ptr[tf]
            while p < len(bars) and bars[p].close_time < ts:
                self.sd.add_bar(tf, bars[p])
                p += 1
            self.ptr[tf] = p
        self._release(ts)

    def step(self) -> tuple[int, list[Timeframe]] | None:
        """Advance by one 1m bar. Returns (close_time+1, list of TFs that closed) or None at the end."""
        m1 = self.bars[Timeframe.M1]
        p = self.ptr[Timeframe.M1]
        if p >= len(m1):
            return None
        b = m1[p]
        self.sd.add_bar(Timeframe.M1, b)
        self.ptr[Timeframe.M1] = p + 1
        t_close = b.close_time + 1
        closed = [Timeframe.M1]
        for tf in ANALYSIS_TFS[1:]:
            bars = self.bars.get(tf)
            if not bars:
                continue
            q = self.ptr[tf]
            while q < len(bars) and bars[q].close_time + 1 <= t_close:
                self.sd.add_bar(tf, bars[q])
                q += 1
                closed.append(tf)
            self.ptr[tf] = q
        self._release(t_close)
        return t_close, closed

    def _release(self, ts: int) -> None:
        m = self.hist.metrics
        while self._m_ptr < len(m) and m[self._m_ptr].ts + self.metrics_delay <= ts:
            self.sd.derivatives.append(m[self._m_ptr])
            self._m_ptr += 1
        f = self.hist.funding
        while self._f_ptr < len(f) and f[self._f_ptr][0] <= ts:
            self.sd.funding_rate = f[self._f_ptr][1]
            self._f_ptr += 1
        bd = self.hist.book_depth
        while self._b_ptr < len(bd) and bd[self._b_ptr][0] <= ts:
            snap_ts, depth = bd[self._b_ptr]
            mid = self.sd.last_price
            self.sd.book = coarse_book_features(snap_ts, mid, depth)
            self._b_ptr += 1

    def iter_steps(self) -> Iterator[tuple[int, list[Timeframe]]]:
        while True:
            r = self.step()
            if r is None:
                return
            yield r
