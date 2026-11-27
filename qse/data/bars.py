"""Bar storage: contiguous numpy ring buffers with attached incremental indicators.

* ``BarSeries`` keeps closed bars of one (symbol, timeframe) and the aligned indicator
  outputs. Appends are amortised O(1); views are zero-copy numpy slices.
* Every bar gets a stable *absolute index* (monotonic counter) so analyses can refer
  to bars (swings, sweeps, FVGs) across evaluations without ambiguity.
* Contiguity is enforced: a non-contiguous append is rejected so the caller can
  backfill (live) — we never silently compute on gapped data.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np

from qse.analysis.indicators import OUTPUTS, IndicatorEngine
from qse.models import Bar, Timeframe

BASE_FIELDS: tuple[str, ...] = (
    "open_time", "open", "high", "low", "close", "volume",
    "quote_volume", "trades", "taker_buy_volume", "taker_buy_quote",
)
ALL_FIELDS: tuple[str, ...] = BASE_FIELDS + OUTPUTS
_FIDX = {name: i for i, name in enumerate(ALL_FIELDS)}
_N_BASE = len(BASE_FIELDS)


class AppendResult:
    OK = "ok"
    DUPLICATE = "duplicate"
    GAP = "gap"
    INVALID = "invalid"
    OUT_OF_ORDER = "out_of_order"


@dataclass(slots=True)
class BarView:
    """Zero-copy view over the last N closed bars of a series (plus aligned indicators)."""

    tf: Timeframe
    base: int  # absolute index of element 0
    data: np.ndarray  # shape (len(ALL_FIELDS), n)

    def __len__(self) -> int:
        return self.data.shape[1]

    def col(self, name: str) -> np.ndarray:
        return self.data[_FIDX[name]]

    @property
    def t(self) -> np.ndarray:
        return self.data[0]

    @property
    def o(self) -> np.ndarray:
        return self.data[1]

    @property
    def h(self) -> np.ndarray:
        return self.data[2]

    @property
    def l(self) -> np.ndarray:  # noqa: E743
        return self.data[3]

    @property
    def c(self) -> np.ndarray:
        return self.data[4]

    @property
    def v(self) -> np.ndarray:
        return self.data[5]

    @property
    def qv(self) -> np.ndarray:
        return self.data[6]

    @property
    def tb(self) -> np.ndarray:
        return self.data[8]

    @property
    def atr(self) -> np.ndarray:
        return self.data[_FIDX["atr"]]

    @property
    def close_time_last(self) -> int:
        return int(self.data[0, -1]) + self.tf.ms - 1 if len(self) else 0

    def last(self, name: str) -> float:
        if len(self) == 0:
            return float("nan")
        return float(self.data[_FIDX[name], -1])

    def rel(self, abs_idx: int) -> int:
        return abs_idx - self.base

    def abs(self, rel_idx: int) -> int:
        return self.base + (rel_idx if rel_idx >= 0 else len(self) + rel_idx)

    def tail(self, n: int) -> "BarView":
        n = min(n, len(self))
        return BarView(self.tf, self.base + len(self) - n, self.data[:, len(self) - n :])

    def until_time(self, ts_close: int) -> "BarView":
        """Bars whose close time <= ts_close (used for lookahead-free HTF access)."""
        if len(self) == 0:
            return self
        last_open = ts_close - self.tf.ms + 1
        k = int(np.searchsorted(self.t, last_open, side="right"))
        return BarView(self.tf, self.base, self.data[:, :k])

    def atr_last(self) -> float:
        a = self.last("atr")
        if math.isfinite(a) and a > 0:
            return a
        if len(self) >= 2:
            return float(np.mean(self.h[-14:] - self.l[-14:]))
        return float("nan")


class BarSeries:
    def __init__(self, symbol: str, tf: Timeframe, capacity: int = 1000) -> None:
        self.symbol = symbol
        self.tf = tf
        self.capacity = max(50, capacity)
        self._buf = np.full((len(ALL_FIELDS), 2 * self.capacity), np.nan, dtype=np.float64)
        self._start = 0
        self._end = 0
        self.total = 0  # absolute index of the next bar to be appended
        self.ind = IndicatorEngine()
        self.forming: Bar | None = None
        self.last_update_ms = 0

    def __len__(self) -> int:
        return self._end - self._start

    @property
    def last_open_time(self) -> int:
        return int(self._buf[0, self._end - 1]) if len(self) else -1

    @property
    def last_close(self) -> float:
        return float(self._buf[4, self._end - 1]) if len(self) else float("nan")

    def append(self, bar: Bar) -> str:
        if not bar.is_valid():
            return AppendResult.INVALID
        if len(self):
            last = self.last_open_time
            if bar.open_time == last:
                return AppendResult.DUPLICATE
            if bar.open_time < last:
                return AppendResult.OUT_OF_ORDER
            if bar.open_time != last + self.tf.ms:
                return AppendResult.GAP
        if self._end == self._buf.shape[1]:
            keep = self.capacity - 1
            self._buf[:, :keep] = self._buf[:, self._end - keep : self._end]
            self._buf[:, keep:] = np.nan
            self._start = 0
            self._end = keep
        elif len(self) >= self.capacity:
            self._start += 1
        col = self._end
        b = self._buf
        b[0, col] = bar.open_time
        b[1, col] = bar.open
        b[2, col] = bar.high
        b[3, col] = bar.low
        b[4, col] = bar.close
        b[5, col] = bar.volume
        b[6, col] = bar.quote_volume
        b[7, col] = bar.trades
        b[8, col] = bar.taker_buy_volume
        b[9, col] = bar.taker_buy_quote
        outs = self.ind.update(bar.open_time, bar.open, bar.high, bar.low, bar.close, bar.volume, bar.taker_buy_volume)
        b[_N_BASE:, col] = outs
        self._end += 1
        self.total += 1
        return AppendResult.OK

    def view(self, n: int | None = None) -> BarView:
        k = len(self) if n is None else min(n, len(self))
        start = self._end - k
        base = self.total - k
        return BarView(self.tf, base, self._buf[:, start : self._end])

    def reset(self) -> None:
        self._buf[:] = np.nan
        self._start = self._end = 0
        self.ind = IndicatorEngine()
        self.forming = None
        # keep ``total`` monotonic so absolute indices are never reused

    def bar_at(self, rel: int) -> Bar:
        v = self.view()
        i = rel if rel >= 0 else len(v) + rel
        d = v.data[:, i]
        return Bar(
            open_time=int(d[0]), open=d[1], high=d[2], low=d[3], close=d[4], volume=d[5],
            close_time=int(d[0]) + self.tf.ms - 1, quote_volume=d[6], trades=int(d[7]),
            taker_buy_volume=d[8], taker_buy_quote=d[9], closed=True,
        )


def bars_from_array(arr: np.ndarray, tf: Timeframe) -> list[Bar]:
    """Build Bars from an (n, 10) array in BASE_FIELDS order."""
    out = []
    ms = tf.ms
    for r in arr:
        out.append(Bar(int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5]),
                       int(r[0]) + ms - 1, float(r[6]), int(r[7]), float(r[8]), float(r[9]), True))
    return out
