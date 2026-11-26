"""Technical Analysis Engine — incremental (O(1) per bar) indicator computation.

Every indicator is updated once per *closed* bar, identically in live trading and in
backtests, so there is no recomputation over history and no lookahead. Values are NaN
until an indicator has enough history (we never fabricate early values).

Indicators are *supporting evidence* only; the decision engine interprets them in context.
"""

from __future__ import annotations

import math
from collections import deque

from qse.utils.timeutil import DAY_MS

NAN = float("nan")

OUTPUTS: tuple[str, ...] = (
    "ema9", "ema20", "ema50", "ema100", "ema200",
    "rsi", "macd", "macd_signal", "macd_hist",
    "tr", "atr", "atr_pct", "adx", "pdi", "mdi",
    "bb_mid", "bb_up", "bb_lo", "bbw", "kc_up", "kc_lo", "squeeze",
    "stoch_k", "stoch_d", "obv", "mfi",
    "vwap", "vwap_sd",
    "delta", "cvd", "vol_sma20", "vol_z",
    "ret", "rv20", "er10", "roc10", "zscore20",
)


class _EMA:
    __slots__ = ("n", "alpha", "value", "_count", "_sum")

    def __init__(self, n: int) -> None:
        self.n = n
        self.alpha = 2.0 / (n + 1.0)
        self.value = NAN
        self._count = 0
        self._sum = 0.0

    def update(self, x: float) -> float:
        if not math.isfinite(x):
            return self.value
        if self._count < self.n:
            self._count += 1
            self._sum += x
            if self._count == self.n:
                self.value = self._sum / self.n
            return self.value
        self.value += self.alpha * (x - self.value)
        return self.value


class _Wilder:
    """Wilder smoothing (RMA) seeded with an SMA."""

    __slots__ = ("n", "value", "_count", "_sum")

    def __init__(self, n: int) -> None:
        self.n = n
        self.value = NAN
        self._count = 0
        self._sum = 0.0

    def update(self, x: float) -> float:
        if self._count < self.n:
            self._count += 1
            self._sum += x
            if self._count == self.n:
                self.value = self._sum / self.n
            return self.value
        self.value = (self.value * (self.n - 1) + x) / self.n
        return self.value


class _Rolling:
    """Rolling window with O(1) mean / std via running sums (re-synced periodically)."""

    __slots__ = ("n", "buf", "s", "ss", "_k")

    def __init__(self, n: int) -> None:
        self.n = n
        self.buf: deque[float] = deque(maxlen=n)
        self.s = 0.0
        self.ss = 0.0
        self._k = 0

    def push(self, x: float) -> None:
        if len(self.buf) == self.n:
            old = self.buf[0]
            self.s -= old
            self.ss -= old * old
        self.buf.append(x)
        self.s += x
        self.ss += x * x
        self._k += 1
        if self._k % 500 == 0:  # avoid floating drift
            self.s = sum(self.buf)
            self.ss = sum(v * v for v in self.buf)

    @property
    def full(self) -> bool:
        return len(self.buf) == self.n

    def mean(self) -> float:
        return self.s / len(self.buf) if self.buf else NAN

    def std(self) -> float:
        k = len(self.buf)
        if k < 2:
            return NAN
        m = self.s / k
        var = max(0.0, self.ss / k - m * m)
        return math.sqrt(var)


class IndicatorEngine:
    """Incremental indicator state for one (symbol, timeframe) series."""

    def __init__(self, session_vwap: bool = True) -> None:
        self.session_vwap = session_vwap
        self.emas = {n: _EMA(n) for n in (9, 20, 50, 100, 200)}
        self.ema12 = _EMA(12)
        self.ema26 = _EMA(26)
        self.macd_sig = _EMA(9)
        self.rsi_gain = _Wilder(14)
        self.rsi_loss = _Wilder(14)
        self.atr = _Wilder(14)
        self.pdm = _Wilder(14)
        self.mdm = _Wilder(14)
        self.adx = _Wilder(14)
        self.bb = _Rolling(20)
        self.rsi_hist: deque[float] = deque(maxlen=14)
        self.stoch_raw: deque[float] = deque(maxlen=3)
        self.stoch_k: deque[float] = deque(maxlen=3)
        self.mfi_buf: deque[tuple[float, float]] = deque(maxlen=14)  # (pos_flow, neg_flow)
        self.vol = _Rolling(20)
        self.rets = _Rolling(20)
        self.closes: deque[float] = deque(maxlen=11)
        self.absdiff: deque[float] = deque(maxlen=10)
        self.prev_close = NAN
        self.prev_high = NAN
        self.prev_low = NAN
        self.prev_tp = NAN
        self.obv = 0.0
        self.cvd = 0.0
        self.vwap_day = -1
        self.vwap_pv = 0.0
        self.vwap_v = 0.0
        self.vwap_p2v = 0.0
        self.count = 0

    def update(self, open_time: int, o: float, h: float, l: float, c: float, v: float, tbv: float) -> tuple[float, ...]:
        self.count += 1
        pc = self.prev_close
        # --- EMAs
        e = {n: ema.update(c) for n, ema in self.emas.items()}
        e12 = self.ema12.update(c)
        e26 = self.ema26.update(c)
        macd = e12 - e26 if math.isfinite(e12) and math.isfinite(e26) else NAN
        macd_signal = self.macd_sig.update(macd) if math.isfinite(macd) else NAN
        macd_hist = macd - macd_signal if math.isfinite(macd_signal) else NAN

        # --- RSI (Wilder 14)
        rsi = NAN
        if math.isfinite(pc):
            ch = c - pc
            g = self.rsi_gain.update(max(ch, 0.0))
            lo = self.rsi_loss.update(max(-ch, 0.0))
            if math.isfinite(g) and math.isfinite(lo):
                rsi = 100.0 if lo == 0 and g > 0 else (50.0 if lo == 0 else 100.0 - 100.0 / (1.0 + g / lo))

        # --- TR / ATR / ADX
        tr = h - l if not math.isfinite(pc) else max(h - l, abs(h - pc), abs(l - pc))
        atr = self.atr.update(tr)
        adx = pdi = mdi = NAN
        if math.isfinite(self.prev_high):
            up = h - self.prev_high
            dn = self.prev_low - l
            pdm = up if (up > dn and up > 0) else 0.0
            mdm = dn if (dn > up and dn > 0) else 0.0
            sp = self.pdm.update(pdm)
            sm = self.mdm.update(mdm)
            if math.isfinite(sp) and math.isfinite(atr) and atr > 0:
                pdi = 100.0 * sp / atr
                mdi = 100.0 * sm / atr
                den = pdi + mdi
                dx = 100.0 * abs(pdi - mdi) / den if den > 0 else 0.0
                adx = self.adx.update(dx)

        # --- Bollinger / Keltner / squeeze
        self.bb.push(c)
        bb_mid = bb_up = bb_lo = bbw = zscore = NAN
        kc_up = kc_lo = NAN
        squeeze = NAN
        if self.bb.full:
            bb_mid = self.bb.mean()
            sd = self.bb.std()
            bb_up = bb_mid + 2.0 * sd
            bb_lo = bb_mid - 2.0 * sd
            bbw = (bb_up - bb_lo) / bb_mid if bb_mid > 0 else NAN
            zscore = (c - bb_mid) / sd if sd > 0 else 0.0
            if math.isfinite(e[20]) and math.isfinite(atr):
                kc_up = e[20] + 1.5 * atr
                kc_lo = e[20] - 1.5 * atr
                squeeze = 1.0 if (bb_up < kc_up and bb_lo > kc_lo) else 0.0

        # --- Stochastic RSI (14,14,3,3)
        stoch_k = stoch_d = NAN
        if math.isfinite(rsi):
            self.rsi_hist.append(rsi)
            if len(self.rsi_hist) == self.rsi_hist.maxlen:
                mn, mx = min(self.rsi_hist), max(self.rsi_hist)
                raw = (rsi - mn) / (mx - mn) * 100.0 if mx > mn else 50.0
                self.stoch_raw.append(raw)
                if len(self.stoch_raw) == 3:
                    k = sum(self.stoch_raw) / 3.0
                    self.stoch_k.append(k)
                    stoch_k = k
                    if len(self.stoch_k) == 3:
                        stoch_d = sum(self.stoch_k) / 3.0

        # --- OBV / MFI
        if math.isfinite(pc):
            self.obv += v if c > pc else (-v if c < pc else 0.0)
        tp = (h + l + c) / 3.0
        mfi = NAN
        if math.isfinite(self.prev_tp):
            mf = tp * v
            self.mfi_buf.append((mf, 0.0) if tp > self.prev_tp else ((0.0, mf) if tp < self.prev_tp else (0.0, 0.0)))
            if len(self.mfi_buf) == 14:
                pos = sum(p for p, _ in self.mfi_buf)
                neg = sum(n for _, n in self.mfi_buf)
                mfi = 100.0 if neg == 0 and pos > 0 else (50.0 if neg == 0 else 100.0 - 100.0 / (1.0 + pos / neg))

        # --- session VWAP (UTC day anchored) with volume-weighted std
        day = open_time // DAY_MS
        if day != self.vwap_day:
            self.vwap_day = day
            self.vwap_pv = self.vwap_v = self.vwap_p2v = 0.0
        self.vwap_pv += tp * v
        self.vwap_p2v += tp * tp * v
        self.vwap_v += v
        vwap = self.vwap_pv / self.vwap_v if self.vwap_v > 0 else tp
        vwap_sd = math.sqrt(max(0.0, self.vwap_p2v / self.vwap_v - vwap * vwap)) if self.vwap_v > 0 else 0.0

        # --- real taker delta (kline taker-buy volume) and CVD
        delta = 2.0 * tbv - v
        self.cvd += delta

        # --- volume stats (z-score vs the *previous* 20 bars)
        vol_sma = self.vol.mean() if self.vol.full else NAN
        vsd = self.vol.std() if self.vol.full else NAN
        vol_z = (v - vol_sma) / vsd if (math.isfinite(vsd) and vsd > 0) else NAN
        self.vol.push(v)

        # --- returns / realized vol / efficiency ratio / ROC
        ret = math.log(c / pc) if (math.isfinite(pc) and pc > 0 and c > 0) else NAN
        if math.isfinite(ret):
            self.rets.push(ret)
        rv20 = self.rets.std() if self.rets.full else NAN
        if math.isfinite(pc):
            self.absdiff.append(abs(c - pc))
        self.closes.append(c)
        er10 = roc10 = NAN
        if len(self.closes) == 11:
            c10 = self.closes[0]
            s = sum(self.absdiff)
            er10 = abs(c - c10) / s if s > 0 else 0.0
            roc10 = (c / c10 - 1.0) * 100.0 if c10 > 0 else NAN

        atr_pct = atr / c * 100.0 if (math.isfinite(atr) and c > 0) else NAN

        self.prev_close, self.prev_high, self.prev_low, self.prev_tp = c, h, l, tp
        return (
            e[9], e[20], e[50], e[100], e[200],
            rsi, macd, macd_signal, macd_hist,
            tr, atr, atr_pct, adx, pdi, mdi,
            bb_mid, bb_up, bb_lo, bbw, kc_up, kc_lo, squeeze,
            stoch_k, stoch_d, self.obv, mfi,
            vwap, vwap_sd,
            delta, self.cvd, vol_sma, vol_z,
            ret, rv20, er10, roc10, zscore,
        )


# ---------------------------------------------------------------------------
# Vectorised helpers operating on BarView arrays (used on demand)
# ---------------------------------------------------------------------------

import numpy as np  # noqa: E402


def anchored_vwap(h: np.ndarray, l: np.ndarray, c: np.ndarray, v: np.ndarray, anchor: int) -> float:
    """Anchored VWAP from relative index ``anchor`` to the last bar (inclusive)."""
    if anchor < 0 or anchor >= c.size:
        return NAN
    tp = (h[anchor:] + l[anchor:] + c[anchor:]) / 3.0
    vv = v[anchor:]
    s = vv.sum()
    return float((tp * vv).sum() / s) if s > 0 else float(tp[-1])


def rsi_divergence(price_ext: list[tuple[int, float]], rsi: np.ndarray, kind: str) -> float:
    """Regular divergence strength between the last two swing extremes.

    ``price_ext`` is a list of (relative_index, price) for the last swings of one kind.
    kind='H' -> bearish divergence (HH in price, LH in RSI); kind='L' -> bullish.
    Returns 0 if none, else a positive magnitude (RSI points difference / 10, capped 1.5).
    """
    if len(price_ext) < 2:
        return 0.0
    (i1, p1), (i2, p2) = price_ext[-2], price_ext[-1]
    if not (0 <= i1 < rsi.size and 0 <= i2 < rsi.size):
        return 0.0
    r1, r2 = rsi[i1], rsi[i2]
    if not (math.isfinite(r1) and math.isfinite(r2)):
        return 0.0
    if kind == "H" and p2 > p1 and r2 < r1:
        return min(1.5, (r1 - r2) / 10.0)
    if kind == "L" and p2 < p1 and r2 > r1:
        return min(1.5, (r2 - r1) / 10.0)
    return 0.0


def percentile_of_last(x: np.ndarray, window: int = 200) -> float:
    w = x[-window:]
    w = w[np.isfinite(w)]
    if w.size < 20:
        return 50.0
    last = w[-1]
    return float(100.0 * (np.count_nonzero(w < last) + 0.5 * np.count_nonzero(w == last)) / w.size)
