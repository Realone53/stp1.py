"""4h swing signals: indicators, the entry rule, the trade plan and the position tracker.

Pure numpy (no pandas) so it runs on Android. The rule and its parameters come from the study in
``reports/swing_study`` (top-60 USDT perpetuals, 2024-01 .. 2026-11):

* SHORT when the 4h trend is down (EMA50 < EMA200 and close < EMA200) and RSI(14), after being above
  60, closes back at or below 60 -- i.e. sell the end of a relief rally inside a downtrend.
* (LONG mirror: uptrend and RSI back above 40 -- measured negative in 2024, 2025 and 2026, off by default.)
* Entry at market on the next bar (now). Stop beyond the last 3 bars' extreme + 0.5 ATR, clipped to
  0.8 .. 3.0 ATR. TP1 at 1R (close 50%, stop to break-even), TP2 at 2.5R, time exit after 240h.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any

import numpy as np

from qse.config import SwingConfig

SW_H_MS = 3_600_000
SW_BAR_MS = 4 * SW_H_MS

# ---------------------------------------------------------------------------- indicators


def sw_ema(x: np.ndarray, span: int) -> np.ndarray:
    """Exponential moving average, recursive form seeded with the first value (pandas ``ewm(span, adjust=False,
    min_periods=span)``)."""
    a = 2.0 / (span + 1.0)
    out = np.empty(len(x))
    y = math.nan
    for i, v in enumerate(x):
        y = v if i == 0 else a * v + (1 - a) * y
        out[i] = y
    out[: span - 1] = math.nan
    return out


def sw_wilder(x: np.ndarray, period: int, start: int = 0) -> np.ndarray:
    """Wilder smoothing (``ewm(alpha=1/period, adjust=False)``) starting at index ``start``."""
    a = 1.0 / period
    out = np.full(len(x), math.nan)
    y = math.nan
    for i in range(start, len(x)):
        y = x[i] if i == start else a * x[i] + (1 - a) * y
        out[i] = y
    return out


def sw_atr(h: np.ndarray, l: np.ndarray, c: np.ndarray, period: int = 14) -> np.ndarray:
    tr = np.empty(len(c))
    tr[0] = h[0] - l[0]
    if len(c) > 1:
        pc = c[:-1]
        tr[1:] = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - pc), np.abs(l[1:] - pc)))
    out = sw_wilder(tr, period)
    out[: period - 1] = math.nan
    return out


def sw_rsi(c: np.ndarray, period: int = 14) -> np.ndarray:
    out = np.full(len(c), math.nan)
    if len(c) < 2:
        return out
    d = np.diff(c)
    up = np.concatenate(([math.nan], np.clip(d, 0, None)))
    dn = np.concatenate(([math.nan], np.clip(-d, 0, None)))
    au, ad = sw_wilder(up, period, 1), sw_wilder(dn, period, 1)
    with np.errstate(divide="ignore", invalid="ignore"):
        rs = au / ad
        out = 100.0 - 100.0 / (1.0 + rs)
    out[(ad == 0) & (au > 0)] = 100.0
    return out


def sw_rolling_max(x: np.ndarray, n: int) -> np.ndarray:
    out = np.full(len(x), math.nan)
    for i in range(n - 1, len(x)):
        out[i] = x[i - n + 1: i + 1].max()
    return out


def sw_rolling_min(x: np.ndarray, n: int) -> np.ndarray:
    return -sw_rolling_max(-x, n)


# ---------------------------------------------------------------------------- rule


@dataclass(slots=True)
class SwingSetup:
    symbol: str
    direction: int  # +1 long, -1 short
    bar_open_ts: int  # open time of the 4h bar whose close produced the setup
    close: float
    atr: float
    rsi_prev: float
    rsi: float
    ema_fast: float
    ema_slow: float
    stop_distance: float  # price units, already clipped
    extreme: float  # 3-bar high (short) / low (long) used for the stop


def swing_detect(sc: SwingConfig, symbol: str, t: np.ndarray, h: np.ndarray, l: np.ndarray, c: np.ndarray) -> list[SwingSetup]:
    """All setups in the series (one per bar where the rule fires); the live engine uses the last closed bar."""
    n = len(c)
    if n < max(sc.ema_slow, sc.min_history_bars // 2) + 2:
        return []
    ef, es = sw_ema(c, sc.ema_fast), sw_ema(c, sc.ema_slow)
    r = sw_rsi(c, sc.rsi_period)
    a = sw_atr(h, l, c, sc.atr_period)
    hi = sw_rolling_max(h, sc.stop_lookback_bars)
    lo = sw_rolling_min(l, sc.stop_lookback_bars)
    out = []
    for i in range(1, n):
        if not (math.isfinite(es[i]) and math.isfinite(a[i]) and a[i] >= 0.001 * c[i] and math.isfinite(r[i]) and math.isfinite(r[i - 1])):
            continue
        d = 0
        if sc.direction in ("short", "both") and ef[i] < es[i] and c[i] < es[i] and r[i - 1] > sc.rsi_short_level >= r[i]:
            d = -1
        elif sc.direction in ("long", "both") and ef[i] > es[i] and c[i] > es[i] and r[i - 1] < sc.rsi_long_level <= r[i]:
            d = 1
        if d == 0:
            continue
        ext = hi[i] if d < 0 else lo[i]
        raw = (ext + sc.stop_buffer_atr * a[i] - c[i]) if d < 0 else (c[i] - (ext - sc.stop_buffer_atr * a[i]))
        dist = min(max(raw, sc.min_stop_atr * a[i]), sc.max_stop_atr * a[i])
        out.append(SwingSetup(symbol, d, int(t[i]), float(c[i]), float(a[i]), float(r[i - 1]), float(r[i]), float(ef[i]),
                              float(es[i]), float(dist), float(ext)))
    return out


# ---------------------------------------------------------------------------- plan + tracker


@dataclass
class SwingSignal:
    id: str
    symbol: str
    direction: int
    created_ts: int  # ms, when the signal was issued (entry time)
    setup_bar_ts: int
    entry: float
    stop: float
    initial_stop: float
    tp1: float
    tp2: float
    tp1_frac: float
    expiry_ts: int
    atr: float
    rsi: float
    remaining: float = 1.0
    tp_hit: int = 0
    pnl: float = 0.0  # price units per 1 unit of size, net of fees
    status: str = "OPEN"  # OPEN | CLOSED
    close_reason: str = ""
    close_ts: int | None = None
    close_price: float | None = None
    msg_id: int | None = None
    last_check_ts: int = 0
    mfe: float = 0.0
    meta: dict[str, Any] = field(default_factory=dict)

    @property
    def risk(self) -> float:
        return abs(self.entry - self.initial_stop)

    @property
    def realized_r(self) -> float:
        return self.pnl / self.risk if self.risk > 0 else 0.0

    def to_dict(self) -> dict[str, Any]:
        return {k: getattr(self, k) for k in self.__dataclass_fields__}

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "SwingSignal":
        return cls(**{k: v for k, v in d.items() if k in cls.__dataclass_fields__})


def swing_make_signal(sc: SwingConfig, s: SwingSetup, entry: float, now_ms: int, tick: float = 0.0) -> SwingSignal:
    d, dist = s.direction, s.stop_distance

    def rnd(p: float, mode: str) -> float:
        if tick <= 0:
            return p
        q = p / tick
        q = math.floor(q + 1e-9) if mode == "down" else math.ceil(q - 1e-9) if mode == "up" else round(q)
        return round(q * tick, 12)

    # stop rounded away from the entry, targets rounded towards it (conservative)
    stop = rnd(entry - d * dist, "down" if d > 0 else "up")
    tp1 = rnd(entry + d * sc.tp1_r * dist, "down" if d > 0 else "up")
    tp2 = rnd(entry + d * sc.tp2_r * dist, "down" if d > 0 else "up")
    sid = f"SW-{s.symbol.replace('USDT', '')}-{'S' if d < 0 else 'L'}-{s.bar_open_ts // 1000 % 10_000_000:07d}"
    return SwingSignal(sid, s.symbol, d, now_ms, s.bar_open_ts, entry, stop, stop, tp1, tp2, sc.tp1_frac,
                       now_ms + int(sc.max_hold_hours * SW_H_MS), s.atr, s.rsi, pnl=-sc.taker_fee * entry)


def swing_update(sc: SwingConfig, sig: SwingSignal, bars: list[tuple[int, float, float, float, float]]) -> list[tuple[str, float, int]]:
    """Advance an open signal through 1m bars (open_ts, o, h, l, c), oldest first.

    Conservative ordering inside a bar: the stop is checked before the targets, and a target counts only once
    price trades ``tp_through_frac`` through it (a resting limit is not filled by a mere touch). Returns events
    (kind, price, ts) with kind in TP1, TP2, STOP, BE_STOP, TIME.
    """
    ev: list[tuple[str, float, int]] = []
    d = sig.direction
    for ts, o, h, l, c in bars:
        if sig.status != "OPEN" or ts < sig.last_check_ts:
            continue
        sig.last_check_ts = ts + 60_000
        sig.mfe = max(sig.mfe, ((h - sig.entry) if d > 0 else (sig.entry - l)) / sig.risk if sig.risk > 0 else 0.0)
        if ts >= sig.expiry_ts:
            _swing_close(sc, sig, o, ts, "TIME", maker=False)
            ev.append(("TIME", o, ts))
            break
        hit_stop = (l <= sig.stop) if d > 0 else (h >= sig.stop)
        if hit_stop:
            px = min(o, sig.stop) if d > 0 else max(o, sig.stop)
            kind = "BE_STOP" if sig.tp_hit else "STOP"
            _swing_close(sc, sig, px, ts, kind, maker=False)
            ev.append((kind, px, ts))
            break
        thr = 1 + d * sc.tp_through_frac
        if sig.tp_hit == 0 and ((h >= sig.tp1 * thr) if d > 0 else (l <= sig.tp1 * thr)):
            q = min(sig.tp1_frac, sig.remaining)
            sig.pnl += q * ((sig.tp1 - sig.entry) * d - sc.maker_fee * sig.tp1)
            sig.remaining -= q
            sig.tp_hit = 1
            # break-even stop that also covers the round-trip fees of the remainder
            sig.stop = sig.entry + d * 2 * sc.taker_fee * sig.entry
            ev.append(("TP1", sig.tp1, ts))
        if sig.tp_hit == 1 and ((h >= sig.tp2 * thr) if d > 0 else (l <= sig.tp2 * thr)):
            sig.pnl += sig.remaining * ((sig.tp2 - sig.entry) * d - sc.maker_fee * sig.tp2)
            sig.remaining = 0.0
            sig.tp_hit = 2
            sig.status, sig.close_reason, sig.close_ts, sig.close_price = "CLOSED", "TP2", ts, sig.tp2
            ev.append(("TP2", sig.tp2, ts))
            break
    return ev


def _swing_close(sc: SwingConfig, sig: SwingSignal, px: float, ts: int, reason: str, maker: bool) -> None:
    fee = (sc.maker_fee if maker else sc.taker_fee) * px
    sig.pnl += sig.remaining * ((px - sig.entry) * sig.direction - fee)
    sig.remaining = 0.0
    sig.status, sig.close_reason, sig.close_ts, sig.close_price = "CLOSED", reason, ts, px
