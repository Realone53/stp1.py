"""Volume Profile Engine.

Rolling (24h) and session profiles with POC / VAH / VAL / HVN / LVN, acceptance vs
rejection of value, relative volume, session volume pace, expansion and climax.

Provenance: built from tick footprints (REAL_TICK) when available, otherwise each 1m
bar's volume is spread uniformly over its high-low range (APPROX). Buy/sell split per
price comes from real taker volume in both cases.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import numpy as np

from qse.config import AnalysisConfig
from qse.data.bars import BarView
from qse.data.flow import FlowBar
from qse.models import DataQuality
from qse.utils.mathx import clamp, linreg, nice_step
from qse.utils.timeutil import DAY_MS


@dataclass(slots=True)
class Profile:
    lo: float
    step: float
    vol: np.ndarray
    buy: np.ndarray
    sell: np.ndarray
    poc: float
    vah: float
    val: float
    hvn: list[float]
    lvn: list[float]
    quality: DataQuality

    @property
    def total(self) -> float:
        return float(self.vol.sum())

    def bin_of(self, price: float) -> int:
        return int(math.floor((price - self.lo) / self.step))

    def rel_volume_at(self, price: float) -> float:
        """Volume at price relative to the mean bin volume (1.0 = average)."""
        b = self.bin_of(price)
        if b < 0 or b >= self.vol.size:
            return 0.0
        m = float(self.vol.mean())
        return float(self.vol[b]) / m if m > 0 else 0.0

    def delta_at(self, price: float) -> float:
        b = self.bin_of(price)
        if b < 0 or b >= self.vol.size:
            return 0.0
        t = self.buy[b] + self.sell[b]
        return float((self.buy[b] - self.sell[b]) / t) if t > 0 else 0.0

    def lvn_between(self, a: float, b: float) -> list[float]:
        lo, hi = min(a, b), max(a, b)
        return [x for x in self.lvn if lo < x < hi]

    def hvn_between(self, a: float, b: float) -> list[float]:
        lo, hi = min(a, b), max(a, b)
        return [x for x in self.hvn if lo < x < hi]


@dataclass(slots=True)
class VolumeState:
    rolling: Profile | None
    session: Profile | None
    prev_day: Profile | None
    rvol: float
    vol_z: float
    expansion: bool
    climax: int  # +1 buying climax, -1 selling climax, 0
    value_position: str  # inside | above | below
    rejected_vah: bool
    rejected_val: bool
    accepted_above_vah: bool
    accepted_below_val: bool
    session_pace: float  # today's cumulative volume vs yesterday at the same time
    volume_trend: float  # ATR-free slope of volume (normalised)
    notes: list[str] = field(default_factory=list)


def build_profile(h: np.ndarray, l: np.ndarray, v: np.ndarray, tb: np.ndarray, bins: int,
                  va_fraction: float = 0.7, step: float | None = None) -> Profile | None:
    if h.size == 0:
        return None
    pmin, pmax = float(np.min(l)), float(np.max(h))
    if not (pmax > pmin):
        return None
    step = step or nice_step((pmax - pmin) / bins)
    lo = math.floor(pmin / step) * step
    nb = int(math.floor((pmax - lo) / step)) + 1
    lo_i = np.floor((l - lo) / step).astype(np.int64).clip(0, nb - 1)
    hi_i = np.floor((h - lo) / step).astype(np.int64).clip(0, nb - 1)
    cnt = (hi_i - lo_i + 1).astype(float)
    out = []
    for w in (v / cnt, tb / cnt, (v - tb) / cnt):
        d = np.zeros(nb + 1)
        np.add.at(d, lo_i, w)
        np.add.at(d, hi_i + 1, -w)
        out.append(np.cumsum(d)[:nb])
    return _finish(lo, step, out[0], out[1], out[2], va_fraction, DataQuality.APPROX)


def build_profile_from_footprints(flow: list[FlowBar], bins: int, va_fraction: float = 0.7) -> Profile | None:
    if not flow:
        return None
    prices, bq, sq = [], [], []
    for f in flow:
        if not f.fp:
            continue
        p, b, s = f.footprint_arrays()
        prices.append(p)
        bq.append(b)
        sq.append(s)
    if not prices:
        return None
    p = np.concatenate(prices)
    b = np.concatenate(bq)
    s = np.concatenate(sq)
    pmin, pmax = float(p.min()), float(p.max())
    if not (pmax > pmin):
        return None
    step = nice_step((pmax - pmin) / bins)
    lo = math.floor(pmin / step) * step
    nb = int(math.floor((pmax - lo) / step)) + 1
    idx = np.floor((p - lo) / step).astype(np.int64).clip(0, nb - 1)
    buy = np.bincount(idx, weights=b, minlength=nb)
    sell = np.bincount(idx, weights=s, minlength=nb)
    return _finish(lo, step, buy + sell, buy, sell, va_fraction, DataQuality.REAL_TICK)


def _finish(lo: float, step: float, vol: np.ndarray, buy: np.ndarray, sell: np.ndarray, va_fraction: float,
            quality: DataQuality) -> Profile:
    nb = vol.size
    poc_i = int(np.argmax(vol))
    total = float(vol.sum())
    lo_i = hi_i = poc_i
    acc = float(vol[poc_i])
    while acc < va_fraction * total and (lo_i > 0 or hi_i < nb - 1):
        up = vol[hi_i + 1] if hi_i < nb - 1 else -1.0
        dn = vol[lo_i - 1] if lo_i > 0 else -1.0
        if up >= dn:
            hi_i += 1
            acc += up
        else:
            lo_i -= 1
            acc += dn
    kern = np.array([1, 2, 3, 2, 1], dtype=float) / 9.0
    sm = np.convolve(vol, kern, mode="same") if nb >= 5 else vol.copy()
    mean = float(sm.mean()) if nb else 0.0
    hvn, lvn = [], []
    for i in range(1, nb - 1):
        if sm[i] >= sm[i - 1] and sm[i] > sm[i + 1] and sm[i] >= 1.25 * mean:
            hvn.append((float(sm[i]), lo + (i + 0.5) * step))
        if sm[i] <= sm[i - 1] and sm[i] < sm[i + 1] and sm[i] <= 0.5 * mean and lo_i - 3 <= i <= hi_i + 3:
            lvn.append(lo + (i + 0.5) * step)
    hvn.sort(key=lambda x: -x[0])
    return Profile(
        lo=lo, step=step, vol=vol, buy=buy, sell=sell,
        poc=lo + (poc_i + 0.5) * step, vah=lo + (hi_i + 1) * step, val=lo + lo_i * step,
        hvn=[p for _, p in hvn[:6]], lvn=lvn, quality=quality,
    )


class VolumeEngine:
    def __init__(self, cfg: AnalysisConfig) -> None:
        self.cfg = cfg

    def analyze(self, view5: BarView, view1: BarView | None, flow: list[FlowBar] | None = None) -> VolumeState:
        cfg = self.cfg
        n5 = len(view5)
        rolling = session = prev_day = None
        src = view1 if view1 is not None and len(view1) >= 120 else view5
        now_t = int(view5.t[-1]) + view5.tf.ms if n5 else 0
        if len(src):
            tail = src.tail(cfg.profile_window_1m if src is view1 else cfg.profile_window_1m // 5)
            if flow and len(flow) >= 60:
                rolling = build_profile_from_footprints(flow[-cfg.profile_window_1m:], cfg.profile_bins, cfg.value_area_fraction)
            if rolling is None:
                rolling = build_profile(tail.h, tail.l, tail.v, tail.tb, cfg.profile_bins, cfg.value_area_fraction)
            today = now_t - now_t % DAY_MS
            # session (today) and previous-day profiles from 5m bars (covers > 24h)
            t5 = view5.t
            m_today = t5 >= today
            if m_today.sum() >= 6:
                session = build_profile(view5.h[m_today], view5.l[m_today], view5.v[m_today], view5.tb[m_today],
                                        max(30, cfg.profile_bins // 2), cfg.value_area_fraction)
            m_prev = (t5 >= today - DAY_MS) & (t5 < today)
            if m_prev.sum() >= 144:
                prev_day = build_profile(view5.h[m_prev], view5.l[m_prev], view5.v[m_prev], view5.tb[m_prev],
                                         cfg.profile_bins, cfg.value_area_fraction)
        v = view5.v
        vs = view5.last("vol_sma20")
        rvol = float(v[-1] / vs) if (n5 and math.isfinite(vs) and vs > 0) else 1.0
        vz = view5.last("vol_z")
        vz = vz if math.isfinite(vz) else 0.0
        expansion = bool(n5 >= 55 and v[-5:].mean() > 1.5 * v[-55:-5].mean())
        climax = 0
        if n5 and vz >= 3.0:
            a = view5.atr_last()
            rng = view5.h[-1] - view5.l[-1]
            if a > 0 and rng >= 1.5 * a:
                climax = 1 if view5.c[-1] > view5.o[-1] else -1
        pos, rej_vah, rej_val, acc_above, acc_below = "inside", False, False, False, False
        ref = rolling
        if ref is not None and n5 >= 3:
            c, h, l = view5.c, view5.h, view5.l
            last = float(c[-1])
            pos = "above" if last > ref.vah else ("below" if last < ref.val else "inside")
            rej_vah = bool(((h[-3:] > ref.vah) & (c[-3:] < ref.vah)).any()) and last < ref.vah
            rej_val = bool(((l[-3:] < ref.val) & (c[-3:] > ref.val)).any()) and last > ref.val
            acc_above = bool((c[-3:] > ref.vah).all())
            acc_below = bool((c[-3:] < ref.val).all())
        pace = 1.0
        if n5:
            today = now_t - now_t % DAY_MS
            t5 = view5.t
            elapsed = now_t - today
            m_today = t5 >= today
            m_prev = (t5 >= today - DAY_MS) & (t5 < today - DAY_MS + elapsed)
            if m_prev.sum() >= 6 and m_today.sum() >= 6:
                pv = float(v[m_prev].sum())
                pace = float(v[m_today].sum()) / pv if pv > 0 else 1.0
        trend = 0.0
        if n5 >= 20:
            s, _, _ = linreg(v[-20:])
            mv = float(v[-20:].mean())
            trend = clamp(s * 20 / mv, -2.0, 2.0) if mv > 0 else 0.0
        return VolumeState(rolling, session, prev_day, rvol, vz, expansion, climax, pos, rej_vah, rej_val,
                           acc_above, acc_below, pace, trend)
