"""Market Structure Engine.

Detects HH/HL/LH/LL, BOS, CHoCH, MSS on external and internal structure, ranges,
compression/expansion, failed breakouts, reclaims, acceptance/rejection and trend
exhaustion.

Breaks are *close based* (a wick through a swing is a sweep, not a break) and each
break is graded using close distance, candle body, relative volume, real taker delta,
follow-through and later retest behaviour.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import numpy as np

from qse.analysis.indicators import rsi_divergence
from qse.analysis.swings import Swing, find_swings
from qse.config import AnalysisConfig
from qse.data.bars import BarView
from qse.utils.mathx import clamp, linreg


@dataclass(slots=True)
class StructureEvent:
    kind: str  # 'BOS' or 'CHOCH'
    direction: int  # +1 bullish, -1 bearish
    level: float
    swing_idx: int
    idx: int  # absolute index of the breaking bar
    t: int
    quality: float
    displacement: bool
    mss: bool
    close_beyond_atr: float
    rvol: float
    delta_ratio: float
    origin_idx: int
    origin_price: float
    follow_through: bool | None = None
    failed: bool = False
    failed_idx: int = -1
    retested: bool = False
    retest_held: bool = False
    retest_idx: int = -1
    max_excursion_atr: float = 0.0
    scope: str = "external"

    def age(self, now_abs: int) -> int:
        return now_abs - self.idx


@dataclass(slots=True)
class RangeInfo:
    high: float
    low: float
    touches_high: int
    touches_low: int
    start_idx: int
    width_atr: float

    @property
    def mid(self) -> float:
        return 0.5 * (self.high + self.low)

    def position(self, price: float) -> float:
        w = self.high - self.low
        return (price - self.low) / w if w > 0 else 0.5


@dataclass(slots=True)
class StructureState:
    tf: str
    trend: int
    swings: list[Swing]
    internal_swings: list[Swing]
    events: list[StructureEvent]
    internal_events: list[StructureEvent]
    internal_trend: int
    protected_high: float
    protected_low: float
    protected_high_idx: int
    protected_low_idx: int
    dealing_high: float
    dealing_low: float
    premium_discount: float
    range: RangeInfo | None
    compression: bool
    expansion: bool
    exhaustion_up: bool
    exhaustion_down: bool
    trend_age: int
    last_close: float
    atr: float
    now_idx: int
    reclaims: list[tuple[int, float, int]] = field(default_factory=list)  # (direction, level, abs idx)
    notes: list[str] = field(default_factory=list)

    def last_event(self, direction: int | None = None, scope: str = "external", kinds: tuple[str, ...] = ("BOS", "CHOCH")) -> StructureEvent | None:
        evs = self.events if scope == "external" else self.internal_events
        for e in reversed(evs):
            if e.kind in kinds and (direction is None or e.direction == direction):
                return e
        return None

    def recent_events(self, within: int, direction: int | None = None, scope: str = "external") -> list[StructureEvent]:
        evs = self.events if scope == "external" else self.internal_events
        return [e for e in evs if self.now_idx - e.idx <= within and (direction is None or e.direction == direction)]

    def last_swing(self, kind: str, scope: str = "external") -> Swing | None:
        sw = self.swings if scope == "external" else self.internal_swings
        for s in reversed(sw):
            if s.kind == kind:
                return s
        return None


class StructureEngine:
    def __init__(self, cfg: AnalysisConfig) -> None:
        self.cfg = cfg

    def analyze(self, view: BarView, internal: bool = True, ext_len: int | None = None,
                int_len: int | None = None) -> StructureState:
        cfg = self.cfg
        n = len(view)
        ext_len = ext_len or cfg.external_swing_len
        int_len = int_len or cfg.internal_swing_len
        atr_now = view.atr_last()
        ext = find_swings(view, ext_len, cfg.external_min_prominence_atr, alternate=True)
        ints = find_swings(view, int_len, 0.35, alternate=True) if internal else []
        events, trend, ph, pl, reclaims = self._events(view, ext, "external")
        if internal:
            ievents, itrend, _, _, ireclaims = self._events(view, ints, "internal")
            reclaims.extend(ireclaims)
        else:
            ievents, itrend = [], 0
        c = view.c
        last_close = float(c[-1]) if n else float("nan")
        lh = next((s for s in reversed(ext) if s.kind == "H"), None)
        ll = next((s for s in reversed(ext) if s.kind == "L"), None)
        dh = lh.price if lh else (float(view.h[-100:].max()) if n else float("nan"))
        dl = ll.price if ll else (float(view.l[-100:].min()) if n else float("nan"))
        # the dealing range must contain price: extend with the unconfirmed leg extremes
        if n:
            dh = max(dh, float(view.h[-ext_len - 1 :].max()))
            dl = min(dl, float(view.l[-ext_len - 1 :].min()))
        pd = clamp((last_close - dl) / (dh - dl), 0.0, 1.0) if dh > dl else 0.5
        rng = self._range(view, ext, atr_now)
        comp, expn = self._volatility_state(view, ext, atr_now)
        ex_up, ex_dn = self._exhaustion(view, ext)
        last_ev = events[-1] if events else None
        trend_age = (view.base + n - 1 - last_ev.idx) if last_ev else 0
        st = StructureState(
            tf=view.tf.value, trend=trend, swings=ext, internal_swings=ints, events=events,
            internal_events=ievents, internal_trend=itrend,
            protected_high=ph[0], protected_low=pl[0], protected_high_idx=ph[1], protected_low_idx=pl[1],
            dealing_high=dh, dealing_low=dl, premium_discount=pd, range=rng,
            compression=comp, expansion=expn, exhaustion_up=ex_up, exhaustion_down=ex_dn,
            trend_age=trend_age, last_close=last_close, atr=atr_now, now_idx=view.base + n - 1,
            reclaims=reclaims,
        )
        return st

    # ------------------------------------------------------------------
    def _events(self, view: BarView, swings: list[Swing], scope: str):
        cfg = self.cfg
        n = len(view)
        base = view.base
        o, h, l, c, v, tb, t = view.o, view.h, view.l, view.c, view.v, view.tb, view.t
        atr = view.atr
        vol_sma = view.col("vol_sma20")
        events: list[StructureEvent] = []
        reclaims: list[tuple[int, float, int]] = []
        trend = 0
        active_h: Swing | None = None
        active_l: Swing | None = None
        prot_h = (float("nan"), -1)
        prot_l = (float("nan"), -1)
        by_conf = sorted(swings, key=lambda s: s.confirmed_at)
        p = 0
        fallback_atr = float(np.nanmean(h - l)) if n else 0.0
        start = by_conf[0].confirmed_at - base if by_conf else n
        for j in range(max(0, start), n):
            abs_j = base + j
            while p < len(by_conf) and by_conf[p].confirmed_at <= abs_j:
                s = by_conf[p]
                if s.kind == "H":
                    active_h = s
                else:
                    active_l = s
                p += 1
            a = atr[j]
            if not (math.isfinite(a) and a > 0):
                a = fallback_atr
            cj = c[j]
            if active_h is not None and cj > active_h.price + cfg.break_min_close_atr * a:
                kind = "CHOCH" if trend == -1 else "BOS"
                lo_rel = max(0, active_h.idx - base)
                seg = l[lo_rel : j + 1]
                k = int(np.argmin(seg)) + lo_rel
                ev = self._make_event(kind, +1, active_h, j, view, a, vol_sma, k, scope)
                events.append(ev)
                trend = 1
                prot_l = (float(l[k]), base + k)
                active_h = None
            elif active_l is not None and cj < active_l.price - cfg.break_min_close_atr * a:
                kind = "CHOCH" if trend == 1 else "BOS"
                lo_rel = max(0, active_l.idx - base)
                seg = h[lo_rel : j + 1]
                k = int(np.argmax(seg)) + lo_rel
                ev = self._make_event(kind, -1, active_l, j, view, a, vol_sma, k, scope)
                events.append(ev)
                trend = -1
                prot_h = (float(h[k]), base + k)
                active_l = None
        # post-event behaviour: follow-through, failure (=> reclaim), retest
        ft_n = cfg.follow_through_bars
        for ev in events:
            j = ev.idx - base
            a = atr[j] if math.isfinite(atr[j]) and atr[j] > 0 else fallback_atr
            after = slice(j + 1, n)
            if j + 1 >= n:
                continue
            ca = c[after]
            if ev.direction > 0:
                exc = (float(h[after].max()) - ev.level) / a if a > 0 else 0.0
                back = np.nonzero(ca < ev.level - 0.05 * a)[0]
                near = np.nonzero(l[after] <= ev.level + 0.3 * a)[0]
            else:
                exc = (ev.level - float(l[after].min())) / a if a > 0 else 0.0
                back = np.nonzero(ca > ev.level + 0.05 * a)[0]
                near = np.nonzero(h[after] >= ev.level - 0.3 * a)[0]
            ev.max_excursion_atr = exc
            if back.size and back[0] < ft_n:
                ev.failed = True
                ev.failed_idx = ev.idx + 1 + int(back[0])
                reclaims.append((-ev.direction, ev.level, ev.failed_idx))
            if n - (j + 1) >= ft_n:
                ev.follow_through = (not ev.failed) and exc >= 0.5
            # retest: came back near the level after first moving away (>= 0.6 ATR)
            if near.size and a > 0:
                if ev.direction > 0:
                    run = np.maximum.accumulate(h[after]) - ev.level
                    touch = l[after] <= ev.level + 0.3 * a
                else:
                    run = ev.level - np.minimum.accumulate(l[after])
                    touch = h[after] >= ev.level - 0.3 * a
                run_prev = np.concatenate(([-np.inf], run[:-1]))
                cand = np.nonzero((run_prev >= 0.6 * a) & touch)[0]
                if cand.size:
                    rr = j + 1 + int(cand[0])
                    ev.retested = True
                    ev.retest_idx = base + rr
                    later = c[rr:]
                    if ev.direction > 0:
                        held = c[rr] > ev.level and not bool((later < ev.level - 0.15 * a).any())
                    else:
                        held = c[rr] < ev.level and not bool((later > ev.level + 0.15 * a).any())
                    ev.retest_held = bool(held)
        if prot_h[1] < 0 and n:
            k = int(np.argmax(h[-100:])) + max(0, n - 100)
            prot_h = (float(h[k]), base + k)
        if prot_l[1] < 0 and n:
            k = int(np.argmin(l[-100:])) + max(0, n - 100)
            prot_l = (float(l[k]), base + k)
        return events, trend, prot_h, prot_l, reclaims

    def _make_event(self, kind: str, direction: int, sw: Swing, j: int, view: BarView, a: float,
                    vol_sma: np.ndarray, origin_rel: int, scope: str) -> StructureEvent:
        cfg = self.cfg
        o, h, l, c, v, tb = view.o[j], view.h[j], view.l[j], view.c[j], view.v[j], view.tb[j]
        rng = max(h - l, 1e-12)
        body = abs(c - o)
        body_ratio = body / rng
        beyond = (c - sw.price) / a * direction if a > 0 else 0.0
        vs = vol_sma[j]
        rvol = v / vs if (math.isfinite(vs) and vs > 0) else 1.0
        dr = (2 * tb - v) / v if v > 0 else 0.0
        # displacement: large directional body, or the leg of the last 3 bars expanded strongly
        j0 = max(0, j - 2)
        leg = (view.c[j] - view.o[j0]) * direction
        disp = (body >= cfg.displacement_body_atr * a and (c - o) * direction > 0) or (
            leg >= cfg.displacement_range_atr * a and body_ratio >= 0.55 and (c - o) * direction > 0
        )
        q = (
            0.28 * clamp(beyond / 0.5, 0.0, 1.0)
            + 0.18 * clamp(body_ratio if (c - o) * direction > 0 else 0.0, 0.0, 1.0)
            + 0.24 * clamp((rvol - 0.8) / 1.2, 0.0, 1.0)
            + 0.20 * clamp(dr * direction / 0.3 + 0.3, 0.0, 1.0)
            + 0.10 * (1.0 if disp else 0.0)
        )
        mss = kind == "CHOCH" and disp and q >= 0.5
        return StructureEvent(
            kind=kind, direction=direction, level=sw.price, swing_idx=sw.idx, idx=view.base + j,
            t=int(view.t[j]), quality=q, displacement=disp, mss=mss, close_beyond_atr=beyond,
            rvol=rvol, delta_ratio=dr, origin_idx=view.base + origin_rel,
            origin_price=float(view.l[origin_rel] if direction > 0 else view.h[origin_rel]), scope=scope,
        )

    def _range(self, view: BarView, swings: list[Swing], atr_now: float) -> RangeInfo | None:
        cfg = self.cfg
        if len(swings) < 4 or not (atr_now > 0):
            return None
        best: RangeInfo | None = None
        last_close = float(view.c[-1])
        for k in range(4, min(len(swings), 9) + 1):
            sub = swings[-k:]
            hi = max(s.price for s in sub if s.kind == "H") if any(s.kind == "H" for s in sub) else None
            lo = min(s.price for s in sub if s.kind == "L") if any(s.kind == "L" for s in sub) else None
            if hi is None or lo is None or hi <= lo:
                break
            width = hi - lo
            if width > cfg.range_max_width_atr * atr_now or width < 1.5 * atr_now:
                break
            tol = 0.25 * width
            th = sum(1 for s in sub if s.kind == "H" and s.price >= hi - tol)
            tl = sum(1 for s in sub if s.kind == "L" and s.price <= lo + tol)
            if th >= cfg.range_min_touches and tl >= cfg.range_min_touches and lo - 0.5 * atr_now <= last_close <= hi + 0.5 * atr_now:
                best = RangeInfo(hi, lo, th, tl, sub[0].idx, width / atr_now)
        return best

    def _volatility_state(self, view: BarView, swings: list[Swing], atr_now: float) -> tuple[bool, bool]:
        n = len(view)
        if n < 60 or not (atr_now > 0):
            return False, False
        atr = view.atr
        long_atr = float(np.nanmean(atr[-100:]))
        tr = view.col("tr")
        sq = view.col("squeeze")
        squeeze_run = 0
        for x in sq[::-1]:
            if x == 1.0:
                squeeze_run += 1
            else:
                break
        legs = [abs(swings[i].price - swings[i - 1].price) for i in range(max(1, len(swings) - 4), len(swings))]
        contracting = len(legs) >= 3 and legs[-1] < legs[-2] < legs[-3]
        compression = (atr_now < 0.75 * long_atr and contracting) or squeeze_run >= 6
        expansion = bool(tr[-1] > 2.0 * atr_now) or (n > 12 and atr_now > 1.3 * float(atr[-11]))
        return bool(compression), bool(expansion)

    def _exhaustion(self, view: BarView, swings: list[Swing]) -> tuple[bool, bool]:
        """Trend exhaustion: momentum/CVD divergence at the last extreme or shrinking impulse legs."""
        base = view.base
        rsi = view.col("rsi")
        cvd = view.col("cvd")
        highs = [(s.idx - base, s.price) for s in swings if s.kind == "H" and s.idx - base >= 0]
        lows = [(s.idx - base, s.price) for s in swings if s.kind == "L" and s.idx - base >= 0]
        up = dn = False
        if len(highs) >= 2:
            div = rsi_divergence(highs, rsi, "H")
            (i1, p1), (i2, p2) = highs[-2], highs[-1]
            cvd_div = p2 > p1 and cvd[i2] < cvd[i1]
            up = div > 0.2 or bool(cvd_div and div > 0)
        if len(lows) >= 2:
            div = rsi_divergence(lows, rsi, "L")
            (i1, p1), (i2, p2) = lows[-2], lows[-1]
            cvd_div = p2 < p1 and cvd[i2] > cvd[i1]
            dn = div > 0.2 or bool(cvd_div and div > 0)
        # shrinking impulse legs
        if len(swings) >= 5:
            s = swings[-5:]
            ups = [s[i].price - s[i - 1].price for i in range(1, 5) if s[i].kind == "H"]
            dns = [s[i - 1].price - s[i].price for i in range(1, 5) if s[i].kind == "L"]
            if len(ups) == 2 and ups[0] > 0 and ups[1] > 0 and ups[1] < 0.6 * ups[0] and s[-1].kind == "H" and s[-1].label == "HH":
                up = True
            if len(dns) == 2 and dns[0] > 0 and dns[1] > 0 and dns[1] < 0.6 * dns[0] and s[-1].kind == "L" and s[-1].label == "LL":
                dn = True
        return up, dn


# ---------------------------------------------------------------------------
# Acceptance / rejection helpers for arbitrary levels
# ---------------------------------------------------------------------------


def acceptance(view: BarView, level: float, direction: int, bars: int = 3, min_dist_atr: float = 0.05) -> bool:
    """Price accepted beyond ``level`` in ``direction``: the last ``bars`` closes are all beyond it."""
    if len(view) < bars:
        return False
    a = view.atr_last()
    c = view.c[-bars:]
    if direction > 0:
        return bool((c > level + min_dist_atr * a).all())
    return bool((c < level - min_dist_atr * a).all())


def rejection(view: BarView, level: float, probe_dir: int, lookback: int = 3, min_wick_ratio: float = 0.4) -> int:
    """Return the relative index of the most recent bar that probed through ``level`` in
    ``probe_dir`` and closed back on the other side with a meaningful wick, else -1."""
    n = len(view)
    o, h, l, c = view.o, view.h, view.l, view.c
    for j in range(n - 1, max(-1, n - 1 - lookback), -1):
        rng = h[j] - l[j]
        if rng <= 0:
            continue
        if probe_dir > 0 and h[j] > level and c[j] < level:
            wick = h[j] - max(o[j], c[j])
            if wick / rng >= min_wick_ratio:
                return j
        if probe_dir < 0 and l[j] < level and c[j] > level:
            wick = min(o[j], c[j]) - l[j]
            if wick / rng >= min_wick_ratio:
                return j
    return -1


def trend_slope(view: BarView, bars: int = 20) -> float:
    """ATR-normalised slope of closes per bar over ``bars`` bars."""
    if len(view) < bars:
        return 0.0
    s, _, _ = linreg(view.c[-bars:])
    a = view.atr_last()
    return s / a if a > 0 else 0.0
