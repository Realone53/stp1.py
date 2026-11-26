"""Order Flow Engine.

Data provenance is explicit:

* Bar delta / CVD from kline taker-buy volume  -> REAL_BAR (exchange-aggregated aggressor data;
  it is the same information as summing aggTrades per bar, NOT an OHLCV estimate).
* Large trades, footprint, intra-bar timing     -> REAL_TICK (aggTrade stream / archive).
* Order book imbalance / walls / pulling        -> REAL_BOOK (resting *intentions*, not trades).
* Historical percentage depth                   -> COARSE_BOOK.
* forceOrder liquidations                       -> SAMPLED (max one order per symbol per second).
* Spoofing is only ever reported as *suspicion*.

Questions answered: are aggressors actually carrying price? Is aggressive selling being
absorbed (price holds)? Are buyers exhausting (big buying, no progress)? Does CVD diverge
from price? Is the move supported by open-interest growth or just short covering?
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import numpy as np

from qse.analysis.swings import Swing
from qse.config import AnalysisConfig
from qse.data.bars import BarView
from qse.data.flow import FlowBar
from qse.models import DataQuality, DerivativesSnapshot, LiquidationEvent
from qse.utils.mathx import clamp, rolling_corr


@dataclass(slots=True)
class Wall:
    price: float
    side: str  # 'bid' | 'ask'
    size_usd: float
    multiple: float
    first_seen: int
    last_seen: int
    peak_usd: float
    status: str = "active"  # active | pulled | consumed | pulled_near
    distance_bps: float = 0.0

    @property
    def age_s(self) -> float:
        return (self.last_seen - self.first_seen) / 1000.0


@dataclass(slots=True)
class BookFeatures:
    ts: int
    quality: DataQuality
    mid: float
    spread_bps: float
    imbalance: dict[str, float]  # band -> (bid-ask)/(bid+ask) notional within band
    bid_depth_usd: dict[str, float]
    ask_depth_usd: dict[str, float]
    walls: list[Wall] = field(default_factory=list)
    recent_wall_events: list[Wall] = field(default_factory=list)  # pulled / consumed recently
    spoof_suspect_bid: int = 0
    spoof_suspect_ask: int = 0
    stacking_bid: int = 0
    stacking_ask: int = 0
    synced: bool = True

    def nearest_wall(self, side: str, max_bps: float = 60.0) -> Wall | None:
        ws = [w for w in self.walls if w.side == side and w.status == "active" and w.distance_bps <= max_bps]
        return min(ws, key=lambda w: w.distance_bps) if ws else None


@dataclass(slots=True)
class FlowEvent:
    kind: str  # 'absorption' | 'exhaustion'
    direction: int  # implied direction (+1 bullish)
    idx: int
    price_low: float
    price_high: float
    strength: float
    quality: DataQuality
    text: str


@dataclass(slots=True)
class OrderFlowState:
    quality: DataQuality
    book_quality: DataQuality
    delta_ratio_last: float
    delta_ratio_3: float
    cvd_slope: float
    price_delta_corr: float
    aggressive: int
    aggressive_strength: float
    unsupported_move: int  # +1: price up without buy aggression (bearish warning); -1 mirror
    events: list[FlowEvent]
    cvd_divergence: int
    cvd_divergence_strength: float
    large_trade_bias: float
    large_trade_count: int
    tick_complete: bool
    book: BookFeatures | None
    oi_change_pct: float
    oi_signal: str
    oi_strength: float
    funding_rate: float
    long_liq_usd: float
    short_liq_usd: float
    delta_shift: int  # most recent 1-2 bar delta flip direction
    bias: float
    notes: list[str] = field(default_factory=list)

    def recent_events(self, kind: str, direction: int, within: int, now_idx: int) -> list[FlowEvent]:
        return [e for e in self.events if e.kind == kind and e.direction == direction and now_idx - e.idx <= within]


class OrderFlowEngine:
    def __init__(self, cfg: AnalysisConfig) -> None:
        self.cfg = cfg

    def analyze(self, view: BarView, int_swings: list[Swing], flow: list[FlowBar] | None = None,
                book: BookFeatures | None = None, derivatives: list[DerivativesSnapshot] | None = None,
                liquidations: list[LiquidationEvent] | None = None, funding_rate: float = float("nan")) -> OrderFlowState:
        n = len(view)
        base = view.base
        now_idx = base + n - 1
        v, tb, c, o, h, l = view.v, view.tb, view.c, view.o, view.h, view.l
        a = view.atr_last()
        delta = 2.0 * tb - v
        with np.errstate(divide="ignore", invalid="ignore"):
            dr = np.where(v > 0, delta / v, 0.0)
        quality = DataQuality.REAL_TICK if flow else DataQuality.REAL_BAR
        dr_last = float(dr[-1]) if n else 0.0
        k3 = min(3, n)
        v3 = float(v[-k3:].sum()) if n else 0.0
        dr3 = float(delta[-k3:].sum() / v3) if v3 > 0 else 0.0
        # CVD slope normalised by average volume (units: delta per bar / mean volume)
        cvd_slope = 0.0
        if n >= 12:
            seg = delta[-12:]
            mv = float(v[-48:].mean()) if n >= 48 else float(v.mean())
            cvd_slope = float(seg.mean() / mv) if mv > 0 else 0.0
        dc = np.diff(c[-21:]) if n >= 21 else np.diff(c)
        corr = rolling_corr(dc, delta[-dc.size:]) if dc.size >= 10 else 0.0
        # aggressor carrying price?
        aggressive, ag_str, unsupported = 0, 0.0, 0
        if n >= 6 and a > 0:
            move = (c[-1] - c[-6]) / a
            v6 = float(v[-6:].sum())
            d6 = float(delta[-6:].sum() / v6) if v6 > 0 else 0.0
            if move > 0.6 and d6 > 0.06:
                aggressive, ag_str = 1, clamp(d6 / 0.2, 0.0, 1.0) * clamp(move / 2.0, 0.3, 1.0)
            elif move < -0.6 and d6 < -0.06:
                aggressive, ag_str = -1, clamp(-d6 / 0.2, 0.0, 1.0) * clamp(-move / 2.0, 0.3, 1.0)
            if move > 1.0 and d6 < -0.03:
                unsupported = 1
            elif move < -1.0 and d6 > 0.03:
                unsupported = -1
        events = self._absorption_exhaustion(view, delta, dr, a, flow, quality)
        div, div_s = self._cvd_divergence(view, int_swings, delta)
        lt_bias, lt_count, complete = 0.0, 0, True
        if flow:
            recent = flow[-15:]
            lb = sum(f.large_buy_qty for f in recent)
            ls = sum(f.large_sell_qty for f in recent)
            lt_count = sum(f.n_large_buy + f.n_large_sell for f in recent)
            lt_bias = (lb - ls) / (lb + ls) if (lb + ls) > 0 else 0.0
            complete = all(f.complete for f in recent[-5:])
        # delta shift: last bar delta sign opposite to the previous 3 bars' net delta
        shift = 0
        if n >= 5:
            prev = float(delta[-4:-1].sum())
            if dr_last > 0.08 and prev < 0:
                shift = 1
            elif dr_last < -0.08 and prev > 0:
                shift = -1
        oi_pct, oi_sig, oi_str = self._oi_signal(view, derivatives)
        ll_usd = ls_usd = 0.0
        if liquidations and n:
            t_end = int(view.t[-1]) + view.tf.ms
            t0 = t_end - 15 * 60_000
            for e in liquidations:
                if t0 <= e.ts <= t_end:
                    if e.is_long_liquidation:
                        ll_usd += e.notional
                    else:
                        ls_usd += e.notional
        book_q = book.quality if book is not None else DataQuality.UNAVAILABLE
        bi = 0.0
        if book is not None and book.synced:
            bi = book.imbalance.get("0.25%", book.imbalance.get("1%", 0.0))
        absorb = sum(e.direction * e.strength for e in events if now_idx - e.idx <= 3)
        bias = clamp(
            0.30 * clamp(dr3 / 0.25, -1, 1)
            + 0.20 * clamp(cvd_slope / 0.15, -1, 1)
            + 0.15 * lt_bias
            + 0.10 * bi
            + 0.15 * clamp(absorb, -1, 1)
            + 0.10 * div * div_s,
            -1.0, 1.0,
        )
        notes = []
        if not complete:
            notes.append("tick stream had gaps (aggTrade ids) in the last 5 minutes")
        return OrderFlowState(
            quality=quality, book_quality=book_q, delta_ratio_last=dr_last, delta_ratio_3=dr3,
            cvd_slope=cvd_slope, price_delta_corr=corr, aggressive=aggressive, aggressive_strength=ag_str,
            unsupported_move=unsupported, events=events, cvd_divergence=div, cvd_divergence_strength=div_s,
            large_trade_bias=lt_bias, large_trade_count=lt_count, tick_complete=complete, book=book,
            oi_change_pct=oi_pct, oi_signal=oi_sig, oi_strength=oi_str, funding_rate=funding_rate,
            long_liq_usd=ll_usd, short_liq_usd=ls_usd, delta_shift=shift, bias=bias, notes=notes,
        )

    # ------------------------------------------------------------------
    def _absorption_exhaustion(self, view: BarView, delta: np.ndarray, dr: np.ndarray, a: float,
                               flow: list[FlowBar] | None, quality: DataQuality) -> list[FlowEvent]:
        cfg = self.cfg
        n = len(view)
        if n < 30 or not (a > 0):
            return []
        base = view.base
        o, h, l, c, v = view.o, view.h, view.l, view.c, view.v
        vz = view.col("vol_z")
        sd = float(np.std(delta[-60:-1])) if n > 61 else float(np.std(delta[:-1]))
        if sd <= 0:
            return []
        out: list[FlowEvent] = []
        flow_by_min = {f.open_time: f for f in flow} if flow else {}
        for j in range(max(1, n - 8), n):
            dz = delta[j] / sd
            rng = h[j] - l[j]
            if rng <= 0:
                continue
            pos = (c[j] - l[j]) / rng  # close location in bar range
            body = (c[j] - o[j]) / a
            # ---- absorption: heavy aggression, little progress
            if dz <= -cfg.absorption_delta_z and pos >= 0.45 and body > -0.35:
                s = clamp((-dz - cfg.absorption_delta_z) / 2.0 + 0.4, 0.0, 1.0) * clamp(pos + 0.2, 0.0, 1.0)
                q = quality
                txt = f"Bullish absorption: aggressive selling (delta z={dz:.1f}) absorbed, close in upper {100 * (1 - pos):.0f}%"
                fp_s = self._footprint_absorption(flow_by_min, int(view.t[j]), view.tf.ms, l[j], rng, +1)
                if fp_s is not None:
                    s = clamp(0.5 * s + 0.5 * fp_s, 0.0, 1.0)
                    txt += " (footprint confirms)" if fp_s > 0.5 else ""
                out.append(FlowEvent("absorption", 1, base + j, float(l[j]), float(min(o[j], c[j])), s, q, txt))
            elif dz >= cfg.absorption_delta_z and pos <= 0.55 and body < 0.35:
                s = clamp((dz - cfg.absorption_delta_z) / 2.0 + 0.4, 0.0, 1.0) * clamp(1.2 - pos, 0.0, 1.0)
                txt = f"Bearish absorption: aggressive buying (delta z={dz:.1f}) absorbed, close in lower {100 * pos:.0f}%"
                fp_s = self._footprint_absorption(flow_by_min, int(view.t[j]), view.tf.ms, h[j], rng, -1)
                if fp_s is not None:
                    s = clamp(0.5 * s + 0.5 * fp_s, 0.0, 1.0)
                    txt += " (footprint confirms)" if fp_s > 0.5 else ""
                out.append(FlowEvent("absorption", -1, base + j, float(max(o[j], c[j])), float(h[j]), s, quality, txt))
            # ---- exhaustion: climax volume at a local extreme followed by no continuation
            if j + 1 < n and math.isfinite(vz[j]) and vz[j] >= 2.0:
                lo10 = l[max(0, j - 10) : j].min() if j > 0 else l[j]
                hi10 = h[max(0, j - 10) : j].max() if j > 0 else h[j]
                nxt = slice(j + 1, min(n, j + 3))
                if l[j] <= lo10 and dr[j] < -0.1 and l[nxt].min() >= l[j] and dr[nxt].mean() > dr[j] + 0.1:
                    s = clamp((vz[j] - 2.0) / 2.0 + 0.5, 0.0, 1.0)
                    out.append(FlowEvent("exhaustion", 1, base + j, float(l[j]), float(c[j]), s, quality,
                                         f"Seller exhaustion: climax volume (z={vz[j]:.1f}) at low, no follow-through"))
                if h[j] >= hi10 and dr[j] > 0.1 and h[nxt].max() <= h[j] and dr[nxt].mean() < dr[j] - 0.1:
                    s = clamp((vz[j] - 2.0) / 2.0 + 0.5, 0.0, 1.0)
                    out.append(FlowEvent("exhaustion", -1, base + j, float(c[j]), float(h[j]), s, quality,
                                         f"Buyer exhaustion: climax volume (z={vz[j]:.1f}) at high, no follow-through"))
        return out

    @staticmethod
    def _footprint_absorption(flow_by_min: dict[int, FlowBar], t0: int, tf_ms: int, extreme: float, rng: float,
                              direction: int) -> float | None:
        """Use tick footprints: share of aggressive volume against the move traded in the
        extreme 30% of the bar's range while price closed away from it."""
        if not flow_by_min:
            return None
        sell_ext = buy_ext = tot = 0.0
        found = False
        for m in range(t0, t0 + tf_ms, 60_000):
            fb = flow_by_min.get(m)
            if fb is None:
                continue
            found = True
            for b, (bq, sq) in fb.fp.items():
                p = b * fb.step
                tot += bq + sq
                if direction > 0 and p <= extreme + 0.3 * rng:
                    sell_ext += sq
                    buy_ext += bq
                if direction < 0 and p >= extreme - 0.3 * rng:
                    sell_ext += sq
                    buy_ext += bq
        if not found or tot <= 0:
            return None
        against = sell_ext if direction > 0 else buy_ext
        return clamp(against / tot / 0.35, 0.0, 1.0)

    @staticmethod
    def _cvd_divergence(view: BarView, swings: list[Swing], delta: np.ndarray) -> tuple[int, float]:
        base = view.base
        cvd = np.cumsum(delta)
        n = len(view)
        lows = [s for s in swings if s.kind == "L" and 0 <= s.idx - base < n][-2:]
        highs = [s for s in swings if s.kind == "H" and 0 <= s.idx - base < n][-2:]
        vol_scale = float(np.mean(view.v[-50:])) if n else 1.0
        bull = bear = 0.0
        if len(lows) == 2:
            a, b = lows
            ca, cb = cvd[a.idx - base], cvd[b.idx - base]
            if b.price < a.price and cb > ca:
                bull = clamp((cb - ca) / (3 * vol_scale), 0.2, 1.0)
        if len(highs) == 2:
            a, b = highs
            ca, cb = cvd[a.idx - base], cvd[b.idx - base]
            if b.price > a.price and cb < ca:
                bear = clamp((ca - cb) / (3 * vol_scale), 0.2, 1.0)
        # the most recent divergence wins
        if bull and bear:
            if lows[-1].idx > highs[-1].idx:
                return 1, bull
            return -1, bear
        if bull:
            return 1, bull
        if bear:
            return -1, bear
        return 0, 0.0

    @staticmethod
    def _oi_signal(view: BarView, der: list[DerivativesSnapshot] | None) -> tuple[float, str, float]:
        if not der or len(der) < 4 or len(view) < 13:
            return 0.0, "unavailable", 0.0
        t_end = int(view.t[-1]) + view.tf.ms
        usable = [d for d in der if d.ts <= t_end and d.open_interest > 0]
        if len(usable) < 4:
            return 0.0, "unavailable", 0.0
        cur = usable[-1]
        ref = None
        for d in reversed(usable):
            if cur.ts - d.ts >= 55 * 60_000:
                ref = d
                break
        if ref is None:
            ref = usable[0]
        oi_pct = (cur.open_interest / ref.open_interest - 1.0) * 100.0
        c = view.c
        k = int(np.searchsorted(view.t, ref.ts))
        k = min(max(0, k), len(view) - 1)
        px_pct = (c[-1] / c[k] - 1.0) * 100.0 if c[k] > 0 else 0.0
        strength = clamp(abs(oi_pct) / 2.0, 0.0, 1.0)
        if abs(oi_pct) < 0.3 or abs(px_pct) < 0.15:
            return oi_pct, "neutral", strength * 0.3
        if px_pct > 0 and oi_pct > 0:
            return oi_pct, "new_longs", strength
        if px_pct > 0 and oi_pct < 0:
            return oi_pct, "short_covering", strength
        if px_pct < 0 and oi_pct > 0:
            return oi_pct, "new_shorts", strength
        return oi_pct, "long_liquidation", strength


def coarse_book_features(ts: int, mid: float, depth_by_pct: dict[float, float]) -> BookFeatures:
    """Build BookFeatures from data.binance.vision bookDepth rows (percentage -> notional).

    Percentages are signed (-1 = 1% below mid on the bid side). This is COARSE_BOOK data:
    only band imbalance is available; walls and pulling cannot be derived.
    """
    imb: dict[str, float] = {}
    bid_d: dict[str, float] = {}
    ask_d: dict[str, float] = {}
    for pct in (1.0, 2.0, 5.0):
        b = depth_by_pct.get(-pct, 0.0)
        s = depth_by_pct.get(pct, 0.0)
        label = f"{pct:g}%"
        bid_d[label] = b
        ask_d[label] = s
        imb[label] = (b - s) / (b + s) if (b + s) > 0 else 0.0
    return BookFeatures(ts, DataQuality.COARSE_BOOK, mid, float("nan"), imb, bid_d, ask_d)
