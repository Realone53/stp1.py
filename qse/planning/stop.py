"""Stop Loss Engine.

The stop sits *behind the level that proves the trade wrong* (structural invalidation,
sweep extreme, order-block distal edge, swing) plus a noise buffer derived from ATR,
recent wick behaviour, spread and expected stop slippage. It is pushed beyond nearby
support/resistance zones, obvious liquidity pools and round numbers (stop-hunt magnets).
It is never widened to hide bad risk/reward: if the structural stop is too far, the
trade is rejected.
"""

from __future__ import annotations

import math

import numpy as np

from qse.config import AppConfig
from qse.core.context import AnalysisContext
from qse.models import EntryPlan, Setup, StopPlan, VolRegime
from qse.planning.costs import half_spread
from qse.planning.entry import Rejection
from qse.utils.mathx import psych_step


class StopEngine:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.sc = cfg.planning.stop

    def plan(self, ctx: AnalysisContext, setup: Setup, entry: EntryPlan) -> StopPlan | Rejection:
        sc = self.sc
        d = setup.direction.sign
        a5, a1 = ctx.atr5, ctx.atr1
        e = entry.preferred
        tick = ctx.info.tick_size
        v = ctx.v5
        # ---- noise buffer
        vol_f = 1.2 if ctx.regime.vol_regime in (VolRegime.HIGH, VolRegime.EXPANSION) else 1.0
        o, h, l, c = v.o[-20:], v.h[-20:], v.l[-20:], v.c[-20:]
        wick = (np.minimum(o, c) - l) if d > 0 else (h - np.maximum(o, c))
        wick_med = float(np.median(wick)) if wick.size else 0.0
        nb = max(sc.noise_buffer_atr * a5 * vol_f, 0.5 * wick_med, sc.min_buffer_spread_mult * 2 * half_spread(ctx), 2 * tick)
        # ---- structural anchor (must be beyond the primary invalidation)
        inv = setup.structural_invalidation
        if not (math.isfinite(inv) and (e - inv) * d > 0):
            return Rejection("no structural invalidation level on the losing side of entry", "stop")
        level, reason = inv, setup.invalidation_reason
        # extend to nearby anchors slightly beyond the invalidation (e.g. a sweep wick); far anchors are ignored
        for p, r in setup.stop_anchors:
            if math.isfinite(p) and (level - p) * d > 0 and abs(p - inv) <= 0.6 * a5:
                level, reason = p, r
        raw = level - d * nb
        notes = [f"{reason} {level:.8g}", f"+ noise buffer {nb / a5:.2f} ATR"]
        # ---- push beyond a support/resistance zone that would otherwise contain the stop
        base_raw = raw
        for z in sorted(ctx.levels.zones, key=lambda z: -z.high if d > 0 else z.low):
            if z.strength < 0.5 or z.width > 0.8 * a5:
                continue
            if z.contains(raw) or (d > 0 and raw < z.low < raw + 0.15 * a5) or (d < 0 and raw > z.high > raw - 0.15 * a5):
                if (d > 0 and z.high < e) or (d < 0 and z.low > e):
                    new = (z.low if d > 0 else z.high) - d * 0.5 * nb
                    if abs(new - base_raw) <= sc.max_zone_push_atr * a5 and abs(e - new) <= sc.max_stop_atr5 * a5:
                        raw = new
                        notes.append("beyond adjacent S/R zone")
        # ---- avoid resting liquidity right behind the stop (stop-hunt magnet)
        side = "SSL" if d > 0 else "BSL"
        for p in ctx.liq.unswept(side, 0.4):
            if 0 <= (raw - p.price) * d <= 0.25 * a5:
                raw = p.price - d * 0.5 * nb
                notes.append(f"beyond {p.label}")
        # ---- avoid round numbers
        st = psych_step(e) / 2
        if st > 0:
            rn = round(raw / st) * st
            if abs(raw - rn) <= sc.round_number_avoid_atr * a5 and (raw - rn) * d >= 0:
                raw = rn - d * sc.round_number_avoid_atr * a5
                notes.append("beyond round number")
        dist = (e - raw) * d
        min_stop = max(sc.min_stop_atr5 * a5, sc.min_stop_atr1 * (a1 if math.isfinite(a1) else a5 / 2.2))
        max_stop = min(sc.max_stop_atr5 * a5 * vol_f, sc.max_stop_pct / 100.0 * e)
        if dist < min_stop:
            raw = e - d * min_stop
            dist = min_stop
            notes.append("widened to market-noise floor")
        if dist > max_stop:
            return Rejection(f"structural stop {dist / a5:.1f} ATR ({dist / e * 100:.2f}%) exceeds risk limit", "stop")
        price = ctx.info.round_price(raw, "down" if d > 0 else "up")
        dist = (e - price) * d
        return StopPlan(price=price, distance=dist, pct=dist / e * 100.0, structural_level=float(level), reason=", ".join(notes),
                        buffer=nb, atr_multiple=dist / a5)
