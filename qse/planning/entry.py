"""Entry Optimisation Engine — the most critical module.

The entry price is derived from the setup's point of interest refined by confluence
(S/R zones, sweeps, FVG, order blocks, VWAP/AVWAP, volume profile, book walls, retests),
the current market (bid/ask, spread, 1m structure, volatility) and execution realism
(expected slippage, distance to price). Outputs: preferred entry, entry zone, alternative
entry, trigger, invalidation and execution type (LIMIT / MARKET).
"""

from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np

from qse.analysis.microstructure import MicroConfirmation
from qse.config import AppConfig
from qse.core.context import AnalysisContext
from qse.models import ConfirmationPolicy, DataQuality, EntryPlan, ExecutionType, Setup, Zone
from qse.planning.costs import market_slippage


@dataclass(slots=True)
class Rejection:
    reason: str
    code: str = "reject"

    def __bool__(self) -> bool:  # a Rejection is falsy so ``if plan:`` reads naturally
        return False


class EntryEngine:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.ec = cfg.planning.entry

    def plan(self, ctx: AnalysisContext, setup: Setup, micro: MicroConfirmation | None) -> EntryPlan | Rejection:
        ec = self.ec
        d = setup.direction.sign
        a = ctx.atr5
        tick = ctx.info.tick_size
        price = ctx.price
        if not (a > 0 and math.isfinite(price)):
            return Rejection("invalid ATR/price", "data")
        z = Zone(setup.poi.low, setup.poi.high, setup.poi.kind)
        rationale: list[str] = []
        # ---- refine zone width
        maxw, minw = ec.max_zone_width_atr * a, ec.min_zone_width_atr * a
        if z.width > maxw:
            anchor = self._anchor(ctx, setup, z)
            z = Zone(max(z.low, anchor - maxw / 2), min(z.high, anchor + maxw / 2), z.kind)
            if z.width < maxw * 0.98:  # anchor near an edge: keep width
                if anchor - maxw / 2 < setup.poi.low:
                    z = Zone(setup.poi.low, setup.poi.low + maxw, z.kind)
                else:
                    z = Zone(setup.poi.high - maxw, setup.poi.high, z.kind)
            rationale.append("zone narrowed to strongest confluence")
        if z.width < minw:
            m = z.mid
            z = Zone(m - minw / 2, m + minw / 2, z.kind)
        # price already through the zone the wrong way => setup is broken
        distal = z.low if d > 0 else z.high
        proximal = z.high if d > 0 else z.low
        if (distal - price) * d > 0.25 * a:
            return Rejection("price already beyond the entry zone (wrong side)", "invalid")
        # ---- preferred entry by entry style
        style = setup.entry_style
        if style == "momentum" and not ec.allow_market_entries:
            style = "level"
        if style == "ce":
            pref = z.mid
        elif style == "proximal":
            pref = proximal - d * 0.3 * z.width
        elif style == "confluence":
            pref = self._best_confluence_price(ctx, z)
        elif style == "momentum":
            pref = price
        else:  # level: front-run the level slightly on the trade side
            lvl = setup.meta.get("level", z.mid)
            pref = lvl + d * (ec.front_run_ticks * tick + 0.04 * a)
        pref = min(max(pref, z.low), z.high)
        if ec.proximal_bias > 0 and style != "momentum":
            pref += (proximal - pref) * min(ec.proximal_bias, 1.0)
        # ---- order book refinement (live L2 only): sit just in front of a resting wall inside the zone
        b = ctx.book
        if b is not None and b.synced and b.quality is DataQuality.REAL_BOOK and style != "momentum":
            w = b.nearest_wall("bid" if d > 0 else "ask", 80)
            if w is not None and z.contains(w.price):
                front = w.price + d * 2 * tick
                if z.contains(front) and (front - pref) * d > 0:
                    pref = front
                    rationale.append(f"front-running {'bid' if d > 0 else 'ask'} wall at {w.price:.8g}")
        # ---- alternative (deeper) entry
        alt = distal + d * 0.2 * z.width
        if abs(pref - alt) < 0.15 * a:
            alt = None
        # ---- execution type
        slip = market_slippage(ctx, self.cfg.planning.risk, setup.direction)
        slip_bps = slip / price * 1e4
        beyond_prox = (price - proximal) * d  # >0: price sits beyond the zone in trade direction
        in_zone = z.contains(price, 0.03 * a)
        execution = ExecutionType.LIMIT
        if ec.allow_market_entries and slip_bps <= ec.market_max_slippage_bps:
            momentum = setup.execution_hint is ExecutionType.MARKET or setup.confirmation is ConfirmationPolicy.NONE
            if momentum and (in_zone or 0 <= beyond_prox <= ec.market_max_beyond_zone_atr * a):
                execution = ExecutionType.MARKET
            elif not momentum and in_zone and micro is not None and micro.confirmed and abs(price - pref) <= 0.15 * a:
                execution = ExecutionType.MARKET
                rationale.append("price in zone with 1m confirmation: immediate execution")
        if execution is ExecutionType.MARKET:
            pref = price + d * slip
            expected_slip = slip
        else:
            expected_slip = 0.0
        pref = ctx.info.round_price(pref)
        # ---- trigger text
        if execution is ExecutionType.MARKET:
            trigger = setup.trigger if setup.confirmation is ConfirmationPolicy.NONE else (micro.describe() if micro else setup.trigger)
        elif setup.confirmation is ConfirmationPolicy.REQUIRED:
            trigger = f"{setup.trigger} (required before entry)"
        else:
            trigger = setup.trigger
        rationale.append(f"POI {setup.poi.kind}; style {style}")
        return EntryPlan(
            preferred=pref, zone_low=ctx.info.round_price(z.low, "down"), zone_high=ctx.info.round_price(z.high, "up"),
            alternative=ctx.info.round_price(alt) if alt is not None else None, trigger=trigger,
            invalidation=setup.structural_invalidation, execution=execution, expected_slippage=expected_slip,
            arm_distance=ec.arm_distance_atr * a, rationale=rationale,
        )

    # ------------------------------------------------------------------
    def _anchor(self, ctx: AnalysisContext, setup: Setup, z: Zone) -> float:
        lvl = setup.meta.get("level")
        if lvl is not None and z.contains(lvl):
            return float(lvl)
        if setup.entry_style == "ce":
            return z.mid
        return self._best_confluence_price(ctx, z)

    @staticmethod
    def _best_confluence_price(ctx: AnalysisContext, z: Zone) -> float:
        a = ctx.atr5
        pts = np.linspace(z.low, z.high, 9)
        best_p, best_s = z.mid, -1.0
        for p in pts:
            s, _ = ctx.levels.confluence(p - 0.12 * a, p + 0.12 * a)
            if s > best_s + 1e-9:
                best_p, best_s = float(p), s
        return best_p
