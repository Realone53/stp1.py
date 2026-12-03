"""Take Profit Engine.

Targets come from market structure, never from ATR alone: the next liquidity pools,
previous highs/lows, swings, S/R zones, opposite FVGs, volume profile (POC/VAH/VAL/HVN),
VWAP bands, HTF levels, measured moves and (estimated) liquidation clusters. Each target is
placed *in front of* the obstacle it is based on (a long TP1 is never placed just above a
strong resistance), its reach probability accounts for distance, volatility, regime and
the obstacles in between, and targets are only produced if they are realistic (1-3).
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

from qse.config import AppConfig
from qse.core.context import AnalysisContext
from qse.models import EntryPlan, Setup, StopPlan, TargetLevel
from qse.planning.entry import Rejection
from qse.utils.mathx import clamp


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


@dataclass(slots=True)
class _Cand:
    price: float  # front-run target price
    raw: float  # underlying level
    strength: float
    kind: str
    reasons: list[str] = field(default_factory=list)
    obstacle: bool = False


class TargetEngine:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.tc = cfg.planning.targets

    def reach_probability(self, ctx: AnalysisContext, setup: Setup, entry: float, price: float, obstacles: list[float],
                          magnet: float = 0.0) -> float:
        """P(price reaches target within the holding horizon) — reflection principle on a
        driftless walk with ATR-based sigma, adjusted for regime drift, obstacles and magnets."""
        tc = self.tc
        d = setup.direction.sign
        a = ctx.atr5
        dist = (price - entry) * d
        if dist <= 0:
            return 1.0
        sigma = a * math.sqrt(tc.holding_horizon_bars) * 0.75
        ts = ctx.regime.regime.trend_sign
        drift = 0.85 if ts == d else (1.15 if ts == -d else 1.0)
        p = 2.0 * (1.0 - _norm_cdf(dist * drift / sigma))
        for s in obstacles:
            p *= 1.0 - 0.35 * s
        p *= 1.0 + 0.15 * magnet
        return clamp(p, 0.0, 0.98)

    def plan(self, ctx: AnalysisContext, setup: Setup, entry: EntryPlan, stop: StopPlan, cost_fn) -> list[TargetLevel] | Rejection:
        tc = self.tc
        d = setup.direction.sign
        a = ctx.atr5
        e = entry.preferred
        R = stop.distance
        fr = tc.front_run_atr * a
        min_d = max(0.3 * R, 0.25 * a)
        cands: list[_Cand] = []
        # ---- liquidity pools ahead (magnets)
        side = "BSL" if d > 0 else "SSL"
        for p in ctx.liq.unswept(side, 0.25):
            dist = (p.price - e) * d
            if dist <= min_d:
                continue
            cands.append(_Cand(p.price - d * fr * 0.5, p.price, p.strength, "liquidity", [p.label + " liquidity"],
                               obstacle=p.strength >= 0.55))
        # ---- S/R zones ahead (obstacles): target sits in front of the zone's near edge
        for z in (ctx.levels.resistances(e) if d > 0 else ctx.levels.supports(e)):
            near = z.low if d > 0 else z.high
            dist = (near - e) * d
            if dist <= min_d or dist > 15 * a:
                continue
            if z.strength < 0.3:
                continue
            srcs = sorted(set(z.sources), key=lambda s: s)[:3]
            hard = bool(z.meta.get("hard", True))
            cands.append(_Cand(near - d * fr, near, z.strength, "zone", [", ".join(srcs)],
                               obstacle=hard and z.strength >= tc.obstacle_strength))
        # ---- running extremes: the last 4h high/low and today's high/low. A fresh extreme is the first
        # obstacle a target meets, but swing logic only confirms it several bars later -> hard obstacle now.
        v5 = ctx.v5
        ext = []
        if len(v5) >= 12:
            ext.append((float(v5.h[-48:].max()) if d > 0 else float(v5.l[-48:].min()), f"recent 4h {'high' if d > 0 else 'low'}"))
        dx = ctx.liq.day_high if d > 0 else ctx.liq.day_low
        if math.isfinite(dx):
            ext.append((float(dx), f"today's {'high' if d > 0 else 'low'}"))
        for px_, label in ext:
            if (px_ - e) * d > min_d:
                cands.append(_Cand(px_ - d * fr, px_, tc.extreme_strength, "extreme", [label], obstacle=True))
        # ---- strategy target hints (measured moves, range edges)
        for hnt in setup.target_hints:
            dist = (hnt.price - e) * d
            if dist > min_d:
                cands.append(_Cand(hnt.price - d * fr * 0.5, hnt.price, hnt.strength, hnt.kind, [hnt.reason]))
        # ---- estimated liquidation clusters (labelled estimates, low weight)
        liq_side = "short_liq" if d > 0 else "long_liq"
        top = [c for c in ctx.liq.liq_clusters if c.side == liq_side]
        if top:
            mx = max(c.weight_usd for c in top)
            for c in top[:3]:
                dist = (c.price - e) * d
                if min_d < dist <= 12 * a and c.weight_usd >= 0.5 * mx:
                    cands.append(_Cand(c.price - d * fr, c.price, 0.3, "liq_cluster", ["estimated liquidation cluster"]))
        if not cands:
            return Rejection("no structural target ahead", "targets")
        cands.sort(key=lambda c: (c.price - e) * d)
        # ---- merge candidates within 0.25 ATR (keep nearest price, combine strength)
        merged: list[_Cand] = []
        for c in cands:
            if merged and abs(c.price - merged[-1].price) <= 0.25 * a:
                m = merged[-1]
                m.strength = 1.0 - (1.0 - m.strength) * (1.0 - c.strength * 0.7)
                m.reasons.extend(r for r in c.reasons if r not in m.reasons)
                m.obstacle = m.obstacle or c.obstacle
                if (c.price - e) * d < (m.price - e) * d:
                    m.price = c.price
            else:
                merged.append(c)
        # ---- TP1: first significant level (an obstacle caps how far TP1 can be)
        targets: list[TargetLevel] = []
        obstacles_passed: list[float] = []
        tp1 = None
        for i, c in enumerate(merged):
            if c.obstacle:
                tp1 = (i, c)  # a strong obstacle caps TP1 (never place TP1 beyond it)
                break
            meaningful = c.strength >= 0.5 or (c.kind == "liquidity" and c.strength >= 0.45) or c.kind in ("range_edge", "range_mid")
            if meaningful and cost_fn(c.price, 1) >= tc.min_rr_tp1_net:
                tp1 = (i, c)
                break
        if tp1 is None:
            # no significant obstacle at all: use the strongest candidate within reach
            tp1 = max(enumerate(merged), key=lambda ic: ic[1].strength)
        i1, c1 = tp1
        obstacles_passed = [m.strength for m in merged[:i1] if m.obstacle]
        p1 = self.reach_probability(ctx, setup, e, c1.price, obstacles_passed, c1.strength if c1.kind == "liquidity" else 0.0)
        t1 = self._mk(ctx, e, R, c1, p1, cost_fn, 1)
        if t1.rr_net < tc.min_rr_tp1_net:
            return Rejection(f"insufficient room to first obstacle ({'; '.join(c1.reasons)[:60]}): TP1 net {t1.rr_net:.2f}R", "targets")
        if p1 < tc.min_reach_tp1:
            return Rejection(f"TP1 too far for current volatility (reach p={p1:.2f})", "targets")
        targets.append(t1)
        # ---- TP2 / TP3
        last_d = (c1.price - e) * d
        obst = list(obstacles_passed) + ([c1.strength] if c1.obstacle else [])
        cont = ctx.regime.regime.trend_sign == d or setup.strategy in ("breakout_retest", "compression_breakout", "flag_continuation",
                                                                         "fvg_continuation", "pattern_breakout", "trend_pullback")
        for c in merged[i1 + 1 :]:
            if len(targets) >= tc.max_targets:
                break
            dist = (c.price - e) * d
            spacing = max(tc.min_spacing_atr * a, tc.min_spacing_frac * last_d)
            if dist - last_d < spacing:
                if c.obstacle:
                    obst.append(c.strength)
                continue
            if c.strength < 0.4 and c.kind not in ("measured_move", "range_edge", "liquidity"):
                continue
            pr = self.reach_probability(ctx, setup, e, c.price, obst, c.strength if c.kind == "liquidity" else 0.0)
            need = 0.2 if len(targets) == 1 else tc.min_reach_tp3
            if pr < need:
                break
            if len(targets) == 2 and not cont:
                break
            targets.append(self._mk(ctx, e, R, c, pr, cost_fn, len(targets) + 1))
            last_d = dist
            if c.obstacle:
                obst.append(c.strength)
        return targets

    @staticmethod
    def _mk(ctx: AnalysisContext, e: float, R: float, c: _Cand, prob: float, cost_fn, k: int) -> TargetLevel:
        price = ctx.info.round_toward(c.price, e)
        dist = abs(price - e)
        net = cost_fn(price, k)
        return TargetLevel(price=price, pct=dist / e * 100.0, rr_gross=dist / R if R > 0 else 0.0, rr_net=net,
                           reason=c.reasons[0] if c.reasons else c.kind, evidence=c.reasons[1:4], reach_prob=prob, kind=c.kind)
