"""Fatal Risk Gate — non-compensable conditions.

Scores can trade off against each other; these cannot: bad or stale data, illiquid /
wide-spread markets, unrealistic execution, meaningless net R:R / expected value,
missing structural stop, exchange or event risk.
"""

from __future__ import annotations

import math

from qse.config import AppConfig
from qse.core.context import AnalysisContext
from qse.models import EntryPlan, ExecutionType, RiskMetrics, StopPlan, TargetLevel


class FatalGates:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg

    def data(self, ctx: AnalysisContext, now_ms: int | None = None) -> list[str]:
        out = []
        v5, v1 = ctx.v5, ctx.v1
        for name, v, tf_ms, k in (("5m", v5, 300_000, 60), ("1m", v1, 60_000, 120)):
            t = v.t[-k:]
            if t.size >= 2 and not (abs(t[1:] - t[:-1] - tf_ms) < 1).all():
                out.append(f"{name} data has gaps in the last {k} bars")
        if not (ctx.atr5 > 0 and math.isfinite(ctx.atr5)):
            out.append("invalid ATR")
        if now_ms is not None and ctx.live:
            age = now_ms - ctx.ts
            if age > self.cfg.market_risk.stale_data_s * 1000:
                out.append(f"stale data ({age / 1000:.0f}s old)")
        return out

    def liquidity(self, ctx: AnalysisContext) -> list[str]:
        out = []
        sc = self.cfg.scanner
        mover = "mover" in ctx.tags
        max_spread = sc.movers_max_spread_bps if mover else sc.max_spread_bps
        min_qv = sc.movers_min_quote_volume if mover else sc.min_quote_volume_24h
        if math.isfinite(ctx.spread_bps) and ctx.spread_bps > max_spread:
            out.append(f"spread {ctx.spread_bps:.1f} bps > {max_spread}")
        qv = float(ctx.v5.qv[-288:].sum())
        if qv < min_qv * 0.6:
            out.append(f"24h quote volume {qv / 1e6:.1f}M below minimum")
        return out

    def plan(self, ctx: AnalysisContext, entry: EntryPlan, stop: StopPlan, targets: list[TargetLevel], risk: RiskMetrics) -> list[str]:
        rc = self.cfg.planning.risk
        tc = self.cfg.planning.targets
        ec = self.cfg.planning.entry
        out = []
        if not targets:
            out.append("no realistic target")
            return out
        if risk.rr_net[0] < tc.min_rr_tp1_net:
            out.append(f"TP1 net R:R {risk.rr_net[0]:.2f} < {tc.min_rr_tp1_net}")
        if risk.tp1_net_return_pct < rc.min_tp1_net_pct:
            out.append(f"TP1 net return {risk.tp1_net_return_pct:.3f}% too small after costs")
        cost = risk.entry_fee + risk.slippage_entry + risk.exit_fee_tp
        reward_net = risk.rr_net[0] * risk.risk_net
        if cost > 0 and reward_net < rc.min_tp1_cost_multiple * cost:
            out.append(f"TP1 net reward only {reward_net / cost:.1f}x round-trip cost")
        if risk.risk_net > 0 and cost / risk.risk_net > rc.max_cost_to_risk:
            out.append(f"stop too tight: round-trip cost is {100 * cost / risk.risk_net:.0f}% of the risk "
                       f"(max {100 * rc.max_cost_to_risk:.0f}%)")
        # EV is only a hard gate when probabilities are calibrated on measured outcomes;
        # with the uncalibrated prior (no assumed edge) it is reported but cannot be trusted either way.
        if risk.calibration_n > 0 and risk.expected_value_r < rc.min_ev_r:
            out.append(f"expected value {risk.expected_value_r:+.2f}R below {rc.min_ev_r}")
        if entry.execution is ExecutionType.MARKET:
            slip_bps = entry.expected_slippage / max(entry.preferred, 1e-12) * 1e4
            if slip_bps > ec.market_max_slippage_bps:
                out.append(f"market slippage {slip_bps:.1f} bps too high")
        d = 1 if targets[0].price > entry.preferred else -1
        if (ctx.price - stop.price) * d <= 0:
            out.append("price already beyond the stop")
        if (ctx.price - targets[0].price) * d >= 0:
            out.append("MISSED: price already at TP1")
        return out

    def chased(self, price: float, entry: EntryPlan, stop: StopPlan, targets: list[TargetLevel]) -> bool:
        """True when price has already left the entry zone toward TP1 by too much to chase.
        Not fatal: the setup waits (unpublished) for a retest of the entry zone."""
        ec = self.cfg.planning.entry
        if not targets or entry.execution is ExecutionType.MARKET:
            return False
        d = 1 if targets[0].price > entry.preferred else -1
        moved = (price - entry.preferred) * d
        to_tp1 = abs(targets[0].price - entry.preferred)
        return moved > max(ec.chase_max_frac_tp1 * to_tp1, ec.chase_max_r * stop.distance)

    def market(self, ctx: AnalysisContext, direction) -> list[str]:
        return ctx.risk.fatal(direction, self.cfg.market_risk)
