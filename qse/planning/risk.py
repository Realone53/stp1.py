"""Risk Engine: fee/slippage/funding-adjusted R:R, hit probabilities, expected value,
profit factor estimate and position sizing.

Probabilities come from a ``ProbabilityModel``: by default a transparent prior
(driftless first-passage odds + a small, bounded edge for score), replaced by a
calibrated model trained on backtest/live outcomes when one is installed (see
``qse.learning``). The source is always reported (``prior`` vs ``calibrated(n=..)``).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from qse.config import AppConfig
from qse.core.context import AnalysisContext
from qse.models import EntryPlan, RiskMetrics, Setup, StopPlan, TargetLevel
from qse.planning.costs import entry_fee_rate, funding_cost, stop_slippage
from qse.utils.mathx import clamp


class ProbabilityModel(Protocol):
    """Maps trade features to hit probabilities. ``n_train == 0`` means "uncalibrated prior"."""

    def predict(self, feats: dict, prior_p1: float, prior_next: list[float]) -> tuple[float, list[float], int]: ...


class PriorModel:
    """No-data model: returns the structural priors unchanged (no assumed edge)."""

    def predict(self, feats: dict, prior_p1: float, prior_next: list[float]) -> tuple[float, list[float], int]:
        return prior_p1, list(prior_next), 0


class RiskEngine:
    def __init__(self, cfg: AppConfig, model: ProbabilityModel | None = None) -> None:
        self.cfg = cfg
        self.rc = cfg.planning.risk
        self.model: ProbabilityModel = model or PriorModel()

    def cost_fn(self, ctx: AnalysisContext, setup: Setup, entry: EntryPlan, stop: StopPlan):
        """Return f(target_price, k) -> net R:R for a target, using this trade's cost model."""
        rc = self.rc
        e = entry.preferred
        fee_in = e * entry_fee_rate(rc, entry.execution)
        slip_in = entry.expected_slippage
        hold_ms = rc.max_hold_bars_5m * 300_000 // 2
        fund = funding_cost(ctx, setup.direction, e, hold_ms)
        sl_fee = stop.price * rc.taker_fee
        sl_slip = stop_slippage(ctx, rc)
        risk_net = stop.distance + fee_in + slip_in + sl_fee + sl_slip + fund

        def f(tp: float, k: int) -> float:
            reward = abs(tp - e) - fee_in - slip_in - tp * rc.maker_fee - fund
            return reward / risk_net if risk_net > 0 else 0.0

        return f

    def evaluate(self, ctx: AnalysisContext, setup: Setup, entry: EntryPlan, stop: StopPlan, targets: list[TargetLevel],
                 score: float, risk_multiplier: float = 1.0, feats: dict | None = None) -> RiskMetrics:
        rc = self.rc
        e = entry.preferred
        fee_in = e * entry_fee_rate(rc, entry.execution)
        slip_in = entry.expected_slippage
        hold_ms = rc.max_hold_bars_5m * 300_000 // 2
        fund = funding_cost(ctx, setup.direction, e, hold_ms)
        sl_fee = stop.price * rc.taker_fee
        sl_slip = stop_slippage(ctx, rc)
        risk_net = stop.distance + fee_in + slip_in + sl_fee + sl_slip + fund
        rr_g = [t.rr_gross for t in targets]
        rr_n = [t.rr_net for t in targets]
        n = len(targets)
        fr = list(self.cfg.planning.targets.fractions.get(n, [1.0 / n] * n)) if n else []
        # ---- probabilities
        D = [abs(t.price - e) for t in targets]
        R = stop.distance
        # driftless first-passage odds: no edge is assumed until a calibrated model exists
        prior1 = clamp(R / (R + D[0]), 0.05, 0.90) if D else 0.0
        reach = targets[0].reach_prob if targets else 1.0
        prior1 = min(prior1, 0.5 * prior1 + 0.5 * reach) if reach < prior1 else prior1
        p_next_prior: list[float] = []
        for k in range(1, n):
            if k == 1:
                pr = D[0] / D[1]  # from TP1 to TP2 with stop at break-even
            else:
                pr = (D[k - 1] - D[k - 2]) / (D[k] - D[k - 2])  # from TP2 to TP3 with stop at TP1
            pr = clamp(pr * 0.5 + 0.5 * min(1.0, targets[k].reach_prob / max(targets[k - 1].reach_prob, 1e-6)), 0.05, 0.95)
            p_next_prior.append(pr)
        f = dict(feats or {})
        f.setdefault("rr1", rr_n[0] if rr_n else 0.0)
        f.setdefault("n_targets", n)
        p1, p_next, n_cal = self.model.predict(f, prior1, p_next_prior)
        p1 = clamp(p1, 0.02, 0.98)
        # ---- expected value in R (net), with partial exits and stop management
        be_r = -(fee_in + slip_in + e * rc.maker_fee) / risk_net if (risk_net > 0 and rc.move_stop_to_be_after_tp1) else -1.0
        prot = protection_from_config(rc, rr_g[0] if rr_g else 0.0, R / risk_net if risk_net > 0 else 1.0, be_r,
                                      -(fee_in + slip_in + e * rc.maker_fee + sl_slip) / risk_net if risk_net > 0 else -1.0)
        ev, win = expected_value(rr_n, fr, p1, p_next, be_r, prot)
        gross_win = p1 * max(win, 0.0)
        gross_loss = (1.0 - p1) * 1.0
        pf = gross_win / gross_loss if gross_loss > 0 else float("inf")
        tp1_net_pct = (rr_n[0] * risk_net) / e * 100.0 if rr_n else 0.0
        stop_pct_net = risk_net / e * 100.0
        notional_pct = rc.account_risk_pct * risk_multiplier / stop_pct_net * 100.0 if stop_pct_net > 0 else 0.0
        src = f"calibrated(n={n_cal})" if n_cal > 0 else "prior"
        return RiskMetrics(
            entry_fee=fee_in, exit_fee_tp=(targets[0].price * rc.maker_fee if targets else 0.0), exit_fee_sl=sl_fee,
            slippage_entry=slip_in, slippage_stop=sl_slip, funding_cost=fund, risk_net=risk_net, rr_gross=rr_g, rr_net=rr_n,
            tp_fractions=fr, p_tp1=p1, p_next=p_next, prob_source=src, expected_value_r=ev, profit_factor_est=pf,
            tp1_net_return_pct=tp1_net_pct, position_notional_pct=notional_pct, leverage_needed=notional_pct / 100.0,
            risk_multiplier=risk_multiplier, calibration_n=n_cal, p_tp1_prior=prior1, p_next_prior=p_next_prior,
        )

    def round_trip_cost(self, entry: EntryPlan, stop: StopPlan, tp1: float) -> float:
        rc = self.rc
        return entry.preferred * entry_fee_rate(rc, entry.execution) + entry.expected_slippage + tp1 * rc.maker_fee


def max_safe_leverage(stop_frac: float, maintenance_margin: float = 0.01, buffer: float = 1.5,
                      cap: float = 20.0) -> int:
    """Highest isolated-margin leverage whose liquidation price stays at least ``buffer`` x the stop distance
    away from the entry (liquidation distance ~ 1/leverage - maintenance margin rate; fees ignored), at most
    ``cap`` and at least 1. With position size taken from the risk (risk / stop distance) the loss at the stop
    does not depend on the leverage; too much leverage only adds the risk of liquidation before the stop."""
    if stop_frac <= 0:
        return 1
    return int(max(1.0, min(cap, 1.0 / (buffer * stop_frac + maintenance_margin))))


@dataclass(frozen=True, slots=True)
class Protection:
    """Pre-TP1 profit protection in R units: price reaching ``trigger_r`` (gross) moves the stop to
    break-even (net result ``prot_r``) and, with a scale-out, banks ``scale_frac`` at ``scale_r_net``."""

    trigger_r: float
    tp1_r: float  # gross distance to TP1 in R
    prot_r: float
    scale_frac: float = 0.0
    scale_r_net: float = 0.0


def protection_from_config(rc, tp1_rr_gross: float, net_per_gross: float, be_r: float, prot_r: float) -> Protection | None:
    """Protection implied by the RiskConfig for a trade whose TP1 is ``tp1_rr_gross`` R away (same rules as the tracker).

    ``net_per_gross`` converts a gross move in R into net R (stop distance / net risk), ``be_r`` is the net
    result of a maker exit at the entry price (round-trip fees) and ``prot_r`` the net result of the
    protective stop (fees + stop slippage)."""
    if tp1_rr_gross <= 0:
        return None
    trig = [x for x in (rc.be_trigger_r, rc.be_trigger_tp1_frac * tp1_rr_gross) if x > 0]
    trigger = min(trig) if trig and min(trig) < tp1_rr_gross else 0.0
    scale_frac = scale_net = 0.0
    if rc.scale_out_r > 0 and rc.scale_out_r < 0.9 * tp1_rr_gross:
        scale_frac = rc.scale_out_frac
        scale_net = rc.scale_out_r * net_per_gross + be_r
        trigger = min(trigger, rc.scale_out_r) if trigger > 0 else rc.scale_out_r
    if trigger <= 0:
        return None
    return Protection(trigger, tp1_rr_gross, prot_r, scale_frac, scale_net)


def expected_value(rr_net: list[float], fractions: list[float], p1: float, p_next: list[float], be_r: float,
                   protect: Protection | None = None) -> tuple[float, float]:
    """EV in R with partial exits: TP1 (stop -> break-even), TP2 (stop -> TP1), TP3, and optional
    pre-TP1 profit protection.

    ``p1`` is always P(price reaches TP1 before the original stop) — a property of the price path that
    does not depend on how the position is managed, so the calibrated model stays valid whatever exit
    rule is configured. With protection the outcomes are mapped with driftless first-passage ratios
    (an approximation): P(trigger first) = p1 * (1 + D) / (1 + T) (bounded to [p1, 1]); from the trigger,
    TP1 comes before a return to break-even with probability T / D; the rest ends at ~break-even.
    Returns (ev, win) where ``win`` is the expected R conditional on reaching TP1.
    """
    n = len(rr_net)
    if n == 0:
        return -1.0, 0.0
    f1 = fractions[0]
    if n == 1:
        win = rr_net[0]
    elif n == 2:
        q2 = p_next[0]
        win = f1 * rr_net[0] + (1 - f1) * (q2 * rr_net[1] + (1 - q2) * be_r)
    else:
        q2, q3 = p_next[0], p_next[1]
        f2, f3 = fractions[1], fractions[2]
        after2 = q3 * rr_net[2] + (1 - q3) * rr_net[0]
        win = f1 * rr_net[0] + q2 * (f2 * rr_net[1] + f3 * after2) + (1 - q2) * (f2 + f3) * be_r
    if protect is None:
        return -(1.0 - p1) + p1 * win, win
    s = protect.scale_frac
    win = s * protect.scale_r_net + (1 - s) * win
    D, T = protect.tp1_r, protect.trigger_r
    p_reach = min(1.0, max(p1, p1 * (1.0 + D) / (1.0 + T)))
    p_tp1 = p_reach * min(1.0, T / D)
    protected = s * protect.scale_r_net + (1 - s) * protect.prot_r
    return p_tp1 * win + (p_reach - p_tp1) * protected - (1.0 - p_reach), win
