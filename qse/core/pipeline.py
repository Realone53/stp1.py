"""Signal Pipeline — the single decision path shared by live trading and backtests.

  AnalysisContext
    -> LONG engine + SHORT engine (independent strategy evaluation, regime fit)
    -> 1m micro confirmation (entry timing)
    -> Entry engine -> Stop engine -> Take-profit engine -> Risk engine
    -> Evidence (strategy + context + execution + R:R) -> Scorer (dedupe, correlation control)
    -> Adaptive threshold -> grade
    -> Fatal gates (data, liquidity, plan feasibility, market risk)
    -> per-symbol conflict resolution (LONG vs SHORT) -> ranked TradePlans
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field, replace

from qse.analysis.microstructure import MicroConfirmation
from qse.config import AppConfig
from qse.core.context import AnalysisContext, ContextBuilder
from qse.learning.features import make_features
from qse.models import Grade, Setup, TradePlan
from qse.planning.entry import EntryEngine, Rejection
from qse.planning.risk import ProbabilityModel, RiskEngine
from qse.planning.stop import StopEngine
from qse.planning.targets import TargetEngine
from qse.scoring.evidence import ContextEvidenceBuilder
from qse.scoring.gates import FatalGates
from qse.scoring.scorer import Scorer
from qse.scoring.threshold import AdaptiveThreshold
from qse.strategy.engines import LongStrategyEngine, ShortStrategyEngine

log = logging.getLogger(__name__)


@dataclass
class PipelineResult:
    ctx: AnalysisContext
    plans: list[TradePlan] = field(default_factory=list)  # passed gates, score >= floor (sorted best first)
    rejected: list[tuple[str, str, str]] = field(default_factory=list)  # (strategy, direction, reason)
    micro: dict[str, MicroConfirmation] = field(default_factory=dict)

    def tradable(self) -> list[TradePlan]:
        return [p for p in self.plans if p.score is not None and p.score.grade.tradable and not p.gate_failures]


class SignalPipeline:
    def __init__(self, cfg: AppConfig, builder: ContextBuilder, model: ProbabilityModel | None = None,
                 threshold: AdaptiveThreshold | None = None) -> None:
        self.cfg = cfg
        self.builder = builder
        self.long_engine = LongStrategyEngine(cfg)
        self.short_engine = ShortStrategyEngine(cfg)
        self.entry = EntryEngine(cfg)
        self.stop = StopEngine(cfg)
        self.targets = TargetEngine(cfg)
        self.risk = RiskEngine(cfg, model)
        self.evidence = ContextEvidenceBuilder(cfg)
        self.scorer = Scorer(cfg.scoring)
        self.gates = FatalGates(cfg)
        self.threshold = threshold or AdaptiveThreshold(cfg)

    def set_model(self, model: ProbabilityModel) -> None:
        self.risk.model = model

    # ------------------------------------------------------------------
    def evaluate(self, ctx: AnalysisContext, now_ms: int | None = None, score_floor: float | None = None,
                 independent: bool = False) -> PipelineResult:
        res = PipelineResult(ctx)
        data_issues = self.gates.data(ctx, now_ms)
        if data_issues:
            res.rejected.append(("*", "*", "; ".join(data_issues)))
            return res
        setups = self.long_engine.evaluate(ctx) + self.short_engine.evaluate(ctx)
        if not setups:
            return res
        floor = self.cfg.scoring.grade_thresholds["C"] if score_floor is None else score_floor
        liq_issues = self.gates.liquidity(ctx)
        plans: list[TradePlan] = []
        for s in setups:
            out = self.build_plan(ctx, s, now_ms or ctx.ts, extra_failures=liq_issues, micro_cache=res.micro)
            if isinstance(out, Rejection):
                res.rejected.append((s.strategy, s.direction.value, out.reason))
                continue
            if out.gate_failures:
                res.rejected.append((s.strategy, s.direction.value, "; ".join(out.gate_failures)))
                continue
            if out.score is None or out.score.total < floor:
                res.rejected.append((s.strategy, s.direction.value, f"score {out.score.total if out.score else 0:.1f} < floor {floor}"))
                continue
            plans.append(out)
        # independent=True (research): keep every strategy's plan, no cross-strategy resolution
        res.plans = sorted(plans, key=lambda x: -x.score.total) if independent else self._resolve(plans, res)
        return res

    def build_plan(self, ctx: AnalysisContext, setup: Setup, now_ms: int, extra_failures: list[str] | None = None,
                   micro_cache: dict[str, MicroConfirmation] | None = None, risk_multiplier: float = 1.0) -> TradePlan | Rejection:
        d = setup.direction
        key = d.value
        micro = micro_cache.get(key) if micro_cache is not None else None
        if micro is None:
            micro = self.builder.micro.confirm(ctx.v1, d.sign, setup.poi, ctx.flow_bars, ctx.book)
            if micro_cache is not None:
                micro_cache[key] = micro
        entry = self.entry.plan(ctx, setup, micro)
        if isinstance(entry, Rejection):
            return entry
        stop = self.stop.plan(ctx, setup, entry)
        if isinstance(stop, Rejection):
            return stop
        cost_fn = self.risk.cost_fn(ctx, setup, entry, stop)
        targets = self.targets.plan(ctx, setup, entry, stop, cost_fn)
        if isinstance(targets, Rejection) and targets.code == "targets" and entry.alternative is not None \
                and entry.execution.value == "LIMIT":
            # entry optimisation: a deeper fill inside the zone may give the room the first obstacle leaves
            deeper = replace(entry, preferred=entry.alternative, alternative=None,
                             rationale=entry.rationale + ["deeper entry chosen: first obstacle leaves too little room"])
            stop2 = self.stop.plan(ctx, setup, deeper)
            if not isinstance(stop2, Rejection):
                cost2 = self.risk.cost_fn(ctx, setup, deeper, stop2)
                t2 = self.targets.plan(ctx, setup, deeper, stop2, cost2)
                if not isinstance(t2, Rejection):
                    entry, stop, targets = deeper, stop2, t2
        if isinstance(targets, Rejection):
            return targets
        evidence = list(setup.evidence)
        evidence += self.evidence.market(ctx, setup)
        evidence += self.evidence.execution(ctx, setup, entry, micro)
        # provisional score (without R:R group) feeds the probability prior, then the full score
        thr = self.threshold.value(ctx.regime.regime, ctx.regime.vol_regime, d, setup.strategy, now_ms)
        pre = self.scorer.score(evidence, thr)
        feats = make_features(strategy=setup.strategy, direction=d.value, regime=ctx.regime.regime.value,
                              vol_regime=ctx.regime.vol_regime.value, group_points=pre.group_points,
                              stop_atr=stop.atr_multiple, rr1=targets[0].rr_net, n_targets=len(targets),
                              micro_score=micro.score, execution=entry.execution.value,
                              confirmation=setup.confirmation.value, regime_fit=setup.regime_fit)
        risk = self.risk.evaluate(ctx, setup, entry, stop, targets, pre.total, risk_multiplier, feats)
        evidence += self.evidence.rr(risk, targets)
        score = self.scorer.score(evidence, thr)
        plan = TradePlan(setup=setup, entry=entry, stop=stop, targets=targets, risk=risk, score=score,
                         regime_label=ctx.regime.label)
        fails = list(extra_failures or [])
        fails += self.gates.plan(ctx, entry, stop, targets, risk)
        fails += self.gates.market(ctx, d)
        if setup.confirmation.value == "REQUIRED" and not micro.confirmed and entry.execution.value == "MARKET":
            fails.append("required 1m confirmation missing for market execution")
        plan.gate_failures = fails
        setup.meta["await_retest"] = self.gates.chased(ctx.price, entry, stop, targets)
        if fails:
            score.grade = Grade.REJECT
        setup.meta["tick"] = ctx.info.tick_size
        setup.meta["micro_score"] = round(micro.score, 3)
        setup.meta["micro_confirmed"] = micro.confirmed
        return plan

    def _resolve(self, plans: list[TradePlan], res: PipelineResult) -> list[TradePlan]:
        """Keep the best plan per direction; LONG vs SHORT conflicts need a clear score margin."""
        best: dict[str, TradePlan] = {}
        others: dict[str, list[str]] = {}
        for p in sorted(plans, key=lambda x: -x.score.total):
            k = p.direction.value
            if k not in best:
                best[k] = p
            else:
                others.setdefault(k, []).append(p.setup.label)
                res.rejected.append((p.setup.strategy, k, f"lower score than {best[k].setup.strategy}"))
        for k, labels in others.items():
            best[k].setup.meta["also"] = labels[:3]
        if "LONG" in best and "SHORT" in best:
            lo, sh = best["LONG"], best["SHORT"]
            margin = self.cfg.strategies.conflict_margin
            if abs(lo.score.total - sh.score.total) < margin:
                res.rejected.append(("*", "BOTH", f"LONG/SHORT conflict within {margin} points"))
                return []
            loser = sh if lo.score.total > sh.score.total else lo
            res.rejected.append((loser.setup.strategy, loser.direction.value, "opposite direction scored higher"))
            del best[loser.direction.value]
        return sorted(best.values(), key=lambda p: -p.score.total)
