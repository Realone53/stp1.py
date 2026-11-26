"""LONG and SHORT strategy engines.

The two engines are independent: each owns its enabled strategy list, side-specific score
offset and regime-fit evaluation, and is evaluated separately. A LONG setup never requires
every indicator to be bullish (and vice versa) — the market structure scenario is primary.
"""

from __future__ import annotations

import logging

from qse.analysis.regime import regime_fit
from qse.config import AppConfig, StrategySideConfig
from qse.core.context import AnalysisContext
from qse.models import Direction, Evidence, Setup
from qse.strategy.base import Strategy
from qse.strategy.library import STRATEGY_CLASSES

log = logging.getLogger(__name__)


class DirectionalStrategyEngine:
    direction: Direction

    def __init__(self, cfg: AppConfig, side_cfg: StrategySideConfig) -> None:
        self.cfg = cfg
        self.side_cfg = side_cfg
        self.strategies: list[Strategy] = []
        for name in side_cfg.enabled:
            cls = STRATEGY_CLASSES.get(name)
            if cls is None:
                raise ValueError(f"unknown strategy {name!r}")
            self.strategies.append(cls(self.direction, cfg))
        self.errors: dict[str, int] = {}

    def evaluate(self, ctx: AnalysisContext) -> list[Setup]:
        out: list[Setup] = []
        d = self.direction.sign
        for strat in self.strategies:
            try:
                setup = strat.detect(ctx)
            except Exception:  # a broken strategy must never take the engine down, but it is logged loudly
                self.errors[strat.name] = self.errors.get(strat.name, 0) + 1
                log.exception("strategy %s/%s failed on %s", strat.name, self.direction.value, ctx.symbol)
                continue
            if setup is None:
                continue
            fit = regime_fit(strat.name, d, ctx.regime, self.cfg.strategies.regime_fit_override)
            setup.regime_fit = fit
            if fit < 0.15:
                continue
            # counter-trend in a strong trend needs a confirmed structure shift (no early fades)
            rg = ctx.regime.regime
            if strat.reversal and rg.is_strong_trend and rg.trend_sign == -d:
                shift = any(e.direction == d and e.kind == "CHOCH" and (e.mss or e.scope == "external") and ctx.now_idx - e.idx <= 12
                            for e in ctx.s5.events + ctx.s5.internal_events)
                if not shift:
                    continue
            setup.evidence.append(Evidence("mtf", "regime:fit", max(-0.8, min(0.3, (fit - 1.0) * 0.9)),
                                           f"Regime fit {fit:.2f} for {strat.name.replace('_', ' ')} in {ctx.regime.label}"))
            out.append(setup)
        return out


class LongStrategyEngine(DirectionalStrategyEngine):
    direction = Direction.LONG

    def __init__(self, cfg: AppConfig) -> None:
        super().__init__(cfg, cfg.strategies.long)


class ShortStrategyEngine(DirectionalStrategyEngine):
    direction = Direction.SHORT

    def __init__(self, cfg: AppConfig) -> None:
        super().__init__(cfg, cfg.strategies.short)
