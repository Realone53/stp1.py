"""Adaptive tradable-score threshold.

base (grade B threshold) + regime adjustment + volatility adjustment + side offset
+ per-strategy calibration adjustment (from measured performance, bounded)
+ signal-frequency adjustment (bounded: slightly relax when far below the daily target,
  tighten when above — it never manufactures signals) + consecutive-loss bump.
"""

from __future__ import annotations

from collections import deque

from qse.config import AppConfig
from qse.models import Direction, Regime, VolRegime
from qse.utils.mathx import clamp

DAY_MS = 86_400_000


class AdaptiveThreshold:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.sent: deque[int] = deque(maxlen=5000)
        self.loss_bump = 0.0
        self.strategy_adj: dict[tuple[str, str, str], float] = {}

    def record_signal(self, ts: int) -> None:
        self.sent.append(ts)

    def frequency_adjust(self, now_ms: int) -> float:
        sc = self.cfg.scoring
        lo, hi = sc.target_signals_per_day
        if not self.sent:
            return 0.0
        span = min(DAY_MS, max(1, now_ms - self.sent[0]))
        if span < 6 * 3_600_000:
            return 0.0  # not enough history to judge frequency
        n = sum(1 for t in self.sent if now_ms - t <= DAY_MS)
        rate = n * DAY_MS / span
        if rate < 0.5 * lo:
            return -min(sc.frequency_adjust_max, 2.0)
        if rate < lo:
            return -1.0
        if rate > 1.5 * hi:
            return sc.frequency_adjust_max
        if rate > hi:
            return 1.5
        return 0.0

    def value(self, regime: Regime, vol: VolRegime, direction: Direction, strategy: str, now_ms: int) -> float:
        sc = self.cfg.scoring
        base = sc.grade_thresholds["B"]
        side = self.cfg.strategies.long if direction is Direction.LONG else self.cfg.strategies.short
        t = base + sc.regime_threshold_adjust.get(regime.value, 0.0) + sc.vol_threshold_adjust.get(vol.value, 0.0)
        t += side.score_offset
        t += self.strategy_adj.get((strategy, regime.value, direction.value), 0.0)
        t += self.frequency_adjust(now_ms)
        t += self.loss_bump
        return clamp(t, sc.grade_thresholds["C"] + 2.0, sc.grade_thresholds["A"])
