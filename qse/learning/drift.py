"""Concept-drift detection on live outcomes (one-sided CUSUM on calibration residuals).

For every closed live trade, ``x = p_pred - y`` (y = 1 if TP1 was reached) is accumulated in
a per-strategy and a global detector: ``S = max(0, S + x - k)``; an alarm fires when ``S > h``
after a minimum number of samples. With a calibrated model ``E[x] = 0`` and ``S`` stays near
zero; a model that has become too optimistic by more than ``k`` drives ``S`` up quickly.
The live app turns an alarm into a model rollback + ops alert. A few losses never trigger it.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class CusumDetector:
    k: float = 0.12  # tolerated optimism (probability points) before evidence accumulates
    h: float = 10.0  # decision threshold
    min_samples: int = 30
    n: int = 0
    s: float = 0.0

    def update(self, p_pred: float, y: float) -> bool:
        self.n += 1
        self.s = max(0.0, self.s + (p_pred - y) - self.k)
        return self.n >= self.min_samples and self.s > self.h

    def reset(self) -> None:
        self.n, self.s = 0, 0.0


class DriftMonitor:
    def __init__(self, k: float = 0.12, h: float = 10.0, min_samples: int = 30) -> None:
        self.params = (k, h, min_samples)
        self.detectors: dict[str, CusumDetector] = {}
        self.alarms: list[tuple[str, int]] = []

    def observe(self, strategy: str, hit_tp1: bool, p_pred: float, ts: int) -> bool:
        y = 1.0 if hit_tp1 else 0.0
        det = self.detectors.setdefault(strategy, CusumDetector(*self.params))
        glob = self.detectors.setdefault("*", CusumDetector(*self.params))
        a1 = det.update(p_pred, y)
        a2 = glob.update(p_pred, y)
        if a1 or a2:
            self.alarms.append((strategy if a1 else "*", ts))
            det.reset()
            if a2:
                glob.reset()
            return True
        return False
