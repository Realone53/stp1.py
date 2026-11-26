"""Explainable 0-100 quality score with de-duplication and correlation control.

1. Duplicate information (same ``Evidence.key``) counts once (strongest instance wins).
2. Re-use of the same raw *feature* across evidence items is discounted geometrically.
3. Each factor group's raw sum is squashed with tanh -> value in [floor, 1].
4. Known correlated group pairs (e.g. structure/momentum) are partially de-duplicated.
5. Bar-level order flow (no tick data) is capped below tick-level evidence.
6. Points = weight x value; total = sum of points (0..100).
"""

from __future__ import annotations

import math

from qse.config import ScoringConfig
from qse.models import FACTOR_GROUPS, DataQuality, Evidence, Grade, ScoreCard


class Scorer:
    def __init__(self, cfg: ScoringConfig) -> None:
        self.cfg = cfg

    def score(self, evidence: list[Evidence], threshold: float) -> ScoreCard:
        cfg = self.cfg
        best: dict[str, Evidence] = {}
        for e in evidence:
            cur = best.get(e.key)
            if cur is None or abs(e.score) > abs(cur.score):
                best[e.key] = e
        items = sorted(best.values(), key=lambda e: -abs(e.score))
        uses: dict[str, int] = {}
        group_raw = {g: 0.0 for g in FACTOR_GROUPS}
        contrib: list[tuple[Evidence, float]] = []
        for e in items:
            factor = 1.0
            for f in e.features:
                k = uses.get(f, 0)
                factor *= cfg.feature_reuse_discount ** k
                uses[f] = k + 1
            s = e.score * factor
            group_raw[e.group] += s
            contrib.append((e, s))
        group_val: dict[str, float] = {}
        for g, raw in group_raw.items():
            v = math.tanh(raw / cfg.saturation)
            group_val[g] = max(cfg.min_negative_floor, v)
        # bar-level order flow carries less information than tick-level flow
        of_items = [e for e in best.values() if e.group == "order_flow"]
        if of_items and all(e.quality in (DataQuality.REAL_BAR, DataQuality.COARSE_BOOK) for e in of_items):
            group_val["order_flow"] = min(group_val["order_flow"], cfg.bar_level_flow_cap)
        penalties: list[str] = []
        for a, b, rho in cfg.correlated_groups:
            va, vb = group_val.get(a, 0.0), group_val.get(b, 0.0)
            if va > 0 and vb > 0:
                small = a if va * cfg.weights[a] < vb * cfg.weights[b] else b
                group_val[small] *= 1.0 - rho
                penalties.append(f"correlation {a}/{b}: {small} discounted {rho:.0%}")
        points = {g: cfg.weights[g] * group_val[g] for g in FACTOR_GROUPS}
        total = max(0.0, min(100.0, sum(points.values())))
        # per-evidence attribution: leave-one-out change of its group's points
        pos: list[tuple[str, float]] = []
        neg: list[tuple[str, float]] = []
        for e, s in contrib:
            g = e.group
            raw = group_raw[g]
            with_ = max(cfg.min_negative_floor, math.tanh(raw / cfg.saturation))
            without = max(cfg.min_negative_floor, math.tanh((raw - s) / cfg.saturation))
            delta = cfg.weights[g] * (with_ - without)
            if s > 0:
                pos.append((e.text, delta))
            elif s < 0:
                neg.append((e.text, delta))
        pos.sort(key=lambda x: -x[1])
        neg.sort(key=lambda x: x[1])
        return ScoreCard(total=total, grade=self.grade(total, threshold), group_points=points, positives=pos, negatives=neg,
                         threshold=threshold, penalties=penalties)

    def grade(self, total: float, threshold: float) -> Grade:
        th = self.cfg.grade_thresholds
        if total < threshold:
            return Grade.C if total >= th["C"] else Grade.REJECT
        if total >= th["A+"]:
            return Grade.A_PLUS
        if total >= th["A"]:
            return Grade.A
        return Grade.B
