"""Feature vectors for the meta-model.

The same feature dict is produced from a live/backtest TradePlan (at decision time) and from
a stored CandidateRecord, so models trained on backtest records apply unchanged live.
The R:R group points are excluded (they depend on the model's own output).
"""

from __future__ import annotations

import math

import numpy as np

from qse.config import ALL_STRATEGIES
from qse.models import FACTOR_GROUPS, Regime, VolRegime

GROUPS_NO_RR = tuple(g for g in FACTOR_GROUPS if g != "rr")
REGIMES = tuple(r.value for r in Regime)
VOLS = tuple(v.value for v in VolRegime)


def make_features(*, strategy: str, direction: str, regime: str, vol_regime: str, group_points: dict[str, float],
                  stop_atr: float, rr1: float, n_targets: int, micro_score: float, execution: str, confirmation: str,
                  regime_fit: float) -> dict[str, float]:
    f: dict[str, float] = {}
    for g in GROUPS_NO_RR:
        f[f"g_{g}"] = float(group_points.get(g, 0.0)) / 10.0
    f["dir"] = 1.0 if direction == "LONG" else -1.0
    f["dir_x_mtf"] = f["dir"] * f["g_mtf"]
    f["stop_atr"] = min(float(stop_atr), 4.0)
    f["rr1"] = min(float(rr1), 4.0)
    f["log_rr1"] = math.log(max(float(rr1), 0.05))
    f["n_targets"] = float(n_targets)
    f["micro"] = float(micro_score)
    f["market"] = 1.0 if execution == "MARKET" else 0.0
    f["required_conf"] = 1.0 if confirmation == "REQUIRED" else 0.0
    f["regime_fit"] = float(regime_fit)
    for s in ALL_STRATEGIES:
        f[f"s_{s}"] = 1.0 if strategy == s else 0.0
    for r in REGIMES:
        f[f"r_{r}"] = 1.0 if regime == r else 0.0
    for v in VOLS:
        f[f"v_{v}"] = 1.0 if vol_regime == v else 0.0
    return f


FEATURE_NAMES: tuple[str, ...] = tuple(make_features(
    strategy=ALL_STRATEGIES[0], direction="LONG", regime=REGIMES[0], vol_regime=VOLS[0], group_points={}, stop_atr=1.0,
    rr1=1.0, n_targets=1, micro_score=0.0, execution="LIMIT", confirmation="PREFERRED", regime_fit=1.0).keys())


def features_from_record(rec) -> dict[str, float]:
    return make_features(strategy=rec.strategy, direction=rec.direction, regime=rec.regime, vol_regime=rec.vol_regime,
                         group_points=rec.group_points, stop_atr=rec.stop_atr, rr1=rec.rr_net[0] if rec.rr_net else 0.0,
                         n_targets=len(rec.targets), micro_score=rec.micro_score, execution=rec.execution,
                         confirmation=rec.confirmation, regime_fit=rec.regime_fit)


def to_matrix(feats: list[dict[str, float]]) -> np.ndarray:
    return np.array([[f.get(k, 0.0) for k in FEATURE_NAMES] for f in feats], dtype=float)
