"""Calibrated probability model (meta-labelling).

* ``LogisticModel`` — L2-regularised logistic regression (IRLS) with standardisation.
* ``CalibratedModel`` — predicts P(TP1 before stop) from the feature vector; P(TP2|TP1) and
  P(TP3|TP2) are the structural priors scaled by Beta-binomial-shrunk empirical lifts per
  strategy. Implements ``ProbabilityModel`` so the risk engine can use it directly.

Training data are backtest/live outcome records; a model is only *activated* after it beats
the structural prior on held-out data (see ``registry``).
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from typing import Any

import numpy as np

from qse.learning.features import FEATURE_NAMES, features_from_record, to_matrix
from qse.utils.mathx import clamp


class LogisticModel:
    def __init__(self, l2: float = 3.0, max_iter: int = 50) -> None:
        self.l2 = l2
        self.max_iter = max_iter
        self.mu: np.ndarray | None = None
        self.sd: np.ndarray | None = None
        self.w: np.ndarray | None = None
        self.b: float = 0.0

    def fit(self, X: np.ndarray, y: np.ndarray, offset: np.ndarray | None = None) -> "LogisticModel":
        n, k = X.shape
        self.mu = X.mean(axis=0)
        self.sd = X.std(axis=0)
        self.sd[self.sd < 1e-9] = 1.0
        Z = (X - self.mu) / self.sd
        off = np.zeros(n) if offset is None else offset
        w = np.zeros(k)
        b = math.log((y.mean() + 1e-3) / (1 - y.mean() + 1e-3)) - float(off.mean())
        for _ in range(self.max_iter):
            eta = Z @ w + b + off
            p = 1.0 / (1.0 + np.exp(-np.clip(eta, -30, 30)))
            W = np.clip(p * (1 - p), 1e-6, None)
            g_w = Z.T @ (p - y) + self.l2 * w
            g_b = float((p - y).sum())
            H = (Z.T * W) @ Z + self.l2 * np.eye(k)
            Hb = float(W.sum())
            Hwb = Z.T @ W
            # solve the joint system [H Hwb; Hwb' Hb] [dw; db] = [g_w; g_b]
            A = np.zeros((k + 1, k + 1))
            A[:k, :k] = H
            A[:k, k] = Hwb
            A[k, :k] = Hwb
            A[k, k] = Hb
            g = np.concatenate([g_w, [g_b]])
            try:
                step = np.linalg.solve(A, g)
            except np.linalg.LinAlgError:
                break
            w -= step[:k]
            b -= step[k]
            if np.abs(step).max() < 1e-6:
                break
        self.w, self.b = w, b
        return self

    def predict_logit(self, X: np.ndarray) -> np.ndarray:
        assert self.w is not None and self.mu is not None and self.sd is not None
        return ((X - self.mu) / self.sd) @ self.w + self.b

    def to_dict(self) -> dict[str, Any]:
        return {"l2": self.l2, "mu": self.mu.tolist(), "sd": self.sd.tolist(), "w": self.w.tolist(), "b": self.b}

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "LogisticModel":
        m = cls(d["l2"])
        m.mu, m.sd, m.w, m.b = np.array(d["mu"]), np.array(d["sd"]), np.array(d["w"]), float(d["b"])
        return m


def logit(p: np.ndarray | float) -> np.ndarray | float:
    p = np.clip(p, 1e-4, 1 - 1e-4)
    return np.log(p / (1 - p))


@dataclass
class CalibratedModel:
    version: str
    logistic: LogisticModel
    next_lift: dict[str, list[float]]  # strategy -> [lift for TP2|TP1, lift for TP3|TP2]
    n_train: int
    meta: dict[str, Any] = field(default_factory=dict)

    # ---- ProbabilityModel protocol
    def predict(self, feats: dict, prior_p1: float, prior_next: list[float]) -> tuple[float, list[float], int]:
        x = np.array([[feats.get(k, 0.0) for k in FEATURE_NAMES]])
        eta = float(self.logistic.predict_logit(x)[0]) + float(logit(prior_p1))
        p1 = 1.0 / (1.0 + math.exp(-clamp(eta, -30, 30)))
        strat = next((k[2:] for k, v in feats.items() if k.startswith("s_") and v == 1.0), "")
        lifts = self.next_lift.get(strat, self.next_lift.get("*", [1.0, 1.0]))
        nxt = [clamp(q * (lifts[i] if i < len(lifts) else 1.0), 0.03, 0.97) for i, q in enumerate(prior_next)]
        return p1, nxt, self.n_train

    def predict_records(self, recs: list) -> np.ndarray:
        X = to_matrix([features_from_record(r) for r in recs])
        off = np.array([logit(r.p_tp1_prior) for r in recs])
        eta = self.logistic.predict_logit(X) + off
        return 1.0 / (1.0 + np.exp(-np.clip(eta, -30, 30)))

    # ---- persistence
    def to_json(self) -> str:
        return json.dumps({"version": self.version, "logistic": self.logistic.to_dict(), "next_lift": self.next_lift,
                           "n_train": self.n_train, "meta": self.meta, "features": list(FEATURE_NAMES)}, indent=1)

    @classmethod
    def from_json(cls, s: str) -> "CalibratedModel":
        d = json.loads(s)
        lg = LogisticModel.from_dict(d["logistic"])
        feats = list(d.get("features") or [])
        if feats and feats != list(FEATURE_NAMES):
            # a newer engine may only *add* features (e.g. a new strategy's one-hot column): those get weight 0 and
            # the model keeps its trained behaviour for everything it was trained on. Anything else is refused.
            missing = [f for f in feats if f not in FEATURE_NAMES]
            if missing:
                raise ValueError("model feature set does not match this engine version")
            pos = {f: k for k, f in enumerate(feats)}
            k_new = len(FEATURE_NAMES)
            mu, sd, w = np.zeros(k_new), np.ones(k_new), np.zeros(k_new)
            for j, f in enumerate(FEATURE_NAMES):
                if f in pos:
                    mu[j], sd[j], w[j] = lg.mu[pos[f]], lg.sd[pos[f]], lg.w[pos[f]]
            lg.mu, lg.sd, lg.w = mu, sd, w
        return cls(d["version"], lg, d["next_lift"], int(d["n_train"]), d.get("meta", {}))


def train_model(records: list, version: str, l2: float = 3.0, prior_strength: float = 20.0) -> CalibratedModel:
    """Fit on *filled* records: y = TP1 reached before the stop. The structural prior enters as an
    offset (logit p_prior) so the model learns the *lift* over driftless odds."""
    fil = [r for r in records if r.fill_ts is not None and r.realized_r is not None]
    if len(fil) < 30:
        raise ValueError(f"not enough filled trades to train ({len(fil)})")
    X = to_matrix([features_from_record(r) for r in fil])
    y = np.array([1.0 if r.tp_hit >= 1 else 0.0 for r in fil])
    off = np.array([logit(r.p_tp1_prior) for r in fil])
    lg = LogisticModel(l2).fit(X, y, off)
    # conditional continuation lifts (TP2|TP1, TP3|TP2), Beta-binomial shrinkage toward the global lift
    def lifts(rs: list) -> tuple[list[float], list[int]]:
        out, ns = [], []
        for k in (1, 2):
            base = [r for r in rs if r.tp_hit >= k and len(r.targets) > k and len(r.p_next_prior) >= k]
            if not base:
                out.append(1.0)
                ns.append(0)
                continue
            hit = sum(1 for r in base if r.tp_hit >= k + 1)
            exp_ = sum(r.p_next_prior[k - 1] for r in base)
            out.append(hit / exp_ if exp_ > 0 else 1.0)
            ns.append(len(base))
        return out, ns

    glob, gn = lifts(fil)
    nl: dict[str, list[float]] = {"*": [clamp(x, 0.3, 2.0) for x in glob]}
    for s in sorted({r.strategy for r in fil}):
        l_s, n_s = lifts([r for r in fil if r.strategy == s])
        nl[s] = [clamp((n * ls + prior_strength * g) / (n + prior_strength), 0.3, 2.0) for ls, n, g in zip(l_s, n_s, glob)]
    return CalibratedModel(version, lg, nl, len(fil), {"positives": int(y.sum()), "base_rate": float(y.mean())})


def brier(p: np.ndarray, y: np.ndarray) -> float:
    return float(np.mean((p - y) ** 2)) if y.size else float("nan")


def log_loss(p: np.ndarray, y: np.ndarray) -> float:
    p = np.clip(p, 1e-4, 1 - 1e-4)
    return float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p))) if y.size else float("nan")


def auc(p: np.ndarray, y: np.ndarray) -> float:
    pos = p[y == 1]
    neg = p[y == 0]
    if pos.size == 0 or neg.size == 0:
        return float("nan")
    order = np.argsort(np.concatenate([pos, neg]))
    ranks = np.empty_like(order, dtype=float)
    ranks[order] = np.arange(1, order.size + 1)
    return float((ranks[: pos.size].sum() - pos.size * (pos.size + 1) / 2) / (pos.size * neg.size))
