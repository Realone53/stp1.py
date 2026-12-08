"""Small gradient-boosted regression trees in numpy (histogram splits, squared error).

Written for the combination study because no tree library is installed here, and so that the same model can run on
the phone with numpy only. Deterministic for a given seed.

    m = fit(X, y, GBDTParams(...))      # X float (n, F) with NaN allowed, y float (n,)
    p = predict(m, X)
    json.dump(to_json(m), f); m = from_json(obj)
"""
from __future__ import annotations

from dataclasses import asdict, dataclass

import numpy as np


@dataclass
class GBDTParams:
    n_trees: int = 200
    depth: int = 4
    learning_rate: float = 0.05
    min_leaf: int = 2000
    l2: float = 100.0
    subsample: float = 0.3
    n_bins: int = 64
    seed: int = 7


def make_bins(X: np.ndarray, n_bins: int) -> list[np.ndarray]:
    """Per feature: interior quantile edges (at most n_bins - 2 of them; bin 0 is reserved for NaN)."""
    edges = []
    qs = np.linspace(0, 1, n_bins - 1)[1:-1]
    for j in range(X.shape[1]):
        x = X[:, j]
        x = x[np.isfinite(x)]
        e = np.unique(np.quantile(x, qs)) if x.size else np.zeros(0)
        edges.append(e.astype(np.float64))
    return edges


def apply_bins(X: np.ndarray, edges: list[np.ndarray]) -> np.ndarray:
    """bin 0 = NaN, bins 1.. = searchsorted position + 1."""
    B = np.zeros(X.shape, np.uint8)
    for j, e in enumerate(edges):
        x = X[:, j]
        b = np.searchsorted(e, x, side="right") + 1
        b[~np.isfinite(x)] = 0
        B[:, j] = b
    return B


def _best_split(Bn: np.ndarray, g: np.ndarray, nb: int, P: GBDTParams):
    n, F = Bn.shape
    flat = (Bn.astype(np.int32) + (np.arange(F, dtype=np.int32) * nb)[None, :]).ravel()
    G = np.bincount(flat, weights=np.repeat(g, F), minlength=F * nb).reshape(F, nb)
    N = np.bincount(flat, minlength=F * nb).reshape(F, nb).astype(np.float64)
    GL, NL = np.cumsum(G, axis=1)[:, :-1], np.cumsum(N, axis=1)[:, :-1]
    Gt, Nt = G.sum(axis=1, keepdims=True), N.sum(axis=1, keepdims=True)
    GR, NR = Gt - GL, Nt - NL
    gain = GL ** 2 / (NL + P.l2) + GR ** 2 / (NR + P.l2) - Gt ** 2 / (Nt + P.l2)
    gain[(NL < P.min_leaf) | (NR < P.min_leaf)] = -np.inf
    k = int(np.argmax(gain))
    f, b = divmod(k, nb - 1)
    return (f, b, float(gain[f, b])) if np.isfinite(gain[f, b]) and gain[f, b] > 0 else None


def _grow(B: np.ndarray, g: np.ndarray, rows: np.ndarray, nb: int, P: GBDTParams):
    """One tree, level by level. Nodes: feature, bin threshold (go left if bin <= thr), left, right, value."""
    feat, thr, left, right, val = [], [], [], [], []

    def leaf(r):
        feat.append(-1); thr.append(0); left.append(-1); right.append(-1)
        val.append(float(g[r].sum() / (r.size + P.l2)))
        return len(feat) - 1
    root = len(feat)
    feat.append(-1); thr.append(0); left.append(-1); right.append(-1); val.append(0.0)
    frontier = [(root, rows, 0)]
    while frontier:
        nxt = []
        for node, r, d in frontier:
            s = _best_split(B[r], g[r], nb, P) if d < P.depth and r.size >= 2 * P.min_leaf else None
            if s is None:
                val[node] = float(g[r].sum() / (r.size + P.l2))
                continue
            f, b, _ = s
            go = B[r, f] <= b
            feat[node], thr[node] = f, b
            for side, rr in ((0, r[go]), (1, r[~go])):
                c = len(feat)
                feat.append(-1); thr.append(0); left.append(-1); right.append(-1); val.append(0.0)
                if side == 0:
                    left[node] = c
                else:
                    right[node] = c
                nxt.append((c, rr, d + 1))
        frontier = nxt
    return (np.array(feat, np.int32), np.array(thr, np.int32), np.array(left, np.int32), np.array(right, np.int32),
            np.array(val, np.float64))


def _tree_predict_bins(tree, B: np.ndarray) -> np.ndarray:
    feat, thr, left, right, val = tree
    node = np.zeros(B.shape[0], np.int32)
    while True:
        f = feat[node]
        inner = f >= 0
        if not inner.any():
            return val[node]
        idx = np.flatnonzero(inner)
        b = B[idx, f[idx]]
        node[idx] = np.where(b <= thr[node[idx]], left[node[idx]], right[node[idx]])


def fit(X: np.ndarray, y: np.ndarray, P: GBDTParams, log=None) -> dict:
    ok = np.isfinite(y)
    X, y = X[ok], y[ok].astype(np.float64)
    edges = make_bins(X, P.n_bins)
    B = apply_bins(X, edges)
    base = float(y.mean())
    pred = np.full(y.size, base)
    rng = np.random.default_rng(P.seed)
    trees = []
    for k in range(P.n_trees):
        g = y - pred                                    # negative gradient of squared error
        rows = np.flatnonzero(rng.random(y.size) < P.subsample) if P.subsample < 1 else np.arange(y.size)
        tree = _grow(B, g, rows, P.n_bins, P)
        tree = (tree[0], tree[1], tree[2], tree[3], tree[4] * P.learning_rate)
        trees.append(tree)
        pred += _tree_predict_bins(tree, B)
        if log and (k + 1) % 50 == 0:
            log(f"  tree {k + 1}/{P.n_trees}")
    return {"params": asdict(P), "edges": edges, "base": base, "trees": trees}


def predict(m: dict, X: np.ndarray) -> np.ndarray:
    B = apply_bins(np.asarray(X, np.float64), m["edges"])
    out = np.full(B.shape[0], m["base"])
    for t in m["trees"]:
        out += _tree_predict_bins(t, B)
    return out


def to_json(m: dict) -> dict:
    return {"params": m["params"], "base": m["base"], "edges": [e.tolist() for e in m["edges"]],
            "trees": [[a.tolist() for a in t] for t in m["trees"]]}


def from_json(o: dict) -> dict:
    return {"params": o["params"], "base": float(o["base"]), "edges": [np.array(e, np.float64) for e in o["edges"]],
            "trees": [(np.array(t[0], np.int32), np.array(t[1], np.int32), np.array(t[2], np.int32),
                       np.array(t[3], np.int32), np.array(t[4], np.float64)) for t in o["trees"]]}
