"""Flow engine research library: model, causal selection with rate control, 1m simulation, statistics."""
from __future__ import annotations

import math
import os

import numpy as np

import sim

DAYMS = 86_400_000
BAR = 300_000

BASE = ["rn1", "rn3", "rn12", "rn48", "dl1", "dl3", "dl12", "cvdz12", "volz", "volz3", "atsz", "vwapd", "rpos", "absorb",
        "uwick", "lwick", "btc_r1", "btc_r3", "btc_r12", "resid1", "resid3", "resid12", "btc_dl3", "beta"]
DEPTH = ["dimb", "dimb_m12", "dimb_d12"]
OI = ["doiz3", "doiz12"]
LS = ["topacc_z", "toppos_z", "glacc_z", "topacc_d12", "toppos_d12", "glacc_d12", "smart"]
DERIVED = ["fund", "latr", "fd3", "liq3", "build3", "rn3v", "dimb_rn3"]
SETS = {
    "price": BASE + ["latr", "fd3", "rn3v"],
    "noLS": BASE + DEPTH + OI + ["fund", "latr", "fd3", "liq3", "build3", "rn3v", "dimb_rn3"],
    "all": BASE + DEPTH + OI + LS + DERIVED,
}


def design(D: dict[str, np.ndarray], names: list[str]) -> np.ndarray:
    def g(k):
        return D[k].astype(np.float64)
    sgn = np.sign
    der = {
        "fund": lambda: g("fund") * 1e4,
        "latr": lambda: np.log(g("atr")),
        "fd3": lambda: g("rn3") * (sgn(g("rn3")) == sgn(g("dl3"))),
        "liq3": lambda: g("rn3") * (g("doiz3") < -1),
        "build3": lambda: g("rn3") * (g("doiz3") > 1),
        "rn3v": lambda: g("rn3") * np.maximum(g("volz3"), 0),
        "dimb_rn3": lambda: g("dimb") * np.abs(g("rn3")),
    }
    return np.column_stack([der[k]() if k in der else g(k) for k in names])


def target(D: dict[str, np.ndarray], hz: str = "f12") -> np.ndarray:
    return np.clip(D[hz].astype(np.float64) / D["atr"].astype(np.float64), -8, 8)


def fit(M: np.ndarray, y: np.ndarray, lam: float = 50.0) -> dict:
    ok = np.isfinite(y)
    A, yy = M[ok], y[ok]
    lo, hi = np.nanpercentile(A, 0.5, axis=0), np.nanpercentile(A, 99.5, axis=0)
    A = np.clip(A, lo, hi)
    mu, sd = np.nanmean(A, axis=0), np.nanstd(A, axis=0) + 1e-12
    Z = np.nan_to_num((A - mu) / sd)
    w = np.linalg.solve(Z.T @ Z + lam * np.eye(Z.shape[1]), Z.T @ (yy - yy.mean()))
    return {"lo": lo, "hi": hi, "mu": mu, "sd": sd, "w": w, "b": float(yy.mean()), "lam": lam, "n": int(ok.sum())}


def predict(m: dict, M: np.ndarray) -> np.ndarray:
    Z = np.nan_to_num((np.clip(M, m["lo"], m["hi"]) - m["mu"]) / m["sd"])
    return Z @ m["w"] + m["b"]


def select_and_simulate(D: dict[str, np.ndarray], pred: np.ndarray, elig: np.ndarray, per_day: float = 35.0,
                        window_days: int = 7, thr0: float | None = None, ks: float = 3.0, kt: float = 1.5,
                        hold_bars: int = 24, workers: int = 4) -> dict:
    """Causal rate control: a candidate passes when |pred| >= threshold; the threshold for day d is the
    (1 - per_day / eligible_per_day) quantile of |pred| over eligible rows of days d-7 .. d-1 (or thr0 before
    any history). One open signal per symbol: a symbol is blocked until its previous signal's exit."""
    t = D["t"]
    day = t // DAYMS
    sym = D["sym"]
    ap = np.abs(pred)
    days = np.unique(day)
    thr_by_day: dict[int, float] = {}
    for d in days:
        win = elig & (day >= d - window_days) & (day < d)
        nd = len(np.unique(day[win]))
        if win.sum() < 1000 or nd < 2:
            thr_by_day[int(d)] = thr0 if thr0 is not None else float("inf")
            continue
        q = 1 - per_day * nd / win.sum()
        thr_by_day[int(d)] = float(np.quantile(ap[win], min(max(q, 0.0), 1.0)))
    thr = np.array([thr_by_day[int(d)] for d in day])
    cand = np.flatnonzero(elig & (ap >= thr) & np.isfinite(pred))
    # simulate every candidate once (exit times), then apply the per-symbol blocking in time order
    res = sim.simulate(sym[cand], t[cand] + BAR, np.sign(pred[cand]), D["atr"][cand], [(ks, kt, hold_bars)], workers)
    order = np.argsort(t[cand], kind="stable")
    busy_until: dict[str, int] = {}
    taken = []
    for j in order:
        r = res[j]
        if r is None:
            continue
        i = cand[j]
        s = str(sym[i])
        if busy_until.get(s, 0) > t[i] + BAR:
            continue
        bps, R, why, mins, mfe, mae = r[0]
        busy_until[s] = int(t[i] + BAR + mins * 60_000)
        taken.append((i, bps, R, why, mins, mfe, mae))
    idx = np.array([x[0] for x in taken], int)
    return {"idx": idx, "bps": np.array([x[1] for x in taken]), "R": np.array([x[2] for x in taken]),
            "why": [x[3] for x in taken], "mins": np.array([x[4] for x in taken]),
            "mfe": np.array([x[5] for x in taken]), "mae": np.array([x[6] for x in taken]),
            "dir": np.sign(pred[idx]), "thr_by_day": thr_by_day, "n_days": len(days)}


def day_cluster_ci(x: np.ndarray, day: np.ndarray, n_boot: int = 4000, seed: int = 7) -> tuple[float, float]:
    rng = np.random.default_rng(seed)
    ud, inv = np.unique(day, return_inverse=True)
    s = np.bincount(inv, weights=x)
    c = np.bincount(inv)
    k = ud.size
    pick = rng.integers(0, k, size=(n_boot, k))
    means = s[pick].sum(axis=1) / c[pick].sum(axis=1)
    return float(np.quantile(means, 0.025)), float(np.quantile(means, 0.975))


def summary(D: dict[str, np.ndarray], out: dict) -> dict:
    idx = out["idx"]
    if idx.size == 0:
        return {"n": 0}
    day = D["t"][idx] // DAYMS
    R, bps = out["R"], out["bps"]
    half = np.median(D["t"][idx])
    h1, h2 = D["t"][idx] < half, D["t"][idx] >= half
    why = out["why"]
    return {
        "n": int(idx.size), "per_day": idx.size / out["n_days"], "win": float(np.mean(R > 0)),
        "R": float(R.mean()), "R_ci": day_cluster_ci(R, day), "bps": float(bps.mean()), "bps_ci": day_cluster_ci(bps, day),
        "R_h1": float(R[h1].mean()), "R_h2": float(R[h2].mean()), "long_share": float(np.mean(out["dir"] > 0)),
        "R_long": float(R[out["dir"] > 0].mean()) if np.any(out["dir"] > 0) else math.nan,
        "R_short": float(R[out["dir"] < 0].mean()) if np.any(out["dir"] < 0) else math.nan,
        "stop": why.count("stop") / len(why), "target": why.count("target") / len(why), "time": why.count("time") / len(why),
        "med_mins": float(np.median(out["mins"])), "symbols": int(len(set(D["sym"][idx].tolist()))),
        "total_R": float(R.sum()),
    }


def load(path: str) -> dict[str, np.ndarray]:
    P = np.load(path, allow_pickle=False)
    return {k: P[k] for k in P.files}


ATR_MIN = float(os.environ.get("ATR_MIN_BPS", "40")) / 1e4
