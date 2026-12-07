"""Pre-registered holdout evaluation of the flow engine (see reports/flow_research/preregistration.md).

Usage (from a work directory that will hold the panels):
    METRICS_DELAY_MIN=10 python panel.py <repo>/reports/adaptive_research/y2025h2/universe.json 2025-07-01 2026-01-01 h1.npz
    METRICS_DELAY_MIN=10 python panel.py <repo>/reports/adaptive_research/y2026/universe.json 2026-09-01 2026-12-01 h2.npz
    python holdout.py <repo>/reports/flow_research/model_dev.json h1.npz h2.npz <repo>/reports/flow_research/results.json
"""
from __future__ import annotations

import json
import sys

import numpy as np

import flowlab as L

PER_DAY_RAW = 120.0
ATR_MIN = 40 / 1e4
KS, KT, HOLD = 3.0, 1.5, 24


def run(model: dict, path: str) -> tuple[dict, dict, dict]:
    D = L.load(path)
    M = L.design(D, model["names"])
    m = {k: np.array(model[k]) for k in ("lo", "hi", "mu", "sd", "w")}
    m["b"] = model["b"]
    p = L.predict(m, M)
    elig = D["atr"] >= ATR_MIN
    out = L.select_and_simulate(D, p, elig, per_day=PER_DAY_RAW, thr0=model["thr0"], ks=KS, kt=KT, hold_bars=HOLD)
    return D, out, L.summary(D, out)


def main() -> None:
    model = json.load(open(sys.argv[1]))
    res = {}
    pooled_R, pooled_day = [], []
    for name, path in (("H1_2025H2", sys.argv[2]), ("H2_2026SepNov", sys.argv[3])):
        D, out, s = run(model, path)
        res[name] = s
        pooled_R.append(out["R"])
        pooled_day.append(D["t"][out["idx"]] // L.DAYMS)
        # monthly breakdown
        mon = (D["t"][out["idx"]] // L.DAYMS * L.DAYMS)
        import time
        mk = np.array([time.strftime("%Y-%m", time.gmtime(x / 1000)) for x in mon])
        res[name]["months"] = {k: {"n": int((mk == k).sum()), "R": float(out["R"][mk == k].mean())} for k in sorted(set(mk.tolist()))}
        print(name, json.dumps({k: v for k, v in s.items()}, default=float), flush=True)
    R = np.concatenate(pooled_R)
    day = np.concatenate(pooled_day)
    lo, hi = L.day_cluster_ci(R, day)
    pooled = {"n": int(R.size), "R": float(R.mean()), "R_ci": [lo, hi], "win": float(np.mean(R > 0))}
    days_total = res["H1_2025H2"]["n"] / res["H1_2025H2"]["per_day"] + res["H2_2026SepNov"]["n"] / res["H2_2026SepNov"]["per_day"]
    pooled["per_day"] = R.size / days_total
    checks = {
        "pooled_mean_positive": pooled["R"] > 0,
        "pooled_ci_lower_positive": lo > 0,
        "each_holdout_positive": all(res[k]["R"] > 0 for k in ("H1_2025H2", "H2_2026SepNov")),
        "at_least_1000_trades": R.size >= 1000,
        "at_least_25_per_day": pooled["per_day"] >= 25,
    }
    res["pooled"] = pooled
    res["checks"] = checks
    res["verdict"] = "positive evidence" if all(checks.values()) else "no positive evidence"
    res["spec"] = {"per_day_raw": PER_DAY_RAW, "atr_min_bps": ATR_MIN * 1e4, "stop_atr": KS, "target_x_stop": KT,
                   "hold_bars": HOLD, "features": model["names"], "model_rows": model["n"], "thr0": model["thr0"]}
    json.dump(res, open(sys.argv[4], "w"), indent=1, default=float)
    print("POOLED", json.dumps(pooled), "\nCHECKS", checks, "\nVERDICT", res["verdict"])


if __name__ == "__main__":
    main()
