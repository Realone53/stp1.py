"""Re-run of the holdout on panels rebuilt after the log(0) fix in panel.py (2026-12-07).

The model (model_dev.json), the rules and the cost model are unchanged; only the holdout features are now computed
correctly. This is a correction AFTER the holdout was seen, so it is reported next to the pre-registered result,
not instead of it (reports/flow_research/report.md).

Usage (from the work directory with the rebuilt panels):
    METRICS_DELAY_MIN=10 python panel.py <repo>/reports/adaptive_research/y2025h2/universe.json 2025-07-01 2026-01-01 h1.npz
    METRICS_DELAY_MIN=10 python panel.py <repo>/reports/adaptive_research/y2026/universe.json 2026-09-01 2026-12-01 h2.npz
    python rerun_fixed.py <repo>/reports/flow_research/model_dev.json h1.npz h2.npz <repo>/reports/flow_research/results_fixed.json
"""
from __future__ import annotations

import json
import sys
import time

import numpy as np

import flowlab as L
import holdout as H
import sim

COSTS = ("TAKER", "MAKER", "SLIP_MKT", "SLIP_STOP", "HALF_SPREAD")


def one(model: dict, paths: dict[str, str], per_day: float, gross: bool = False) -> dict:
    saved = {k: getattr(sim, k) for k in COSTS}
    if gross:
        for k in COSTS:
            setattr(sim, k, 0.0)
    H.PER_DAY_RAW = per_day
    res: dict = {}
    Rs, days = [], []
    try:
        for name, path in paths.items():
            D, out, s = H.run(model, path)
            mon = D["t"][out["idx"]] // L.DAYMS * L.DAYMS
            mk = np.array([time.strftime("%Y-%m", time.gmtime(x / 1000)) for x in mon])
            s["months"] = {k: {"n": int((mk == k).sum()), "R": float(out["R"][mk == k].mean())}
                           for k in sorted(set(mk.tolist()))}
            res[name] = s
            Rs.append(out["R"])
            days.append(D["t"][out["idx"]] // L.DAYMS)
            print(per_day, "gross" if gross else "net", name, json.dumps({k: s[k] for k in ("n", "per_day", "win", "R", "R_ci")},
                                                                         default=float), flush=True)
    finally:
        for k, v in saved.items():
            setattr(sim, k, v)
    R, day = np.concatenate(Rs), np.concatenate(days)
    lo, hi = L.day_cluster_ci(R, day)
    n_days = sum(res[k]["n"] / res[k]["per_day"] for k in paths)
    res["pooled"] = {"n": int(R.size), "R": float(R.mean()), "R_ci": [lo, hi], "win": float(np.mean(R > 0)),
                     "per_day": R.size / n_days}
    res["checks"] = {
        "pooled_mean_positive": res["pooled"]["R"] > 0,
        "pooled_ci_lower_positive": lo > 0,
        "each_holdout_positive": all(res[k]["R"] > 0 for k in paths),
        "at_least_1000_trades": R.size >= 1000,
        "at_least_25_per_day": res["pooled"]["per_day"] >= 25,
    }
    if gross:
        res["verdict"] = "gross only: costs set to 0, not a tradable result"
    else:
        res["verdict"] = "positive evidence" if all(res["checks"].values()) else "no positive evidence"
    return res


def main() -> None:
    model = json.load(open(sys.argv[1]))
    paths = {"H1_2025H2": sys.argv[2], "H2_2026SepNov": sys.argv[3]}
    out = {
        "note": ("holdout panels rebuilt after the log(0) fix in panel.py; model and rules unchanged; this is a "
                 "post-hoc correction, the pre-registered result is results.json"),
        "rate120_net": one(model, paths, 120.0),
        "rate160_net": one(model, paths, 160.0),
        "rate120_gross": one(model, paths, 120.0, gross=True),
        "rate160_gross": one(model, paths, 160.0, gross=True),
    }
    json.dump(out, open(sys.argv[4], "w"), indent=1, default=float)
    for k in ("rate120_net", "rate160_net", "rate120_gross", "rate160_gross"):
        print(k, json.dumps(out[k]["pooled"], default=float), out[k]["verdict"])


if __name__ == "__main__":
    main()
