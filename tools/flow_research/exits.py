"""Exit study (2026-12-08): closer targets, a tighter stop, a shorter hold, a target in front of the 24 h VWAP.

Asked after the first live night: "the targets are too far, many trades end at the 2 h time exit; take profit
closer / in front of the market". Same signals (model_dev, causal threshold, rate 160, ATR >= 40 bp, one open
signal per coin), only the exit changes. Costs as in sim.py (a target is a maker limit, everything else taker).

Decision rule, written before the run: a variant replaces the live exit only if its mean net R is higher than the
live exit's in the dev walk-forward AND in both holdout periods. The holdout was already seen once, so even then it is
a candidate for a forward test, not proven.

Usage (panels from panel.py with METRICS_DELAY_MIN=10; simulations are cached in the work directory):
    python exits.py dev <dir with dev.npz>
    python exits.py ho  <dir with h1.npz and h2.npz>
"""
from __future__ import annotations

import json
import os
import pickle
import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np

import flowlab as L
import sim

BAR = 5 * 60_000
REPO = Path(__file__).resolve().parents[2]

# (name, stop in ATR, target in x stop or "vwap", hold in 5m bars); the first one is the live exit
VARIANTS = [
    ("live: stop 3 ATR, target 1.5x, 2 h", 3.0, 1.5, 24),
    ("stop 3, target 1.0x", 3.0, 1.0, 24),
    ("stop 3, target 0.75x", 3.0, 0.75, 24),
    ("stop 3, target 0.5x", 3.0, 0.5, 24),
    ("stop 3, target 0.33x", 3.0, 0.33, 24),
    ("stop 3, target 0.25x", 3.0, 0.25, 24),
    ("stop 2, target 1.0x", 2.0, 1.0, 24),
    ("stop 2, target 0.75x", 2.0, 0.75, 24),
    ("stop 2, target 0.5x", 2.0, 0.5, 24),
    ("stop 3, target 0.5x, 1 h", 3.0, 0.5, 12),
    ("stop 3, target in front of VWAP", 3.0, "vwap", 24),
]


def vwap_kt(D: dict, i: np.ndarray, d: np.ndarray, ks: float) -> np.ndarray:
    """Target in front of the 24 h VWAP (0.1 ATR before it) when the VWAP lies in the trade's direction between
    0.2x and 1.5x the stop distance; otherwise 0.5x the stop. In units of the stop distance."""
    atr, vwapd = D["atr"][i], D["vwapd"][i]                 # vwapd = (close / vwap - 1) / atr
    dist_atr = -d * vwapd                                     # >0 when the VWAP is ahead of the trade
    kt = (dist_atr - 0.1) / ks
    ok = np.isfinite(kt) & (kt >= 0.2) & (kt <= 1.5)
    return np.where(ok, kt, 0.5)


def sim_rows(args):
    sym, rows = args                                          # rows: (t_close, d, atr, idx, [(ks, kt, hb), ...])
    store = sim.S.ArchiveStore(sim.CACHE)
    ts = np.array([r[0] for r in rows], np.int64)
    m1 = store.klines(sym, "1m", int(ts.min()) - sim.S.HOUR, int(ts.max()) + 3 * sim.S.HOUR)
    fu = store.funding(sym, int(ts.min()) - sim.S.DAY, int(ts.max()) + sim.S.DAY)
    fmap = list(zip(fu[0].tolist(), fu[1].tolist()))
    out = []
    for t_close, d, atr, idx, params in rows:
        k0 = int(np.searchsorted(m1.t, t_close))
        if k0 >= len(m1) or m1.t[k0] != t_close:
            out.append((idx, None))
            continue
        e = m1.o[k0]
        out.append((idx, [sim.sim_one(m1.o, m1.h, m1.l, m1.c, m1.t, k0, d, e, ks * atr * e, kt, hb * 5, fmap)
                          for ks, kt, hb in params]))
    return out


def candidates(D: dict, pred: np.ndarray, per_day: float = 160.0, thr0: float = 0.1697):
    t = D["t"]; day = t // L.DAYMS; ap = np.abs(pred); elig = D["atr"] >= 40 / 1e4
    thr = {}
    for dd in np.unique(day):
        win = elig & (day >= dd - 7) & (day < dd); nd = len(np.unique(day[win]))
        thr[int(dd)] = thr0 if (win.sum() < 1000 or nd < 2) else \
            float(np.quantile(ap[win], min(max(1 - per_day * nd / win.sum(), 0), 1)))
    th = np.array([thr[int(dd)] for dd in day])
    cand = np.flatnonzero(elig & (ap >= th) & np.isfinite(pred))
    d = np.sign(pred[cand]).astype(int)
    kts = {k: (vwap_kt(D, cand, d, ks) if kt == "vwap" else np.full(cand.size, kt))
           for k, (_, ks, kt, _) in enumerate(VARIANTS)}
    by: dict[str, list] = {}
    for j, i in enumerate(cand):
        params = [(ks, float(kts[k][j]), hb) for k, (_, ks, _, hb) in enumerate(VARIANTS)]
        by.setdefault(str(D["sym"][i]), []).append((int(t[i] + BAR), int(d[j]), float(D["atr"][i]), j, params))
    res = [None] * cand.size
    with ProcessPoolExecutor(4) as ex:
        for out in ex.map(sim_rows, list(by.items()), chunksize=2):
            for j, r in out:
                res[j] = r
    return cand, res


def pick(D: dict, cand: np.ndarray, res: list, v: int):
    """One open signal per coin, with the exit times of variant v."""
    t = D["t"]; busy: dict[str, int] = {}; taken = []
    for j in np.argsort(t[cand], kind="stable"):
        if res[j] is None:
            continue
        i = cand[j]; s = str(D["sym"][i]); t0 = int(t[i] + BAR)
        if busy.get(s, 0) > t0:
            continue
        bps, R, why, mins, mfe, mae = res[j][v]
        busy[s] = t0 + mins * 60_000
        taken.append((i, R, why))
    return (np.array([x[0] for x in taken], int), np.array([x[1] for x in taken]), np.array([x[2] for x in taken]))


def run(tag: str, D: dict, pred: np.ndarray) -> dict:
    cache = Path(os.getcwd()) / f"exits_{tag}.pkl"
    if cache.exists():
        cand, res = pickle.load(open(cache, "rb"))
    else:
        cand, res = candidates(D, pred)
        pickle.dump((cand, res), open(cache, "wb"))
    ndays = len(np.unique(D["t"] // L.DAYMS))
    out = {}
    print(tag, flush=True)
    for v, (name, *_r) in enumerate(VARIANTS):
        idx, R, why = pick(D, cand, res, v)
        lo, hi = L.day_cluster_ci(R, D["t"][idx] // L.DAYMS)
        out[name] = {"n_per_day": len(R) / ndays, "R": float(R.mean()), "ci": [lo, hi], "win": float(np.mean(R > 0)),
                     "target": float(np.mean(why == "target")), "stop": float(np.mean(why == "stop")),
                     "time": float(np.mean(why == "time"))}
        o = out[name]
        print(f"  {name:36s} n/day {o['n_per_day']:5.1f}  R {o['R']:+.4f} [{lo:+.3f},{hi:+.3f}]  win {o['win']:.1%}  "
              f"target/stop/time {o['target']:.0%}/{o['stop']:.0%}/{o['time']:.0%}", flush=True)
    # paired: the live exit's trades, each one closed with variant v instead (removes the selection noise)
    t = D["t"]; busy: dict[str, int] = {}; rows = []
    for j in np.argsort(t[cand], kind="stable"):
        if res[j] is None:
            continue
        i = cand[j]; s = str(D["sym"][i]); t0 = int(t[i] + BAR)
        if busy.get(s, 0) > t0:
            continue
        busy[s] = t0 + res[j][0][3] * 60_000
        rows.append((t[i] // L.DAYMS, [r[1] for r in res[j]]))
    day = np.array([r[0] for r in rows]); RR = np.array([r[1] for r in rows])
    for v, (name, *_r) in enumerate(VARIANTS[1:], 1):
        d = RR[:, v] - RR[:, 0]; lo, hi = L.day_cluster_ci(d, day)
        out[name]["paired_vs_live"] = {"diff": float(d.mean()), "ci": [lo, hi], "n": int(d.size)}
        print(f"  same trades, {name:32s} minus live {d.mean():+.4f} [{lo:+.4f},{hi:+.4f}]", flush=True)
    return out


def main() -> None:
    which, src = sys.argv[1], sys.argv[2]
    results = {}
    if which == "dev":
        D = L.load(f"{src}/dev.npz"); t = D["t"]; month = (t - 1772323200000) // (30 * L.DAYMS)
        y = L.target(D, "f12"); M = L.design(D, L.SETS["all"]); pred = np.full(t.size, np.nan)
        for mi in np.unique(month)[2:]:
            tr = month < mi; te = month == mi
            m = L.fit(M[tr], y[tr]); pred[te] = L.predict(m, M[te])
        ok = np.isfinite(pred)
        results["dev"] = run("dev", {k: v[ok] for k, v in D.items()}, pred[ok])
    else:
        model = json.load(open(REPO / "reports" / "flow_research" / "model_dev.json"))
        mm = {k: np.array(model[k]) for k in ("lo", "hi", "mu", "sd", "w")}; mm["b"] = model["b"]
        for h in ("h1", "h2"):
            D = L.load(f"{src}/{h}.npz")
            results[h] = run(h, D, L.predict(mm, L.design(D, model["names"])))
    json.dump(results, open(Path(os.getcwd()) / f"exits_{which}.json", "w"), indent=1)


if __name__ == "__main__":
    main()
