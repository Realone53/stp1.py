"""Combination study: order-flow model + chart-pattern detectors (pre-registered in
reports/combo_research/preregistration.md).

Variants (all costs as in tools/flow_research/sim.py; one open signal per coin):
  flow-style (market entry after the 5m close, stop 3 ATR, target 1.5x stop, 2 h; 0.5x reported too)
    V0 ridge            the live model form, refit on the training periods
    V1 ridge+pattern    + 6 pattern features (signed recent setups per family)
    V2 gbdt             boosted trees on the same 49 inputs
    V3 agreement        V0, only where a same-direction pattern setup fired on the coin in the last 15 min
  pattern-style (the detector's own limit entry, structural stop and liquidity targets, as replayed in records)
    V4 patterns         every published setup
    V5 meta             boosted trees predict each setup's net R from flow + pattern data; top ~40 per day
    V6 flow-filtered    setups whose direction agrees with V0 and |V0| is above V0's daily threshold

    python combo.py dev <panel dir: dev.npz h1.npz h2.npz> <work dir>
    python combo.py h0  <panel dir> <work dir> <h0 dir: h0.npz records.jsonl.gz>
"""
from __future__ import annotations

import gzip
import json
import os
import pickle
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
sys.path.insert(0, str(REPO / "tools" / "flow_research"))
sys.path.insert(0, str(HERE))
import exits as X  # noqa: E402
import flowlab as L  # noqa: E402
import gbdt as G  # noqa: E402

BAR = 5 * 60_000
DAYMS = L.DAYMS
PERIODS = {"h0": ("2025-01-01", "2025-07-01"), "h1": ("2025-07-01", "2026-01-01"),
           "dev": ("2026-03-01", "2026-09-01"), "h2": ("2026-09-01", "2026-12-01")}
RECORDS = {"h1": REPO / "reports/adaptive_research/y2025h2/records.jsonl.gz",
           "dev": REPO / "reports/adaptive_research/y2026/records.jsonl.gz",
           "h2": REPO / "reports/adaptive_research/y2026/records.jsonl.gz"}
FAMILIES = {"sweep": ["sweep_reclaim", "lq_sweep_mss", "failed_break", "liquidation_flush"],
            "zone": ["fvg_retest", "supply_demand"],
            "breakout": ["breakout_retest", "tr_break_retest", "flag_pennant", "compression_expansion", "htf_pullback"],
            "reversal": ["double_top_bottom", "head_shoulders"],
            "harmonic": ["harmonic_abcd", "harmonic_gartley", "harmonic_butterfly_crab", "harmonic_bat", "h15_prz"]}
STRATS = [s for v in FAMILIES.values() for s in v]
FAM_OF = {s: i for i, v in enumerate(FAMILIES.values()) for s in v}
COMP = ["regime", "structure", "delta", "oi", "depth", "entry", "cost", "target", "btc"]
REG = {"STRONG_UPTREND": 2, "WEAK_UPTREND": 1, "RANGE": 0, "WEAK_DOWNTREND": -1, "STRONG_DOWNTREND": -2}
VOL = {"NORMAL_VOL": 0, "LOW_VOL": 1, "HIGH_VOL": 2, "COMPRESSION": 3, "EXPANSION": 4}
PF_NAMES = [f"pat_{f}" for f in FAMILIES] + ["pat_net"]
FLOW_NAMES = L.SETS["all"]
EXITS = [(3.0, 1.5, 24), (3.0, 0.5, 24)]        # primary first
PER_DAY_FLOW = 160.0                            # raw candidates/day (live setting)
PER_DAY_META = 40.0                             # raw pattern setups/day for V5 (fixed before any result)
ATR_MIN = 40 / 1e4
FLOW_GB = G.GBDTParams(n_trees=200, depth=4, learning_rate=0.05, min_leaf=2000, l2=100.0, subsample=0.3, seed=7)
META_GB = G.GBDTParams(n_trees=200, depth=4, learning_rate=0.05, min_leaf=300, l2=100.0, subsample=0.7, seed=7)


def say(msg: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} {msg}", flush=True)


def day_ms(s: str) -> int:
    return int(np.datetime64(s, "ms").astype(np.int64))


# ----------------------------------------------------------------------------------------------- data
def load_records(path: Path, a: int, b: int) -> dict[str, np.ndarray]:
    cols: dict[str, list] = {k: [] for k in ("sym", "t", "dir", "strat", "fam", "score", "cost_r", "tp1", "stop_atr",
                                             "n_tp", "regime", "vol", "published", "filled", "r", "exit_t")}
    comp = []
    with gzip.open(path, "rt") as f:
        for ln in f:
            for r in json.loads(ln)["records"]:
                if not (a <= r["t"] < b) or r["strategy"] not in FAM_OF:
                    continue
                cols["sym"].append(r["symbol"]); cols["t"].append(r["t"]); cols["dir"].append(r["dir"])
                cols["strat"].append(STRATS.index(r["strategy"])); cols["fam"].append(FAM_OF[r["strategy"]])
                cols["score"].append(r["score"]); cols["cost_r"].append(r["cost_r"]); cols["tp1"].append(r["tp1_net_r"])
                cols["stop_atr"].append(r["stop_atr"]); cols["n_tp"].append(r["n_tp"])
                cols["regime"].append(REG.get(r["regime"], 0)); cols["vol"].append(VOL.get(r["vol"], 0))
                cols["published"].append(bool(r["published"])); cols["filled"].append(bool(r["filled"]))
                cols["r"].append(float(r["r"] or 0.0))
                cols["exit_t"].append(int(r["exit_t"]) if r["exit_t"] is not None else int(r["t"]))
                comp.append([float(r["comp"].get(k, np.nan)) for k in COMP])
    R = {k: np.array(v) for k, v in cols.items()}
    R["t"] = R["t"].astype(np.int64); R["exit_t"] = R["exit_t"].astype(np.int64)
    R["comp"] = np.array(comp, np.float64).reshape(-1, len(COMP))
    o = np.argsort(R["t"], kind="stable")
    return {k: v[o] for k, v in R.items()}


def _keys(sym: np.ndarray, t: np.ndarray, ids: dict[str, int]) -> np.ndarray:
    return np.array([ids[s] for s in sym], np.int64) * 10 ** 13 + t.astype(np.int64)


def link(D: dict, R: dict) -> tuple[np.ndarray, np.ndarray]:
    """Pattern features per panel row and, per record, the panel row of its detection bar (-1 if none).
    A record detected at bar close tc affects the rows whose bar closes at tc, tc+5m, tc+10m (15 minutes)."""
    ids = {s: i for i, s in enumerate(np.unique(np.concatenate([D["sym"], R["sym"]])))}
    kD = _keys(D["sym"], D["t"] + BAR, ids)
    order = np.argsort(kD, kind="stable"); ks = kD[order]
    kR = _keys(R["sym"], R["t"], ids)
    PF = np.zeros((D["t"].size, len(PF_NAMES)))
    row_of = np.full(R["t"].size, -1, np.int64)
    for j in range(3):
        q = kR + j * BAR
        pos = np.clip(np.searchsorted(ks, q), 0, ks.size - 1)
        hit = ks[pos] == q
        rows = order[pos[hit]]
        np.add.at(PF, (rows, R["fam"][hit]), R["dir"][hit])
        np.add.at(PF, (rows, np.full(rows.size, len(PF_NAMES) - 1)), R["dir"][hit])
        if j == 0:
            row_of[hit] = rows
    PF[:, :-1] = np.sign(PF[:, :-1])
    PF[:, -1] = np.clip(PF[:, -1], -3, 3)
    return PF, row_of


def load_period(name: str, panel_dir: str, rec_path: Path | None = None) -> dict:
    a, b = (day_ms(x) for x in PERIODS[name])
    D = L.load(f"{panel_dir}/{name}.npz")
    k = (D["t"] >= a) & (D["t"] < b)
    D = {kk: v[k] for kk, v in D.items()}
    R = load_records(rec_path or RECORDS[name], a, b)
    PF, row_of = link(D, R)
    say(f"{name}: {D['t'].size} panel rows, {R['t'].size} pattern setups "
        f"({int(R['published'].sum())} published), {int((row_of >= 0).sum())} linked to a panel row")
    return {"name": name, "D": D, "R": R, "PF": PF, "row_of": row_of, "M": L.design(D, FLOW_NAMES),
            "y": L.target(D, "f12"), "elig": D["atr"] >= ATR_MIN, "ndays": len(np.unique(D["t"] // DAYMS))}


# ----------------------------------------------------------------------------------------------- models
def ridge_fit(M: np.ndarray, y: np.ndarray, clip_cols: int, lam: float = 50.0) -> dict:
    """flowlab.fit, but only the first clip_cols columns are winsorised (pattern indicators are sparse)."""
    ok = np.isfinite(y)
    A, yy = M[ok], y[ok]
    lo, hi = np.full(A.shape[1], -np.inf), np.full(A.shape[1], np.inf)
    lo[:clip_cols] = np.nanpercentile(A[:, :clip_cols], 0.5, axis=0)
    hi[:clip_cols] = np.nanpercentile(A[:, :clip_cols], 99.5, axis=0)
    A = np.clip(A, lo, hi)
    mu, sd = np.nanmean(A, axis=0), np.nanstd(A, axis=0) + 1e-12
    Z = np.nan_to_num((A - mu) / sd)
    w = np.linalg.solve(Z.T @ Z + lam * np.eye(Z.shape[1]), Z.T @ (yy - yy.mean()))
    return {"lo": lo, "hi": hi, "mu": mu, "sd": sd, "w": w, "b": float(yy.mean())}


def ridge_predict(m: dict, M: np.ndarray) -> np.ndarray:
    return np.nan_to_num((np.clip(M, m["lo"], m["hi"]) - m["mu"]) / m["sd"]) @ m["w"] + m["b"]


def thr0_from(pred: np.ndarray, elig: np.ndarray, ndays: int, per_day: float, absolute: bool = True) -> float:
    x = np.abs(pred[elig]) if absolute else pred[elig]
    x = x[np.isfinite(x)]
    q = min(max(1 - per_day * ndays / max(x.size, 1), 0.0), 1.0)
    return float(np.quantile(x, q))


def daily_threshold(t: np.ndarray, score: np.ndarray, elig: np.ndarray, per_day: float, thr0: float) -> np.ndarray:
    """Causal: the threshold for day d is the (1 - per_day/eligible_per_day) quantile of the scores of the eligible
    rows of days d-7..d-1 (thr0 before 2 days / 1000 rows of history). Returns the threshold per row."""
    day = t // DAYMS
    thr = {}
    for d in np.unique(day):
        win = elig & (day >= d - 7) & (day < d)
        nd = len(np.unique(day[win]))
        thr[int(d)] = thr0 if (win.sum() < 1000 or nd < 2) else \
            float(np.quantile(score[win], min(max(1 - per_day * nd / win.sum(), 0.0), 1.0)))
    return np.array([thr[int(d)] for d in day])


def meta_design(P: dict, pred_v0: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Per published, linked record: flow inputs (raw and times direction), V0 times direction, pattern context,
    detector plan fields. Returns (X, record index)."""
    R, k = P["R"], P["row_of"]
    idx = np.flatnonzero(R["published"] & (k >= 0))
    rows, d = k[idx], R["dir"][idx].astype(np.float64)
    M = P["M"][rows]
    fam = np.zeros((idx.size, len(FAMILIES))); fam[np.arange(idx.size), R["fam"][idx]] = 1
    cols = [M, M * d[:, None], (pred_v0[rows] * d)[:, None], P["PF"][rows] * d[:, None],
            np.c_[d, R["score"][idx], R["cost_r"][idx], R["tp1"][idx], R["stop_atr"][idx], R["n_tp"][idx]],
            R["comp"][idx], np.c_[R["regime"][idx] * d, R["regime"][idx], R["vol"][idx], R["strat"][idx]], fam,
            P["D"]["hour"][rows][:, None].astype(np.float64)]
    return np.hstack(cols).astype(np.float64), idx


# ----------------------------------------------------------------------------------------------- trading
def simulate(P: dict, rows: np.ndarray, dirs: np.ndarray, cache: dict) -> None:
    """Fill cache[(row, dir)] = [result per exit] for rows not yet simulated."""
    need = [(int(r), int(d)) for r, d in zip(rows, dirs) if (int(r), int(d)) not in cache]
    if not need:
        return
    D = P["D"]
    by: dict[str, list] = {}
    for j, (r, d) in enumerate(need):
        by.setdefault(str(D["sym"][r]), []).append((int(D["t"][r] + BAR), d, float(D["atr"][r]), j, EXITS))
    with ProcessPoolExecutor(4) as ex:
        for out in ex.map(X.sim_rows, list(by.items()), chunksize=2):
            for j, res in out:
                cache[need[j]] = res
    say(f"  simulated {len(need)} new entries ({len(cache)} cached)")


def pick_flow(P: dict, rows: np.ndarray, dirs: np.ndarray, cache: dict, e: int):
    """Time order, one open signal per coin, with exit e's exit times."""
    D = P["D"]
    busy: dict[str, int] = {}
    taken = []
    for j in np.argsort(D["t"][rows], kind="stable"):
        r, d = int(rows[j]), int(dirs[j])
        res = cache.get((r, d))
        if res is None:
            continue
        s, t0 = str(D["sym"][r]), int(D["t"][r] + BAR)
        if busy.get(s, 0) > t0:
            continue
        busy[s] = t0 + res[e][3] * 60_000
        taken.append((t0, res[e][1], res[e][2]))
    return taken


def pick_patterns(P: dict, idx: np.ndarray, prio: np.ndarray | None = None):
    """Published setups in time order (ties: higher priority first), one open setup per coin until its exit."""
    R = P["R"]
    key = (R["t"][idx], -prio) if prio is not None else (R["t"][idx],)
    order = np.lexsort(key[::-1])
    busy: dict[str, int] = {}
    taken = []
    for j in order:
        i = idx[j]
        s, t0 = str(R["sym"][i]), int(R["t"][i])
        if busy.get(s, 0) > t0:
            continue
        busy[s] = int(R["exit_t"][i])
        taken.append((t0, float(R["r"][i]) if R["filled"][i] else None, "filled" if R["filled"][i] else "unfilled"))
    return taken


def summary(taken: list, ndays: int) -> dict:
    sig = len(taken)
    tr = [(t, r, w) for t, r, w in taken if r is not None]
    if not tr:
        return {"signals_per_day": sig / ndays, "trades": 0}
    t = np.array([x[0] for x in tr]); R = np.array([x[1] for x in tr]); why = np.array([x[2] for x in tr])
    lo, hi = L.day_cluster_ci(R, t // DAYMS)
    out = {"signals_per_day": sig / ndays, "trades": int(R.size), "trades_per_day": R.size / ndays,
           "win": float(np.mean(R > 0)), "avg_r": float(R.mean()), "ci": [lo, hi], "r_per_day": float(R.sum() / ndays)}
    for w in ("stop", "target", "time"):
        if (why == w).any():
            out[w] = float(np.mean(why == w))
    out["_t"], out["_r"] = t.tolist(), R.tolist()
    return out


def evaluate(train: list[dict], test: dict, cache: dict, live_model: dict | None = None) -> dict:
    """Fit every model on `train`, trade `test`. Returns metrics per variant (and exit for flow-style ones)."""
    nd_tr = sum(p["ndays"] for p in train)
    Mtr = np.vstack([p["M"] for p in train]); ytr = np.concatenate([p["y"] for p in train])
    PFtr = np.vstack([p["PF"] for p in train]); Etr = np.concatenate([p["elig"] for p in train])
    MPtr = np.hstack([Mtr, PFtr])
    T = test
    MPte = np.hstack([T["M"], T["PF"]])
    res: dict[str, dict] = {}
    preds: dict[str, np.ndarray] = {}
    thr0s: dict[str, float] = {}

    say(" V0 ridge"); m0 = ridge_fit(Mtr, ytr, Mtr.shape[1])
    preds["V0"], thr0s["V0"] = ridge_predict(m0, T["M"]), thr0_from(ridge_predict(m0, Mtr), Etr, nd_tr, PER_DAY_FLOW)
    say(" V1 ridge+pattern"); m1 = ridge_fit(MPtr, ytr, Mtr.shape[1])
    preds["V1"], thr0s["V1"] = ridge_predict(m1, MPte), thr0_from(ridge_predict(m1, MPtr), Etr, nd_tr, PER_DAY_FLOW)
    say(" V2 gbdt"); m2 = G.fit(MPtr, ytr, FLOW_GB, say)
    preds["V2"], thr0s["V2"] = G.predict(m2, MPte), thr0_from(G.predict(m2, MPtr), Etr, nd_tr, PER_DAY_FLOW)
    if live_model is not None:
        preds["V0live"] = L.predict(live_model, T["M"])
        thr0s["V0live"] = 0.1697                       # stp5m.flow_thr0(160)
    t = T["D"]["t"]
    v0_thr = daily_threshold(t, np.abs(preds["V0"]), T["elig"], PER_DAY_FLOW, thr0s["V0"])
    for v in [k for k in ("V0", "V1", "V2", "V0live") if k in preds]:
        p = preds[v]
        thr = v0_thr if v == "V0" else daily_threshold(t, np.abs(p), T["elig"], PER_DAY_FLOW, thr0s[v])
        rows = np.flatnonzero(T["elig"] & (np.abs(p) >= thr) & np.isfinite(p))
        dirs = np.sign(p[rows]).astype(int)
        simulate(T, rows, dirs, cache)
        for e, ex in enumerate(EXITS):
            res[f"{v}|{ex[1]}"] = summary(pick_flow(T, rows, dirs, cache, e), T["ndays"])
    # V3: V0 where a same-direction pattern fired on the coin in the last 15 minutes
    agree_tr = np.sign(PFtr[:, -1]) == np.sign(ridge_predict(m0, Mtr))
    agree = (np.sign(T["PF"][:, -1]) == np.sign(preds["V0"])) & (T["PF"][:, -1] != 0)
    th0 = thr0_from(ridge_predict(m0, Mtr), Etr & agree_tr & (PFtr[:, -1] != 0), nd_tr, PER_DAY_FLOW)
    el3 = T["elig"] & agree
    thr = daily_threshold(t, np.abs(preds["V0"]), el3, PER_DAY_FLOW, th0)
    rows = np.flatnonzero(el3 & (np.abs(preds["V0"]) >= thr))
    dirs = np.sign(preds["V0"][rows]).astype(int)
    simulate(T, rows, dirs, cache)
    for e, ex in enumerate(EXITS):
        res[f"V3|{ex[1]}"] = summary(pick_flow(T, rows, dirs, cache, e), T["ndays"])
    # pattern-style
    R = T["R"]
    pub = np.flatnonzero(R["published"])
    res["V4"] = summary(pick_patterns(T, pub), T["ndays"])
    say(" V5 meta-labelled patterns")
    Xtr_parts, ytr_parts, ttr_parts = [], [], []
    for p in train:
        pv0 = ridge_predict(m0, p["M"])
        Xp, ip = meta_design(p, pv0)
        Xtr_parts.append(Xp); ytr_parts.append(np.clip(p["R"]["r"][ip], -2, 4))
    Xm, ym = np.vstack(Xtr_parts), np.concatenate(ytr_parts)
    mm = G.fit(Xm, ym, META_GB, say)
    Xte, ite = meta_design(T, preds["V0"])
    pm = G.predict(mm, Xte)
    th0m = thr0_from(G.predict(mm, Xm), np.ones(ym.size, bool), nd_tr, PER_DAY_META, absolute=False)
    thr = daily_threshold(R["t"][ite], pm, np.ones(ite.size, bool), PER_DAY_META, th0m)
    sel = pm >= thr
    res["V5"] = summary(pick_patterns(T, ite[sel], pm[sel]), T["ndays"])
    res["V5_info_pred_gt0"] = summary(pick_patterns(T, ite[pm > 0], pm[pm > 0]), T["ndays"])
    # V6: patterns whose direction agrees with V0 and |V0| >= V0's daily threshold at the detection bar
    k = T["row_of"]
    ok = R["published"] & (k >= 0)
    kk = np.where(ok, k, 0)
    keep = ok & (np.sign(preds["V0"][kk]) == R["dir"]) & (np.abs(preds["V0"][kk]) >= v0_thr[kk])
    res["V6"] = summary(pick_patterns(T, np.flatnonzero(keep)), T["ndays"])
    return res


def strip(res: dict) -> dict:
    return {k: {kk: vv for kk, vv in v.items() if not kk.startswith("_")} for k, v in res.items()}


def show(name: str, res: dict) -> None:
    for k, v in res.items():
        if v.get("trades"):
            print(f"  {name:4s} {k:18s} signals/day {v['signals_per_day']:5.1f}  trades {v['trades']:6d}  "
                  f"avgR {v['avg_r']:+.4f} [{v['ci'][0]:+.3f},{v['ci'][1]:+.3f}]  win {v['win']:.1%}  "
                  f"R/day {v['r_per_day']:+.2f}", flush=True)


def main() -> None:
    mode, panel_dir, work = sys.argv[1], sys.argv[2], Path(sys.argv[3])
    work.mkdir(parents=True, exist_ok=True)
    if mode == "dev":
        Ps = {n: load_period(n, panel_dir) for n in ("dev", "h1", "h2")}
        out = {}
        for test in ("dev", "h1", "h2"):
            say(f"fold: test {test}, train on the other two")
            cpath = work / f"simcache_{test}.pkl"
            cache = pickle.load(open(cpath, "rb")) if cpath.exists() else {}
            res = evaluate([Ps[n] for n in Ps if n != test], Ps[test], cache)
            pickle.dump(cache, open(cpath, "wb"))
            show(test, res)
            out[test] = res
            pickle.dump(out, open(work / "dev_full.pkl", "wb"))
        json.dump({k: strip(v) for k, v in out.items()}, open(work / "dev_results.json", "w"), indent=1)
    elif mode == "h0":
        h0_dir = sys.argv[4]
        Ps = {n: load_period(n, panel_dir) for n in ("dev", "h1", "h2")}
        H0 = load_period("h0", h0_dir, Path(h0_dir) / "records.jsonl.gz")
        live = json.load(open(REPO / "reports/flow_research/model_dev.json"))
        lm = {k: np.array(live[k]) for k in ("lo", "hi", "mu", "sd", "w")}; lm["b"] = live["b"]
        cpath = work / "simcache_h0.pkl"
        cache = pickle.load(open(cpath, "rb")) if cpath.exists() else {}
        res = evaluate(list(Ps.values()), H0, cache, live_model=lm)
        pickle.dump(cache, open(cpath, "wb"))
        pickle.dump(res, open(work / "h0_full.pkl", "wb"))
        show("h0", res)
        json.dump(strip(res), open(work / "h0_results.json", "w"), indent=1)


if __name__ == "__main__":
    main()
