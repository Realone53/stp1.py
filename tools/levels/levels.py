"""Entry at levels (pre-registered in reports/levels_research/preregistration.md).

The live flow signals (model_dev.json, causal daily threshold at 160 raw candidates/day, ATR >= 40 bp) are kept;
only the entry and the exit change. For a SHORT (LONG mirrored; P = the price when the signal is sent, the first
1m open after the 5m close; A = ATR in price):
  M      market entry at P, stop 3 A, target 1.5 x stop, time exit 120 min           (the live default)
  M05    as M with target 0.5 x stop                                                 (the user's current setting)
  A1     limit at P + 1 A, valid 60 min, then stop 3 A from the level, target 1.5 x, 120 min after the fill
  L1     limit at the nearest 5m swing high of the last 24 h that lies 0.3..3 A above P, then as A1
  L2     limit at the 24 h high when it lies 0.3..3 A above P, then as A1
  *_05   the same with target 0.5 x stop
  L1s    limit at the L1 level, stop 1 A beyond the level, target = P, 120 min after the fill
  L2s    limit at the L2 level, stop 1 A beyond the level, target = P, 120 min after the fill
No level in range -> no signal for that variant. One open order or position per coin per variant.

Limit fill: a 1m high (low for a long) trades 1 bp through the level, or a minute opens beyond it (filled at that
open); maker fee, no slippage. Stops, targets, funding and fees otherwise as tools/flow_research/sim.py. A stop in
the fill minute counts; a target only from the next minute (conservative).

    python levels.py run    <name> <panel.npz> <work dir>     # name: dev | h1 | h2 | h0 | y24
    python levels.py select <work dir>                        # selection rule on dev, h1, h2, h0
    python levels.py final  <work dir>                        # decision rule on y24 (run once)
    python levels.py describe <name> <panel.npz> <work dir>   # descriptive: adverse move, adverse selection
"""
from __future__ import annotations

import json
import pickle
import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "tools" / "flow_research"))
import flowlab as L  # noqa: E402
import sim  # noqa: E402

BAR, MIN1, HOUR, DAY = 300_000, 60_000, 3_600_000, 86_400_000
VALID_MIN, HOLD_MIN = 60, 120
LEVEL_MIN_ATR, LEVEL_MAX_ATR = 0.3, 3.0
PER_DAY, THR0, ATR_MIN = 160.0, 0.1697, 40 / 1e4
BASE = ["M", "M05"]
CANDIDATES = ["A1", "A1_05", "L1", "L1_05", "L2", "L2_05", "L1s", "L2s"]
VARIANTS = BASE + CANDIDATES
SEEN = ["dev", "h1", "h2", "h0"]
MIN_SIGNALS_PER_DAY, MIN_TRADES_PER_DAY = 20.0, 10.0
P_BETTER, MIN_TRADES_FINAL = 0.90, 1000


def candidates(D: dict) -> tuple[np.ndarray, np.ndarray]:
    """The live selection: |prediction| above the causal daily threshold (quantile over days d-7..d-1)."""
    mj = json.load(open(REPO / "reports/flow_research/model_dev.json"))
    m = {k: np.array(mj[k]) for k in ("lo", "hi", "mu", "sd", "w")}
    m["b"] = mj["b"]
    pred = L.predict(m, L.design(D, mj["names"]))
    day, ap = D["t"] // DAY, np.abs(pred)
    elig = (D["atr"] >= ATR_MIN) & np.isfinite(pred)
    thr = {}
    for d in np.unique(day):
        win = elig & (day >= d - 7) & (day < d)
        nd, n = len(np.unique(day[win])), int(win.sum())
        thr[int(d)] = THR0 if (n < 1000 or nd < 2) else \
            float(np.quantile(ap[win], min(max(1 - PER_DAY * nd / n, 0.0), 1.0)))
    th = np.array([thr[int(d)] for d in day])
    cand = np.flatnonzero(elig & (ap >= th))
    return cand, np.sign(pred[cand]).astype(int)


def pivot_flags(h5: np.ndarray, l5: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """5m swing highs / lows with 2 bars on each side (known at the close of the second bar after)."""
    ph = np.zeros(h5.size, bool)
    pl = np.zeros(l5.size, bool)
    if h5.size >= 5:
        c = slice(2, -2)
        ph[c] = (h5[c] > h5[1:-3]) & (h5[c] > h5[:-4]) & (h5[c] >= h5[3:-1]) & (h5[c] >= h5[4:])
        pl[c] = (l5[c] < l5[1:-3]) & (l5[c] < l5[:-4]) & (l5[c] <= l5[3:-1]) & (l5[c] <= l5[4:])
    return ph, pl


def levels_for(h5, l5, t5, ph, pl, t_close, d, ref, a):
    """(L1, L2) from the 5m bars of the 24 h before t_close (all closed at or before t_close)."""
    j1 = int(np.searchsorted(t5, t_close))               # bars with open < t_close
    j0 = int(np.searchsorted(t5, t_close - DAY))
    if j1 - j0 < 12:
        return None, None
    lo_b, hi_b = LEVEL_MIN_ATR * a, LEVEL_MAX_ATR * a
    sel = slice(j0 + 2, max(j0 + 2, j1 - 2))             # pivots whose two right-hand bars are closed
    if d < 0:
        dist = h5[sel][ph[sel]] - ref
        ok = (dist >= lo_b) & (dist <= hi_b)
        l1 = float(ref + dist[ok].min()) if ok.any() else None
        top = float(h5[j0:j1].max())
        l2 = top if lo_b <= top - ref <= hi_b else None
    else:
        dist = ref - l5[sel][pl[sel]]
        ok = (dist >= lo_b) & (dist <= hi_b)
        l1 = float(ref - dist[ok].min()) if ok.any() else None
        bot = float(l5[j0:j1].min())
        l2 = bot if lo_b <= ref - bot <= hi_b else None
    return l1, l2


def sim_limit(o, h, l, c, t, k0, d, lvl, stop, tgt, fmap):
    """Limit order at lvl from minute k0 for VALID_MIN minutes.
    Returns (net R, exit reason, fill time, exit time) or None when it is not filled."""
    th = sim.THROUGH
    kf, e = None, None
    for k in range(k0, min(k0 + VALID_MIN, o.size)):
        if d < 0:
            if o[k] >= lvl:
                kf, e = k, float(o[k]); break
            if h[k] >= lvl * (1 + th):
                kf, e = k, lvl; break
        else:
            if o[k] <= lvl:
                kf, e = k, float(o[k]); break
            if l[k] <= lvl * (1 - th):
                kf, e = k, lvl; break
    if kf is None:
        return None
    if (d < 0 and o[kf] >= stop) or (d > 0 and o[kf] <= stop):
        stop = e - d * abs(lvl - stop)                   # opened beyond the stop: keep the planned distance
    D = abs(e - stop)
    end = min(kf + HOLD_MIN, o.size)
    exit_p, why, kx = None, "time", end - 1
    if (d < 0 and h[kf] >= stop) or (d > 0 and l[kf] <= stop):
        exit_p, why, kx = stop * (1 - d * sim.SLIP_STOP), "stop", kf
    else:
        for k in range(kf + 1, end):
            if d < 0:
                if h[k] >= stop:
                    exit_p, why, kx = max(stop, o[k]) * (1 + sim.SLIP_STOP), "stop", k; break
                if l[k] <= tgt * (1 - th):
                    exit_p, why, kx = min(tgt, o[k]), "target", k; break
            else:
                if l[k] <= stop:
                    exit_p, why, kx = min(stop, o[k]) * (1 - sim.SLIP_STOP), "stop", k; break
                if h[k] >= tgt * (1 + th):
                    exit_p, why, kx = max(tgt, o[k]), "target", k; break
    if exit_p is None:
        exit_p = c[kx] * (1 - d * (sim.SLIP_MKT + sim.HALF_SPREAD))
    fee = e * sim.MAKER + exit_p * (sim.MAKER if why == "target" else sim.TAKER)
    fund = 0.0
    for ft, rate in fmap:
        if t[kf] < ft <= t[kx] + MIN1:
            fund -= d * rate * e
    pnl = d * (exit_p - e) - fee + fund
    risk = D + e * sim.MAKER + (e - d * D) * sim.TAKER + e * sim.SLIP_STOP
    return float(pnl / risk), why, int(t[kf]), int(t[kx]) + MIN1


def run_symbol(args):
    sym, rows = args                                     # rows: (j, t_close, d, atr as a fraction of price)
    store = sim.S.ArchiveStore(sim.CACHE)
    ts = np.array([r[1] for r in rows], np.int64)
    m1 = store.klines(sym, "1m", int(ts.min()) - DAY - HOUR, int(ts.max()) + 4 * HOUR)
    fu = store.funding(sym, int(ts.min()) - DAY, int(ts.max()) + DAY)
    fmap = list(zip(fu[0].tolist(), fu[1].tolist()))
    o, h, l, c, t = m1.o, m1.h, m1.l, m1.c, m1.t
    if t.size == 0:
        return [(j, None) for j, *_ in rows]
    g = t // BAR
    starts = np.flatnonzero(np.r_[True, g[1:] != g[:-1]])
    t5 = g[starts] * BAR
    h5, l5 = np.maximum.reduceat(h, starts), np.minimum.reduceat(l, starts)
    ph, pl = pivot_flags(h5, l5)
    out = []
    for j, t_close, d, atr in rows:
        k0 = int(np.searchsorted(t, t_close))
        if k0 >= t.size or t[k0] != t_close:
            out.append((j, None)); continue              # no 1m bar right after the signal (as sim.py)
        P = float(o[k0]); A = atr * P
        l1, l2 = levels_for(h5, l5, t5, ph, pl, t_close, d, P, A)
        r: dict = {}
        for kt, nm in ((1.5, "M"), (0.5, "M05")):
            x = sim.sim_one(o, h, l, c, t, k0, d, P, 3 * A, kt, HOLD_MIN, fmap)
            r[nm] = (float(x[1]), x[2], int(t[k0]), int(t[k0]) + x[3] * MIN1, float(-x[5] * 3))   # + MAE in ATR
        for nm, lvl in (("A1", P - d * A), ("L1", l1), ("L2", l2)):
            for kt, suf in ((1.5, ""), (0.5, "_05")):
                r[nm + suf] = "nolevel" if lvl is None else \
                    sim_limit(o, h, l, c, t, k0, d, lvl, lvl - d * 3 * A, lvl + d * kt * 3 * A, fmap)
        for nm, lvl in (("L1s", l1), ("L2s", l2)):
            r[nm] = "nolevel" if lvl is None else sim_limit(o, h, l, c, t, k0, d, lvl, lvl - d * A, P, fmap)
        r["_lv"] = (l1, l2, P, A)
        out.append((j, r))
    return out


def simulate(D: dict, cand: np.ndarray, dirs: np.ndarray, workers: int = 4) -> list:
    by: dict[str, list] = {}
    for j, (i, d) in enumerate(zip(cand, dirs)):
        by.setdefault(str(D["sym"][i]), []).append((j, int(D["t"][i] + BAR), int(d), float(D["atr"][i])))
    res: list = [None] * cand.size
    with ProcessPoolExecutor(workers) as ex:
        for out in ex.map(run_symbol, list(by.items()), chunksize=2):
            for j, r in out:
                res[j] = r
    return res


def pick(D: dict, cand: np.ndarray, res: list, v: str):
    """Time order; one open order or position per coin. Returns (signals sent, [(t_signal, R, reason)])."""
    t = D["t"]
    busy: dict[str, int] = {}
    sent, trades = 0, []
    for j in np.argsort(t[cand], kind="stable"):
        r = res[j]
        if r is None or r[v] == "nolevel":
            continue
        i = cand[j]
        s, t0 = str(D["sym"][i]), int(t[i] + BAR)
        if busy.get(s, 0) > t0:
            continue
        sent += 1
        x = r[v]
        if x is None:                                    # not filled: the order is cancelled after VALID_MIN
            busy[s] = t0 + VALID_MIN * MIN1
            continue
        busy[s] = x[3]
        trades.append((t0, x[0], x[1]))
    return sent, trades


def summary(sent: int, trades: list, ndays: int) -> dict:
    out = {"days": ndays, "signals_per_day": sent / ndays, "trades": len(trades),
           "trades_per_day": len(trades) / ndays, "fill_rate": len(trades) / max(sent, 1)}
    if trades:
        tt = np.array([x[0] for x in trades], np.int64)
        R = np.array([x[1] for x in trades])
        why = np.array([x[2] for x in trades])
        lo, hi = L.day_cluster_ci(R, tt // DAY)
        out.update({"win": float(np.mean(R > 0)), "avg_r": float(R.mean()), "ci": [lo, hi],
                    "r_per_day": float(R.sum() / ndays), "stop": float(np.mean(why == "stop")),
                    "target": float(np.mean(why == "target")), "time": float(np.mean(why == "time")),
                    "_t": tt, "_r": R})
    return out


def p_better(a: dict, b: dict, n_boot: int = 4000, seed: int = 7) -> float:
    """Share of day-bootstrap resamples in which variant a's mean R beats variant b's (same resampled days)."""
    da, db = a["_t"] // DAY, b["_t"] // DAY
    days = np.union1d(da, db)
    ia, ib = np.searchsorted(days, da), np.searchsorted(days, db)
    sa, ca = np.bincount(ia, a["_r"], days.size), np.bincount(ia, None, days.size)
    sb, cb = np.bincount(ib, b["_r"], days.size), np.bincount(ib, None, days.size)
    rng = np.random.default_rng(seed)
    k = rng.integers(0, days.size, size=(n_boot, days.size))
    ma = sa[k].sum(1) / np.maximum(ca[k].sum(1), 1)
    mb = sb[k].sum(1) / np.maximum(cb[k].sum(1), 1)
    return float(np.mean(ma > mb))


def fmt(name: str, v: str, o: dict) -> str:
    if not o["trades"]:
        return f"{name:4s} {v:6s} signals/day {o['signals_per_day']:5.1f}  no fills"
    return (f"{name:4s} {v:6s} signals/day {o['signals_per_day']:5.1f}  fills/day {o['trades_per_day']:5.1f} "
            f"(fill {o['fill_rate']:4.0%})  avgR {o['avg_r']:+.4f} [{o['ci'][0]:+.3f},{o['ci'][1]:+.3f}]  "
            f"win {o['win']:5.1%}  R/day {o['r_per_day']:+6.2f}  stop/target/time "
            f"{o['stop']:.0%}/{o['target']:.0%}/{o['time']:.0%}")


def public(o: dict) -> dict:
    return {k: x for k, x in o.items() if not k.startswith("_")}


def cmd_run(name: str, path: str, work: Path) -> None:
    work.mkdir(parents=True, exist_ok=True)
    D = L.load(path)
    cache = work / f"sim_{name}.pkl"
    if cache.exists():
        cand, dirs, res = pickle.load(open(cache, "rb"))
    else:
        cand, dirs = candidates(D)
        res = simulate(D, cand, dirs)
        pickle.dump((cand, dirs, res), open(cache, "wb"))
    ndays = len(np.unique(D["t"] // DAY))
    out = {v: summary(*pick(D, cand, res, v), ndays) for v in VARIANTS}
    for v in VARIANTS:
        print(fmt(name, v, out[v]), flush=True)
    pickle.dump(out, open(work / f"summary_{name}.pkl", "wb"))
    json.dump({"days": ndays, "candidates": int(cand.size), "variants": {v: public(o) for v, o in out.items()}},
              open(work / f"results_{name}.json", "w"), indent=1)


def cmd_select(work: Path) -> None:
    S = {p: pickle.load(open(work / f"summary_{p}.pkl", "rb")) for p in SEEN}
    nd = sum(S[p]["M"]["days"] for p in SEEN)
    rows, ok = {}, []
    for v in CANDIDATES:
        beats = {p: bool(S[p][v]["trades"] and S[p][v]["avg_r"] > max(S[p]["M"]["avg_r"], S[p]["M05"]["avg_r"]))
                 for p in SEEN}
        sig = sum(S[p][v]["signals_per_day"] * S[p][v]["days"] for p in SEEN) / nd
        fills = sum(S[p][v]["trades"] for p in SEEN) / nd
        parts = [S[p][v]["_r"] for p in SEEN if S[p][v]["trades"]]
        pooled = float(np.concatenate(parts).mean()) if parts else float("nan")
        qualifies = all(beats.values()) and sig >= MIN_SIGNALS_PER_DAY and fills >= MIN_TRADES_PER_DAY
        rows[v] = {"beats_both_baselines": beats, "signals_per_day": sig, "trades_per_day": fills,
                   "pooled_avg_r": pooled, "qualifies": qualifies}
        if qualifies:
            ok.append((pooled, v))
    chosen = max(ok)[1] if ok else None
    json.dump({"rule": "beats max(M, M05) mean R in each of dev, h1, h2, h0; >= 20 signals/day and >= 10 fills/day "
                       "pooled; best pooled mean R", "variants": rows, "chosen": chosen},
              open(work / "selection.json", "w"), indent=1)
    for v, x in rows.items():
        print(f"{v:6s} beats {sum(x['beats_both_baselines'].values())}/4  signals/day {x['signals_per_day']:5.1f}  "
              f"fills/day {x['trades_per_day']:5.1f}  pooled avgR {x['pooled_avg_r']:+.4f}  "
              f"{'QUALIFIES' if x['qualifies'] else ''}")
    print("chosen:", chosen)


def cmd_describe(name: str, path: str, work: Path) -> None:
    """Descriptive only (no decision): how far price runs against a market entry, and the market-entry result on
    the signals where a level order would and would not have filled (adverse selection)."""
    D = L.load(path)
    cand, dirs, res = pickle.load(open(work / f"sim_{name}.pkl", "rb"))
    ok = [j for j in range(cand.size) if res[j] is not None]
    mae = np.array([res[j]["M"][4] for j in ok])
    out = {"mae_atr_quantiles": {q: float(np.quantile(mae, q)) for q in (0.25, 0.5, 0.75, 0.9)},
           "share_mae_ge": {k: float(np.mean(mae >= k)) for k in (0.3, 0.5, 1.0, 2.0, 3.0)}}
    for v in ("A1", "L1", "L2"):
        has = [j for j in ok if res[j][v] != "nolevel"]
        fill = [j for j in has if res[j][v] is not None]
        nofill = [j for j in has if res[j][v] is None]
        out[v] = {"has_level": len(has) / max(len(ok), 1),
                  "market_r_if_filled": float(np.mean([res[j]["M"][0] for j in fill])) if fill else None,
                  "market_r_if_not_filled": float(np.mean([res[j]["M"][0] for j in nofill])) if nofill else None,
                  "fill_share": len(fill) / max(len(has), 1)}
    json.dump(out, open(work / f"describe_{name}.json", "w"), indent=1)
    print(name, json.dumps(out))


def cmd_final(work: Path) -> None:
    sel = json.load(open(work / "selection.json"))
    S = pickle.load(open(work / "summary_y24.pkl", "rb"))
    out = {"chosen": sel["chosen"], "baselines": {v: public(S[v]) for v in BASE}}
    v = sel["chosen"]
    if v is not None:
        o = S[v]
        pb = {b: p_better(o, S[b]) for b in BASE}
        profit = bool(o["trades"] >= MIN_TRADES_FINAL and o["avg_r"] > 0 and o["ci"][0] > 0)
        better = all(p >= P_BETTER for p in pb.values())
        out.update({"variant": public(o), "p_better": pb, "profit_evidence": profit, "better_than_market": better,
                    "adopt": better})
    out["descriptive_all"] = {k: public(S[k]) for k in VARIANTS}
    json.dump(out, open(work / "final.json", "w"), indent=1)
    print(json.dumps({k: x for k, x in out.items() if k != "descriptive_all"}, indent=1))


def main() -> None:
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "run":
        cmd_run(sys.argv[2], sys.argv[3], Path(sys.argv[4]))
    elif cmd == "select":
        cmd_select(Path(sys.argv[2]))
    elif cmd == "describe":
        cmd_describe(sys.argv[2], sys.argv[3], Path(sys.argv[4]))
    elif cmd == "final":
        cmd_final(Path(sys.argv[2]))
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
