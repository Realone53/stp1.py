"""Re-entry after a stop: does blocking a coin for a while after its stop change the result? (2026-12-08)

Asked after a live night where the engine shorted the same pumping coins again right after each stop.
Dev (walk-forward refits, 2026-03..08) first, then the holdout (model_dev; the holdout was already seen once, so
it is a check, not a fresh test). Result: no variant is better in both periods; see report.md.

Usage (panels built by panel.py with METRICS_DELAY_MIN=10; candidate simulations are cached in the work dir):
    python cooldown.py dev <dir with dev.npz>
    python cooldown.py ho  <dir with h1.npz and h2.npz>
"""
import sys, json, pickle, os
from pathlib import Path
import numpy as np
import flowlab as L, sim

BAR = 5 * 60_000
REPO = Path(__file__).resolve().parents[2]
HO = sys.argv[2] if len(sys.argv) > 2 else "."
OUT = os.getcwd()


def candidates(D, pred, per_day=160.0, thr0=0.1697):
    t = D["t"]; day = t // L.DAYMS; ap = np.abs(pred); elig = D["atr"] >= 40 / 1e4
    thr = {}
    for d in np.unique(day):
        win = elig & (day >= d - 7) & (day < d); nd = len(np.unique(day[win]))
        thr[int(d)] = thr0 if (win.sum() < 1000 or nd < 2) else float(np.quantile(ap[win], min(max(1 - per_day * nd / win.sum(), 0), 1)))
    th = np.array([thr[int(d)] for d in day])
    cand = np.flatnonzero(elig & (ap >= th) & np.isfinite(pred))
    res = sim.simulate(D["sym"][cand], t[cand] + BAR, np.sign(pred[cand]), D["atr"][cand], [(3.0, 1.5, 24)], 4)
    return cand, res


def pick(D, pred, cand, res, cool_h=0.0, same_dir=True, max_per_day=0):
    t = D["t"]; sym = D["sym"]
    busy, cool, nday = {}, {}, {}
    taken = []
    for j in np.argsort(t[cand], kind="stable"):
        r = res[j]
        if r is None:
            continue
        i = cand[j]; s = str(sym[i]); d = int(np.sign(pred[i])); t0 = int(t[i] + BAR)
        if busy.get(s, 0) > t0:
            continue
        key = (s, d) if same_dir else s
        if cool.get(key, 0) > t0:
            continue
        dk = (s, t0 // L.DAYMS)
        if max_per_day and nday.get(dk, 0) >= max_per_day:
            continue
        bps, R, why, mins, mfe, mae = r[0]
        exit_t = t0 + mins * 60_000
        busy[s] = exit_t
        if why == "stop" and cool_h > 0:
            cool[key] = exit_t + int(cool_h * 3_600_000)
        nday[dk] = nday.get(dk, 0) + 1
        taken.append((i, R))
    idx = np.array([x[0] for x in taken], int); R = np.array([x[1] for x in taken])
    return idx, R


def show(name, D, idx, R, ndays):
    day = D["t"][idx] // L.DAYMS
    lo, hi = L.day_cluster_ci(R, day)
    h = len(R) // 2
    print(f"  {name:28s} n/day {len(R)/ndays:5.1f}  R {R.mean():+.4f} [{lo:+.3f},{hi:+.3f}]  win {np.mean(R>0):.1%}  halves {R[:h].mean():+.3f}/{R[h:].mean():+.3f}", flush=True)


VARIANTS = [("base (live rule)", dict()),
            ("cool 1h same dir", dict(cool_h=1)), ("cool 2h same dir", dict(cool_h=2)),
            ("cool 4h same dir", dict(cool_h=4)), ("cool 8h same dir", dict(cool_h=8)),
            ("cool 24h same dir", dict(cool_h=24)), ("cool 4h any dir", dict(cool_h=4, same_dir=False)),
            ("max 1/coin/day", dict(max_per_day=1)), ("max 2/coin/day", dict(max_per_day=2)),
            ("max 3/coin/day", dict(max_per_day=3))]


def run(tag, D, pred):
    cache = f"{OUT}/{tag}.pkl"
    if os.path.exists(cache):
        cand, res = pickle.load(open(cache, "rb"))
    else:
        cand, res = candidates(D, pred)
        pickle.dump((cand, res), open(cache, "wb"))
    ndays = len(np.unique(D["t"] // L.DAYMS))
    print(tag, flush=True)
    for name, kw in VARIANTS:
        idx, R = pick(D, pred, cand, res, **kw)
        show(name, D, idx, R, ndays)


if __name__ == "__main__":
    which = sys.argv[1]
    if which == "dev":
        D = L.load(f"{HO}/dev.npz"); t = D["t"]; month = (t - 1772323200000) // (30 * L.DAYMS)
        y = L.target(D, "f12"); M = L.design(D, L.SETS["all"]); pred = np.full(t.size, np.nan)
        for mi in np.unique(month)[2:]:
            tr = month < mi; te = month == mi
            m = L.fit(M[tr], y[tr]); pred[te] = L.predict(m, M[te])
        ok = np.isfinite(pred)
        D = {k: v[ok] for k, v in D.items()}; pred = pred[ok]
        run("dev", D, pred)
    else:
        model = json.load(open(REPO / "reports" / "flow_research" / "model_dev.json"))
        mm = {k: np.array(model[k]) for k in ("lo", "hi", "mu", "sd", "w")}; mm["b"] = model["b"]
        for h in ("h1", "h2"):
            D = L.load(f"{HO}/{h}.npz"); pred = L.predict(mm, L.design(D, model["names"]))
            run(h, D, pred)
