"""Usage: python tools/trend_study/universe.py W/universe.json; python tools/trend_study/fetch5m.py W/universe.json W/movers5m.pkl;
       python tools/trend_study/study.py W

Trend-following ("catch the move and ride it") on 5m, lookahead-free, with costs and a random-entry control.

Signal on the CLOSE of bar i, entry at the OPEN of bar i+1. Initial stop k*ATR14; chandelier trail
(highest high since entry - k*ATR) updated on bar closes and active from the next bar; a bar whose low
crosses the stop exits at min(open, stop) (gap-through); max hold 288 bars (24h) -> exit at close.
Cost 0.08% per side (taker 0.05% + 0.03% slippage).
"""
import sys, json, pickle, itertools, re
import numpy as np
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from qse.utils.timeutil import DAY_MS, parse_date

COST = 0.0008
MID = parse_date("2026-10-01")
rng = np.random.default_rng(7)


def atr14(h, l, c):
    tr = np.maximum(h[1:] - l[1:], np.maximum(abs(h[1:] - c[:-1]), abs(l[1:] - c[:-1])))
    tr = np.concatenate(([h[0] - l[0]], tr))
    a = np.empty_like(tr)
    a[:14] = np.nan
    a[13] = tr[:14].mean()
    for i in range(14, len(tr)):
        a[i] = a[i - 1] + (tr[i] - a[i - 1]) / 14
    return a


def roll_max_prev(x, n):  # max of x[i-n..i-1]
    from numpy.lib.stride_tricks import sliding_window_view
    out = np.full(len(x), np.nan)
    if len(x) > n:
        out[n:] = sliding_window_view(x[:-1], n).max(axis=1)[: len(x) - n]
    return out


def roll_min_prev(x, n):
    return -roll_max_prev(-x, n)


def roll_mean_prev(x, n):
    cs = np.concatenate(([0.0], np.cumsum(x)))
    out = np.full(len(x), np.nan)
    out[n:] = (cs[n:-1] - cs[: len(x) - n]) / n
    return out


def run_trade(o, h, l, c, i, d, k, a):
    """Entry at open[i+1]; returns (net R, gross move %, bars held)."""
    j0 = i + 1
    if j0 >= len(o):
        return None
    e = o[j0]
    dist = k * a
    stop = e - d * dist
    ext = e
    last = min(len(o) - 1, j0 + 287)
    for j in range(j0, last + 1):
        if d > 0 and l[j] <= stop:
            x = min(o[j], stop) if j > j0 else stop
            break
        if d < 0 and h[j] >= stop:
            x = max(o[j], stop) if j > j0 else stop
            break
        if d > 0:
            ext = max(ext, h[j]); stop = max(stop, ext - dist)
        else:
            ext = min(ext, l[j]); stop = min(stop, ext + dist)
    else:
        x = c[last]; j = last
    gross = (x - e) * d
    cost = COST * (e + x)
    return (gross - cost) / dist, (gross - cost) / e * 100, j - j0 + 1, gross / dist


def study(sets, label, configs, out):
    """sets: list of (klines, allowed-day-mask fn)."""
    prepared = []
    for a, allowed in sets:
        t, o, h, l, c, v = a[:, 0], a[:, 1], a[:, 2], a[:, 3], a[:, 4], a[:, 5]
        at = atr14(h, l, c)
        ret24 = np.full(len(c), np.nan)
        ret24[288:] = c[288:] / c[:-288] - 1
        ok = allowed(t) & np.isfinite(at) & np.isfinite(ret24) & (at >= 0.0005 * c) & (v > 0)
        prepared.append((t, o, h, l, c, v, at, ret24, ok, {}))
    for (N, k, vol, filt) in configs:
        res, rnd = [], []
        for (t, o, h, l, c, v, at, ret24, ok, cache) in prepared:
            if N not in cache:
                cache[N] = (roll_max_prev(h, N), roll_min_prev(l, N), roll_mean_prev(v, 48))
            hi, lo, vm = cache[N]
            up = (c > hi) & ok
            dn = (c < lo) & ok
            if vol:
                up &= v >= vol * vm
                dn &= v >= vol * vm
            if filt == "aligned":
                up &= ret24 >= 0.05
                dn &= ret24 <= -0.05
            sig = np.where(up, 1, np.where(dn, -1, 0))
            idx = np.nonzero(sig)[0]
            busy = -1
            n_here = 0
            for i in idx:
                if i <= busy:
                    continue
                r = run_trade(o, h, l, c, i, sig[i], k, at[i])
                if r is None:
                    continue
                res.append((t[i], *r))
                busy = i + r[2]
                n_here += 1
            # random-entry control: same count, same eligibility, same direction rule
            elig = np.nonzero(ok)[0]
            if n_here and elig.size:
                for i in rng.choice(elig, size=2 * n_here, replace=True):
                    if filt == "aligned":
                        if abs(ret24[i]) < 0.05:
                            continue
                        d = 1 if ret24[i] > 0 else -1
                    else:
                        d = 1 if rng.random() < 0.5 else -1
                    r = run_trade(o, h, l, c, i, d, k, at[i])
                    if r is not None:
                        rnd.append((t[i], *r))
        row = {"universe": label, "N": N, "k": k, "vol": vol, "filter": filt}
        for name, rows in (("rule", res), ("random", rnd)):
            if not rows:
                row[name] = {"n": 0}
                continue
            arr = np.array(rows)
            R, pct, held, G = arr[:, 1], arr[:, 2], arr[:, 3], arr[:, 4]
            b = rng.choice(R, size=(2000, R.size)).mean(1)
            h1, h2 = R[arr[:, 0] < MID], R[arr[:, 0] >= MID]
            wins, losses = R[R > 0].sum(), -R[R < 0].sum()
            row[name] = {"n": int(R.size), "avg_r": float(R.mean()), "ci": [float(np.percentile(b, 2.5)), float(np.percentile(b, 97.5))],
                         "avg_pct": float(pct.mean()), "win": float((R > 0).mean()), "pf": float(wins / losses) if losses else None,
                         "h1": float(h1.mean()) if h1.size else None, "h2": float(h2.mean()) if h2.size else None,
                         "avg_win_r": float(R[R > 0].mean()) if (R > 0).any() else None, "big_win_share": float((R >= 3).mean()),
                         "held_min": float(held.mean() * 5), "gross_r": float(G.mean()), "cost_r": float((G - R).mean())}
        out.append(row)
        rr, rd = row["rule"], row["random"]
        if rr["n"]:
            print(f"{label:7s} N={N:3d} k={k} vol={vol} {filt:8s} | rule n={rr['n']:5d} {rr['avg_r']:+.3f}R [{rr['ci'][0]:+.3f},{rr['ci'][1]:+.3f}] "
                  f"win {100*rr['win']:.0f}% PF {rr['pf']:.2f} H1 {rr['h1']:+.3f} H2 {rr['h2']:+.3f} ≥3R {100*rr['big_win_share']:.1f}% "
                  f"gross {rr['gross_r']:+.3f} cost {rr['cost_r']:.3f} hold {rr['held_min']:.0f}m | random n={rd.get('n',0)} {rd.get('avg_r', float('nan')):+.3f}R gross {rd.get('gross_r', float('nan')):+.3f}", flush=True)


def main():
    W = Path(sys.argv[1])  # work dir holding movers5m.pkl (from fetch5m.py)
    mv = pickle.load(open(W / "movers5m.pkl", "rb"))
    sets_m = []
    for s, a in mv["klines"].items():
        ds = np.array(sorted(parse_date(d) for d in mv["days"].get(s, [])))
        if ds.size == 0:
            continue
        def allowed(t, ds=ds):
            day = t - t % DAY_MS
            return np.isin(day, ds)
        sets_m.append((a, allowed))
    from qse.backtest.data_loader import ArchiveClient
    ac = ArchiveClient(str(ROOT / "data_cache"))
    rep = (ROOT / "reports/wf_v2/report.md").read_text()
    pool = [x.strip() for x in re.search(r"\*\*symbols \(pool\)\*\*: (.*)", rep).group(1).split(",")]
    start, end = parse_date("2026-08-01"), parse_date("2026-11-25") + DAY_MS
    sets_p = []
    for s in pool:
        a = ac.klines(s, "5m", start - 3 * DAY_MS, end)
        if a.size:
            sets_p.append((a[:, :7], lambda t, start=start, end=end: (t >= start) & (t < end)))
    configs = list(itertools.product((24, 48), (2.0, 3.0), (0, 2.0), ("none", "aligned")))
    out = []
    study(sets_p, "pool30", configs, out)
    study(sets_m, "movers", configs, out)
    json.dump(out, open(W / "results.json", "w"), indent=1)


if __name__ == "__main__":
    main()
