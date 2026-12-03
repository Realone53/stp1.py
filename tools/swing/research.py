"""Higher-timeframe (1h / 4h) signal research, lookahead-free, with costs and a random-entry control.

Signals are evaluated on the CLOSE of a 1h or 4h bar; entry at the next bar's open (market). Exits are
simulated on 1h bars: a bar that touches both the stop and a target counts as the stop first; a target
needs a 2 bps trade-through. Costs: entry 0.08% (taker + slippage), target exits 0.02% (maker), stop /
time exits 0.08%, funding approximated as 0.01% per 8h paid by longs (received by shorts).

usage: python tools/swing/research.py H1_PICKLE START END OUT_JSON [config-name ...]

The live rule (qse/swing/core.py) is the config "PB_short_only"; tests/test_swing.py checks that both
implementations produce identical signals and stops.
"""
from __future__ import annotations

import json
import pickle
import sys
from concurrent.futures import ProcessPoolExecutor

import numpy as np
import pandas as pd

H = 3_600_000
DAY = 86_400_000
C_MKT, C_LMT, FUND_8H = 0.0008, 0.0002, 0.0001

# ---------------------------------------------------------------------------- indicators


def ind(df: pd.DataFrame) -> pd.DataFrame:
    c, h, l = df.c, df.h, df.l
    tr = pd.concat([h - l, (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1).max(axis=1)
    df["atr"] = tr.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    for n in (20, 50, 200):
        df[f"ema{n}"] = c.ewm(span=n, adjust=False, min_periods=n).mean()
    for n in (20, 55):
        df[f"hh{n}"] = h.rolling(n).max().shift()
        df[f"ll{n}"] = l.rolling(n).min().shift()
    df["sma20"] = c.rolling(20).mean()
    df["sd20"] = c.rolling(20).std()
    d = c.diff()
    up, dn = d.clip(lower=0), (-d).clip(lower=0)
    rs = up.ewm(alpha=1 / 14, adjust=False).mean() / dn.ewm(alpha=1 / 14, adjust=False).mean()
    df["rsi"] = 100 - 100 / (1 + rs)
    pdm = (h.diff()).where((h.diff() > -l.diff()) & (h.diff() > 0), 0.0)
    ndm = (-l.diff()).where((-l.diff() > h.diff()) & (-l.diff() > 0), 0.0)
    atr_ = tr.ewm(alpha=1 / 14, adjust=False).mean()
    pdi = 100 * pdm.ewm(alpha=1 / 14, adjust=False).mean() / atr_
    ndi = 100 * ndm.ewm(alpha=1 / 14, adjust=False).mean() / atr_
    dx = 100 * (pdi - ndi).abs() / (pdi + ndi).replace(0, np.nan)
    df["adx"] = dx.ewm(alpha=1 / 14, adjust=False).mean()
    # previous UTC day's high / low (known at any time of the current day)
    day = (df.t // DAY) * DAY
    dd = df.groupby(day).agg(dh=("h", "max"), dl=("l", "min"))
    prev = dd.shift()
    df["pdh"] = day.map(prev.dh)
    df["pdl"] = day.map(prev.dl)
    return df


def to_frame(a: np.ndarray) -> pd.DataFrame:
    return pd.DataFrame({"t": a[:, 0].astype(np.int64), "o": a[:, 1], "h": a[:, 2], "l": a[:, 3], "c": a[:, 4], "v": a[:, 5]})


def resample4h(df1: pd.DataFrame) -> pd.DataFrame:
    g = (df1.t // (4 * H)) * (4 * H)
    agg = df1.groupby(g).agg(o=("o", "first"), h=("h", "max"), l=("l", "min"), c=("c", "last"), v=("v", "sum"), n=("t", "size"))
    agg = agg[agg.n == 4].drop(columns="n")
    agg.index.name = "t"
    return agg.reset_index()


# ---------------------------------------------------------------------------- trade simulation


COST_MULT = [1.0]


def simulate(o, h, l, c, j0, d, stop, targets, trail_atr, be_after_tp1, max_bars):
    C_MKT, C_LMT = 0.0008 * COST_MULT[0], 0.0002 * COST_MULT[0]
    """targets: list of (price, fraction). Returns dict or None. Prices on 1h bars from index j0 (entry at o[j0])."""
    n = len(o)
    if j0 >= n:
        return None
    e = o[j0]
    risk = (e - stop) * d
    if not (risk > 0):
        return None
    for p, _ in targets:
        if (p - e) * d <= 0:
            return None
    rem, pnl, tp_hit = 1.0, -C_MKT * e, 0
    ext = e
    last = min(n - 1, j0 + max_bars - 1)
    j = j0
    closed = False
    for j in range(j0, last + 1):
        lo, hi = l[j], h[j]
        # stop first (conservative)
        if (d > 0 and lo <= stop) or (d < 0 and hi >= stop):
            px = stop if j == j0 else (min(o[j], stop) if d > 0 else max(o[j], stop))
            pnl += rem * ((px - e) * d - C_MKT * px)
            rem = 0.0
            closed = True
            break
        k = tp_hit
        while k < len(targets):
            p, f = targets[k]
            through = p * (1 + 0.0002 * d)
            if (d > 0 and hi >= through) or (d < 0 and lo <= through):
                q = min(f, rem) if k < len(targets) - 1 else rem
                pnl += q * ((p - e) * d - C_LMT * p)
                rem -= q
                k += 1
            else:
                break
        if k > tp_hit:
            tp_hit = k
            if be_after_tp1 and rem > 0:
                stop = e + d * 2 * C_MKT * e
        if rem <= 1e-9:
            closed = True
            break
        if trail_atr:
            ext = max(ext, hi) if d > 0 else min(ext, lo)
            ts = ext - d * trail_atr
            if (ts - stop) * d > 0:
                stop = ts
    if not closed:
        px = c[last]
        pnl += rem * ((px - e) * d - C_MKT * px)
        j = last
    hours = j - j0 + 1
    pnl -= d * FUND_8H * e * hours / 8.0
    return {"r": pnl / risk, "tp": tp_hit, "bars": hours, "risk_pct": risk / e * 100, "fund_r": -d * FUND_8H * e * hours / 8.0 / risk}


# ---------------------------------------------------------------------------- strategies
# each returns arrays (dir[i], stop[i], targets builder) for every bar i of the signal timeframe


def signals(cfg: dict, df: pd.DataFrame):
    fam = cfg["family"]
    c, h, l, o = df.c.values, df.h.values, df.l.values, df.o.values
    atr = df.atr.values
    e20, e50, e200 = df.ema20.values, df.ema50.values, df.ema200.values
    up_tr = (e50 > e200) & (c > e200)
    dn_tr = (e50 < e200) & (c < e200)
    n = len(c)
    dirn = np.zeros(n, dtype=int)
    stop = np.full(n, np.nan)
    if fam == "breakout":
        N = cfg["N"]
        hh, ll = df[f"hh{N}"].values, df[f"ll{N}"].values
        lg = (c > hh) & up_tr
        sh = (c < ll) & dn_tr
        dirn[lg], dirn[sh] = 1, -1
        stop = c - dirn * cfg["stop_atr"] * atr
    elif fam == "pullback":
        lo3 = pd.Series(l).rolling(3).min().values
        hi3 = pd.Series(h).rolling(3).max().values
        if cfg["trigger"] == "always":  # control: in the trend at every bar (one position at a time)
            lg, sh = up_tr.copy(), dn_tr.copy()
        elif cfg["trigger"] == "ema20":
            lg = up_tr & (l <= e20) & (c > e20) & (c > o)
            sh = dn_tr & (h >= e20) & (c < e20) & (c < o)
        else:  # rsi dip and turn
            r = df.rsi.values
            rp = np.concatenate(([np.nan], r[:-1]))
            lo_, hi_ = cfg.get("rsi_lo", 40), cfg.get("rsi_hi", 60)
            lg = up_tr & (rp < lo_) & (r >= lo_)
            sh = dn_tr & (rp > hi_) & (r <= hi_)
        dirn[lg], dirn[sh] = 1, -1
        st = np.where(dirn > 0, lo3 - 0.5 * atr, hi3 + 0.5 * atr)
        dist = np.clip((c - st) * dirn, 0.8 * atr, 3.0 * atr)
        stop = c - dirn * dist
    elif fam == "meanrev":
        sma, sd, adx = df.sma20.values, df.sd20.values, df.adx.values
        lb, ub = sma - 2 * sd, sma + 2 * sd
        lbp, ubp = np.concatenate(([np.nan], lb[:-1])), np.concatenate(([np.nan], ub[:-1]))
        cp = np.concatenate(([np.nan], c[:-1]))
        lg = (adx < 20) & (cp < lbp) & (c > lb)
        sh = (adx < 20) & (cp > ubp) & (c < ub)
        dirn[lg], dirn[sh] = 1, -1
        lo2 = pd.Series(l).rolling(2).min().values
        hi2 = pd.Series(h).rolling(2).max().values
        stop = np.where(dirn > 0, lo2 - 0.5 * atr, hi2 + 0.5 * atr)
    elif fam == "sweep":
        pdh, pdl = df.pdh.values, df.pdl.values
        lg = (l < pdl) & (c > pdl)
        sh = (h > pdh) & (c < pdh)
        if cfg.get("trend"):
            lg &= up_tr
            sh &= dn_tr
        dirn[lg], dirn[sh] = 1, -1
        stop = np.where(dirn > 0, l - 0.3 * atr, h + 0.3 * atr)
    ok = (dirn != 0) & np.isfinite(stop) & np.isfinite(atr) & (atr > 0)
    dirn[~ok] = 0
    return dirn, stop


def targets_for(cfg, df, i, d, e, stop):
    R = (e - stop) * d
    ex = cfg["exit"]
    if ex == "trail":
        return [], cfg["trail_atr"] * df.atr.values[i], False
    if ex == "tp1trail":  # bank part at TP1, stop to break-even, trail the rest
        return [(e + d * cfg["tp1_r"] * R, cfg.get("tp1_frac", 0.5)), (e + d * 50 * R, 1.0)], cfg["trail_atr"] * df.atr.values[i], True
    if ex == "fixed":
        return [(e + d * cfg["tp_r"] * R, 1.0)], 0.0, False
    if ex == "tp2":
        return [(e + d * cfg["tp1_r"] * R, 0.5), (e + d * cfg["tp2_r"] * R, 0.5)], 0.0, True
    if ex == "band":  # mean reversion: mid band then opposite band
        sma, sd = df.sma20.values[i], df.sd20.values[i]
        t1, t2 = sma, sma + d * 2 * sd
        if (t1 - e) * d < cfg.get("min_tp1_r", 0.8) * R:
            return None, 0.0, False
        return ([(t1, 1.0)] if cfg.get("single") else [(t1, 0.5), (t2, 0.5)]), 0.0, True
    if ex == "pday":  # sweep: opposite side of the previous day
        t2 = df.pdh.values[i] if d > 0 else df.pdl.values[i]
        t1 = e + d * 1.0 * R
        if (t2 - e) * d < 1.5 * R:
            return None, 0.0, False
        return [(t1, 0.5), (t2, 0.5)], 0.0, True
    raise ValueError(ex)


CONFIGS: dict[str, dict] = {}
for tf in ("1h", "4h"):
    hold = 72 if tf == "1h" else 240
    for N in (20, 55):
        CONFIGS[f"breakout{N}_{tf}_trail"] = dict(family="breakout", tf=tf, N=N, stop_atr=2.0, exit="trail", trail_atr=3.0, hold=hold * 2)
        CONFIGS[f"breakout{N}_{tf}_tp1trail"] = dict(family="breakout", tf=tf, N=N, stop_atr=2.0, exit="tp1trail", tp1_r=1.0, trail_atr=3.0, hold=hold * 2)
        CONFIGS[f"breakout{N}_{tf}_tp2"] = dict(family="breakout", tf=tf, N=N, stop_atr=2.0, exit="tp2", tp1_r=1.0, tp2_r=3.0, hold=hold)
    for trig in ("ema20", "rsi"):
        CONFIGS[f"pullback_{trig}_{tf}_fixed"] = dict(family="pullback", tf=tf, trigger=trig, exit="fixed", tp_r=1.5, hold=hold)
        CONFIGS[f"pullback_{trig}_{tf}_tp2"] = dict(family="pullback", tf=tf, trigger=trig, exit="tp2", tp1_r=1.0, tp2_r=2.5, hold=hold)
    CONFIGS[f"meanrev_{tf}_mid"] = dict(family="meanrev", tf=tf, exit="band", single=True, hold=hold // 2)
    CONFIGS[f"meanrev_{tf}_band"] = dict(family="meanrev", tf=tf, exit="band", hold=hold // 2)
    CONFIGS[f"sweep_{tf}_pday"] = dict(family="sweep", tf=tf, exit="pday", hold=hold)
    CONFIGS[f"sweep_trend_{tf}_pday"] = dict(family="sweep", tf=tf, exit="pday", trend=True, hold=hold)


_B = dict(family="pullback", tf="4h", trigger="rsi", exit="tp2", tp1_r=1.0, tp2_r=2.5, hold=240)
SENS = {
    "PB_base": {},
    "PB_rsi35_65": {"rsi_lo": 35, "rsi_hi": 65},
    "PB_rsi45_55": {"rsi_lo": 45, "rsi_hi": 55},
    "PB_tp2_2.0R": {"tp2_r": 2.0},
    "PB_tp2_3.0R": {"tp2_r": 3.0},
    "PB_tp1_0.8R": {"tp1_r": 0.8},
    "PB_tp1_1.2R": {"tp1_r": 1.2},
    "PB_tp1trail": {"exit": "tp1trail", "trail_atr": 3.0, "hold": 480},
    "PB_hold120h": {"hold": 120},
    "PB_cost_x2": {"cost_mult": 2.0},
    "PB_long_only": {"side": "long"},
    "PB_short_only": {"side": "short"},
    "PB_majors": {"symbols": "majors"},
    "PB_alts": {"symbols": "alts"},
    "PB_1h": {"tf": "1h", "hold": 72},
    "PBS_breadth50": {"side": "short", "breadth": 0.5},
    "PBS_btc_down": {"side": "short", "btc_filter": True},
    "TREND_short_always": {"trigger": "always", "side": "short"},
    "TREND_long_always": {"trigger": "always", "side": "long"},
}
for k, v in SENS.items():
    CONFIGS[k] = {**_B, **v}

# ---------------------------------------------------------------------------- runner

_DATA: dict = {}


def prepare(path: str):
    d = pickle.load(open(path, "rb"))
    out = {}
    for s, a in d["klines"].items():
        df1 = ind(to_frame(a))
        df4 = ind(resample4h(df1[["t", "o", "h", "l", "c", "v"]].copy()))
        out[s] = (df1, df4)
    uni = d["universe"]
    # market breadth on 4h: share of the month's universe in a 4h downtrend; and BTC's own 4h trend
    flags = []
    for s, (df1, df4) in out.items():
        m = months_of(df4.t.values)
        inu = np.isin(m, [mm for mm in np.unique(m) if s in uni.get(mm, ())])
        dn = (df4.ema50.values < df4.ema200.values) & (df4.c.values < df4.ema200.values) & np.isfinite(df4.ema200.values)
        flags.append(pd.Series(dn[inu].astype(float), index=df4.t.values[inu]))
    breadth = pd.concat(flags).groupby(level=0).mean()
    _DATA["breadth"] = breadth
    b4 = out.get("BTCUSDT", (None, None))[1]
    if b4 is not None:
        _DATA["btc_dn"] = pd.Series(((b4.ema50 < b4.ema200) & (b4.c < b4.ema200)).values, index=b4.t.values)
    return out, uni


def months_of(t: np.ndarray) -> np.ndarray:
    return t.astype("datetime64[ms]").astype("datetime64[M]").astype(str)


def run_config(args):
    name, start, end, seed = args
    cfg = CONFIGS[name]
    data, uni = _DATA["data"], _DATA["uni"]
    members = {m: set(v) for m, v in uni.items()}
    rng = np.random.default_rng(seed)
    COST_MULT[0] = cfg.get("cost_mult", 1.0)
    rule, rnd = [], []
    step = H if cfg["tf"] == "1h" else 4 * H
    majors = {"BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT"}
    for s, (df1, df4) in data.items():
        if cfg.get("symbols") == "majors" and s not in majors:
            continue
        if cfg.get("symbols") == "alts" and s in majors:
            continue
        df = df1 if cfg["tf"] == "1h" else df4
        t1 = df1.t.values
        o1, h1, l1, c1 = df1.o.values, df1.h.values, df1.l.values, df1.c.values
        pos1 = {int(t): k for k, t in enumerate(t1)}
        dirn, stop = signals(cfg, df)
        if cfg.get("breadth") is not None:
            br = _DATA["breadth"].reindex(df.t.values).values
            dirn = np.where((dirn < 0) & ~(br >= cfg["breadth"]), 0, dirn)
        if cfg.get("btc_filter"):
            bd = _DATA["btc_dn"].reindex(df.t.values).fillna(False).values.astype(bool)
            dirn = np.where((dirn < 0) & ~bd, 0, dirn)
        if cfg.get("side") == "long":
            dirn = np.where(dirn > 0, dirn, 0)
        elif cfg.get("side") == "short":
            dirn = np.where(dirn < 0, dirn, 0)
        t = df.t.values
        months = months_of(t)
        ok_m = [m for m in np.unique(months) if s in members.get(m, ())]
        inuni = np.isin(months, ok_m)
        valid = (inuni & (t >= start) & (t + step < end) & np.isfinite(df.atr.values) & np.isfinite(df.ema200.values)
                 & (df.atr.values >= 0.001 * df.c.values) & (df.v.values > 0))
        busy_until = -1
        idx = np.nonzero((dirn != 0) & valid)[0]
        cnt = 0
        for i in idx:
            te = int(t[i]) + step  # next bar open
            j0 = pos1.get(te)
            if j0 is None or te <= busy_until:
                continue
            d = int(dirn[i])
            e = o1[j0]
            st = stop[i] + (e - df.c.values[i])  # keep the planned stop distance relative to the actual entry
            if cfg["family"] in ("meanrev", "sweep"):
                st = stop[i]  # structural stop stays at the level
            tg = targets_for(cfg, df, i, d, e, st)
            if tg[0] is None:
                continue
            res = simulate(o1, h1, l1, c1, j0, d, st, tg[0], tg[1], tg[2], cfg["hold"])
            if res is None:
                continue
            res["t"] = te
            res["sym"] = s
            res["d"] = d
            rule.append(res)
            busy_until = te + res["bars"] * H
            cnt += 1
        # random control: same symbol, same count, random valid bars; direction from the trend filter where the
        # family uses one, else random; stop distance = median rule stop distance in ATR, same exits
        vidx = np.nonzero(valid)[0]
        if cnt and vidx.size:
            atr = df.atr.values
            c = df.c.values
            e50, e200 = df.ema50.values, df.ema200.values
            for i in rng.choice(vidx, size=cnt, replace=True):
                te = int(t[i]) + step
                j0 = pos1.get(te)
                if j0 is None:
                    continue
                if cfg["family"] in ("breakout", "pullback") or cfg.get("trend"):
                    d = 1 if e50[i] > e200[i] else -1
                else:
                    d = 1 if rng.random() < 0.5 else -1
                e = o1[j0]
                st = e - d * 1.5 * atr[i]
                if cfg["exit"] in ("band", "pday"):
                    tg = ([(e + d * 1.0 * 1.5 * atr[i], 0.5), (e + d * 2.0 * 1.5 * atr[i], 0.5)], 0.0, True)
                else:
                    tg = targets_for(cfg, df, i, d, e, st)
                res = simulate(o1, h1, l1, c1, j0, d, st, tg[0], tg[1], tg[2], cfg["hold"])
                if res is not None:
                    res["t"] = te
                    rnd.append(res)
    return name, rule, rnd


def summarize(rows, start, end, rng):
    if not rows:
        return {"n": 0}
    r = np.array([x["r"] for x in rows])
    t = np.array([x["t"] for x in rows])
    tp = np.array([x["tp"] for x in rows])
    day = t // DAY
    ud, inv = np.unique(day, return_inverse=True)
    sums = np.bincount(inv, weights=r)
    cnts = np.bincount(inv)
    bs = []
    for _ in range(1000):
        k = rng.integers(0, len(ud), len(ud))
        bs.append(sums[k].sum() / cnts[k].sum())
    mid = start + (end - start) // 2
    h1, h2 = r[t < mid], r[t >= mid]
    days = (end - start) / DAY
    wins, losses = r[r > 0].sum(), -r[r < 0].sum()
    q = [start + k * (end - start) // 4 for k in range(5)]
    quarters = [float(r[(t >= q[k]) & (t < q[k + 1])].mean()) if ((t >= q[k]) & (t < q[k + 1])).any() else None for k in range(4)]
    return {"n": int(r.size), "per_day": r.size / days, "avg_r": float(r.mean()), "ci": [float(np.percentile(bs, 2.5)), float(np.percentile(bs, 97.5))],
            "win": float((r > 0).mean()), "tp1": float((tp >= 1).mean()), "pf": float(wins / losses) if losses > 0 else None,
            "h1": float(h1.mean()) if h1.size else None, "h2": float(h2.mean()) if h2.size else None, "quarters": quarters,
            "net_r": float(r.sum()), "avg_risk_pct": float(np.mean([x["risk_pct"] for x in rows])),
            "avg_hours": float(np.mean([x["bars"] for x in rows]))}




def main():
    path, s0, s1, out = sys.argv[1:5]
    names = sys.argv[5:] or list(CONFIGS)
    start = int(pd.Timestamp(s0, tz="UTC").timestamp() * 1000)
    end = int(pd.Timestamp(s1, tz="UTC").timestamp() * 1000)
    res = {}
    rng = np.random.default_rng(1)
    import multiprocessing as mp
    _DATA["data"], _DATA["uni"] = prepare(path)
    with ProcessPoolExecutor(4, mp_context=mp.get_context("fork")) as ex:
        for name, rule, rnd in ex.map(run_config, [(n, start, end, 100 + k) for k, n in enumerate(names)]):
            a, b = summarize(rule, start, end, rng), summarize(rnd, start, end, rng)
            res[name] = {"rule": a, "random": b}
            if name.startswith("PB_short_only") or name.startswith("PBS_") or name == "PB_base":
                pickle.dump(rule, open(out.replace(".json", f"_{name}_trades.pkl"), "wb"))
            if a["n"]:
                print(f"{name:28s} n={a['n']:5d} {a['per_day']:5.1f}/d win {100*a['win']:3.0f}% TP1 {100*a['tp1']:3.0f}% "
                      f"R {a['avg_r']:+.3f} [{a['ci'][0]:+.3f},{a['ci'][1]:+.3f}] H1 {a['h1']:+.3f} H2 {a['h2']:+.3f} "
                      f"Q {' '.join(f'{x:+.2f}' if x is not None else '  -  ' for x in a['quarters'])} risk {a['avg_risk_pct']:.1f}% "
                      f"| random {b.get('avg_r', float('nan')):+.3f}", flush=True)
            else:
                print(f"{name:28s} no trades", flush=True)
    json.dump(res, open(out, "w"), indent=1)


if __name__ == "__main__":
    main()
