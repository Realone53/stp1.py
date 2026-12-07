"""Exploratory order-flow feature panel (research only, dev period).

Per (symbol, 5m bar) of the daily top-20 universe: causal order-flow / positioning / liquidity features and
forward log returns. Everything comes from real Binance archive files already in data_cache; nothing is filled.
"""
from __future__ import annotations

import io
import json
import math
import sys
import time
import zipfile
from concurrent.futures import ProcessPoolExecutor

import numpy as np

sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parents[2]))
import stp5m as S  # noqa: E402

CACHE = __import__("os").environ.get("STP_CACHE", str(__import__("pathlib").Path(__file__).resolve().parents[2] / "data_cache"))
MIN5, DAY, MIN1 = S.MIN5, S.DAY, S.MIN1
WARM = 4 * DAY
FWD = (3, 6, 12, 24)


def metrics_full(store: S.ArchiveStore, sym: str, a: int, b: int) -> np.ndarray:
    """rows: known_ms, oi, oi_value, top_acc_ratio, top_pos_ratio, global_acc_ratio, taker_ls_vol_ratio."""
    rows = []
    for day in S.iter_days(a, b):
        blob = store.fetch(f"data/futures/um/daily/metrics/{sym}/{sym}-metrics-{day}.zip")
        if blob is None:
            continue
        with zipfile.ZipFile(io.BytesIO(blob)) as z:
            txt = z.read(z.namelist()[0]).decode()
        for ln in txt.splitlines()[1:]:
            p = ln.split(",")
            if len(p) < 8:
                continue
            try:
                t = S.parse_dt(p[0]) + MIN5
                vals = [float(x) if x.strip() else math.nan for x in p[2:8]]
            except ValueError:
                continue
            rows.append([t] + vals)
    if not rows:
        return np.zeros((0, 7))
    a_ = np.array(rows)
    a_ = a_[np.argsort(a_[:, 0], kind="stable")]
    keep = np.concatenate([[True], np.diff(a_[:, 0]) > 0])
    return a_[keep]


def slog(x: np.ndarray) -> np.ndarray:
    """log with non-positive values as missing (NaN), never -inf."""
    x = np.asarray(x, float)
    with np.errstate(invalid="ignore"):
        return np.log(np.where(x > 0, x, np.nan))


def roll_sum(x: np.ndarray, n: int) -> np.ndarray:
    # non-finite values count as 0. (Before the 2026-12-07 fix this used nan_to_num, which turns -inf into
    # -1.8e308: one log(0) then broke every later window of the series. See reports/flow_research/report.md.)
    c = np.concatenate([[0.0], np.cumsum(np.where(np.isfinite(x), x, 0.0))])
    out = np.full(x.size, np.nan)
    out[n - 1:] = c[n:] - c[:-n]
    return out


def roll_mean_prior(x: np.ndarray, n: int) -> np.ndarray:
    """mean of x[i-n .. i-1] (excludes the current bar)."""
    s = roll_sum(x, n)
    out = np.full(x.size, np.nan)
    out[n:] = s[n - 1:-1] / n
    return out


def roll_std_prior(x: np.ndarray, n: int) -> np.ndarray:
    m = roll_mean_prior(x, n)
    m2 = roll_mean_prior(x * x, n)
    return np.sqrt(np.maximum(m2 - m * m, 0))


def rolling_max(x: np.ndarray, n: int) -> np.ndarray:
    from numpy.lib.stride_tricks import sliding_window_view
    out = np.full(x.size, np.nan)
    if x.size >= n:
        out[n - 1:] = sliding_window_view(x, n).max(axis=1)
    return out


def rolling_min(x: np.ndarray, n: int) -> np.ndarray:
    return -rolling_max(-x, n)


def lag(x: np.ndarray, k: int) -> np.ndarray:
    out = np.full(x.size, np.nan)
    out[k:] = x[:-k]
    return out


def lead(x: np.ndarray, k: int) -> np.ndarray:
    out = np.full(x.size, np.nan)
    out[:-k] = x[k:]
    return out


def regular_5m(b: S.Bars, a: int, e: int) -> dict[str, np.ndarray]:
    """Put 5m bars on a regular grid; missing / incomplete buckets stay NaN (never filled)."""
    t = np.arange(a - a % MIN5, e, MIN5, dtype=np.int64)
    out = {"t": t}
    idx = np.searchsorted(t, b.t)
    ok = (idx < t.size) & (t[np.minimum(idx, t.size - 1)] == b.t) & b.complete
    for f in ("o", "h", "l", "c", "v", "qv", "n", "tbv", "tbq"):
        arr = np.full(t.size, np.nan)
        arr[idx[ok]] = getattr(b, f)[ok]
        out[f] = arr
    return out


def base_features(g: dict[str, np.ndarray]) -> dict[str, np.ndarray]:
    c, h, l, qv, n, tbq = g["c"], g["h"], g["l"], g["qv"], g["n"], g["tbq"]
    pc = lag(c, 1)
    tr = np.nanmax(np.vstack([h - l, np.abs(h - pc), np.abs(l - pc)]), axis=0)
    trp = tr / c
    atr = roll_mean_prior(trp, 48) * 0.5 + roll_mean_prior(trp, 288) * 0.5   # blend: recent + daily
    lc = np.log(c)
    F: dict[str, np.ndarray] = {"atr": atr}
    for k in (1, 3, 12, 48):
        r = lc - lag(lc, k)
        F[f"r{k}"] = r
        F[f"rn{k}"] = r / (atr * math.sqrt(k))
    d = 2 * tbq - qv
    for k in (1, 3, 12):
        F[f"dl{k}"] = roll_sum(d, k) / roll_sum(qv, k)
    # CVD over 12 bars normalised by its own 3-day dispersion
    cvd12 = roll_sum(d, 12)
    F["cvdz12"] = cvd12 / (roll_std_prior(d, 864) * math.sqrt(12))
    lqv = np.log(np.where(qv > 0, qv, np.nan))
    F["volz"] = (lqv - roll_mean_prior(lqv, 288)) / roll_std_prior(lqv, 288)
    vol3 = slog(roll_sum(qv, 3))
    F["volz3"] = (vol3 - roll_mean_prior(vol3, 288)) / roll_std_prior(vol3, 288)
    ats = np.log(np.where(n > 0, qv / n, np.nan))
    F["atsz"] = (ats - roll_mean_prior(ats, 288)) / roll_std_prior(ats, 288)
    vw = roll_sum(qv, 288) / roll_sum(g["v"], 288)
    F["vwapd"] = (c / vw - 1) / atr
    hh, ll = rolling_max(np.nan_to_num(h, nan=-np.inf), 288), rolling_min(np.nan_to_num(l, nan=np.inf), 288)
    F["rpos"] = (c - ll) / (hh - ll)
    # effort vs result: big volume with small body = absorption (signed by delta)
    F["absorb"] = F["volz"] - np.abs(F["rn1"])
    # wick structure of the bar
    rng = h - l
    F["uwick"] = (h - np.maximum(g["o"], c)) / np.where(rng > 0, rng, np.nan)
    F["lwick"] = (np.minimum(g["o"], c) - l) / np.where(rng > 0, rng, np.nan)
    return F


def ext_features(t_close: np.ndarray, met: np.ndarray, dep: tuple | None, fu: tuple | None) -> dict[str, np.ndarray]:
    F: dict[str, np.ndarray] = {}
    if met.shape[0]:
        kt = met[:, 0].astype(np.int64) + int(__import__("os").environ.get("METRICS_DELAY_MIN", "0")) * S.MIN1

        def al(col: int, shift: int = 0) -> np.ndarray:
            return S.align_known(t_close - shift, kt, met[:, col], max_age_ms=20 * S.MIN1)
        oi = slog(al(1))
        for k, nm in ((3, "doi3"), (12, "doi12"), (48, "doi48")):
            F[nm] = oi - slog(al(1, k * MIN5))
        sd = roll_std_prior(F["doi3"], 864)
        F["doiz3"] = F["doi3"] / sd
        F["doiz12"] = F["doi12"] / (sd * 2)
        for col, nm in ((3, "topacc"), (4, "toppos"), (5, "glacc")):
            x = slog(al(col))
            F[nm + "_z"] = (x - roll_mean_prior(x, 864)) / roll_std_prior(x, 864)
            F[nm + "_d12"] = x - slog(al(col, 12 * MIN5))
        F["smart"] = F["toppos_z"] - F["glacc_z"]
    if dep is not None and dep[0].size:
        imb1 = S.align_known(t_close, dep[0], dep[2], max_age_ms=3 * S.MIN1)
        F["dimb"] = imb1
        F["dimb_m12"] = roll_sum(imb1, 12) / 12
        F["dimb_d12"] = imb1 - lag(imb1, 12)
    if fu is not None and fu[0].size:
        F["fund"] = S.align_known(t_close, fu[0], fu[1])
    return F


def build(job: tuple[str, list[int]]) -> dict[str, np.ndarray] | None:
    sym, days = job
    store = S.ArchiveStore(CACHE)
    a, e = days[0] - WARM, days[-1] + 2 * DAY
    m1 = store.klines(sym, "1m", a, e)
    if len(m1) < 5000:
        return None
    g = regular_5m(m1.aggregate(MIN5), a, e)
    t_close = g["t"] + MIN5
    F = base_features(g)
    met = metrics_full(store, sym, a, e)
    dep = None
    parts = [store.book_depth(sym, d, d + DAY) for d in days]
    parts = [x for x in parts if x[0].size]
    if parts:
        dep = tuple(np.concatenate([x[i] for x in parts]) for i in range(3))
    fu = store.funding(sym, a - 2 * DAY, e)
    F.update(ext_features(t_close, met, dep, fu if fu[0].size else None))
    # BTC context
    if sym != "BTCUSDT":
        bm = store.klines("BTCUSDT", "1m", a, e)
        bg = regular_5m(bm.aggregate(MIN5), a, e)
        bl = np.log(bg["c"])
        al_ = np.log(g["c"])
        br1, ar1 = bl - lag(bl, 1), al_ - lag(al_, 1)
        cov = roll_mean_prior(br1 * ar1, 864) - roll_mean_prior(br1, 864) * roll_mean_prior(ar1, 864)
        var = roll_mean_prior(br1 * br1, 864) - roll_mean_prior(br1, 864) ** 2
        beta = cov / var
        F["beta"] = beta
        for k in (1, 3, 12):
            br = bl - lag(bl, k)
            F[f"btc_r{k}"] = br / (F["atr"] * math.sqrt(k))
            F[f"resid{k}"] = (F[f"r{k}"] - beta * br) / (F["atr"] * math.sqrt(k))
        bd = 2 * bg["tbq"] - bg["qv"]
        F["btc_dl3"] = roll_sum(bd, 3) / roll_sum(bg["qv"], 3)
    lc = np.log(g["c"])
    for k in FWD:
        F[f"f{k}"] = lead(lc, k) - lc
    # forward path extremes (for barrier analysis) in log terms over 12 bars
    hmax = np.full(lc.size, np.nan)
    lmin = np.full(lc.size, np.nan)
    from numpy.lib.stride_tricks import sliding_window_view
    lh, ll_ = np.log(g["h"]), np.log(g["l"])
    if lc.size > 13:
        hmax[:-12] = sliding_window_view(lh[1:], 12).max(axis=1)[: lc.size - 12]
        lmin[:-12] = sliding_window_view(ll_[1:], 12).min(axis=1)[: lc.size - 12]
    F["fmax12"] = hmax - lc
    F["fmin12"] = lmin - lc
    member = np.isin(g["t"] - g["t"] % DAY, np.array(days, np.int64))
    keep = member & np.isfinite(g["c"]) & np.isfinite(F["atr"])
    out = {k: v[keep].astype(np.float32) for k, v in F.items()}
    out["t"] = g["t"][keep]
    out["sym"] = np.array([sym] * int(keep.sum()))
    out["hour"] = ((g["t"][keep] % DAY) // S.HOUR).astype(np.int8)
    return out


def jobs_for(universe_path: str, start: int, end: int) -> list[tuple[str, list[int]]]:
    u = json.load(open(universe_path))["days"]
    by: dict[str, list[int]] = {}
    for d, syms in u.items():
        d = int(d)
        if start <= d < end:
            for s in syms:
                by.setdefault(s, []).append(d)
    jobs = []
    for s, ds in sorted(by.items()):
        for seg in S.member_segments(ds, 4):
            jobs.append((s, seg))
    return jobs


def main() -> None:
    uni, start, end, out = sys.argv[1], S.parse_day(sys.argv[2]), S.parse_day(sys.argv[3]), sys.argv[4]
    jobs = jobs_for(uni, start, end)
    print(len(jobs), "jobs", flush=True)
    t0 = time.time()
    res = []
    with ProcessPoolExecutor(4) as ex:
        for k, r in enumerate(ex.map(build, jobs, chunksize=2)):
            if r is not None:
                res.append(r)
            if k % 50 == 0:
                print(k, round(time.time() - t0), flush=True)
    keys = sorted(set.intersection(*[set(r) for r in res]) | {"btc_r1"})
    allk = sorted(set().union(*[set(r) for r in res]))
    data = {}
    for k in allk:
        parts = []
        for r in res:
            n = r["t"].size
            if k in r:
                parts.append(r[k])
            else:
                parts.append(np.full(n, np.nan, np.float32))
        data[k] = np.concatenate(parts)
    np.savez_compressed(out, **data)
    print("rows", data["t"].size, "keys", len(allk), "sec", round(time.time() - t0), flush=True)


if __name__ == "__main__":
    main()
