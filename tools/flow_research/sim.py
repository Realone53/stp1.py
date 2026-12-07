"""1m-path trade simulator for flow picks: market entry after the 5m close, ATR stop / target, time exit, real funding."""
from __future__ import annotations

import sys
from concurrent.futures import ProcessPoolExecutor

import numpy as np

sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parents[2]))
import stp5m as S  # noqa: E402

CACHE = __import__("os").environ.get("STP_CACHE", str(__import__("pathlib").Path(__file__).resolve().parents[2] / "data_cache"))
TAKER, MAKER = 5e-4, 2e-4
SLIP_MKT, SLIP_STOP, HALF_SPREAD, THROUGH = 2e-4, 3e-4, 1e-4, 1e-4


def sim_one(o, h, l, c, t, k0, d, entry_ref, D, kt, n_min, fmap):
    """Returns (net_bps, net_R, reason, minutes, mfe_R, mae_R)."""
    e = entry_ref * (1 + d * (HALF_SPREAD + SLIP_MKT))
    stop = e - d * D
    tgt = e + d * kt * D if kt > 0 else None
    end = min(k0 + n_min, o.size)
    exit_p, why, kx = None, "time", end - 1
    mfe = mae = 0.0
    for k in range(k0, end):
        hi, lo = h[k], l[k]
        if d > 0:
            mae = min(mae, (lo - e) / D); mfe = max(mfe, (hi - e) / D)
            if lo <= stop:
                exit_p, why, kx = min(stop, o[k]) * (1 - SLIP_STOP), "stop", k
                break
            if tgt is not None and hi >= tgt * (1 + THROUGH):
                exit_p, why, kx = max(tgt, o[k]) if o[k] > tgt else tgt, "target", k
                break
        else:
            mae = min(mae, (e - hi) / D); mfe = max(mfe, (e - lo) / D)
            if hi >= stop:
                exit_p, why, kx = max(stop, o[k]) * (1 + SLIP_STOP), "stop", k
                break
            if tgt is not None and lo <= tgt * (1 - THROUGH):
                exit_p, why, kx = min(tgt, o[k]) if o[k] < tgt else tgt, "target", k
                break
    if exit_p is None:
        exit_p = c[kx] * (1 - d * (SLIP_MKT + HALF_SPREAD))
    fee = e * TAKER + exit_p * (MAKER if why == "target" else TAKER)
    fund = 0.0
    t_in, t_out = t[k0], t[kx] + S.MIN1
    for ft, rate in fmap:
        if t_in < ft <= t_out:
            fund -= d * rate * e
    pnl = d * (exit_p - e) - fee + fund
    risk = D + e * TAKER + (e - d * D) * TAKER + e * SLIP_STOP
    return pnl / e * 1e4, pnl / risk, why, kx - k0 + 1, mfe, mae


def sim_symbol(args):
    sym, rows, params = args
    store = S.ArchiveStore(CACHE)
    ts = np.array([r[0] for r in rows], np.int64)
    m1 = store.klines(sym, "1m", int(ts.min()) - S.HOUR, int(ts.max()) + 3 * S.HOUR)
    fu = store.funding(sym, int(ts.min()) - S.DAY, int(ts.max()) + S.DAY)
    fmap = list(zip(fu[0].tolist(), fu[1].tolist()))
    out = []
    for (t_close, d, atr, idx) in rows:
        k0 = int(np.searchsorted(m1.t, t_close))
        if k0 >= len(m1) or m1.t[k0] != t_close:
            out.append((idx, None))          # no 1m bar right after the signal: not simulated (never filled)
            continue
        entry_ref = m1.o[k0]
        res = []
        for ks, kt, hb in params:
            D = ks * atr * entry_ref
            res.append(sim_one(m1.o, m1.h, m1.l, m1.c, m1.t, k0, d, entry_ref, D, kt, hb * 5, fmap))
        out.append((idx, res))
    return out


def simulate(sym_arr, t_close_arr, dir_arr, atr_arr, params, workers=4):
    by: dict[str, list] = {}
    for i, (s, tc, d, a) in enumerate(zip(sym_arr, t_close_arr, dir_arr, atr_arr)):
        by.setdefault(str(s), []).append((int(tc), int(d), float(a), i))
    jobs = [(s, rows, params) for s, rows in by.items()]
    res = [None] * len(sym_arr)
    with ProcessPoolExecutor(workers) as ex:
        for out in ex.map(sim_symbol, jobs, chunksize=4):
            for idx, r in out:
                res[idx] = r
    return res
