import sys
import numpy as np
sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parents[2])); sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parent))
import stp5m as S, panel
store = S.ArchiveStore(panel.CACHE)
a, b = S.parse_day("2026-05-01"), S.parse_day("2026-06-01")
acc = {}
for sym in ["BTCUSDT","ETHUSDT","SOLUSDT","DOGEUSDT","XRPUSDT","SUIUSDT"]:
    T, I02, I1 = store.book_depth(sym, a, b)
    m1 = store.klines(sym, "1m", a - S.DAY, b + S.DAY)
    tc = m1.t + S.MIN1; lc = np.log(m1.c)
    # snapshots every ~30s; take changes between snapshots ~60s apart, compare with 1m return windows around them
    d = np.diff(T); print(sym, "snapshots", T.size, "median step s", np.median(d)/1000)
    dI = I1[1:] - I1[:-1]; ts = T[1:]
    for off in range(-3, 4):
        # 1m return of the minute whose close is the first minute close >= ts + off minutes
        k = np.searchsorted(tc, ts + off * S.MIN1)
        ok = (k > 0) & (k < tc.size)
        r = np.full(ts.size, np.nan); r[ok] = lc[k[ok]] - lc[k[ok] - 1]
        m = np.isfinite(r) & np.isfinite(dI)
        acc.setdefault(off, []).append(np.corrcoef(r[m], dI[m])[0, 1])
print("depth ±1% imbalance change vs 1m return of minute ending after snapshot+off min:")
print(" ".join(f"{o:+d}:{np.mean(v):+.3f}" for o, v in sorted(acc.items())))
