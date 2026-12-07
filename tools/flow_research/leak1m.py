import sys
import numpy as np
sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parents[2])); sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parent))
import stp5m as S, panel
store = S.ArchiveStore(panel.CACHE)
a, b = S.parse_day("2026-04-01"), S.parse_day("2026-07-01")
acc = {}
for sym in ["BTCUSDT","ETHUSDT","SOLUSDT","DOGEUSDT","XRPUSDT","BNBUSDT","SUIUSDT","ADAUSDT"]:
    met = panel.metrics_full(store, sym, a, b)
    stamp = met[:, 0].astype(np.int64) - S.MIN5
    m1 = store.klines(sym, "1m", a - S.DAY, b + S.DAY)
    close = dict(zip((m1.t + S.MIN1).tolist(), np.log(m1.c).tolist()))
    good = np.flatnonzero(np.diff(stamp) == S.MIN5) + 1
    for col, nm in ((1, "OI"), (4, "topPos"), (5, "globalAcc"), (6, "takerLS")):
        x = np.log(met[:, col]); dx = (x[good] - x[good - 1]) if nm != "takerLS" else x[good]
        for m in range(-4, 16):
            e = stamp[good] + m * S.MIN1
            p1 = np.array([close.get(int(v), np.nan) for v in e]); p0 = np.array([close.get(int(v - S.MIN1), np.nan) for v in e])
            r = p1 - p0; ok = np.isfinite(r) & np.isfinite(dx)
            acc.setdefault((nm, m), []).append(np.corrcoef(r[ok], dx[ok])[0, 1])
for nm in ("OI", "topPos", "globalAcc", "takerLS"):
    print(f"{nm:9s} 1m return ending at stamp+m min, m=-4..15 (avg corr over 8 coins):")
    print("   " + " ".join(f"{m:+d}:{np.mean(acc[(nm, m)]):+.3f}" for m in range(-4, 16)))
