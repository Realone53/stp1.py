import sys, json, os, itertools
import numpy as np
import flowlab as L
D = L.load("dev_d10.npz")
t = D["t"]; month = (t - 1772323200000) // (30 * L.DAYMS)
HZ = os.environ.get("HZ", "f12")
y = L.target(D, HZ)
setname = os.environ.get("SET", "all")
M = L.design(D, L.SETS[setname])
pred = np.full(t.size, np.nan)
for mi in np.unique(month)[2:]:
    tr = month < mi; te = month == mi
    m = L.fit(M[tr], y[tr]); pred[te] = L.predict(m, M[te])
ok = np.isfinite(pred)
sub = {k: v[ok] for k, v in D.items()}; p = pred[ok]
for spec in sys.argv[1:]:
    per_day, atr_min, ks, kt, hold = map(float, spec.split(","))
    elig = sub["atr"] >= atr_min / 1e4
    out = L.select_and_simulate(sub, p, elig, per_day=per_day, ks=ks, kt=kt, hold_bars=int(hold))
    s = L.summary(sub, out)
    print(f"{setname} {HZ} raw/day {per_day:.0f} atr≥{atr_min:.0f} stop {ks} tgt {kt} hold {hold:.0f}: n/day {s['per_day']:.1f} "
          f"R {s['R']:+.3f} [{s['R_ci'][0]:+.3f},{s['R_ci'][1]:+.3f}] bps {s['bps']:+.1f} win {s['win']:.1%} "
          f"h1/h2 {s['R_h1']:+.3f}/{s['R_h2']:+.3f} long {s['long_share']:.2f} L/S R {s['R_long']:+.3f}/{s['R_short']:+.3f} "
          f"stop/tgt/time {s['stop']:.2f}/{s['target']:.2f}/{s['time']:.2f}", flush=True)
