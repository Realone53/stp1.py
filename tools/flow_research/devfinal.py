import json, numpy as np, flowlab as L
D = L.load("dev_d10.npz")
y = L.target(D, "f12"); names = L.SETS["all"]; M = L.design(D, names)
m = L.fit(M, y)
p = L.predict(m, M)
day = D["t"] // L.DAYMS
elig = D["atr"] >= 40 / 1e4
last = elig & (day >= day.max() - 6)
nd = len(np.unique(day[last]))
thr0 = float(np.quantile(np.abs(p[last]), 1 - 120 * nd / last.sum()))
json.dump({"names": names, "lo": m["lo"].tolist(), "hi": m["hi"].tolist(), "mu": m["mu"].tolist(), "sd": m["sd"].tolist(),
           "w": m["w"].tolist(), "b": m["b"], "lam": m["lam"], "n": m["n"], "thr0": thr0}, open("model_dev.json", "w"))
print("n", m["n"], "thr0", round(thr0, 4))
for k in np.argsort(-np.abs(m["w"]))[:15]: print(f"  {names[k]:11s} {m['w'][k]:+.4f}")
