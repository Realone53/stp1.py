"""Monthly top-N universe (previous month's quote volume, survivorship-aware) and 1h klines for it.

usage: python tools/swing/fetch_1h.py MONTHLY_VOLUME.json OUT.pkl
"""
import sys, json, pickle, concurrent.futures as cf
import numpy as np
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from qse.backtest.data_loader import ArchiveClient
TOP = 60
ac = ArchiveClient(str(ROOT / "data_cache"))
vol = json.load(open(sys.argv[1]))
months = sorted(vol)
uni = {}
for i in range(1, len(months)):
    prev, cur = months[i - 1], months[i]
    rows = [(v[0], s) for s, v in vol[prev].items() if v[1] >= 25 and s in vol.get(cur, {})]
    rows.sort(reverse=True)
    uni[cur] = [s for _, s in rows[:TOP]]
allm = months
need = {}
for m, syms in uni.items():
    k = allm.index(m)
    for s in syms:
        for mm in allm[max(0, k - 2): k + 1]:
            need.setdefault(s, set()).add(mm)
jobs = [(s, m) for s, ms in need.items() for m in sorted(ms)]
print("symbols", len(need), "symbol-months", len(jobs), flush=True)
def get(job):
    s, m = job
    try:
        b = ac._fetch(f"data/futures/um/monthly/klines/{s}/1h/{s}-1h-{m}.zip")
        return s, m, (ac._parse_klines(b) if b else None)
    except Exception:
        return s, m, None
data = {}
miss = 0
with cf.ThreadPoolExecutor(24) as ex:
    for s, m, a in ex.map(get, jobs, chunksize=4):
        if a is None:
            miss += 1
            continue
        data.setdefault(s, []).append(a)
out = {}
for s, ch in data.items():
    a = np.concatenate(ch)
    a = a[np.argsort(a[:, 0], kind="stable")]
    a = a[np.concatenate(([True], np.diff(a[:, 0]) > 0))]
    out[s] = a[:, :7].astype(np.float64)
print("missing", miss, "symbols", len(out))
pickle.dump({"klines": out, "universe": uni}, open(sys.argv[2], "wb"))
