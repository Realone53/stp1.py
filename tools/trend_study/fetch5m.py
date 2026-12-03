"""Download 5m klines for every (mover symbol, day) month incl. neighbours; save per-symbol arrays."""
import sys, json, pickle, concurrent.futures as cf
import numpy as np
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from qse.backtest.data_loader import ArchiveClient
from qse.utils.timeutil import DAY_MS, parse_date, date_str
ac = ArchiveClient(str(ROOT / "data_cache"))
u = json.load(open(sys.argv[1]))
need: dict[str, set[str]] = {}
days: dict[str, list[str]] = {}
for d, v in u.items():
    t = parse_date(d)
    for s, qv, chg, mv in v:
        if abs(chg) >= 10 and qv >= 20:
            days.setdefault(s, []).append(d)
            for tt in (t - DAY_MS, t, t + DAY_MS):
                need.setdefault(s, set()).add(date_str(tt)[:7])
jobs = [(s, m) for s, ms in need.items() for m in sorted(ms)]
print("symbols", len(need), "symbol-months", len(jobs), flush=True)
def get(job):
    s, m = job
    try:
        b = ac._fetch(f"data/futures/um/monthly/klines/{s}/5m/{s}-5m-{m}.zip")
        return s, m, (ac._parse_klines(b) if b else None)
    except Exception as e:
        return s, m, None
data: dict[str, list] = {}
miss = 0
with cf.ThreadPoolExecutor(16) as ex:
    for s, m, a in ex.map(get, jobs):
        if a is None:
            miss += 1
            continue
        data.setdefault(s, []).append(a)
out = {}
for s, chunks in data.items():
    a = np.concatenate(chunks)
    a = a[np.argsort(a[:, 0], kind="stable")]
    a = a[np.concatenate(([True], np.diff(a[:, 0]) > 0))]
    out[s] = a[:, :7].astype(np.float64)
print("missing months", miss, "symbols with data", len(out), flush=True)
pickle.dump({"klines": out, "days": days}, open(sys.argv[2], "wb"))
