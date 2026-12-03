"""Day-by-day lookahead-free universe from the previous day's daily kline (all USDT perpetuals)."""
import sys, json, concurrent.futures as cf
import numpy as np
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from qse.backtest.data_loader import ArchiveClient
from qse.utils.timeutil import DAY_MS, parse_date, date_str
ac = ArchiveClient(str(ROOT / "data_cache"))
syms = [s for s in ac.list_symbols("monthly/klines") if s.endswith("USDT") and s.isascii()]
months = ["2026-07", "2026-08", "2026-09", "2026-10", "2026-11"]
def get(s):
    out = []
    for m in months:
        b = ac._fetch(f"data/futures/um/monthly/klines/{s}/1d/{s}-1d-{m}.zip")
        if b:
            out.append(ac._parse_klines(b))
    return s, (np.concatenate(out) if out else None)
daily = {}
with cf.ThreadPoolExecutor(16) as ex:
    for s, a in ex.map(get, syms):
        if a is not None:
            daily[s] = {int(r[0]): r for r in a}
start, end = parse_date("2026-08-01"), parse_date("2026-11-25")
uni = {}
t = start
while t <= end:
    prev = t - DAY_MS
    day = []
    for s, d in daily.items():
        r = d.get(prev)
        if r is None or t not in d:
            continue
        qv, chg = r[6], r[4] / r[1] - 1
        liquid = qv >= 30e6
        mover = abs(chg) >= 0.10 and qv >= 15e6
        if liquid or mover:
            day.append([s, round(float(qv) / 1e6, 1), round(float(chg) * 100, 2), bool(mover)])
    uni[date_str(t)] = day
    t += DAY_MS
allsyms = sorted({x[0] for v in uni.values() for x in v})
print("days", len(uni), "distinct symbols", len(allsyms), "avg/day", np.mean([len(v) for v in uni.values()]).round(1),
      "movers/day", np.mean([sum(x[3] for x in v) for v in uni.values()]).round(1))
json.dump(uni, open(sys.argv[1], "w"))
