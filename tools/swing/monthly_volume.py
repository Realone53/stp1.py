"""Monthly 1d klines for every USDT perpetual -> per-month quote volume (survivorship-aware universe input).

usage: python tools/swing/monthly_volume.py OUT.json FIRST_MONTH LAST_MONTH   (e.g. 2024-12 2026-11)
"""
import sys, json, concurrent.futures as cf
import numpy as np
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from qse.backtest.data_loader import ArchiveClient
ac = ArchiveClient(str(ROOT / "data_cache"))
syms = [s for s in ac.list_symbols("monthly/klines") if s.endswith("USDT") and s.isascii()]
months = [f"{y}-{m:02d}" for y in range(2019, 2031) for m in range(1, 13)]
months = [m for m in months if sys.argv[2] <= m <= sys.argv[3]]
def get(job):
    s, m = job
    try:
        b = ac._fetch(f"data/futures/um/monthly/klines/{s}/1d/{s}-1d-{m}.zip")
    except Exception:
        return s, m, None
    if not b:
        return s, m, None
    a = ac._parse_klines(b)
    return s, m, (float(a[:, 6].sum()), int(len(a)), float(a[-1, 4]))
vol = {}
jobs = [(s, m) for s in syms for m in months]
print("requests", len(jobs), flush=True)
with cf.ThreadPoolExecutor(24) as ex:
    for s, m, v in ex.map(get, jobs, chunksize=16):
        if v:
            vol.setdefault(m, {})[s] = v
print({m: len(v) for m, v in sorted(vol.items())})
json.dump(vol, open(sys.argv[1], "w"))
