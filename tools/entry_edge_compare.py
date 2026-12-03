"""Base vs zone-edge entry: portfolio policy per half + matched (paired) setups.

    python tools/exit_study.py --config base.yaml --start 2026-08-01 --end 2026-11-25 --out W/base --variants tp_pull_0.15ATR,tp_pull_0.30ATR
    python tools/exit_study.py --config edge.yaml ... --out W/edge   (edge.yaml: planning.entry.proximal_bias: 1.0)
    python tools/entry_edge_compare.py W
"""
import sys
from pathlib import Path
import numpy as np
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from qse.analytics.report import load_records
from qse.backtest.engine import PortfolioSimulator, load_closes
from qse.config import load_config
from qse.utils.timeutil import DAY_MS, parse_date
W = sys.argv[1]
cfg = load_config(sys.argv[2], dotenv=None) if len(sys.argv) > 2 else load_config(None, dotenv=None)
start, end = parse_date("2026-08-01"), parse_date("2026-11-25") + DAY_MS
mid = parse_date("2026-10-01")
runs = {k: load_records(f"{W}/{k}/records.jsonl.gz") for k in ("base", "edge")}
closes = load_closes(cfg, sorted({r.symbol for r in runs["base"]}), start - DAY_MS, end)
sim = PortfolioSimulator(cfg, closes)
rng = np.random.default_rng(5)
def st(v):
    v = np.array(v)
    if v.size == 0:
        return "n=0"
    b = rng.choice(v, size=(2000, v.size)).mean(1)
    return f"n={v.size} {v.mean():+.3f} [{np.percentile(b, 2.5):+.3f},{np.percentile(b, 97.5):+.3f}]"
print("== portfolio policy (score >= B, all portfolio rules)")
for k, recs in runs.items():
    for name, (a, b) in {"Aug-Sep": (start, mid), "Oct-Nov": (mid, end), "full": (start, end)}.items():
        out = sim.run(recs, model=None, start=a, end=b)
        pub = len(out)
        fil = [t for t in out if t.rec.filled and t.rec.realized_r is not None]
        tp1 = np.mean([t.rec.tp_hit >= 1 for t in fil]) if fil else float("nan")
        print(f"{k:5s} {name:8s} published {pub:5d} filled {len(fil):5d} fill {len(fil)/max(pub,1):.2f} TP1 {tp1:.3f} R {st([t.r for t in fil])}")
print("== all published candidates (no portfolio rules)")
for k, recs in runs.items():
    pubs = [r for r in recs if r.published_ts]
    fil = [r for r in pubs if r.fill_ts and r.realized_r is not None]
    rr = [r.rr_net[0] for r in pubs if r.rr_net]
    print(f"{k:5s} published {len(pubs)} filled {len(fil)} fill {len(fil)/max(len(pubs),1):.3f} TP1 {np.mean([r.tp_hit>=1 for r in fil]):.3f} "
          f"avg TP1 netRR {np.mean(rr):.3f} R {st([r.realized_r for r in fil])}")
# matched setups: same symbol, direction, strategy and setup creation time
key = lambda r: (r.symbol, r.direction, r.strategy, r.created_ts)
eb = {key(r): r for r in runs["edge"] if r.published_ts}
pairs = [(r, eb[key(r)]) for r in runs["base"] if r.published_ts and key(r) in eb]
print("== matched published setups", len(pairs))
both = [(a, b) for a, b in pairs if a.fill_ts and b.fill_ts and a.realized_r is not None and b.realized_r is not None]
only_e = [b for a, b in pairs if not a.fill_ts and b.fill_ts and b.realized_r is not None]
only_b = [a for a, b in pairs if a.fill_ts and not b.fill_ts and a.realized_r is not None]
d = [b.realized_r - a.realized_r for a, b in both]
print("both filled:", st([a.realized_r for a, _ in both]), "->", st([b.realized_r for _, b in both]), "paired diff", st(d))
print("  TP1 base %.3f edge %.3f" % (np.mean([a.tp_hit >= 1 for a, _ in both]), np.mean([b.tp_hit >= 1 for _, b in both])))
print("filled only with edge entry (extra fills):", st([b.realized_r for b in only_e]), "TP1 %.3f" % np.mean([b.tp_hit >= 1 for b in only_e]) if only_e else "")
print("filled only with base entry:", st([a.realized_r for a in only_b]))
