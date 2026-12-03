"""Expanding-window out-of-sample test of the calibrated EV gate.

For every week after a warm-up, the meta-model is trained only on trades that had *closed* before
that week, then the live policy (score threshold + EV >= x) is simulated on the week. Concatenating
the weeks gives a genuinely out-of-sample track record for each EV threshold.

    python tools/ev_oos.py --records reports/x/records.jsonl.gz --start 2026-10-01 --end 2026-11-25
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from qse.analytics.report import load_records  # noqa: E402
from qse.backtest.engine import PortfolioSimulator, load_closes  # noqa: E402
from qse.config import AppConfig, load_config  # noqa: E402
from qse.learning.model import train_model  # noqa: E402
from qse.utils.timeutil import DAY_MS, date_str, parse_date  # noqa: E402

THRESHOLDS = (None, -0.1, -0.05, 0.0, 0.05, 0.1)


def stats(rs: list[float], days: float, rng: np.random.Generator) -> dict:
    a = np.array(rs)
    if a.size == 0:
        return {"n": 0, "per_day": 0.0}
    boots = rng.choice(a, size=(4000, a.size), replace=True).mean(axis=1)
    wins, losses = a[a > 0].sum(), -a[a < 0].sum()
    return {"n": int(a.size), "per_day": a.size / days, "avg_r": float(a.mean()), "ci95": [float(np.percentile(boots, 2.5)), float(np.percentile(boots, 97.5))],
            "net_r": float(a.sum()), "win": float((a > 0).mean()), "pf": float(wins / losses) if losses > 0 else float("inf")}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--records", required=True)
    ap.add_argument("--config", default=None)
    ap.add_argument("--start", default="2026-10-01")
    ap.add_argument("--end", default="2026-11-25")
    ap.add_argument("--warmup-days", type=int, default=28)
    ap.add_argument("--step-days", type=int, default=7)
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    cfg = load_config(a.config, dotenv=None) if a.config else AppConfig()
    start, end = parse_date(a.start), parse_date(a.end) + DAY_MS - 1
    records = load_records(a.records)
    closes = load_closes(cfg, sorted({r.symbol for r in records}), start, end)
    sim = PortfolioSimulator(cfg, closes)
    rng = np.random.default_rng(11)
    res: dict = {"folds": [], "thresholds": {}}
    trades: dict[str, list[float]] = {str(t): [] for t in THRESHOLDS}
    t = start + a.warmup_days * DAY_MS
    oos_days = 0.0
    while t < end:
        t2 = min(t + a.step_days * DAY_MS, end + 1)
        train = [r for r in records if r.close_ts is not None and r.close_ts < t]
        model = train_model(train, f"oos-{date_str(t)}", l2=cfg.learning.l2, prior_strength=cfg.learning.prior_strength)
        fold = {"test": [date_str(t), date_str(t2 - 1)], "n_train": model.n_train}
        for thr in THRESHOLDS:
            if thr is not None:
                cfg.planning.risk.min_ev_r = thr
            out = sim.run(records, model=None if thr is None else model, start=t, end=t2)
            rs = [tr.r for tr in out if tr.rec.filled and tr.rec.realized_r is not None]
            trades[str(thr)] += rs
            fold[str(thr)] = {"n": len(rs), "avg_r": float(np.mean(rs)) if rs else None}
        res["folds"].append(fold)
        oos_days += (t2 - t) / DAY_MS
        t = t2
    for thr in THRESHOLDS:
        res["thresholds"][str(thr)] = stats(trades[str(thr)], oos_days, rng)
    res["oos_days"] = oos_days
    lines = [f"Expanding-window OOS ({oos_days:.0f} days, weekly retraining)", "",
             "| policy | trades | /day | avg R | 95% CI | net R | win % | PF |", "|---|---|---|---|---|---|---|---|"]
    for thr in THRESHOLDS:
        s = res["thresholds"][str(thr)]
        name = "no EV gate" if thr is None else f"EV ≥ {thr:+.2f}"
        if s["n"]:
            lines.append(f"| {name} | {s['n']} | {s['per_day']:.1f} | {s['avg_r']:+.3f} | [{s['ci95'][0]:+.3f}, {s['ci95'][1]:+.3f}] | "
                         f"{s['net_r']:+.1f} | {100 * s['win']:.0f} | {s['pf']:.2f} |")
        else:
            lines.append(f"| {name} | 0 | 0 | — | — | — | — | — |")
    lines += ["", "Per fold (trades, avg R): " + "; ".join(
        f"{f['test'][0]}: " + ", ".join(f"{k}={v['n']}/{(v['avg_r'] or 0):+.2f}" for k, v in f.items() if isinstance(v, dict))
        for f in res["folds"])]
    print("\n".join(lines))
    if a.out:
        Path(a.out).mkdir(parents=True, exist_ok=True)
        (Path(a.out) / "ev_oos.json").write_text(json.dumps(res, indent=1))
        (Path(a.out) / "ev_oos.md").write_text("\n".join(lines) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
