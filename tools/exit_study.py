"""Exit-policy study: the same published signals managed with different exit rules.

Phase 1 of the backtest is run once; every published signal is forked into shadow copies that
differ only in post-publication management (break-even triggers, scale-outs, targets pulled
closer to the entry). Results are compared at portfolio level (same rules as the live engine)
and paired trade-by-trade against the current rules, with bootstrap confidence intervals and a
split into two time halves.

    python tools/exit_study.py --start 2026-10-01 --end 2026-11-25 --out reports/exit_study
    python tools/exit_study.py --records reports/exit_study/records.jsonl.gz --out reports/exit_study
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from qse.analytics.performance import summarize  # noqa: E402
from qse.analytics.report import load_records, save_records  # noqa: E402
from qse.backtest.engine import CandidateRecord, PortfolioSimulator, load_closes, run_phase1  # noqa: E402
from qse.backtest.walkforward import to_trades  # noqa: E402
from qse.config import AppConfig, load_config  # noqa: E402
from qse.learning.registry import ModelRegistry  # noqa: E402
from qse.logging_setup import setup_logging  # noqa: E402
from qse.utils.timeutil import DAY_MS, parse_date  # noqa: E402

VARIANTS: dict[str, dict] = {
    "be_1.0R": {"risk": {"be_trigger_r": 1.0}},
    "be_1.5R": {"risk": {"be_trigger_r": 1.5}},
    "be_75%TP1": {"risk": {"be_trigger_tp1_frac": 0.75}},
    "scale50%_0.7R": {"risk": {"scale_out_r": 0.7, "scale_out_frac": 0.5}},
    "scale50%_1.0R": {"risk": {"scale_out_r": 1.0, "scale_out_frac": 0.5}},
    "scale50%_1.2R": {"risk": {"scale_out_r": 1.2, "scale_out_frac": 0.5}},
    "scale33%_1.0R": {"risk": {"scale_out_r": 1.0, "scale_out_frac": 0.33}},
    "tp_pull_0.15ATR": {"tp_pull_atr": 0.15},
    "tp_pull_0.30ATR": {"tp_pull_atr": 0.30},
    "scale50%_1.0R+pull0.3": {"tp_pull_atr": 0.30, "risk": {"scale_out_r": 1.0, "scale_out_frac": 0.5}},
    "inv_close_exit": {"risk": {"exit_on_invalidation_close": True}},
}

KEYS = ("filled", "win_rate", "expectancy_r", "net_r", "profit_factor", "max_drawdown_r", "tp1_hit_rate", "stop_hit_rate")


def as_variant(rec: CandidateRecord, name: str) -> CandidateRecord:
    v = rec.variants.get(name)
    if name == "base" or v is None:
        return rec
    return dataclasses.replace(rec, state=v["state"], realized_r=v["realized_r"], close_ts=v["close_ts"], fill_ts=v["fill_ts"],
                               tp_hit=v["tp_hit"], mfe_r=v["mfe_r"], mae_r=v["mae_r"], close_reason=v.get("close_reason", ""))


def portfolio(cfg: AppConfig, recs: list[CandidateRecord], closes, start: int, end: int, model=None):
    return PortfolioSimulator(cfg, closes).run(recs, model=model, start=start, end=end)


def paired(base_res, recs_by_id: dict[str, CandidateRecord], name: str, rng: np.random.Generator) -> dict:
    diffs = []
    for tr in base_res:
        if not tr.rec.filled:
            continue
        v = as_variant(recs_by_id[tr.rec.id], name)
        if v.realized_r is None or tr.rec.realized_r is None:
            continue
        diffs.append((v.realized_r - tr.rec.realized_r) * tr.risk_mult)
    d = np.array(diffs)
    if d.size == 0:
        return {}
    boots = rng.choice(d, size=(4000, d.size), replace=True).mean(axis=1)
    return {"n": int(d.size), "mean_diff_r": float(d.mean()), "ci95": [float(np.percentile(boots, 2.5)), float(np.percentile(boots, 97.5))],
            "better": int((d > 1e-9).sum()), "worse": int((d < -1e-9).sum())}


def analyse(cfg: AppConfig, records: list[CandidateRecord], start: int, end: int, out: Path) -> dict:
    names = ["base"] + sorted({n for r in records for n in r.variants})
    closes = load_closes(cfg, sorted({r.symbol for r in records}), start, end)
    by_id = {r.id: r for r in records}
    mid = start + (end - start) // 2
    split = start + int(0.8 * (end - start))  # the shipped model was trained before this (same split as the backtest runner)
    reg = ModelRegistry(cfg.learning.models_dir)
    model = reg.load_active()
    rng = np.random.default_rng(7)
    res: dict = {"period": [start, end], "variants": {}}
    base_sel = portfolio(cfg, records, closes, start, end)
    base_sel_ev = portfolio(cfg, records, closes, split, end, model)
    for name in names:
        recs = [as_variant(r, name) for r in records]
        row = {}
        for label, a, b, m in (("all", start, end, None), ("h1", start, mid, None), ("h2", mid, end, None), ("ev_gate", split, end, model)):
            s = summarize(to_trades(portfolio(cfg, recs, closes, a, b, m)))
            row[label] = {k: s.get(k) for k in KEYS}
        if name != "base":
            row["paired_all"] = paired(base_sel, by_id, name, rng)
            row["paired_ev_gate"] = paired(base_sel_ev, by_id, name, rng)
        res["variants"][name] = row
    # EV-threshold sweep on the model's holdout (current exit rules vs each variant)
    days = (end - split) / DAY_MS
    res["ev_sweep"] = {}
    for name in names:
        recs = [as_variant(r, name) for r in records]
        sweep = {}
        for thr in (-9.0, -0.2, -0.1, -0.05, 0.0):
            cfg.planning.risk.min_ev_r = thr
            s = summarize(to_trades(portfolio(cfg, recs, closes, split, end, model)))
            sweep[str(thr)] = {"per_day": (s.get("filled") or 0) / days, "avg_r": s.get("expectancy_r"), "net_r": s.get("net_r")}
        res["ev_sweep"][name] = sweep
    cfg.planning.risk.min_ev_r = 0.0
    (out / "exit_study.json").write_text(json.dumps(res, indent=1))
    lines = ["# Exit-policy study", "", f"Period {start} .. {end} (ms). Same published signals; only exit management differs.", "",
             "| variant | trades | win % | avg R | net R | PF | max DD R | TP1 % | full stop % | avg R H1 | avg R H2 | paired ΔR/trade [95% CI] | avg R (EV gate) | paired ΔR EV gate |",
             "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for name, row in res["variants"].items():
        a, p, pe = row["all"], row.get("paired_all", {}), row.get("paired_ev_gate", {})
        ci = f"{p['mean_diff_r']:+.3f} [{p['ci95'][0]:+.3f}, {p['ci95'][1]:+.3f}]" if p else "—"
        cie = f"{pe['mean_diff_r']:+.3f} [{pe['ci95'][0]:+.3f}, {pe['ci95'][1]:+.3f}]" if pe else "—"
        lines.append(f"| {name} | {a['filled']} | {100 * (a['win_rate'] or 0):.1f} | {a['expectancy_r'] or 0:+.3f} | {a['net_r'] or 0:+.1f} | "
                     f"{a['profit_factor'] or 0:.2f} | {a['max_drawdown_r'] or 0:.1f} | {100 * (a['tp1_hit_rate'] or 0):.1f} | "
                     f"{100 * (a['stop_hit_rate'] or 0):.1f} | {row['h1']['expectancy_r'] or 0:+.3f} | {row['h2']['expectancy_r'] or 0:+.3f} | {ci} | "
                     f"{row['ev_gate']['expectancy_r'] or 0:+.3f} ({row['ev_gate']['filled']}) | {cie} |")
    lines += ["", f"EV threshold sweep on the model holdout ({days:.1f} days): filled trades/day and avg R", "",
              "| variant | " + " | ".join(f"EV ≥ {t}" for t in ("off", "-0.2", "-0.1", "-0.05", "0")) + " |", "|---|---|---|---|---|---|"]
    for name, sw in res["ev_sweep"].items():
        lines.append(f"| {name} | " + " | ".join(f"{v['per_day']:.1f}/d, {v['avg_r'] or 0:+.3f}R" for v in sw.values()) + " |")
    (out / "exit_study.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))
    return res


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=None)
    ap.add_argument("--start", default="2026-10-01")
    ap.add_argument("--end", default="2026-11-25")
    ap.add_argument("--out", default="reports/exit_study")
    ap.add_argument("--records", default=None)
    ap.add_argument("--workers", type=int, default=0)
    ap.add_argument("--symbols", default="", help="comma separated (default: the backtest universe)")
    ap.add_argument("--variants", default="", help="comma separated subset of VARIANTS (default: all)")
    a = ap.parse_args()
    if a.variants:
        keep = [v.strip() for v in a.variants.split(",") if v.strip()]
        unknown = [v for v in keep if v not in VARIANTS]
        if unknown:
            raise SystemExit(f"unknown variants: {unknown}")
        for k in list(VARIANTS):
            if k not in keep:
                del VARIANTS[k]
    cfg = load_config(a.config, dotenv=None) if a.config else AppConfig()
    setup_logging(json_format=False)
    start, end = parse_date(a.start), parse_date(a.end) + DAY_MS - 1
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    if a.records:
        records = load_records(a.records)
    else:
        syms = [s.strip().upper() for s in a.symbols.split(",") if s.strip()] or None
        records, _ = run_phase1(cfg, start, end, symbols=syms, workers=a.workers, variants=VARIANTS)
        save_records(str(out), records)
    analyse(cfg, records, start, end, out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
