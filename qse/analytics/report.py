"""Backtest / walk-forward report writer (Markdown + JSON + CSV)."""

from __future__ import annotations

import csv
import gzip
import json
from dataclasses import asdict
from pathlib import Path
from typing import Any

import numpy as np

from qse.analytics.performance import TradeOutcome, bootstrap_expectancy_ci, breakdown, fmt, summarize

KEYS = ("signals", "filled", "fill_rate", "win_rate", "loss_rate", "profit_factor", "expectancy_r", "net_r", "net_pnl_pct",
        "max_drawdown_r", "max_consecutive_losses", "tp1_hit_rate", "tp2_hit_rate", "tp3_hit_rate", "stop_hit_rate",
        "avg_mae_r", "avg_mfe_r", "avg_minutes_to_tp1", "avg_minutes_to_sl")


def _table(rows: dict[str, dict[str, Any]], cols: tuple[str, ...]) -> str:
    head = "| key | " + " | ".join(cols) + " |\n|---|" + "---|" * len(cols) + "\n"
    body = ""
    for k, m in rows.items():
        body += f"| {k} | " + " | ".join(fmt(m.get(c)) for c in cols) + " |\n"
    return head + body


def write_report(out_dir: str, title: str, meta: dict[str, Any], full_trades: list[TradeOutcome], folds: list, records: list,
                 account_risk_pct: float, model_info: dict[str, Any] | None = None) -> Path:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    full = summarize(full_trades, account_risk_pct)
    oos_trades = [t for f in folds for t in f.oos_trades]
    oos = summarize(oos_trades, account_risk_pct)
    rs = np.array([t.r for t in oos_trades if t.filled])
    ci = bootstrap_expectancy_ci(rs)
    cols = ("signals", "filled", "win_rate", "profit_factor", "expectancy_r", "net_r", "max_drawdown_r", "tp1_hit_rate")
    md = [f"# {title}\n"]
    md.append("> All numbers are measured on historical Binance USDT-M data (data.binance.vision) with fees, slippage, "
              "funding, trade-through limit fills and conservative intra-bar ordering. Past performance does not "
              "guarantee future results.\n")
    md.append("## Setup\n")
    for k, v in meta.items():
        md.append(f"- **{k}**: {v}")
    md.append("\n## Out-of-sample (walk-forward) — the honest estimate\n")
    md.append(_table({"OOS (all folds)": oos}, KEYS[:10]))
    md.append(f"\nBootstrap 95% CI of OOS expectancy: [{fmt(ci[0])}, {fmt(ci[1])}] R per filled trade (n={rs.size}).\n")
    pol_trades = [t for f in folds for t in f.policy_trades]
    pol = summarize(pol_trades, account_risk_pct)
    prs = np.array([t.r for t in pol_trades if t.filled])
    pci = bootstrap_expectancy_ci(prs)
    md.append("\n### Deployed live policy, out-of-sample\n")
    md.append("Configured tradable threshold + calibrated EV gate (only in folds whose model passed the "
              "leakage-free inner validation), no parameter search:\n")
    md.append(_table({"policy OOS": pol}, KEYS[:10]))
    md.append(f"\nBootstrap 95% CI: [{fmt(pci[0])}, {fmt(pci[1])}] R per filled trade (n={prs.size}).\n")
    md.append("\n### Folds\n")
    md.append("| train | test | params | IS n | IS exp R | OOS n | OOS exp R | OOS PF | policy n | policy exp R | model used | model OOS brier (model/prior) | model OOS AUC |\n|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    for f in folds:
        mq = f.model_metrics.get("test", {}) if isinstance(f.model_metrics, dict) else {}
        md.append(f"| {f.train[0]}..{f.train[1]} | {f.test[0]}..{f.test[1]} | {f.params} | {f.is_metrics.get('filled', 0)} | "
                  f"{fmt(f.is_metrics.get('expectancy_r'))} | {f.oos_metrics.get('filled', 0)} | {fmt(f.oos_metrics.get('expectancy_r'))} | "
                  f"{fmt(f.oos_metrics.get('profit_factor'))} | {f.policy_metrics.get('filled', 0)} | {fmt(f.policy_metrics.get('expectancy_r'))} | "
                  f"{f.model_metrics.get('used')} | "
                  f"{fmt(mq.get('brier_model'))}/{fmt(mq.get('brier_prior'))} | {fmt(mq.get('auc_model'))} |")
    md.append("\n## Full period with the configured defaults (in-sample for any tuned parameter)\n")
    md.append(_table({"full period": full}, KEYS))
    for key, name in (("strategy", "Strategy"), ("regime", "Regime"), ("direction", "Long / Short"), ("symbol", "Symbol")):
        md.append(f"\n### {name} performance (full period)\n")
        md.append(_table(breakdown(full_trades, key, account_risk_pct), cols))
    md.append("\n### OOS by strategy\n")
    md.append(_table(breakdown(oos_trades, "strategy", account_risk_pct), cols))
    # raw candidate diagnostics (all candidates above the floor, before any threshold)
    fil = [r for r in records if r.fill_ts is not None and r.realized_r is not None]
    if fil:
        md.append("\n## Raw candidate diagnostics (every recorded candidate, no threshold)\n")
        md.append("| score bucket | n filled | mean R | TP1 rate |\n|---|---|---|---|")
        for lo, hi in ((0, 30), (30, 40), (40, 50), (50, 60), (60, 70), (70, 101)):
            sub = [r for r in fil if lo <= r.score < hi]
            if sub:
                md.append(f"| {lo}-{hi} | {len(sub)} | {fmt(float(np.mean([r.realized_r for r in sub])))} | "
                          f"{fmt(float(np.mean([r.tp_hit >= 1 for r in sub])))} |")
    if model_info:
        md.append("\n## Calibration model\n")
        md.append("```json\n" + json.dumps(model_info, indent=1, default=str) + "\n```")
    path = out / "report.md"
    path.write_text("\n".join(md) + "\n", encoding="utf-8")
    (out / "summary.json").write_text(json.dumps({"meta": meta, "full": full, "oos": oos, "oos_ci": ci, "policy_oos": pol, "policy_ci": pci,
                                                  "folds": [{"train": f.train, "test": f.test, "params": f.params,
                                                             "is": f.is_metrics, "oos": f.oos_metrics, "policy": f.policy_metrics,
                                                             "model": f.model_metrics}
                                                            for f in folds], "model": model_info}, indent=1, default=str),
                                      encoding="utf-8")
    with open(out / "trades_full.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["id", "symbol", "direction", "strategy", "regime", "published_ts", "fill_ts", "close_ts", "state", "tp_hit", "r", "mae_r", "mfe_r"])
        for t in full_trades:
            w.writerow([t.id, t.symbol, t.direction, t.strategy, t.regime, t.published_ts, t.fill_ts, t.close_ts, t.state, t.tp_hit,
                        round(t.r, 4), round(t.mae_r, 3), round(t.mfe_r, 3)])
    save_records(out_dir, records)
    return path


def save_records(out_dir: str, records: list) -> Path:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    p = out / "records.jsonl.gz"
    tmp = out / "records.jsonl.gz.part"
    with gzip.open(tmp, "wt", encoding="utf-8") as fh:
        for r in records:
            fh.write(json.dumps(asdict(r)) + "\n")
    tmp.replace(p)
    return p


def load_records(path: str) -> list:
    from qse.backtest.engine import CandidateRecord

    out = []
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        for line in fh:
            d = json.loads(line)
            d["exits"] = [tuple(x) for x in d.get("exits", [])]
            out.append(CandidateRecord(**d))
    return out
