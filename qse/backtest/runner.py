"""Backtest orchestration used by the CLI: Phase 1 -> Phase 2 -> walk-forward -> calibration -> report."""

from __future__ import annotations

import logging
import time
from pathlib import Path
from typing import Any

from qse.analytics.report import load_records, save_records, write_report
from qse.backtest.engine import CandidateRecord, PortfolioSimulator, load_closes, run_phase1
from qse.analytics.performance import summarize
from qse.backtest.walkforward import model_quality, to_trades, walk_forward
from qse.config import AppConfig
from qse.learning.model import train_model
from qse.learning.registry import ModelRegistry
from qse.utils.timeutil import date_str, parse_date

log = logging.getLogger(__name__)


def calibrate_and_register(cfg: AppConfig, records: list[CandidateRecord], end_ms: int, start_ms: int,
                           closes: dict | None = None) -> dict[str, Any]:
    """Train on the first 80% of the period, validate on the last 20%; activate only if it beats the prior."""
    split = start_ms + int(0.8 * (end_ms - start_ms))
    train = [r for r in records if r.close_ts is not None and r.close_ts < split]
    hold = [r for r in records if r.published_ts is not None and r.published_ts >= split]
    version = time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    try:
        model = train_model(train, version, l2=cfg.learning.l2, prior_strength=cfg.learning.prior_strength)
    except ValueError as e:
        return {"error": str(e)}
    q_train = model_quality(model, train)
    q_hold = model_quality(model, hold)
    ok = bool(q_hold) and q_hold.get("n", 0) >= cfg.learning.min_samples and \
        q_hold["brier_model"] <= q_hold["brier_prior"] - cfg.learning.min_brier_improvement
    validation = {"train": q_train, "holdout": q_hold, "split": date_str(split), "passed": ok}
    # what the live policy (configured threshold + this model's EV gate) would have done on the holdout
    sim = PortfolioSimulator(cfg, closes)
    for name, mdl in (("holdout_policy_with_model", model), ("holdout_policy_without_model", None)):
        res = sim.run(hold, model=mdl, start=split, end=end_ms + 1)
        m = summarize(to_trades(res), cfg.planning.risk.account_risk_pct)
        validation[name] = {k: m.get(k) for k in ("signals", "filled", "win_rate", "profit_factor", "expectancy_r", "net_r", "max_drawdown_r")}
    reg = ModelRegistry(cfg.learning.models_dir)
    activate = ok
    cur = reg.active_version()
    if ok and cur:
        try:
            cur_n = reg.load(cur).n_train
        except Exception:
            cur_n = 0
        if model.n_train < cur_n:
            # never silently replace a model trained on more data (e.g. after a small test run)
            activate = False
            validation["not_activated_reason"] = (f"active model {cur} was trained on more trades ({cur_n} > {model.n_train}); "
                                                  f"activate explicitly with: model activate {version}")
    reg.save(model, validation, activate=activate)
    return {"version": version, "activated": activate, **validation}


def run(cfg: AppConfig, start: str, end: str, symbols: list[str] | None, out_dir: str, workers: int = 0,
        records_path: str | None = None) -> Path:
    start_ms, end_ms = parse_date(start), parse_date(end)
    if records_path:
        records = load_records(records_path)
        stats: dict[str, Any] = {"loaded_from": records_path}
    else:
        records, stats = run_phase1(cfg, start_ms, end_ms, symbols, workers)
        save_records(out_dir, records)  # persist immediately: phase 1 is the expensive part
    syms = sorted({r.symbol for r in records})
    closes = load_closes(cfg, syms, start_ms, end_ms)
    sim = PortfolioSimulator(cfg, closes)
    full = sim.run(records, start=start_ms, end=end_ms + 1)
    folds = walk_forward(cfg, records, start_ms, end_ms, closes)
    model_info = calibrate_and_register(cfg, records, end_ms, start_ms, closes)
    filled = [r for r in records if r.fill_ts is not None]
    meta = {
        "period": f"{start} .. {end}",
        "symbols (pool)": ", ".join(stats.get("pool", syms)),
        "candidates recorded (score >= floor)": len(records),
        "published": sum(1 for r in records if r.published_ts is not None),
        "filled": len(filled),
        "fees": f"maker {cfg.planning.risk.maker_fee * 100:.3f}% / taker {cfg.planning.risk.taker_fee * 100:.3f}%",
        "limit fill model": f"trade-through >= {cfg.backtest.limit_trade_through_ticks} tick / {cfg.backtest.limit_trade_through_bps} bps",
        "intra-bar ordering": "1m bars; ambiguous bars simulated both ways, worse outcome kept",
        "order-flow data": "kline taker-buy volume (REAL_BAR); no tick/L2 history in this backtest",
        "phase-1 seconds": round(float(stats.get("elapsed_s", 0.0)), 1),
        "default tradable threshold (B)": cfg.scoring.grade_thresholds["B"],
    }
    path = write_report(out_dir, "QSE Backtest & Walk-Forward Report", meta, to_trades(full), folds, records,
                        cfg.planning.risk.account_risk_pct, model_info)
    log.info("report written", extra={"data": {"path": str(path)}})
    return path

