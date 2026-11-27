"""Walk-forward validation and out-of-sample evaluation.

For each fold: train window -> (a) fit the calibrated meta-model on train outcomes,
(b) pick the tradable score threshold / min net R:R / EV gate on train data with a minimum
trade count, then evaluate *unchanged* on the following test window. Only OOS results are
reported as the system's expected performance; IS results are shown to expose overfitting.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

import numpy as np

from qse.analytics.performance import TradeOutcome, summarize
from qse.backtest.engine import CandidateRecord, PortfolioSimulator, TradeResult
from qse.config import AppConfig
from qse.learning.model import CalibratedModel, auc, brier, train_model
from qse.utils.timeutil import DAY_MS, date_str

log = logging.getLogger(__name__)


def to_trades(results: list[TradeResult]) -> list[TradeOutcome]:
    out = []
    for tr in results:
        r = tr.rec
        out.append(TradeOutcome(r.id, r.symbol, r.direction, r.strategy, r.regime, r.published_ts or 0, r.fill_ts, r.close_ts, r.state,
                         r.tp_hit, len(r.targets), tr.r if r.filled else 0.0, r.mae_r, r.mfe_r, list(r.exits)))
    return out


@dataclass
class FoldResult:
    train: tuple[str, str]
    test: tuple[str, str]
    params: dict[str, Any]
    is_metrics: dict[str, Any]
    oos_metrics: dict[str, Any]
    model_metrics: dict[str, Any] = field(default_factory=dict)
    oos_trades: list[TradeOutcome] = field(default_factory=list)
    policy_metrics: dict[str, Any] = field(default_factory=dict)
    policy_trades: list[TradeOutcome] = field(default_factory=list)


def objective(m: dict[str, Any], min_trades: int) -> float:
    n = m.get("filled", 0)
    if n < min_trades:
        return -1e9 + n
    # expectancy scaled by sqrt(n): favours robust, repeatable edges over tiny lucky samples
    return float(m["expectancy_r"]) * np.sqrt(n)


def model_quality(model: CalibratedModel, recs: list[CandidateRecord]) -> dict[str, float]:
    fil = [r for r in recs if r.fill_ts is not None and r.realized_r is not None]
    if not fil:
        return {}
    y = np.array([1.0 if r.tp_hit >= 1 else 0.0 for r in fil])
    p_model = model.predict_records(fil)
    p_prior = np.array([r.p_tp1_prior for r in fil])
    return {"n": len(fil), "brier_model": brier(p_model, y), "brier_prior": brier(p_prior, y), "auc_model": auc(p_model, y),
            "auc_prior": auc(p_prior, y), "mean_pred": float(p_model.mean()), "base_rate": float(y.mean())}


def walk_forward(cfg: AppConfig, records: list[CandidateRecord], start_ms: int, end_ms: int,
                 closes: dict | None = None) -> list[FoldResult]:
    wf = cfg.backtest.walk_forward
    sim = PortfolioSimulator(cfg, closes)
    folds: list[FoldResult] = []
    t = start_ms
    fold_i = 0
    while t + (wf.train_days + wf.test_days) * DAY_MS <= end_ms + DAY_MS // 2:
        tr0, tr1 = t, t + wf.train_days * DAY_MS
        te0, te1 = tr1, min(end_ms, tr1 + wf.test_days * DAY_MS)
        train_recs = [r for r in records if r.published_ts is not None and tr0 <= r.published_ts < tr1]
        test_recs = [r for r in records if r.published_ts is not None and te0 <= r.published_ts < te1]
        model = None
        mq: dict[str, Any] = {}
        try:
            # leakage-free model selection: fit on the first 70% of the train window (outcomes closed
            # before the inner split), validate on the last 30%; the test window is never consulted.
            inner = tr0 + int(0.7 * (tr1 - tr0))
            fit_recs = [r for r in train_recs if r.close_ts is not None and r.close_ts < inner]
            val_recs = [r for r in train_recs if r.published_ts >= inner and r.close_ts is not None and r.close_ts < tr1]
            model = train_model(fit_recs, f"wf{fold_i}", l2=cfg.learning.l2, prior_strength=cfg.learning.prior_strength)
            mq = {"inner_val": model_quality(model, val_recs), "test": model_quality(model, test_recs)}
            iv = mq["inner_val"]
            mq["used"] = bool(iv) and iv.get("n", 0) >= cfg.learning.min_samples and \
                iv["brier_model"] <= iv["brier_prior"] - cfg.learning.min_brier_improvement
            if not mq["used"]:
                model = None
        except ValueError as e:
            mq = {"error": str(e), "used": False}
        best = None
        grid = []
        for thr in wf.score_thresholds:
            for mrr in wf.min_rr_values:
                for use_model in ((False, True) if model is not None else (False,)):
                    res = sim.run(train_recs, threshold=thr, min_rr=mrr, model=model if use_model else None, start=tr0, end=tr1)
                    m = summarize(to_trades(res), cfg.planning.risk.account_risk_pct)
                    obj = objective(m, wf.min_trades_train)
                    grid.append((obj, thr, mrr, use_model, m))
                    if best is None or obj > best[0]:
                        best = (obj, thr, mrr, use_model, m)
        assert best is not None
        _, thr, mrr, use_model, is_m = best
        oos = sim.run(test_recs, threshold=thr, min_rr=mrr, model=model if use_model else None, start=te0, end=te1)
        oos_trades = to_trades(oos)
        oos_m = summarize(oos_trades, cfg.planning.risk.account_risk_pct)
        # the policy the live engine actually runs: configured threshold + calibrated EV gate when a
        # validated model exists (no parameter search)
        pol = sim.run(test_recs, model=model, start=te0, end=te1)
        policy_trades = to_trades(pol)
        policy_m = summarize(policy_trades, cfg.planning.risk.account_risk_pct)
        folds.append(FoldResult((date_str(tr0), date_str(tr1 - 1)), (date_str(te0), date_str(te1 - 1)),
                                {"score_threshold": thr, "min_rr": mrr, "ev_gate_model": use_model}, is_m, oos_m, mq, oos_trades,
                                policy_m, policy_trades))
        log.info("walk-forward fold", extra={"data": {"fold": fold_i, "params": folds[-1].params,
                                                      "is_exp": is_m.get("expectancy_r"), "oos_exp": oos_m.get("expectancy_r"),
                                                      "oos_n": oos_m.get("filled")}})
        t += wf.test_days * DAY_MS
        fold_i += 1
    return folds
