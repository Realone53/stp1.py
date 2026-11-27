"""Performance Analytics: everything is computed from realised outcomes (never assumed)."""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Iterable

import numpy as np


@dataclass
class TradeOutcome:
    """Minimal outcome view used by the metrics (works for backtest results and live DB rows)."""

    id: str
    symbol: str
    direction: str
    strategy: str
    regime: str
    published_ts: int
    fill_ts: int | None
    close_ts: int | None
    state: str
    tp_hit: int
    n_targets: int
    r: float  # realised R (already scaled by risk multiplier); 0 if never filled
    mae_r: float = 0.0
    mfe_r: float = 0.0
    exits: list[tuple[int, float, float, str]] = field(default_factory=list)

    @property
    def filled(self) -> bool:
        return self.fill_ts is not None


def max_drawdown(curve: np.ndarray) -> float:
    if curve.size == 0:
        return 0.0
    peak = np.maximum.accumulate(np.concatenate([[0.0], curve]))
    dd = peak - np.concatenate([[0.0], curve])
    return float(dd.max())


def max_consecutive_losses(rs: Iterable[float]) -> int:
    best = cur = 0
    for r in rs:
        if r < 0:
            cur += 1
            best = max(best, cur)
        elif r > 0:
            cur = 0
    return best


def summarize(trades: list[TradeOutcome], account_risk_pct: float = 1.0) -> dict[str, Any]:
    published = len(trades)
    filled = [t for t in trades if t.filled and t.close_ts is not None]
    filled.sort(key=lambda t: t.close_ts or 0)
    rs = np.array([t.r for t in filled], dtype=float)
    n = rs.size
    out: dict[str, Any] = {"signals": published, "filled": n, "fill_rate": n / published if published else 0.0}
    states: dict[str, int] = defaultdict(int)
    for t in trades:
        states[t.state] += 1
    out["states"] = dict(states)
    if n == 0:
        return out
    wins, losses = rs[rs > 0], rs[rs < 0]
    gp, gl = float(wins.sum()), float(-losses.sum())
    curve = np.cumsum(rs)
    out.update(
        win_rate=float((rs > 0).mean()),
        loss_rate=float((rs < 0).mean()),
        breakeven_rate=float((rs == 0).mean()),
        profit_factor=gp / gl if gl > 0 else float("inf"),
        expectancy_r=float(rs.mean()),
        avg_win_r=float(wins.mean()) if wins.size else 0.0,
        avg_loss_r=float(losses.mean()) if losses.size else 0.0,
        net_r=float(rs.sum()),
        net_pnl_pct=float(rs.sum() * account_risk_pct),
        max_drawdown_r=max_drawdown(curve),
        max_drawdown_pct=max_drawdown(curve) * account_risk_pct,
        max_consecutive_losses=max_consecutive_losses(rs),
        tp1_hit_rate=float(np.mean([t.tp_hit >= 1 for t in filled])),
        tp2_hit_rate=float(np.mean([t.tp_hit >= 2 for t in filled if t.n_targets >= 2])) if any(t.n_targets >= 2 for t in filled) else 0.0,
        tp3_hit_rate=float(np.mean([t.tp_hit >= 3 for t in filled if t.n_targets >= 3])) if any(t.n_targets >= 3 for t in filled) else 0.0,
        stop_hit_rate=float(np.mean([t.state == "STOPPED" for t in filled])),
        avg_mae_r=float(np.mean([t.mae_r for t in filled])),
        avg_mfe_r=float(np.mean([t.mfe_r for t in filled])),
        sharpe_per_trade=float(rs.mean() / rs.std()) if rs.std() > 0 else 0.0,
    )
    t_tp, t_sl = [], []
    for t in filled:
        if t.fill_ts is None:
            continue
        for ts, _px, _fr, why in t.exits:
            if why == "TP1":
                t_tp.append((ts - t.fill_ts) / 60000)
                break
        if t.state == "STOPPED" and t.close_ts:
            t_sl.append((t.close_ts - t.fill_ts) / 60000)
    out["avg_minutes_to_tp1"] = float(np.mean(t_tp)) if t_tp else None
    out["avg_minutes_to_sl"] = float(np.mean(t_sl)) if t_sl else None
    return out


def breakdown(trades: list[TradeOutcome], key: str, account_risk_pct: float = 1.0) -> dict[str, dict[str, Any]]:
    groups: dict[str, list[TradeOutcome]] = defaultdict(list)
    for t in trades:
        groups[str(getattr(t, key))].append(t)
    return {k: summarize(v, account_risk_pct) for k, v in sorted(groups.items())}


def bootstrap_expectancy_ci(rs: np.ndarray, n_boot: int = 2000, alpha: float = 0.05, seed: int = 7) -> tuple[float, float]:
    if rs.size < 5:
        return float("nan"), float("nan")
    rng = np.random.default_rng(seed)
    means = rng.choice(rs, size=(n_boot, rs.size), replace=True).mean(axis=1)
    return float(np.quantile(means, alpha / 2)), float(np.quantile(means, 1 - alpha / 2))


def fmt(x: Any, nd: int = 3) -> str:
    if x is None:
        return "-"
    if isinstance(x, float):
        if math.isinf(x):
            return "inf"
        if math.isnan(x):
            return "nan"
        return f"{x:.{nd}f}"
    return str(x)
