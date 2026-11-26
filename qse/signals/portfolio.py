"""Portfolio Correlation & Risk Manager.

Controls total open risk even though the engine only publishes signals:
max concurrent signals, per-direction caps, correlation-weighted same-direction exposure,
daily loss limit, consecutive-loss throttling (higher threshold + reduced risk) and
per-symbol cooldowns. The same object is used live and in the backtest's portfolio phase.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Callable

import numpy as np

from qse.config import PortfolioConfig
from qse.utils.mathx import rolling_corr
from qse.utils.timeutil import DAY_MS


@dataclass(slots=True)
class Exposure:
    signal_id: str
    symbol: str
    direction: int
    risk_mult: float
    opened_ts: int
    filled: bool = False


@dataclass
class PortfolioDecision:
    ok: bool
    reasons: list[str] = field(default_factory=list)
    risk_multiplier: float = 1.0
    threshold_bump: float = 0.0


class PortfolioManager:
    def __init__(self, cfg: PortfolioConfig, returns_fn: Callable[[str, int], np.ndarray | None] | None = None) -> None:
        self.cfg = cfg
        self.returns_fn = returns_fn
        self.active: dict[str, Exposure] = {}
        self.daily_r: dict[int, float] = defaultdict(float)
        self.consecutive_losses = 0
        self.cooldowns: dict[tuple[str, int], int] = {}

    # ------------------------------------------------------------------
    def throttle(self) -> tuple[float, float]:
        """(risk multiplier, threshold bump) from the consecutive-loss state."""
        c = self.cfg
        if self.consecutive_losses >= c.consecutive_loss_threshold:
            extra = self.consecutive_losses - c.consecutive_loss_threshold
            mult = max(0.25, c.consecutive_loss_risk_mult * (0.85 ** extra))
            return mult, c.consecutive_loss_threshold_bump
        return 1.0, 0.0

    def correlation(self, a: str, b: str, now_ts: int) -> float:
        if a == b:
            return 1.0
        if self.returns_fn is None:
            return 0.5  # unknown: assume moderate correlation (crypto majors are usually correlated)
        ra = self.returns_fn(a, now_ts)
        rb = self.returns_fn(b, now_ts)
        if ra is None or rb is None:
            return 0.5
        k = min(ra.size, rb.size, self.cfg.corr_window_bars)
        if k < 30:
            return 0.5
        return rolling_corr(ra[-k:], rb[-k:])

    def check(self, symbol: str, direction: int, now_ts: int) -> PortfolioDecision:
        c = self.cfg
        reasons: list[str] = []
        day = now_ts // DAY_MS
        if self.daily_r[day] <= -c.daily_loss_limit_r:
            reasons.append(f"daily loss limit reached ({self.daily_r[day]:.1f}R)")
        if len(self.active) >= c.max_active_signals:
            reasons.append(f"max active signals ({c.max_active_signals})")
        same_dir = [e for e in self.active.values() if e.direction == direction]
        if len(same_dir) >= c.max_per_direction:
            reasons.append(f"max {('LONG' if direction > 0 else 'SHORT')} signals ({c.max_per_direction})")
        cd = self.cooldowns.get((symbol, direction))
        if cd is not None and now_ts < cd:
            reasons.append(f"cooldown until {(cd - now_ts) / 60000:.0f} more minutes")
        mult, bump = self.throttle()
        corr_risk = 0.0
        for e in same_dir:
            rho = self.correlation(symbol, e.symbol, now_ts)
            if rho >= c.corr_threshold * 0.6:
                corr_risk += max(0.0, rho) * e.risk_mult
        if corr_risk + mult > c.max_correlated_risk_r:
            reasons.append(f"correlated same-direction exposure {corr_risk + mult:.2f}R > {c.max_correlated_risk_r}R")
        return PortfolioDecision(not reasons, reasons, mult, bump)

    def open(self, signal_id: str, symbol: str, direction: int, risk_mult: float, ts: int) -> None:
        self.active[signal_id] = Exposure(signal_id, symbol, direction, risk_mult, ts)

    def mark_filled(self, signal_id: str) -> None:
        if signal_id in self.active:
            self.active[signal_id].filled = True

    def close(self, signal_id: str, ts: int, realized_r: float | None, outcome: str) -> None:
        e = self.active.pop(signal_id, None)
        if e is None:
            return
        c = self.cfg
        if realized_r is not None and e.filled:
            r = realized_r * e.risk_mult
            self.daily_r[ts // DAY_MS] += r
            if r < 0:
                self.consecutive_losses += 1
            elif r > 0:
                self.consecutive_losses = 0
        minutes = c.cooldown_after_stop_min if outcome == "STOPPED" else (
            c.cooldown_after_cancel_min if outcome in ("CANCELLED", "INVALIDATED") else c.cooldown_after_close_min)
        self.cooldowns[(e.symbol, e.direction)] = ts + int(minutes * 60_000)

    def snapshot(self) -> dict:
        return {
            "active": len(self.active),
            "long": sum(1 for e in self.active.values() if e.direction > 0),
            "short": sum(1 for e in self.active.values() if e.direction < 0),
            "consecutive_losses": self.consecutive_losses,
            "today_r": round(next(iter(sorted(self.daily_r.items())[-1:]), (0, 0.0))[1], 3) if self.daily_r else 0.0,
        }


def log_returns(closes: np.ndarray) -> np.ndarray:
    c = closes[np.isfinite(closes) & (closes > 0)]
    return np.diff(np.log(c)) if c.size > 1 else np.empty(0)

