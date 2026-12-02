"""News & market risk: BTC/ETH shocks, correlation, funding, OI, long/short crowding,
liquidation cascades, scheduled economic events, exchange maintenance / API health.

BTC moves against an altcoin signal are penalised in proportion to the alt's measured
correlation with BTC; uncorrelated alts are not auto-rejected.
"""

from __future__ import annotations

import json
import logging
import math
import os
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np

from qse.config import MarketRiskConfig
from qse.data.bars import BarView
from qse.models import DerivativesSnapshot, Direction, Evidence
from qse.utils.mathx import clamp, rolling_corr
from qse.utils.timeutil import parse_date

log = logging.getLogger(__name__)


@dataclass(slots=True)
class EconomicEvent:
    name: str
    ts: int
    impact: str
    before_min: float
    after_min: float


class EventCalendar:
    """User-maintained calendar (YAML). Binance does not provide macro events; nothing is invented."""

    def __init__(self, path: str) -> None:
        self.path = Path(path)
        self._mtime = 0.0
        self.events: list[EconomicEvent] = []
        self.reload()

    def reload(self) -> None:
        try:
            st = os.stat(self.path)
        except FileNotFoundError:
            self.events = []
            return
        if st.st_mtime == self._mtime:
            return
        self._mtime = st.st_mtime
        try:
            text = self.path.read_text(encoding="utf-8")
            if self.path.suffix.lower() == ".json":
                data = json.loads(text) or {}
            else:
                try:
                    import yaml
                except ImportError:
                    log.warning("PyYAML not installed: cannot read %s (use a .json calendar or pip install PyYAML)", self.path)
                    self.events = []
                    return
                data = yaml.safe_load(text) or {}
            evs = []
            for e in data.get("events", []) or []:
                evs.append(EconomicEvent(str(e["name"]), parse_date(str(e["time"])), str(e.get("impact", "high")).lower(),
                                         float(e.get("before_min", 15)), float(e.get("after_min", 30))))
            self.events = sorted(evs, key=lambda x: x.ts)
            log.info("event calendar loaded", extra={"data": {"events": len(self.events)}})
        except Exception:
            log.exception("failed to parse event calendar %s", self.path)

    def blackout(self, ts: int, min_impact: str = "high") -> EconomicEvent | None:
        order = {"low": 0, "medium": 1, "high": 2}
        for e in self.events:
            if order.get(e.impact, 2) < order.get(min_impact, 2):
                continue
            if e.ts - e.before_min * 60_000 <= ts <= e.ts + e.after_min * 60_000:
                return e
        return None


@dataclass(slots=True)
class MarketRiskState:
    btc_ret5_z: float = 0.0
    btc_ret15_pct: float = 0.0
    btc_shock: int = 0
    btc_shock_extreme: bool = False
    eth_shock: int = 0
    alt_corr: float = 0.0
    is_btc: bool = False
    funding_rate: float = float("nan")
    next_funding_ts: int = 0
    ls_global: float = float("nan")
    ls_top: float = float("nan")
    event: EconomicEvent | None = None
    exchange_degraded: bool = False
    degraded_reason: str = ""
    symbol_status_ok: bool = True
    liq_cascade: int = 0  # +1 short squeeze cascade, -1 long liquidation cascade
    notes: list[str] = field(default_factory=list)

    def evidence(self, direction: Direction, cfg: MarketRiskConfig) -> list[Evidence]:
        d = direction.sign
        ev: list[Evidence] = []
        if self.btc_shock and not self.is_btc:
            w = clamp(self.alt_corr / max(cfg.alt_corr_threshold, 1e-6), 0.0, 1.5)
            if self.btc_shock == d:
                ev.append(Evidence("mtf", "risk:btc_shock", 0.25 * w, f"BTC impulse in trade direction (corr {self.alt_corr:.2f})", features=("btc_ret",)))
            else:
                ev.append(Evidence("mtf", "risk:btc_shock", -0.9 * w, f"BTC shock against trade (z={self.btc_ret5_z:.1f}, corr {self.alt_corr:.2f})", features=("btc_ret",)))
        fr = self.funding_rate
        if math.isfinite(fr):
            if fr * d >= cfg.funding_extreme:
                ev.append(Evidence("mtf", "risk:funding", -0.45, f"Crowded {'longs' if d > 0 else 'shorts'}: funding {fr * 100:.3f}%", features=("funding",)))
            elif fr * d >= cfg.funding_elevated:
                ev.append(Evidence("mtf", "risk:funding", -0.15, f"Elevated funding {fr * 100:.3f}% against position", features=("funding",)))
            elif -fr * d >= cfg.funding_extreme:
                ev.append(Evidence("mtf", "risk:funding", 0.2, f"Opposite side crowded (funding {fr * 100:.3f}%): squeeze fuel", features=("funding",)))
        if math.isfinite(self.ls_global):
            if d > 0 and self.ls_global >= cfg.ls_ratio_extreme:
                ev.append(Evidence("mtf", "risk:ls", -0.2, f"Retail long-heavy (L/S {self.ls_global:.2f})", features=("ls_ratio",)))
            elif d < 0 and self.ls_global <= 1.0 / cfg.ls_ratio_extreme:
                ev.append(Evidence("mtf", "risk:ls", -0.2, f"Retail short-heavy (L/S {self.ls_global:.2f})", features=("ls_ratio",)))
        if self.liq_cascade and self.liq_cascade != d:
            ev.append(Evidence("mtf", "risk:liq_cascade", -0.35, "Active liquidation cascade against entry (sampled forceOrder data)", features=("liquidations",)))
        return ev

    def fatal(self, direction: Direction, cfg: MarketRiskConfig) -> list[str]:
        out = []
        if self.event is not None:
            out.append(f"economic event blackout: {self.event.name}")
        if self.exchange_degraded:
            out.append(f"exchange/data degraded: {self.degraded_reason}")
        if not self.symbol_status_ok:
            out.append("symbol not in TRADING status")
        if self.btc_shock_extreme and not self.is_btc and self.btc_shock == -direction.sign and self.alt_corr >= cfg.alt_corr_threshold:
            out.append(f"extreme BTC shock against direction (z={self.btc_ret5_z:.1f})")
        return out


class MarketRiskEngine:
    def __init__(self, cfg: MarketRiskConfig, calendar: EventCalendar | None = None) -> None:
        self.cfg = cfg
        self.calendar = calendar

    def analyze(self, symbol: str, view5: BarView, btc5: BarView | None, eth5: BarView | None,
                funding_rate: float = float("nan"), next_funding_ts: int = 0,
                derivatives: list[DerivativesSnapshot] | None = None, long_liq_usd: float = 0.0,
                short_liq_usd: float = 0.0, exchange_degraded: bool = False, degraded_reason: str = "",
                symbol_status_ok: bool = True) -> MarketRiskState:
        cfg = self.cfg
        rs = MarketRiskState()
        rs.is_btc = symbol == cfg.btc_symbol
        now_ts = int(view5.t[-1]) + view5.tf.ms if len(view5) else 0
        if btc5 is not None and len(btc5) >= 60:
            b = btc5.until_time(now_ts - 1)
            if len(b) >= 60:
                r = np.diff(np.log(b.c[-101:]))
                sd = float(r[:-1].std()) if r.size > 10 else 0.0
                rs.btc_ret5_z = float(r[-1] / sd) if sd > 0 else 0.0
                rs.btc_ret15_pct = float((b.c[-1] / b.c[-4] - 1.0) * 100.0)
                if abs(rs.btc_ret5_z) >= cfg.shock_z or abs(rs.btc_ret15_pct) >= cfg.shock_ret15_pct:
                    rs.btc_shock = 1 if (rs.btc_ret5_z + rs.btc_ret15_pct) > 0 else -1
                rs.btc_shock_extreme = abs(rs.btc_ret5_z) >= cfg.fatal_shock_z
                if not rs.is_btc and len(view5) >= 60:
                    ra = np.diff(np.log(view5.c[-101:]))
                    # align on time
                    k = min(ra.size, r.size)
                    rs.alt_corr = rolling_corr(ra[-k:], r[-k:])
        if eth5 is not None and len(eth5) >= 60:
            e = eth5.until_time(now_ts - 1)
            if len(e) >= 60:
                r = np.diff(np.log(e.c[-101:]))
                sd = float(r[:-1].std()) if r.size > 10 else 0.0
                z = float(r[-1] / sd) if sd > 0 else 0.0
                if abs(z) >= cfg.shock_z:
                    rs.eth_shock = 1 if z > 0 else -1
        rs.funding_rate = funding_rate
        rs.next_funding_ts = next_funding_ts
        if derivatives:
            last = derivatives[-1]
            rs.ls_global = last.global_ls_ratio
            rs.ls_top = last.top_trader_ls_ratio
        if long_liq_usd >= cfg.liquidation_cascade_usd and long_liq_usd > 2 * short_liq_usd:
            rs.liq_cascade = -1
        elif short_liq_usd >= cfg.liquidation_cascade_usd and short_liq_usd > 2 * long_liq_usd:
            rs.liq_cascade = 1
        if self.calendar is not None:
            rs.event = self.calendar.blackout(now_ts)
        rs.exchange_degraded = exchange_degraded
        rs.degraded_reason = degraded_reason
        rs.symbol_status_ok = symbol_status_ok
        return rs
