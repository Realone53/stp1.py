"""Analysis context: runs every analysis engine for one symbol at a 5m close.

The same builder is used live and in backtests (the backtester feeds bars in time order,
so views only ever contain data that was available at evaluation time).
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import numpy as np

from qse.analysis.harmonics import HarmonicEngine, HarmonicPattern
from qse.analysis.levels import LevelEngine, LevelMap
from qse.analysis.liquidity import LiquidityEngine, LiquidityMap
from qse.analysis.market_risk import EventCalendar, MarketRiskEngine, MarketRiskState
from qse.analysis.microstructure import MicroEngine
from qse.analysis.mtf import MTFContext, MTFEngine
from qse.analysis.order_flow import BookFeatures, OrderFlowEngine, OrderFlowState
from qse.analysis.patterns import Pattern, PatternEngine
from qse.analysis.regime import RegimeEngine, RegimeState
from qse.analysis.structure import StructureEngine, StructureState
from qse.analysis.volume_profile import VolumeEngine, VolumeState
from qse.config import AppConfig
from qse.data.bars import BarView
from qse.data.flow import FlowBar
from qse.data.symbol_data import SymbolData
from qse.models import SymbolInfo, Timeframe

M1, M5, M15, H1, H4 = Timeframe.M1, Timeframe.M5, Timeframe.M15, Timeframe.H1, Timeframe.H4


@dataclass
class AnalysisContext:
    symbol: str
    info: SymbolInfo
    ts: int  # evaluation time (close time of the 5m bar + 1ms)
    now_idx: int
    v1: BarView
    v5: BarView
    v15: BarView
    v1h: BarView
    v4h: BarView
    s5: StructureState
    s15: StructureState
    s1h: StructureState
    s4h: StructureState
    liq: LiquidityMap
    flow: OrderFlowState
    vol: VolumeState
    levels: LevelMap
    patterns: list[Pattern]
    regime: RegimeState
    mtf: MTFContext
    risk: MarketRiskState
    book: BookFeatures | None
    flow_bars: list[FlowBar] | None
    price: float
    spread_bps: float
    atr5: float
    atr1: float
    live: bool = False
    data_issues: list[str] = field(default_factory=list)
    tags: set[str] = field(default_factory=set)  # e.g. {"mover"} for the 24h gainers / losers group
    harmonics: list[HarmonicPattern] = field(default_factory=list)  # completed + confirmed XABCD / ABCD (5m and 15m)

    def pattern(self, name_prefix: str, direction: int, status: str = "confirmed", within: int = 3) -> Pattern | None:
        best = None
        for p in self.patterns:
            if p.name.startswith(name_prefix) and p.direction == direction and p.status == status:
                if status != "confirmed" or p.bars_since_confirm(self.now_idx) <= within:
                    if best is None or p.quality > best.quality:
                        best = p
        return best


class ContextBuilder:
    def __init__(self, cfg: AppConfig, calendar: EventCalendar | None = None) -> None:
        self.cfg = cfg
        a = cfg.analysis
        self.structure = StructureEngine(a)
        self.liquidity = LiquidityEngine(a)
        self.order_flow = OrderFlowEngine(a)
        self.volume = VolumeEngine(a)
        self.levels = LevelEngine(a)
        self.patterns = PatternEngine()
        self.harmonics = HarmonicEngine()
        self.regime = RegimeEngine(a)
        self.mtf = MTFEngine()
        self.micro = MicroEngine(a)
        self.market_risk = MarketRiskEngine(cfg.market_risk, calendar)
        self._htf_cache: dict[tuple[str, str], tuple[int, StructureState]] = {}
        self._harm_cache: dict[str, tuple[int, list[HarmonicPattern]]] = {}

    def _htf_structure(self, symbol: str, tf: Timeframe, view: BarView) -> StructureState:
        key = (symbol, tf.value)
        stamp = view.base + len(view)
        hit = self._htf_cache.get(key)
        if hit is not None and hit[0] == stamp:
            return hit[1]
        st = self.structure.analyze(view, internal=False, ext_len=3 if tf is H4 else 4)
        self._htf_cache[key] = (stamp, st)
        return st

    def _harmonics(self, symbol: str, v5: BarView, v15: BarView) -> list[HarmonicPattern]:
        out = self.harmonics.analyze(v5, "5m")
        stamp = v15.base + len(v15)  # 15m patterns only change when a new 15m bar closes
        hit = self._harm_cache.get(symbol)
        if hit is None or hit[0] != stamp:
            hit = (stamp, self.harmonics.analyze(v15, "15m"))
            self._harm_cache[symbol] = hit
        return out + hit[1]

    def build(self, sd: SymbolData, btc: SymbolData | None = None, eth: SymbolData | None = None,
              live_price: float | None = None, spread_bps: float | None = None, live: bool = False,
              exchange_degraded: bool = False, degraded_reason: str = "") -> AnalysisContext | None:
        cfg = self.cfg.analysis
        issues = sd.has_min_history(cfg.min_bars)
        if issues:
            return None
        sym = sd.symbol
        v1 = sd.series[M1].view(max(cfg.profile_window_1m, 240))
        v5 = sd.series[M5].view(cfg.analysis_window_5m)
        v15 = sd.series[M15].view(250)
        v1h = sd.series[H1].view(250)
        v4h = sd.series[H4].view(200)
        ts = int(v5.t[-1]) + M5.ms
        s5 = self.structure.analyze(v5, internal=True)
        s15 = self._htf_structure(sym, M15, v15)
        s1h = self._htf_structure(sym, H1, v1h)
        s4h = self._htf_structure(sym, H4, v4h)
        flow_bars = sd.flow.recent(cfg.profile_window_1m, ts) if sd.flow is not None else None
        if flow_bars is not None and len(flow_bars) < 15:
            flow_bars = None
        der = [d for d in sd.derivatives if d.ts <= ts]
        htf_sw = [("15m", s) for s in s15.swings[-8:]] + [("1h", s) for s in s1h.swings[-6:]] + [("4h", s) for s in s4h.swings[-4:]]
        liq = self.liquidity.analyze(v5, s5.swings, s5.internal_swings, v1h, htf_sw, der[-300:] if der else None,
                                     sd.info.maint_margin_pct)
        liqs = [e for e in sd.liquidations if e.ts <= ts]
        book = sd.book if (sd.book is not None and sd.book.ts <= ts + 60_000) else None
        flow = self.order_flow.analyze(v5, s5.internal_swings, flow_bars, book, der[-48:] if der else None, liqs[-500:],
                                       sd.funding_rate)
        vol = self.volume.analyze(v5, v1, flow_bars)
        htf_items = {"15m": (v15, s15), "1h": (v1h, s1h), "4h": (v4h, s4h)}
        levels = self.levels.build(v5, s5, htf_items, liq, vol, book, v1h)
        patterns = self.patterns.analyze(v5, s5)
        mtf = self.mtf.build(htf_items)
        regime = self.regime.analyze(sym, v5, s5, mtf.htf_trend(), flow.cvd_slope)
        btc5 = btc.series[M5].view(300) if btc is not None and btc.symbol != sym else None
        eth5 = eth.series[M5].view(300) if eth is not None and eth.symbol != sym else None
        risk = self.market_risk.analyze(sym, v5, btc5, eth5, sd.funding_rate, sd.next_funding_ts, der[-12:] if der else None,
                                        flow.long_liq_usd, flow.short_liq_usd, exchange_degraded, degraded_reason,
                                        sd.info.status == "TRADING")
        price = float(live_price) if live_price is not None and math.isfinite(live_price) else float(v5.c[-1])
        if spread_bps is None:
            spread_bps = sd.book_ticker.spread_bps if sd.book_ticker is not None else float("nan")
        a1 = v1.atr_last()
        return AnalysisContext(
            symbol=sym, info=sd.info, ts=ts, now_idx=v5.base + len(v5) - 1, v1=v1, v5=v5, v15=v15, v1h=v1h, v4h=v4h,
            s5=s5, s15=s15, s1h=s1h, s4h=s4h, liq=liq, flow=flow, vol=vol, levels=levels, patterns=patterns,
            regime=regime, mtf=mtf, risk=risk, book=book, flow_bars=flow_bars, price=price,
            spread_bps=float(spread_bps), atr5=v5.atr_last(), atr1=a1 if math.isfinite(a1) else v5.atr_last() / 2.2,
            live=live, harmonics=self._harmonics(sym, v5, v15),
        )


def returns_series(view: BarView, n: int = 288) -> np.ndarray:
    c = view.c[-(n + 1):]
    return np.diff(np.log(c)) if c.size > 1 else np.empty(0)
