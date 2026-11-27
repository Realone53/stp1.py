"""Per-symbol market data container shared by the live engine and the backtester."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

from qse.analysis.order_flow import BookFeatures
from qse.config import AnalysisConfig
from qse.data.bars import AppendResult, BarSeries
from qse.data.flow import FlowAggregator
from qse.models import ANALYSIS_TFS, Bar, BookTicker, DerivativesSnapshot, LiquidationEvent, SymbolInfo, Timeframe


@dataclass
class SymbolData:
    info: SymbolInfo
    series: dict[Timeframe, BarSeries]
    flow: FlowAggregator | None = None
    book: BookFeatures | None = None
    book_ticker: BookTicker | None = None
    derivatives: deque[DerivativesSnapshot] = field(default_factory=lambda: deque(maxlen=600))
    liquidations: deque[LiquidationEvent] = field(default_factory=lambda: deque(maxlen=2000))
    funding_rate: float = float("nan")
    next_funding_ts: int = 0
    mark_price: float = float("nan")
    last_price: float = float("nan")
    last_price_ts: int = 0
    gaps: dict[Timeframe, int] = field(default_factory=dict)
    needs_resync: set[Timeframe] = field(default_factory=set)
    last_event_ms: int = 0

    @property
    def symbol(self) -> str:
        return self.info.symbol

    @classmethod
    def create(cls, info: SymbolInfo, cfg: AnalysisConfig, with_flow: bool = False, flow_step: float = 0.0,
               flow_floor_usd: float = 25_000.0) -> "SymbolData":
        series = {tf: BarSeries(info.symbol, tf, cfg.buffer_capacity.get(tf.value, 1000)) for tf in ANALYSIS_TFS}
        flow = FlowAggregator(info.symbol, flow_step or info.tick_size, 1500, cfg.large_trade_percentile, flow_floor_usd) if with_flow else None
        return cls(info=info, series=series, flow=flow)

    def add_bar(self, tf: Timeframe, bar: Bar) -> str:
        res = self.series[tf].append(bar)
        if res == AppendResult.GAP:
            self.gaps[tf] = self.gaps.get(tf, 0) + 1
            self.needs_resync.add(tf)
        if res == AppendResult.OK:
            self.series[tf].last_update_ms = bar.close_time
            if tf is Timeframe.M1:
                self.last_price = bar.close
                self.last_price_ts = max(self.last_price_ts, bar.close_time)
        return res

    def has_min_history(self, min_bars: dict[str, int]) -> list[str]:
        issues = []
        for tf in ANALYSIS_TFS:
            need = min_bars.get(tf.value, 0)
            if len(self.series[tf]) < need:
                issues.append(f"{tf.value}: {len(self.series[tf])}/{need} bars")
        return issues
