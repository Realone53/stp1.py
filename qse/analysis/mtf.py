"""Multi-Timeframe Engine: 15m short-term trend, 1h market structure, 4h big picture."""

from __future__ import annotations

import math
from dataclasses import dataclass, field

from qse.analysis.structure import StructureState
from qse.data.bars import BarView
from qse.utils.mathx import clamp

TF_W = {"15m": 0.35, "1h": 0.40, "4h": 0.25}


@dataclass(slots=True)
class TFSummary:
    tf: str
    trend: int
    ema_trend: int
    rsi: float
    premium_discount: float
    last_event: str
    bias: float
    atr: float
    price_vs_ema200: int


@dataclass(slots=True)
class MTFContext:
    summaries: dict[str, TFSummary] = field(default_factory=dict)

    def alignment(self, direction: int) -> float:
        """Weighted agreement of HTF biases with ``direction`` in [-1, 1]."""
        tot = 0.0
        wsum = 0.0
        for tf, s in self.summaries.items():
            w = TF_W.get(tf, 0.2)
            tot += w * s.bias * direction
            wsum += w
        return tot / wsum if wsum > 0 else 0.0

    def location(self, direction: int) -> float:
        """+ when buying in 1h discount / selling in 1h premium, - when the opposite."""
        s = self.summaries.get("1h") or self.summaries.get("15m")
        if s is None:
            return 0.0
        pd = s.premium_discount
        return clamp((0.5 - pd) * 2.0 * direction, -1.0, 1.0)

    def htf_trend(self) -> int:
        s = self.summaries.get("1h")
        return s.trend if s else 0

    def describe(self, direction: int) -> list[str]:
        out = []
        for tf in ("15m", "1h", "4h"):
            s = self.summaries.get(tf)
            if s is None:
                continue
            word = "bullish" if s.bias > 0.25 else ("bearish" if s.bias < -0.25 else "neutral")
            out.append(f"{tf} {word}")
        return out


class MTFEngine:
    def summarize(self, tf: str, view: BarView, st: StructureState) -> TFSummary:
        e20, e50, e200 = view.last("ema20"), view.last("ema50"), view.last("ema200")
        px = float(view.c[-1]) if len(view) else float("nan")
        ema_trend = 0
        if math.isfinite(e20) and math.isfinite(e50):
            ema_trend = 1 if (e20 > e50 and px > e20) else (-1 if (e20 < e50 and px < e20) else 0)
        rsi = view.last("rsi")
        ev = st.last_event()
        ev_s = f"{ev.kind}{'+' if ev.direction > 0 else '-'}" if ev else ""
        mom = 0.0
        if math.isfinite(rsi):
            mom = clamp((rsi - 50.0) / 25.0, -1.0, 1.0)
        bias = clamp(0.5 * st.trend + 0.3 * ema_trend + 0.2 * mom, -1.0, 1.0)
        p200 = (1 if px > e200 else -1) if math.isfinite(e200) else 0
        return TFSummary(tf, st.trend, ema_trend, rsi, st.premium_discount, ev_s, bias, view.atr_last(), p200)

    def build(self, items: dict[str, tuple[BarView, StructureState]]) -> MTFContext:
        ctx = MTFContext()
        for tf, (v, st) in items.items():
            if len(v) >= 30:
                ctx.summaries[tf] = self.summarize(tf, v, st)
        return ctx
