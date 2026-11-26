"""1-minute micro-structure confirmation.

The 5m engine finds the trade; the 1m engine only times the entry. It looks for micro
BOS / CHoCH, micro liquidity sweeps, delta shifts, absorption, reclaims, micro FVGs,
book imbalance, short-term momentum, rejection candles and micro retests.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import numpy as np

from qse.analysis.order_flow import BookFeatures
from qse.analysis.structure import StructureEngine
from qse.analysis.swings import find_swings
from qse.config import AnalysisConfig
from qse.data.bars import BarView
from qse.data.flow import FlowBar
from qse.models import Zone
from qse.utils.mathx import clamp

WEIGHTS = {
    "micro_choch": 0.25, "micro_bos": 0.15, "micro_sweep": 0.15, "delta_shift": 0.15, "absorption": 0.10,
    "reclaim": 0.12, "micro_fvg": 0.05, "book_imbalance": 0.05, "momentum": 0.10, "rejection": 0.10,
    "micro_retest": 0.08,
}


@dataclass(slots=True)
class MicroConfirmation:
    direction: int
    score: float
    confirmed: bool
    triggers: list[str] = field(default_factory=list)
    opposing: list[str] = field(default_factory=list)
    flags: dict[str, bool] = field(default_factory=dict)

    def describe(self) -> str:
        return ", ".join(self.triggers) if self.triggers else "none"


class MicroEngine:
    def __init__(self, cfg: AnalysisConfig) -> None:
        self.cfg = cfg
        self.structure = StructureEngine(cfg)

    def confirm(self, view1: BarView, direction: int, zone: Zone | None = None, flow: list[FlowBar] | None = None,
                book: BookFeatures | None = None, threshold: float = 0.42) -> MicroConfirmation:
        v = view1.tail(90)
        n = len(v)
        if n < 30:
            return MicroConfirmation(direction, 0.0, False, opposing=["insufficient 1m data"])
        d = direction
        a = v.atr_last()
        o, h, l, c, vol, tb = v.o, v.h, v.l, v.c, v.v, v.tb
        st = self.structure.analyze(v, internal=True, ext_len=3, int_len=2)
        now = st.now_idx
        flags = {k: False for k in WEIGHTS}
        trig: list[str] = []
        opp: list[str] = []
        for ev in st.internal_events + st.events:
            age = now - ev.idx
            if ev.direction == d and age <= 6:
                if ev.kind == "CHOCH":
                    flags["micro_choch"] = True
                else:
                    flags["micro_bos"] = True
                if ev.retested and ev.retest_held and now - ev.retest_idx <= 4:
                    flags["micro_retest"] = True
            if ev.direction == -d and age <= 3 and ev.kind == "CHOCH":
                opp.append("opposite micro CHoCH")
        # micro sweep of a 1m swing in the last 5 bars, closed back
        sw = find_swings(v, 2, 0.0, alternate=False)
        for s in sw:
            j0 = s.idx - v.base
            for j in range(max(j0 + 1, n - 5), n):
                if d > 0 and s.kind == "L" and l[j] < s.price and c[j] > s.price:
                    flags["micro_sweep"] = True
                if d < 0 and s.kind == "H" and h[j] > s.price and c[j] < s.price:
                    flags["micro_sweep"] = True
        delta = 2 * tb - vol
        if flow and len(flow) >= 6:
            fd = np.array([f.delta for f in flow[-6:]])
            last2, prev4 = fd[-2:].sum(), fd[:-2].sum()
        else:
            last2, prev4 = float(delta[-2:].sum()), float(delta[-6:-2].sum())
        if (last2 * d > 0) and (prev4 * d < 0):
            flags["delta_shift"] = True
        elif last2 * d < 0 and abs(last2) > 0.3 * float(vol[-2:].sum()):
            opp.append("aggressive flow against entry")
        sd = float(np.std(delta[-60:-1])) or 1.0
        for j in range(n - 5, n):
            rng = h[j] - l[j]
            if rng <= 0:
                continue
            pos = (c[j] - l[j]) / rng
            if d > 0 and delta[j] / sd <= -1.5 and pos >= 0.5:
                flags["absorption"] = True
            if d < 0 and delta[j] / sd >= 1.5 and pos <= 0.5:
                flags["absorption"] = True
        if zone is not None:
            level = zone.low if d > 0 else zone.high
            ref = zone.mid
            if d > 0 and l[-5:].min() <= ref and c[-1] > max(level, ref) and c[-1] > o[-1]:
                flags["reclaim"] = True
            if d < 0 and h[-5:].max() >= ref and c[-1] < min(level, ref) and c[-1] < o[-1]:
                flags["reclaim"] = True
        for j in range(max(2, n - 6), n):
            if d > 0 and l[j] > h[j - 2] and (l[j] - h[j - 2]) >= 0.1 * a:
                flags["micro_fvg"] = True
            if d < 0 and h[j] < l[j - 2] and (l[j - 2] - h[j]) >= 0.1 * a:
                flags["micro_fvg"] = True
        if book is not None and book.synced:
            bi = book.imbalance.get("0.1%", book.imbalance.get("0.25%", 0.0))
            if bi * d >= 0.2:
                flags["book_imbalance"] = True
            elif bi * d <= -0.35:
                opp.append("book imbalance against entry")
        e9 = v.last("ema9")
        if math.isfinite(e9) and (c[-1] - e9) * d > 0 and (c[-1] - c[-4]) * d > 0:
            flags["momentum"] = True
        for j in range(n - 3, n):
            rng = h[j] - l[j]
            if rng <= 0:
                continue
            if d > 0 and (min(o[j], c[j]) - l[j]) / rng >= 0.5 and (c[j] - l[j]) / rng >= 0.6:
                flags["rejection"] = True
            if d < 0 and (h[j] - max(o[j], c[j])) / rng >= 0.5 and (h[j] - c[j]) / rng >= 0.6:
                flags["rejection"] = True
        score = sum(WEIGHTS[k] for k, f in flags.items() if f)
        score -= 0.2 * len(opp)
        score = clamp(score, 0.0, 1.0)
        names = {
            "micro_choch": "1m CHoCH", "micro_bos": "1m BOS", "micro_sweep": "1m liquidity sweep", "delta_shift": "delta shift",
            "absorption": "1m absorption", "reclaim": "1m reclaim", "micro_fvg": "1m FVG", "book_imbalance": "bid/ask imbalance",
            "momentum": "1m momentum", "rejection": "1m rejection candle", "micro_retest": "1m retest held",
        }
        trig = [names[k] for k, f in flags.items() if f]
        key_trigger = flags["micro_choch"] or flags["micro_bos"] or (flags["reclaim"] and flags["momentum"]) or (
            flags["micro_sweep"] and flags["delta_shift"]) or (flags["rejection"] and flags["delta_shift"])
        confirmed = score >= threshold and key_trigger and not any("CHoCH" in x for x in opp)
        return MicroConfirmation(d, score, confirmed, trig, opp, flags)
