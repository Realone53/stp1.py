"""Market Regime Engine.

Classifies the trend regime (strong/weak bull/bear, sideways, accumulation, distribution,
transitional) and the volatility regime (compression, expansion, high, low, normal) from
ADX/DMI, EMA alignment & slope, efficiency ratio, structure, BB-width / ATR percentiles
and order-flow slope. Regime changes are tracked per symbol so active scenarios can be
re-evaluated when the regime flips.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import numpy as np

from qse.analysis.indicators import percentile_of_last
from qse.analysis.structure import StructureState
from qse.config import AnalysisConfig
from qse.data.bars import BarView
from qse.models import Regime, VolRegime
from qse.utils.mathx import clamp


@dataclass(slots=True)
class RegimeState:
    regime: Regime
    vol_regime: VolRegime
    trend_score: float
    confidence: float
    adx: float
    er: float
    bbw_pct: float
    atr_pct_pct: float
    changed: bool = False
    previous: Regime | None = None
    features: dict[str, float] = field(default_factory=dict)

    @property
    def label(self) -> str:
        names = {
            Regime.STRONG_BULL: "STRONG BULLISH TREND", Regime.WEAK_BULL: "BULLISH TREND",
            Regime.STRONG_BEAR: "STRONG BEARISH TREND", Regime.WEAK_BEAR: "BEARISH TREND",
            Regime.SIDEWAYS: "SIDEWAYS", Regime.ACCUMULATION: "ACCUMULATION",
            Regime.DISTRIBUTION: "DISTRIBUTION", Regime.TRANSITIONAL: "TRANSITIONAL",
        }
        s = names[self.regime]
        if self.vol_regime in (VolRegime.COMPRESSION, VolRegime.EXPANSION, VolRegime.HIGH):
            s += " / " + self.vol_regime.value.replace("_", " ")
        return s


class RegimeEngine:
    def __init__(self, cfg: AnalysisConfig) -> None:
        self.cfg = cfg
        self._last: dict[str, Regime] = {}

    def analyze(self, symbol: str, view: BarView, st: StructureState, htf_trend: int = 0, flow_bias_slope: float = 0.0,
                remember: bool = True) -> RegimeState:
        cfg = self.cfg
        n = len(view)
        last = view.last
        adx, pdi, mdi = last("adx"), last("pdi"), last("mdi")
        adx = adx if math.isfinite(adx) else 15.0
        di_sum = (pdi + mdi) if math.isfinite(pdi) and math.isfinite(mdi) else 0.0
        adx_dir = ((pdi - mdi) / di_sum if di_sum > 0 else 0.0) * clamp((adx - 15.0) / 20.0, 0.0, 1.0)
        emas = [last(k) for k in ("ema9", "ema20", "ema50", "ema100")]
        align = 0.0
        if all(math.isfinite(e) for e in emas):
            pairs = [(emas[i], emas[i + 1]) for i in range(3)]
            align = sum(1.0 if x > y else -1.0 for x, y in pairs) / 3.0
        a = view.atr_last()
        e20 = view.col("ema20")
        slope = 0.0
        if n > 11 and math.isfinite(e20[-11]) and a > 0:
            slope = clamp((e20[-1] - e20[-11]) / 10.0 / a / 0.12, -1.0, 1.0)
        er = last("er10")
        er = er if math.isfinite(er) else 0.3
        roc = last("roc10")
        er_dir = er * (1.0 if (math.isfinite(roc) and roc > 0) else -1.0)
        e200 = last("ema200")
        px = float(view.c[-1]) if n else float("nan")
        above200 = (1.0 if px > e200 else -1.0) if math.isfinite(e200) else 0.0
        ev = st.last_event()
        struct = float(st.trend) * (0.6 + 0.4 * (ev.quality if ev else 0.0))
        score = clamp(0.25 * adx_dir + 0.18 * align + 0.20 * slope + 0.22 * struct + 0.10 * er_dir + 0.05 * above200, -1.0, 1.0)

        bbw_pct = percentile_of_last(view.col("bbw"), 200)
        atrp_pct = percentile_of_last(view.col("atr_pct"), 200)
        # --- trend regime
        recent_choch = any(e.kind == "CHOCH" and st.now_idx - e.idx <= 8 for e in st.events)
        conflict = (np.sign(score) != st.trend and st.trend != 0 and abs(score) > 0.3) or (
            htf_trend != 0 and st.trend != 0 and htf_trend != st.trend and abs(score) > 0.45
        )
        if recent_choch or conflict:
            regime = Regime.TRANSITIONAL
        elif abs(score) >= 0.55 and adx >= cfg.adx_strong:
            regime = Regime.STRONG_BULL if score > 0 else Regime.STRONG_BEAR
        elif abs(score) >= 0.28 and adx >= 0.8 * cfg.adx_trend:
            regime = Regime.WEAK_BULL if score > 0 else Regime.WEAK_BEAR
        else:
            obv = view.col("obv")
            obv_slope = 0.0
            if n > 48:
                rng = float(np.nanmax(np.abs(np.diff(obv[-48:])))) or 1.0
                obv_slope = (obv[-1] - obv[-48]) / (48 * rng)
            flow_slope = flow_bias_slope + obv_slope
            pos = st.range.position(px) if st.range else st.premium_discount
            if flow_slope > 0.12 and pos <= 0.6:
                regime = Regime.ACCUMULATION
            elif flow_slope < -0.12 and pos >= 0.4:
                regime = Regime.DISTRIBUTION
            else:
                regime = Regime.SIDEWAYS
        # --- volatility regime
        bbw = view.col("bbw")
        sq = view.col("squeeze")
        sq_run = 0
        for x in sq[::-1]:
            if x == 1.0:
                sq_run += 1
            else:
                break
        bbw_rising = n > 11 and math.isfinite(bbw[-11]) and bbw[-1] > 1.5 * bbw[-11]
        if (bbw_rising and bbw_pct >= 60) or (st.expansion and bbw_pct >= 50):
            vreg = VolRegime.EXPANSION
        elif bbw_pct <= cfg.compression_bbw_pct or sq_run >= 6 or st.compression:
            vreg = VolRegime.COMPRESSION
        elif atrp_pct >= cfg.high_vol_atr_pct:
            vreg = VolRegime.HIGH
        elif atrp_pct <= cfg.low_vol_atr_pct:
            vreg = VolRegime.LOW
        else:
            vreg = VolRegime.NORMAL
        conf = clamp(0.4 + 0.6 * abs(score), 0.0, 1.0) if regime.trend_sign else clamp(0.8 - abs(score), 0.2, 1.0)
        if regime is Regime.TRANSITIONAL:
            conf = 0.4
        prev = self._last.get(symbol)
        changed = prev is not None and prev != regime
        if remember:
            self._last[symbol] = regime
        return RegimeState(regime, vreg, score, conf, adx, er, bbw_pct, atrp_pct, changed, prev,
                           {"adx_dir": adx_dir, "ema_align": align, "slope": slope, "struct": struct, "er_dir": er_dir,
                            "squeeze_run": float(sq_run)})


# Strategy x regime fit. Values multiply a setup's attractiveness; 0 disables.
# Keys: "with_strong", "with_weak", "counter_strong", "counter_weak", "sideways", "accumulation_long",
# "distribution_short", "transitional", and vol modifiers "compression", "expansion", "high_vol".
DEFAULT_REGIME_FIT: dict[str, dict[str, float]] = {
    "liquidity_sweep_reclaim": {"with_strong": 1.1, "with_weak": 1.1, "counter_strong": 0.35, "counter_weak": 0.85, "sideways": 1.15, "transitional": 1.0},
    "structure_shift_retrace": {"with_strong": 0.9, "with_weak": 1.0, "counter_strong": 0.3, "counter_weak": 0.9, "sideways": 1.0, "transitional": 1.15},
    "breakout_retest": {"with_strong": 1.15, "with_weak": 1.1, "counter_strong": 0.2, "counter_weak": 0.6, "sideways": 0.8, "transitional": 0.8},
    "trend_pullback": {"with_strong": 1.2, "with_weak": 1.05, "counter_strong": 0.0, "counter_weak": 0.0, "sideways": 0.35, "transitional": 0.5},
    "fvg_continuation": {"with_strong": 1.15, "with_weak": 1.05, "counter_strong": 0.0, "counter_weak": 0.3, "sideways": 0.6, "transitional": 0.7},
    "orderflow_absorption": {"with_strong": 1.0, "with_weak": 1.0, "counter_strong": 0.45, "counter_weak": 0.9, "sideways": 1.1, "transitional": 1.0},
    "range_reversal": {"with_strong": 0.3, "with_weak": 0.6, "counter_strong": 0.05, "counter_weak": 0.4, "sideways": 1.25, "transitional": 0.7},
    "compression_breakout": {"with_strong": 1.0, "with_weak": 1.0, "counter_strong": 0.3, "counter_weak": 0.7, "sideways": 1.0, "transitional": 0.9, "compression": 1.25},
    "flag_continuation": {"with_strong": 1.2, "with_weak": 1.05, "counter_strong": 0.0, "counter_weak": 0.2, "sideways": 0.5, "transitional": 0.6},
    "vwap_reclaim": {"with_strong": 1.0, "with_weak": 1.05, "counter_strong": 0.25, "counter_weak": 0.8, "sideways": 1.05, "transitional": 1.0},
    "demand_supply_reaction": {"with_strong": 1.1, "with_weak": 1.05, "counter_strong": 0.25, "counter_weak": 0.75, "sideways": 1.0, "transitional": 0.85},
    "pattern_breakout": {"with_strong": 1.1, "with_weak": 1.05, "counter_strong": 0.3, "counter_weak": 0.8, "sideways": 0.95, "transitional": 1.0},
    # reversal patterns: neutral fit, only strong opposing trends are discounted
    "harmonic_bat": {"with_strong": 1.0, "with_weak": 1.0, "counter_strong": 0.5, "counter_weak": 0.9, "sideways": 1.1, "transitional": 1.0},
    "harmonic_abcd": {"with_strong": 1.0, "with_weak": 1.0, "counter_strong": 0.5, "counter_weak": 0.9, "sideways": 1.1, "transitional": 1.0},
    "harmonic_gartley": {"with_strong": 1.0, "with_weak": 1.0, "counter_strong": 0.5, "counter_weak": 0.9, "sideways": 1.1, "transitional": 1.0},
    "harmonic_butterfly_crab": {"with_strong": 1.0, "with_weak": 1.0, "counter_strong": 0.5, "counter_weak": 0.9, "sideways": 1.1, "transitional": 1.0},
    "hikkake": {"with_strong": 1.05, "with_weak": 1.0, "counter_strong": 0.5, "counter_weak": 0.9, "sideways": 1.05, "transitional": 1.0},
}


def regime_fit(strategy: str, direction: int, rs: RegimeState, overrides: dict[str, dict[str, float]] | None = None) -> float:
    table = dict(DEFAULT_REGIME_FIT.get(strategy, {}))
    if overrides and strategy in overrides:
        table.update(overrides[strategy])
    r = rs.regime
    ts = r.trend_sign
    if ts != 0:
        rel = "with" if ts == direction else "counter"
        key = f"{rel}_{'strong' if r.is_strong_trend else 'weak'}"
    elif r is Regime.TRANSITIONAL:
        key = "transitional"
    else:
        key = "sideways"
        if r is Regime.ACCUMULATION:
            key = "sideways"
            base = table.get(key, 1.0)
            return clamp(base * (1.1 if direction > 0 else 0.85), 0.0, 1.5)
        if r is Regime.DISTRIBUTION:
            base = table.get(key, 1.0)
            return clamp(base * (1.1 if direction < 0 else 0.85), 0.0, 1.5)
    fit = table.get(key, 1.0)
    if rs.vol_regime is VolRegime.COMPRESSION:
        fit *= table.get("compression", 1.0)
    elif rs.vol_regime is VolRegime.HIGH:
        fit *= table.get("high_vol", 0.95)
    return clamp(fit, 0.0, 1.5)
