"""Context evidence shared by all strategies (order flow, volume, MTF, momentum, entry, R:R).

Strategy-specific facts (the sweep, the CHoCH, the flag ...) come from the strategy itself;
everything else is produced here once, with stable information keys and feature tags so the
scorer can de-duplicate and control correlation.
"""

from __future__ import annotations

import math

from qse.analysis.microstructure import MicroConfirmation
from qse.config import AppConfig
from qse.core.context import AnalysisContext
from qse.models import DataQuality, EntryPlan, Evidence, ExecutionType, RiskMetrics, Setup, TargetLevel
from qse.utils.mathx import clamp

REVERSAL_STRATS = {"liquidity_sweep_reclaim", "structure_shift_retrace", "orderflow_absorption", "range_reversal"}
# entries taken on a pullback / retest *into* a zone: flow against the trade during the
# retracement is expected, what matters is that it weakens and turns at the zone
RETRACE_STRATS = {"trend_pullback", "fvg_continuation", "structure_shift_retrace", "breakout_retest",
                  "demand_supply_reaction", "vwap_reclaim", "range_reversal", "liquidity_sweep_reclaim", "pattern_breakout"}


class ContextEvidenceBuilder:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg

    def market(self, ctx: AnalysisContext, setup: Setup) -> list[Evidence]:
        d = setup.direction.sign
        ev: list[Evidence] = []
        f = ctx.flow
        q = f.quality
        # ---------------- order flow
        retrace = setup.strategy in RETRACE_STRATS
        d3 = clamp(f.delta_ratio_3 * d / 0.2, -1, 1) * 0.55
        if retrace and d3 < 0:
            d3 *= 0.3
        ev.append(Evidence("order_flow", "of:delta3", d3,
                           f"Last 15m taker delta {f.delta_ratio_3 * 100:+.0f}% ({'aggressive buyers' if f.delta_ratio_3 > 0 else 'aggressive sellers'})",
                           q, ("kline_delta",)))
        cs = clamp(f.cvd_slope * d / 0.12, -1, 1) * 0.35
        if retrace and cs < 0:
            cs *= 0.3
        ev.append(Evidence("order_flow", "of:cvd_slope", cs,
                           f"CVD slope {'rising' if f.cvd_slope > 0 else 'falling'}", q, ("kline_delta",)))
        if f.aggressive == d:
            ev.append(Evidence("order_flow", "of:aggressive", 0.45 * f.aggressive_strength + 0.1,
                               f"Aggressive {'buyers' if d > 0 else 'sellers'} carrying price", q, ("kline_delta",)))
        elif f.aggressive == -d and not retrace and setup.strategy not in REVERSAL_STRATS:
            ev.append(Evidence("order_flow", "of:aggressive", -0.5 * f.aggressive_strength - 0.1,
                               f"Aggressive {'sellers' if d > 0 else 'buyers'} in control", q, ("kline_delta",)))
        if f.unsupported_move == d:
            ev.append(Evidence("order_flow", "of:unsupported", -0.3, "Move in trade direction not backed by aggressors (passive / covering)", q, ("kline_delta",)))
        elif f.unsupported_move == -d:
            ev.append(Evidence("order_flow", "of:unsupported", 0.2, "Opposite move lacks aggressor support", q, ("kline_delta",)))
        if f.cvd_divergence == d:
            ev.append(Evidence("order_flow", "of:cvd_div", 0.45 * f.cvd_divergence_strength + 0.1,
                               f"{'Bullish' if d > 0 else 'Bearish'} CVD divergence at the last swing", q, ("kline_delta",)))
        elif f.cvd_divergence == -d:
            ev.append(Evidence("order_flow", "of:cvd_div", -0.4 * f.cvd_divergence_strength,
                               f"{'Bearish' if d > 0 else 'Bullish'} CVD divergence against entry", q, ("kline_delta",)))
        for e in f.events:
            if ctx.now_idx - e.idx > 3:
                continue
            key = f"of:{e.kind}"
            if e.direction == d:
                ev.append(Evidence("order_flow", key, 0.25 + 0.35 * e.strength, e.text, e.quality, ("kline_delta",)))
            else:
                ev.append(Evidence("order_flow", key, -0.25 - 0.3 * e.strength, e.text + " (against entry)", e.quality, ("kline_delta",)))
        if f.quality is DataQuality.REAL_TICK and f.large_trade_count >= 3:
            ev.append(Evidence("order_flow", "of:large_trades", clamp(f.large_trade_bias * d, -1, 1) * 0.4,
                               f"Large trades {f.large_trade_count} (bias {f.large_trade_bias * 100:+.0f}%)", DataQuality.REAL_TICK, ("ticks",)))
        if f.delta_shift == d:
            ev.append(Evidence("order_flow", "of:delta_shift", 0.4 if retrace else 0.25, "Delta flipped in trade direction at the zone", q, ("kline_delta",)))
        b = f.book
        if b is not None and b.synced:
            imb = b.imbalance.get("0.25%", b.imbalance.get("1%", 0.0))
            w = 0.3 if b.quality is DataQuality.REAL_BOOK else 0.12
            if abs(imb) >= 0.1:
                ev.append(Evidence("order_flow", "book:imbalance", clamp(imb * d / 0.4, -1, 1) * w,
                                   f"Order book imbalance {imb * 100:+.0f}% ({'resting bids' if imb > 0 else 'resting asks'}; intentions, not trades)",
                                   b.quality, ("book",)))
            if b.quality is DataQuality.REAL_BOOK:
                own = b.nearest_wall("bid" if d > 0 else "ask", 50)
                opp = b.nearest_wall("ask" if d > 0 else "bid", 35)
                if own is not None and own.age_s >= 15:
                    ev.append(Evidence("order_flow", "book:support_wall", 0.15, f"{'Bid' if d > 0 else 'Ask'} wall {own.size_usd / 1e3:.0f}k at {own.price:.8g} ({own.age_s:.0f}s)", b.quality, ("book",)))
                if opp is not None and opp.age_s >= 15:
                    ev.append(Evidence("order_flow", "book:opp_wall", -0.15, f"{'Ask' if d > 0 else 'Bid'} wall {opp.size_usd / 1e3:.0f}k just ahead", b.quality, ("book",)))
                sp = b.spoof_suspect_bid if d > 0 else b.spoof_suspect_ask
                if sp >= 2:
                    ev.append(Evidence("order_flow", "book:spoof", -0.1, f"Spoofing suspicion on {'bid' if d > 0 else 'ask'} side ({sp} pulled walls near price) — suspicion only", b.quality, ("book",)))
        sig = f.oi_signal
        if sig != "unavailable":
            table = {"new_longs": (0.3, -0.15), "short_covering": (0.05, 0.1), "new_shorts": (-0.15, 0.3), "long_liquidation": (0.1, 0.05), "neutral": (0.0, 0.0)}
            lo, sh = table.get(sig, (0.0, 0.0))
            s = (lo if d > 0 else sh) * (0.5 + f.oi_strength)
            if abs(s) >= 0.03:
                ev.append(Evidence("order_flow", "of:oi", s, f"Open interest {f.oi_change_pct:+.2f}%/1h with price: {sig.replace('_', ' ')}", DataQuality.REAL_BAR, ("oi",)))
        # ---------------- volume
        vol = ctx.vol
        v5 = ctx.v5
        bar_dir = 1 if v5.c[-1] > v5.o[-1] else -1
        if vol.rvol >= 1.3:
            ev.append(Evidence("volume", "vol:rvol", 0.3 if bar_dir == d else -0.15, f"Relative volume {vol.rvol:.1f}x ({'with' if bar_dir == d else 'against'} trade)", features=("rvol",)))
        elif vol.rvol < 0.45:
            ev.append(Evidence("volume", "vol:rvol", -0.15, f"Very thin volume ({vol.rvol:.2f}x)", features=("rvol",)))
        if vol.expansion:
            ev.append(Evidence("volume", "vol:expansion", 0.2 if bar_dir == d else -0.05, "Volume expansion", features=("rvol",)))
        if vol.climax == d:
            ev.append(Evidence("volume", "vol:climax", -0.2, "Climax volume in trade direction (late entry risk)", features=("rvol",)))
        elif vol.climax == -d:
            ev.append(Evidence("volume", "vol:climax", 0.15, "Opposite-side climax volume (capitulation)", features=("rvol",)))
        if d > 0:
            if vol.rejected_val:
                ev.append(Evidence("volume", "vol:va", 0.3, "Rejected below VAL, back into value", features=("profile",)))
            if vol.accepted_above_vah:
                ev.append(Evidence("volume", "vol:va", 0.2, "Accepted above value area high", features=("profile",)))
            if vol.rejected_vah:
                ev.append(Evidence("volume", "vol:va", -0.3, "Rejected at value area high", features=("profile",)))
        else:
            if vol.rejected_vah:
                ev.append(Evidence("volume", "vol:va", 0.3, "Rejected above VAH, back into value", features=("profile",)))
            if vol.accepted_below_val:
                ev.append(Evidence("volume", "vol:va", 0.2, "Accepted below value area low", features=("profile",)))
            if vol.rejected_val:
                ev.append(Evidence("volume", "vol:va", -0.3, "Rejected at value area low", features=("profile",)))
        if vol.session_pace >= 1.25:
            ev.append(Evidence("volume", "vol:pace", 0.1, f"Session volume pace {vol.session_pace:.2f}x yesterday", features=("session_volume",)))
        # ---------------- MTF & market context
        al = ctx.mtf.alignment(d)
        ev.append(Evidence("mtf", "mtf:alignment", 0.8 * al, "HTF " + ", ".join(ctx.mtf.describe(d)), features=("htf",)))
        loc = ctx.mtf.location(d)
        if abs(loc) >= 0.2:
            ev.append(Evidence("mtf", "mtf:location", 0.3 * loc, f"{'Buying in 1h discount' if (loc > 0 and d > 0) else ('Selling in 1h premium' if loc > 0 else 'Poor 1h location (premium/discount)')}", features=("htf",)))
        s4 = ctx.mtf.summaries.get("4h")
        if s4 is not None and s4.bias * d < -0.6:
            ev.append(Evidence("mtf", "mtf:4h_opp", -0.3, "4h trend strongly against", features=("htf",)))
        ev.extend(ctx.risk.evidence(setup.direction, self.cfg.market_risk))
        # ---------------- momentum (supporting only)
        rsi = v5.last("rsi")
        if math.isfinite(rsi):
            if (d > 0 and rsi >= 76) or (d < 0 and rsi <= 24):
                ev.append(Evidence("momentum", "mom:rsi", -0.35, f"RSI {rsi:.0f}: extended in trade direction", features=("rsi",)))
            elif (d > 0 and 45 <= rsi <= 68) or (d < 0 and 32 <= rsi <= 55):
                ev.append(Evidence("momentum", "mom:rsi", 0.15, f"RSI {rsi:.0f} supportive, not extended", features=("rsi",)))
        hist = v5.col("macd_hist")
        if len(v5) > 3 and math.isfinite(hist[-1]) and math.isfinite(hist[-2]):
            if hist[-1] * d > 0 and (hist[-1] - hist[-2]) * d > 0:
                ev.append(Evidence("momentum", "mom:macd", 0.2, "MACD histogram expanding in trade direction", features=("macd",)))
            elif hist[-1] * d < 0 and (hist[-1] - hist[-2]) * d < 0 and setup.strategy not in REVERSAL_STRATS:
                ev.append(Evidence("momentum", "mom:macd", -0.2, "Momentum still expanding against trade", features=("macd",)))
        e20 = v5.last("ema20")
        a = ctx.atr5
        if math.isfinite(e20) and a > 0:
            ext = (ctx.price - e20) / a * d
            if ext > 2.5:
                ev.append(Evidence("momentum", "mom:extension", -0.4, f"Price {ext:.1f} ATR extended from EMA20", features=("extension",)))
        vw, vsd = v5.last("vwap"), v5.last("vwap_sd")
        if math.isfinite(vw) and math.isfinite(vsd) and vsd > 0:
            zv = (ctx.price - vw) / vsd * d
            if zv > 2.2:
                ev.append(Evidence("momentum", "mom:vwap_ext", -0.3, f"Price {zv:.1f}σ beyond VWAP in trade direction", features=("vwap",)))
        k = v5.last("stoch_k")
        dd = v5.last("stoch_d")
        if math.isfinite(k) and math.isfinite(dd):
            if (d > 0 and k < 25 and k > dd) or (d < 0 and k > 75 and k < dd):
                ev.append(Evidence("momentum", "mom:stochrsi", 0.15, "StochRSI turning from extreme", features=("rsi",)))
        div_rsi = None
        if setup.strategy in REVERSAL_STRATS:
            from qse.analysis.indicators import rsi_divergence

            base = v5.base
            kind = "L" if d > 0 else "H"
            pts = [(s.idx - base, s.price) for s in ctx.s5.internal_swings if s.kind == kind and 0 <= s.idx - base < len(v5)]
            div_rsi = rsi_divergence(pts, v5.col("rsi"), kind)
            if div_rsi > 0:
                ev.append(Evidence("momentum", "mom:rsi_div", 0.2 + 0.2 * min(div_rsi, 1.0), f"{'Bullish' if d > 0 else 'Bearish'} RSI divergence", features=("rsi",)))
        adx = v5.last("adx")
        if math.isfinite(adx) and adx >= 25 and ctx.regime.regime.trend_sign == d:
            ev.append(Evidence("momentum", "mom:adx", 0.15, f"ADX {adx:.0f}: trend strength supports continuation", features=("adx",)))
        return ev

    def execution(self, ctx: AnalysisContext, setup: Setup, entry: EntryPlan, micro: MicroConfirmation | None) -> list[Evidence]:
        a = ctx.atr5
        ev: list[Evidence] = []
        conf, srcs = ctx.levels.confluence(entry.zone_low, entry.zone_high)
        cats = sorted({s for s in srcs})
        ev.append(Evidence("entry", "entry:confluence", 0.15 + 0.6 * conf,
                           f"Entry zone confluence {conf:.2f} ({', '.join(cats[:3])})" if cats else "Entry zone has little confluence"))
        width = (entry.zone_high - entry.zone_low) / a
        if width <= 0.35:
            ev.append(Evidence("entry", "entry:tight", 0.15, f"Tight entry zone ({width:.2f} ATR)"))
        dist = abs(ctx.price - entry.preferred) / a
        if entry.execution is ExecutionType.LIMIT:
            ev.append(Evidence("entry", "entry:distance", 0.2 if dist <= 0.35 else (0.0 if dist <= 0.7 else -0.2),
                               f"Price {dist:.2f} ATR from preferred entry"))
        if micro is not None:
            if micro.confirmed:
                ev.append(Evidence("entry", "entry:micro", 0.25 + 0.35 * micro.score, f"1m confirmation: {micro.describe()}", features=("micro",)))
            elif micro.opposing:
                ev.append(Evidence("entry", "entry:micro", -0.25, "1m: " + "; ".join(micro.opposing), features=("micro",)))
        if math.isfinite(ctx.spread_bps) and ctx.spread_bps > 3.0:
            ev.append(Evidence("entry", "entry:spread", -0.2, f"Wide spread {ctx.spread_bps:.1f} bps"))
        return ev

    @staticmethod
    def rr(risk: RiskMetrics, targets: list[TargetLevel]) -> list[Evidence]:
        ev: list[Evidence] = []
        if risk.rr_net:
            r1 = risk.rr_net[0]
            ev.append(Evidence("rr", "rr:tp1", clamp((r1 - 0.8) / 1.2, -1, 1) * 0.7, f"TP1 net {r1:.2f}R after fees & slippage"))
        if risk.calibration_n > 0:  # an uncalibrated (no-edge) prior EV carries no information
            ev.append(Evidence("rr", "rr:ev", clamp(risk.expected_value_r / 0.5, -1, 1) * 0.6, f"Expected value {risk.expected_value_r:+.2f}R ({risk.prob_source})"))
        if targets:
            p = targets[0].reach_prob
            ev.append(Evidence("rr", "rr:reach", clamp((p - 0.45) / 0.3, -1, 1) * 0.3, f"TP1 reach probability {p:.0%} (volatility & obstacles)"))
        return ev
