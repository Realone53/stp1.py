"""Strategy library — 12 setup families, each with entry conditions, invalidation and trigger.

LONG scenarios covered: bullish BOS (breakout retest), bullish CHoCH / MSS (structure shift
retrace), sell-side sweep + reclaim, bullish displacement + FVG retest, demand zone reaction,
bullish order flow / absorption, VWAP reclaim, EMA pullback, breakout retest, bull flag,
failed breakdown, higher-low formation (trend pullback), compression breakout, pattern
breakouts. SHORT scenarios are the exact mirror images.

Strategies only describe the *hypothesis* (where, why, when wrong). Entry price, stop,
targets, costs and the final score are computed by the planning and scoring engines.
"""

from __future__ import annotations

import math

from qse.analysis.liquidity import inducement_between
from qse.analysis.structure import rejection
from qse.core.context import AnalysisContext
from qse.models import ConfirmationPolicy, DataQuality, ExecutionType, Setup, TargetHint, Zone
from qse.strategy.base import Strategy
from qse.utils.mathx import clamp

STRONG_POOLS = ("eq", "pd", "session", "htf_swing", "swing_ext", "range")


# ---------------------------------------------------------------------------
# 1. Liquidity sweep + reclaim (incl. failed breakdown / failed breakout)
# ---------------------------------------------------------------------------
class LiquiditySweepReclaim(Strategy):
    name = "liquidity_sweep_reclaim"
    long_label = "LIQUIDITY SWEEP + RECLAIM"
    short_label = "LIQUIDITY SWEEP + REJECTION"
    reversal = True
    default_expiry_bars = 6

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        best = None
        for s in ctx.liq.sweeps:
            if s.direction != d or s.bars_since > 4 or not s.reclaimed or s.failed:
                continue
            if s.pool.kind not in STRONG_POOLS and s.pool.strength < 0.45:
                continue
            score = s.quality * s.pool.strength
            if best is None or score > best[0]:
                best = (score, s)
        if best is None:
            return None
        sw = best[1]
        pool = sw.pool
        if self.beyond(ctx.price, pool.price) < -0.1 * a:  # lost the reclaimed level again
            return None
        ev = []
        ev.append(self.ev("liquidity", f"sweep:{pool.side}@{pool.price:.8g}", 0.55 + 0.6 * sw.quality * pool.strength,
                          f"{'Sell' if d > 0 else 'Buy'}-side liquidity swept ({pool.label}) and reclaimed", features=("sweep",)))
        if pool.kind == "eq":
            ev.append(self.ev("liquidity", "sweep:eq", 0.25, f"Equal {'lows' if d > 0 else 'highs'} x{pool.members} taken", features=("sweep",)))
        if pool.kind in ("pd", "session", "htf_swing"):
            ev.append(self.ev("liquidity", "sweep:external", 0.25, "External liquidity (HTF / session / prior day) swept", features=("sweep",)))
        if sw.delta_ratio * d < -0.08:
            ev.append(self.ev("order_flow", "sweep:trapped", 0.35, f"Trapped {'sellers' if d > 0 else 'buyers'}: aggressive flow into the sweep reversed",
                              features=("kline_delta",)))
        if sw.rvol >= 1.5:
            ev.append(self.ev("volume", "sweep:rvol", 0.25, f"Sweep candle volume {sw.rvol:.1f}x average", features=("rvol",)))
        # structure shift after the sweep (internal or external)
        shift = None
        for e in ctx.s5.internal_events + ctx.s5.events:
            if e.direction == d and e.idx >= sw.idx and e.kind == "CHOCH":
                shift = e
        if shift is not None:
            sc = 0.75 if shift.scope == "external" else 0.45
            if shift.mss:
                sc += 0.2
            ev.append(self.ev("structure", "struct:shift_after_sweep", sc,
                              f"5m {'MSS' if shift.mss else 'CHoCH'} ({shift.scope}) after the sweep", features=("structure_event",)))
        elif ctx.regime.regime.is_strong_trend and ctx.regime.regime.trend_sign == -d:
            return None  # sweep against a strong trend without any structure shift = catching a knife
        rng = ctx.s5.range
        if rng is not None and abs(pool.price - (rng.low if d > 0 else rng.high)) <= 0.4 * a:
            ev.append(self.ev("structure", "struct:range_edge", 0.3, f"Sweep at range {'low' if d > 0 else 'high'} (failed {'breakdown' if d > 0 else 'breakout'})",
                              features=("range",)))
        level = pool.price
        poi = self.zone(level - d * 0.08 * a, level + d * 0.35 * a, "sweep_reclaim")
        # include a reclaim-leg FVG right above the level (long) when present
        for f in ctx.liq.open_fvgs(d):
            if f.idx >= sw.idx and self.beyond(f.low if d > 0 else f.high, level) >= -0.1 * a and abs(f.ce - level) <= 0.8 * a:
                poi = self.zone(min(poi.low, f.low), max(poi.high, f.high), "sweep_reclaim+fvg")
                ev.append(self.ev("liquidity", "fvg:reclaim_leg", 0.2, "Reclaim leg left a fair value gap", features=("fvg",)))
                break
        if self.too_far(ctx, poi, 1.8):
            return None
        counter_strong = ctx.regime.regime.is_strong_trend and ctx.regime.regime.trend_sign == -d
        failed_x = rng is not None and abs(pool.price - (rng.low if d > 0 else rng.high)) <= 0.4 * a
        label = ("FAILED BREAKDOWN + RECLAIM" if d > 0 else "FAILED BREAKOUT + REJECTION") if failed_x else self.label
        if shift is not None:
            label += " + MSS" if shift.mss else " + CHOCH"
        return self.make_setup(
            ctx, poi, sw.extreme, f"{'below' if d > 0 else 'above'} sweep {'low' if d > 0 else 'high'}",
            f"1m {'bullish' if d > 0 else 'bearish'} reclaim/hold of {level:.8g}", ev, label=label, entry_style="level",
            confirmation=ConfirmationPolicy.REQUIRED if counter_strong else None,
            stop_anchors=[(sw.extreme, "sweep extreme")], meta={"level": level, "sweep_idx": sw.idx},
        )


# ---------------------------------------------------------------------------
# 2. Structure shift (CHoCH / MSS) retrace into the displacement leg
# ---------------------------------------------------------------------------
class StructureShiftRetrace(Strategy):
    name = "structure_shift_retrace"
    long_label = "BULLISH CHoCH + RETRACE"
    short_label = "BEARISH CHoCH + RETRACE"
    reversal = True
    default_expiry_bars = 8

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        cand = None
        for e in reversed(ctx.s5.events + ctx.s5.internal_events):
            age = ctx.now_idx - e.idx
            if e.direction != d or e.kind != "CHOCH" or e.failed or age > 15 or age < 1:
                continue
            if e.scope == "internal" and not (e.mss or e.displacement):
                continue
            cand = e
            break
        if cand is None:
            return None
        base = ctx.v5.base
        o_rel = cand.origin_idx - base
        if o_rel < 0:
            return None
        seg_h = ctx.v5.h[o_rel:]
        seg_l = ctx.v5.l[o_rel:]
        leg_ext = float(seg_h.max()) if d > 0 else float(seg_l.min())
        origin = cand.origin_price
        leg = (leg_ext - origin) * d
        if leg < 1.2 * a:
            return None
        retr = (leg_ext - ctx.price) * d / leg
        if retr < 0.2 or retr > 0.88:
            return None
        # POI candidates: FVG / OB created by the shift leg in the discount (long) half
        eq = origin + d * 0.5 * leg
        pois: list[tuple[float, Zone, str]] = []
        for f in ctx.liq.open_fvgs(d):
            if f.idx >= cand.origin_idx and self.beyond(eq, f.ce) >= -0.15 * leg:
                pois.append((0.6 + (0.2 if f.displacement else 0.0), Zone(f.low, f.high, "fvg"), "ce"))
        for ob in ctx.levels.order_blocks:
            if ob.tf == "5m" and ob.event_idx == cand.idx and not ob.invalidated and ob.acts_as == d:
                pois.append((0.7, Zone(ob.low, ob.high, "ob"), "proximal"))
        ote_lo = origin + d * 0.21 * leg
        ote_hi = origin + d * 0.38 * leg
        pois.append((0.45, self.zone(ote_lo, ote_hi, "ote"), "confluence"))
        best = None
        for base_s, z, style in pois:
            conf, _ = ctx.levels.confluence(z.low, z.high)
            dist = z.distance(ctx.price) / a
            s = base_s + 0.4 * conf - 0.1 * dist
            if self.beyond(ctx.price, self.distal(z)) < -0.1 * a:
                continue  # price already through the POI
            if best is None or s > best[0]:
                best = (s, z, style)
        if best is None:
            return None
        _, poi, style = best
        if self.too_far(ctx, poi, 1.6):
            return None
        ev = [
            self.ev("structure", "struct:choch", 0.6 + (0.3 if cand.mss else 0.0) + 0.3 * cand.quality,
                    f"5m {'MSS' if cand.mss else 'CHoCH'} {('bullish' if d > 0 else 'bearish')} ({cand.scope}, quality {cand.quality:.2f})",
                    features=("structure_event",)),
        ]
        if cand.displacement:
            ev.append(self.ev("structure", "struct:displacement", 0.3, f"{'Bullish' if d > 0 else 'Bearish'} displacement through structure", features=("displacement",)))
        if 0.5 <= retr <= 0.79:
            ev.append(self.ev("entry", "entry:ote", 0.25, f"Retrace {retr * 100:.0f}% into optimal trade entry band"))
        # liquidity taken before the shift (sweep at origin)
        for s in ctx.liq.sweeps:
            if s.direction == d and abs(s.idx - cand.origin_idx) <= 3:
                ev.append(self.ev("liquidity", f"sweep:{s.pool.side}@{s.pool.price:.8g}", 0.45 + 0.3 * s.quality,
                                  f"Liquidity swept before the shift ({s.pool.label})", features=("sweep",)))
                break
        ind = inducement_between(ctx.s5.internal_swings, poi, ctx.price, d, ctx.now_idx)
        if ind is not None and ind.swept:
            ev.append(self.ev("liquidity", "liq:inducement", 0.2, "Inducement swept on the way into the POI", features=("sweep",)))
        counter = ctx.mtf.alignment(d) < -0.35
        return self.make_setup(
            ctx, poi, origin, f"{'below' if d > 0 else 'above'} the shift-leg origin (protected {'low' if d > 0 else 'high'})",
            f"price in POI + 1m {'bullish' if d > 0 else 'bearish'} confirmation", ev, entry_style=style,
            confirmation=ConfirmationPolicy.REQUIRED if counter else None, stop_anchors=[(origin, "leg origin")],
            meta={"event_idx": cand.idx, "leg_ext": leg_ext},
        )


# ---------------------------------------------------------------------------
# 3. Breakout / breakdown retest (BOS + retest of the broken level)
# ---------------------------------------------------------------------------
class BreakoutRetest(Strategy):
    name = "breakout_retest"
    long_label = "BREAKOUT RETEST"
    short_label = "BREAKDOWN RETEST"
    default_expiry_bars = 6

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        ev_ = None
        for e in reversed(ctx.s5.events):
            age = ctx.now_idx - e.idx
            if e.direction != d or e.failed or age > 24 or age < 2:
                continue
            if e.quality < 0.4 or e.max_excursion_atr < 0.8:
                continue
            ev_ = e
            break
        if ev_ is None:
            return None
        level = ev_.level
        base = ctx.v5.base
        j = ev_.idx - base
        c = ctx.v5.c[j + 1 :]
        if c.size and bool((((c - level) * d) < -0.2 * a).any()):
            return None  # accepted back through the level -> not a retest, a failure
        # price must be back near the level (retest in progress)
        dist = self.beyond(ctx.price, level)
        recent_ext = float(ctx.v5.l[-3:].min()) if d > 0 else float(ctx.v5.h[-3:].max())
        touching = self.beyond(recent_ext, level) <= 0.4 * a
        if not (-0.25 * a <= dist <= 0.7 * a) or not touching:
            return None
        poi = self.zone(level - d * 0.15 * a, level + d * 0.22 * a, "broken_level")
        for ob in ctx.levels.order_blocks:
            if ob.acts_as == d and not ob.invalidated and abs(ob.mean_threshold - level) <= 0.5 * a:
                poi = self.zone(min(poi.low, ob.low), max(poi.high, ob.high), "broken_level+ob")
                break
        ev = [
            self.ev("structure", "struct:bos", 0.45 + 0.45 * ev_.quality,
                    f"5m {ev_.kind} {'up' if d > 0 else 'down'} (close-based, quality {ev_.quality:.2f})", features=("structure_event",)),
            self.ev("structure", "struct:follow_through", 0.3 if ev_.follow_through else 0.1,
                    f"Follow-through {ev_.max_excursion_atr:.1f} ATR before retest"),
        ]
        if ev_.retested and ev_.retest_held:
            ev.append(self.ev("structure", "struct:retest_held", 0.3, "Broken level retested and held"))
        if ev_.rvol >= 1.4:
            ev.append(self.ev("volume", "vol:breakout", 0.3, f"Breakout volume {ev_.rvol:.1f}x average", features=("rvol",)))
        if ev_.delta_ratio * d >= 0.1:
            ev.append(self.ev("order_flow", "of:breakout_delta", 0.25, f"Breakout candle taker delta {ev_.delta_ratio * 100:+.0f}%",
                              features=("kline_delta",)))
        for p in ctx.liq.pools:
            if p.run and abs(p.price - level) <= 0.3 * a and p.strength >= 0.5:
                ev.append(self.ev("liquidity", "liq:run", 0.25, f"Broke through {p.label} (stops run, acceptance beyond)", features=("sweep",)))
                break
        retest_ext = recent_ext
        flow_ok = ev_.delta_ratio * d >= 0.1 or ctx.flow.aggressive == d
        return self.make_setup(
            ctx, poi, level - d * 0.35 * a, f"5m close back {'below' if d > 0 else 'above'} broken level {level:.8g}",
            f"hold of {level:.8g} + 1m {'rejection' if d > 0 else 'rejection'}", ev, entry_style="level",
            label=self.label + (" + ORDER FLOW" if flow_ok else ""),
            stop_anchors=[(min(retest_ext, level) if d > 0 else max(retest_ext, level), "retest extreme"), (ev_.origin_price, "breakout origin")],
            meta={"level": level},
        )


# ---------------------------------------------------------------------------
# 4. Trend pullback (EMA / VWAP pullback, higher-low / lower-high formation)
# ---------------------------------------------------------------------------
class TrendPullback(Strategy):
    name = "trend_pullback"
    long_label = "TREND PULLBACK (HL)"
    short_label = "TREND PULLBACK (LH)"
    default_expiry_bars = 5

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        rg = ctx.regime.regime
        if rg.trend_sign != d or ctx.s5.trend != d or ctx.mtf.alignment(d) < -0.15:
            return None
        st = ctx.s5
        sh = st.last_swing("H" if d > 0 else "L")
        sl = st.last_swing("L" if d > 0 else "H")
        if sh is None or sl is None:
            return None
        impulse = (sh.price - sl.price) * d
        if impulse < 1.5 * a:
            return None
        retr = (sh.price - ctx.price) * d / impulse
        if not (0.15 <= retr <= 0.8):
            return None
        v = ctx.v5
        dyn = []
        for name in ("ema20", "ema50"):
            x = v.last(name)
            if math.isfinite(x):
                dyn.append((x, f"5m {name.upper()}"))
        vw = v.last("vwap")
        if math.isfinite(vw):
            dyn.append((vw, "VWAP"))
        for k, val in ctx.levels.anchors.items():
            if "swing low" in k and d > 0 or "swing high" in k and d < 0:
                dyn.append((val, k))
        ext2 = float(v.l[-2:].min()) if d > 0 else float(v.h[-2:].max())
        tagged = [(x, lab) for x, lab in dyn if self.beyond(ext2, x) <= 0.15 * a and self.beyond(ctx.price, x) >= -0.1 * a]
        if not tagged:
            return None
        xs = [x for x, _ in tagged]
        poi = self.zone(min(xs) - 0.1 * a, max(xs) + 0.1 * a, "dynamic_support" if d > 0 else "dynamic_resistance")
        if poi.width > 0.7 * a:
            # keep the strongest (closest to price) cluster
            near = min(tagged, key=lambda t: abs(t[0] - ctx.price))
            poi = self.zone(near[0] - 0.12 * a, near[0] + 0.12 * a, poi.kind)
            tagged = [near]
        # protected swing must lie beyond the POI
        prot = st.protected_low if d > 0 else st.protected_high
        inv = prot if math.isfinite(prot) and self.beyond(self.distal(poi), prot) > 0 and abs(self.distal(poi) - prot) <= 3.2 * a else None
        if inv is None:
            # use the most recent internal swing (higher low for longs)
            isw = st.last_swing("L" if d > 0 else "H", "internal")
            if isw is None or self.beyond(self.distal(poi), isw.price) <= 0:
                return None
            inv = isw.price
        vol = v.v
        n = len(v)
        k = max(1, ctx.now_idx - sh.idx)
        pb_vol = float(vol[-min(k, n - 1) :].mean()) if k < n else float(vol[-5:].mean())
        seg = vol[max(0, sl.idx - v.base) : max(0, sh.idx - v.base) + 1]
        imp_vol = float(seg.mean()) if seg.size else pb_vol
        ev = [
            self.ev("structure", "struct:trend", 0.45 + (0.25 if rg.is_strong_trend else 0.0),
                    f"5m {'uptrend' if d > 0 else 'downtrend'} ({rg.value.replace('_', ' ').lower()})", features=("trend",)),
            self.ev("entry", "entry:dynamic", 0.2 + 0.1 * len(tagged), "Pullback into " + " + ".join(l for _, l in tagged)),
        ]
        isw = st.last_swing("L" if d > 0 else "H", "internal")
        if isw is not None and math.isfinite(prot) and self.beyond(isw.price, prot) > 0:
            ev.append(self.ev("structure", "struct:hl", 0.3, f"{'Higher low' if d > 0 else 'Lower high'} forming above protected {'low' if d > 0 else 'high'}"))
        if imp_vol > 0 and pb_vol <= 0.85 * imp_vol:
            ev.append(self.ev("volume", "vol:corrective", 0.3, f"Corrective pullback volume ({pb_vol / imp_vol:.2f}x impulse)", features=("volume_trend",)))
        elif imp_vol > 0 and pb_vol >= 1.3 * imp_vol:
            ev.append(self.ev("volume", "vol:corrective", -0.3, "Pullback volume heavier than impulse", features=("volume_trend",)))
        rsi = v.last("rsi")
        if math.isfinite(rsi) and ((d > 0 and 38 <= rsi <= 58) or (d < 0 and 42 <= rsi <= 62)):
            ev.append(self.ev("momentum", "mom:rsi_reset", 0.2, f"RSI reset to {rsi:.0f} within trend", features=("rsi",)))
        label = ("VWAP PULLBACK" if any(l == "VWAP" for _, l in tagged) else "EMA PULLBACK") + (" (HL)" if d > 0 else " (LH)")
        return self.make_setup(
            ctx, poi, inv, f"{'below' if d > 0 else 'above'} last {'higher low' if d > 0 else 'lower high'}",
            f"1m {'micro BOS up' if d > 0 else 'micro BOS down'} / rejection at {tagged[0][1]}", ev, label=label,
            entry_style="confluence", stop_anchors=[(inv, "structural swing")],
        )


# ---------------------------------------------------------------------------
# 5. FVG continuation (displacement + fair value gap retest)
# ---------------------------------------------------------------------------
class FVGContinuation(Strategy):
    name = "fvg_continuation"
    long_label = "BULLISH FVG CONTINUATION"
    short_label = "BEARISH FVG CONTINUATION"
    default_expiry_bars = 6

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        if ctx.s5.trend != d and ctx.s5.internal_trend != d:
            return None
        best = None
        for f in ctx.liq.open_fvgs(d, 0.7):
            age = ctx.now_idx - f.idx
            if age > 15 or age < 2 or not f.displacement or f.size_atr < 0.3:
                continue
            z = Zone(f.low, f.high, "fvg")
            if self.beyond(ctx.price, self.distal(z)) < 0 or self.beyond(ctx.price, self.proximal(z)) > 0.7 * a:
                continue
            s = f.size_atr - 0.05 * age
            if best is None or s > best[0]:
                best = (s, f)
        if best is None:
            return None
        f = best[1]
        poi = Zone(f.low, f.high, "fvg")
        base = ctx.v5.base
        rel = f.idx - base
        lo = max(0, rel - 4)
        origin = float(ctx.v5.l[lo : rel + 1].min()) if d > 0 else float(ctx.v5.h[lo : rel + 1].max())
        ev = [
            self.ev("liquidity", f"fvg:{f.idx}", 0.45 + 0.2 * clamp(f.size_atr, 0, 1.5), f"Fresh {'bullish' if d > 0 else 'bearish'} FVG ({f.size_atr:.1f} ATR, {f.fill * 100:.0f}% filled)", features=("fvg",)),
            self.ev("structure", "struct:displacement", 0.35, f"{'Bullish' if d > 0 else 'Bearish'} displacement candle created the gap", features=("displacement",)),
        ]
        for e in ctx.s5.events + ctx.s5.internal_events:
            if e.direction == d and abs(e.idx - f.idx) <= 2:
                ev.append(self.ev("structure", "struct:bos", 0.4 + 0.3 * e.quality, f"Displacement broke structure ({e.kind}, {e.scope})", features=("structure_event",)))
                break
        return self.make_setup(
            ctx, poi, self.distal(poi), f"5m close through the FVG {'low' if d > 0 else 'high'}",
            f"price in FVG + 1m {'bullish' if d > 0 else 'bearish'} reaction", ev, entry_style="ce",
            stop_anchors=[(self.distal(poi), "FVG edge"), (origin, "displacement origin")],
        )


# ---------------------------------------------------------------------------
# 6. Order flow reversal: absorption / exhaustion at a level + delta shift
# ---------------------------------------------------------------------------
class OrderFlowAbsorption(Strategy):
    name = "orderflow_absorption"
    long_label = "BULLISH ABSORPTION"
    short_label = "BEARISH ABSORPTION"
    default_confirmation = ConfirmationPolicy.REQUIRED
    reversal = True
    default_expiry_bars = 4

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        evs = [e for e in ctx.flow.events if e.direction == d and ctx.now_idx - e.idx <= 3]
        if not evs:
            return None
        e = max(evs, key=lambda x: x.strength)
        ext = e.price_low if d > 0 else e.price_high
        zone = ctx.levels.zone_at(ext, 0.3 * a)
        at_level = zone is not None and zone.strength >= 0.45
        swept = ctx.liq.recent_sweep(d, within=4) is not None
        rng = ctx.s5.range
        at_range = rng is not None and ((d > 0 and rng.position(ext) <= 0.25) or (d < 0 and rng.position(ext) >= 0.75))
        if not (at_level or swept or at_range):
            return None
        flow_turn = ctx.flow.delta_shift == d or ctx.flow.delta_ratio_last * d > 0.05
        if not flow_turn:
            return None
        ev = [self.ev("order_flow", f"of:{e.kind}", 0.45 + 0.5 * e.strength, e.text, e.quality, features=("kline_delta",))]
        ev.append(self.ev("order_flow", "of:delta_shift", 0.3, f"Delta turned {'positive' if d > 0 else 'negative'} after the {e.kind}", features=("kline_delta",)))
        if at_level:
            ev.append(self.ev("liquidity", "lvl:at_support", 0.25 + 0.3 * zone.strength,
                              f"At {'support' if d > 0 else 'resistance'} zone ({', '.join(sorted(set(zone.sources))[:3])})"))
        if swept:
            ev.append(self.ev("liquidity", "sweep:recent", 0.3, "Liquidity swept into the absorption", features=("sweep",)))
        book = ctx.book
        if book is not None and book.synced and book.quality is DataQuality.REAL_BOOK:
            w = book.nearest_wall("bid" if d > 0 else "ask", 40)
            if w is not None and w.age_s >= 20:
                ev.append(self.ev("order_flow", "book:wall_held", 0.25, f"{'Bid' if d > 0 else 'Ask'} wall {w.size_usd / 1e3:.0f}k held ({w.age_s:.0f}s)", DataQuality.REAL_BOOK, features=("book",)))
        top = e.price_high if d > 0 else e.price_low
        poi = self.zone(ext, top if abs(top - ext) >= 0.15 * a else ext + d * 0.3 * a, "absorption")
        if self.too_far(ctx, poi, 1.4):
            return None
        stop_ref = ext
        if zone is not None:
            stop_ref = min(ext, zone.low) if d > 0 else max(ext, zone.high)
        label = ("SELLER EXHAUSTION" if d > 0 else "BUYER EXHAUSTION") if e.kind == "exhaustion" else self.label
        return self.make_setup(ctx, poi, ext, f"{'below' if d > 0 else 'above'} the absorption extreme",
                               f"1m delta shift + micro {'BOS up' if d > 0 else 'BOS down'}", ev, label=label, entry_style="proximal",
                               stop_anchors=[(stop_ref, "absorption zone")])


# ---------------------------------------------------------------------------
# 7. Range reversal (range edge + value-area rejection)
# ---------------------------------------------------------------------------
class RangeReversal(Strategy):
    name = "range_reversal"
    long_label = "RANGE REVERSAL (LOW)"
    short_label = "RANGE REVERSAL (HIGH)"
    reversal = True
    default_expiry_bars = 6

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        rng = ctx.s5.range
        if rng is None or ctx.regime.regime.is_strong_trend:
            return None
        pos = rng.position(ctx.price)
        if (d > 0 and pos > 0.3) or (d < 0 and pos < 0.7):
            return None
        edge = rng.low if d > 0 else rng.high
        width = rng.high - rng.low
        rej = rejection(ctx.v5, edge + d * 0.05 * a, -d, lookback=3, min_wick_ratio=0.35)
        sweep = ctx.liq.recent_sweep(d, within=4)
        vol = ctx.vol
        val_rej = vol.rejected_val if d > 0 else vol.rejected_vah
        if rej < 0 and sweep is None and not val_rej:
            return None
        ev = [self.ev("structure", "struct:range", 0.35 + 0.08 * (rng.touches_low + rng.touches_high - 4),
                      f"Established range ({rng.touches_high} highs / {rng.touches_low} lows, {rng.width_atr:.1f} ATR)", features=("range",))]
        if rej >= 0:
            ev.append(self.ev("structure", "struct:edge_rejection", 0.35, f"Rejection wick at range {'low' if d > 0 else 'high'}"))
        if sweep is not None:
            ev.append(self.ev("liquidity", f"sweep:{sweep.pool.side}@{sweep.pool.price:.8g}", 0.4 + 0.3 * sweep.quality,
                              f"Range {'low' if d > 0 else 'high'} liquidity swept ({sweep.pool.label})", features=("sweep",)))
        if val_rej:
            ev.append(self.ev("volume", "vol:va_rejection", 0.3, f"Rejected {'below VAL' if d > 0 else 'above VAH'} back into value", features=("profile",)))
        poi = self.zone(edge, edge + d * 0.22 * width, "range_edge")
        inv = edge
        if sweep is not None:
            inv = sweep.extreme
        else:
            inv = float(ctx.v5.l[-4:].min()) if d > 0 else float(ctx.v5.h[-4:].max())
            inv = min(inv, edge) if d > 0 else max(inv, edge)
        hints = [TargetHint(rng.mid, "range midpoint", 0.45, "range_mid"), TargetHint(rng.high if d > 0 else rng.low, f"range {'high' if d > 0 else 'low'}", 0.7, "range_edge")]
        if self.too_far(ctx, poi, 1.2):
            return None
        return self.make_setup(ctx, poi, inv, f"acceptance {'below' if d > 0 else 'above'} the range", f"1m {'reclaim' if d > 0 else 'rejection'} at range edge",
                               ev, entry_style="proximal", target_hints=hints, stop_anchors=[(inv, "range edge extreme")])


# ---------------------------------------------------------------------------
# 8. Compression breakout / volatility squeeze release / range breakout
# ---------------------------------------------------------------------------
class CompressionBreakout(Strategy):
    name = "compression_breakout"
    long_label = "COMPRESSION BREAKOUT"
    short_label = "COMPRESSION BREAKDOWN"
    default_confirmation = ConfirmationPolicy.NONE
    default_expiry_bars = 3

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        p = None
        for name in ("volatility_squeeze_release", "compression_breakout", "range_breakout" if d > 0 else "range_breakdown"):
            q = ctx.pattern(name, d, within=2)
            if q is not None and (p is None or q.quality > p.quality):
                p = q
        if p is None or p.quality < 0.5:
            return None
        if ctx.flow.delta_ratio_3 * d < 0.03:
            return None
        lvl = p.breakout_level
        dist = self.beyond(ctx.price, lvl)
        if dist < -0.1 * a or dist > 1.3 * a:
            return None
        ev = [self.ev("structure", f"pat:{p.name}", 0.45 + 0.5 * p.quality, f"{p.name.replace('_', ' ').title()} {'up' if d > 0 else 'down'} ({p.notes[0] if p.notes else ''})", features=("breakout",))]
        if ctx.vol.expansion or ctx.regime.vol_regime.value == "VOLATILITY_EXPANSION":
            ev.append(self.ev("volume", "vol:expansion", 0.3, "Volume / volatility expanding out of compression", features=("rvol",)))
        momentum_ok = dist <= 0.6 * a and ctx.flow.aggressive == d
        poi = self.zone(lvl - d * 0.1 * a, lvl + d * 0.35 * a, "breakout_level")
        exec_ = ExecutionType.MARKET if momentum_ok else ExecutionType.LIMIT
        conf = ConfirmationPolicy.NONE if momentum_ok else ConfirmationPolicy.PREFERRED
        if momentum_ok:
            poi = self.zone(lvl, ctx.price + d * 0.1 * a, "breakout_momentum")
        label = "VOLATILITY SQUEEZE " + ("BREAKOUT" if d > 0 else "BREAKDOWN") if p.name.startswith("volatility") else (
            ("RANGE BREAKOUT" if d > 0 else "RANGE BREAKDOWN") if p.name.startswith("range") else self.label)
        return self.make_setup(ctx, poi, p.invalidation, "back inside the compression box (midpoint)",
                               "breakout close + aggressive flow" if momentum_ok else f"retest of {lvl:.8g}", ev, label=label,
                               entry_style="momentum" if momentum_ok else "level", execution=exec_, confirmation=conf,
                               target_hints=[TargetHint(p.target, "measured move", 0.4, "measured_move")] if p.target else [],
                               stop_anchors=[(p.invalidation, "box midpoint")], meta={"level": lvl})


# ---------------------------------------------------------------------------
# 9. Bull / bear flag & pennant continuation
# ---------------------------------------------------------------------------
class FlagContinuation(Strategy):
    name = "flag_continuation"
    long_label = "BULL FLAG CONTINUATION"
    short_label = "BEAR FLAG CONTINUATION"
    default_expiry_bars = 4

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        p = None
        for name in (("bull_flag", "bull_pennant") if d > 0 else ("bear_flag", "bear_pennant")):
            q = ctx.pattern(name, d, within=3)
            if q is not None and (p is None or q.quality > p.quality):
                p = q
        if p is None or p.quality < 0.45:
            return None
        lvl = p.breakout_level
        dist = self.beyond(ctx.price, lvl)
        if dist < -0.15 * a or dist > 1.2 * a:
            return None
        ev = [self.ev("structure", f"pat:{p.name}", 0.55 + 0.45 * p.quality, f"{p.name.replace('_', ' ').title()} breakout ({p.notes[0] if p.notes else ''})", features=("breakout",))]
        if ctx.s5.trend == d:
            ev.append(self.ev("structure", "struct:trend", 0.3, "Flag in the direction of 5m structure", features=("trend",)))
        poi = self.zone(lvl - d * 0.1 * a, lvl + d * 0.3 * a, "flag_breakout")
        momentum_ok = dist <= 0.35 * a and ctx.flow.aggressive == d
        return self.make_setup(ctx, poi, p.invalidation, f"{'below' if d > 0 else 'above'} the flag {'low' if d > 0 else 'high'}",
                               "breakout hold / retest of flag boundary", ev, entry_style="momentum" if momentum_ok else "level",
                               execution=ExecutionType.MARKET if momentum_ok else ExecutionType.LIMIT,
                               confirmation=ConfirmationPolicy.NONE if momentum_ok else None,
                               target_hints=[TargetHint(p.target, "flag measured move", 0.5, "measured_move")] if p.target else [],
                               stop_anchors=[(p.invalidation, "flag extreme")], meta={"level": lvl})


# ---------------------------------------------------------------------------
# 10. VWAP reclaim / rejection (session VWAP and anchored VWAPs)
# ---------------------------------------------------------------------------
class VWAPReclaim(Strategy):
    name = "vwap_reclaim"
    long_label = "VWAP RECLAIM"
    short_label = "VWAP REJECTION"
    default_expiry_bars = 5

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        v = ctx.v5
        vw = v.col("vwap")
        c = v.c
        n = len(v)
        if n < 30 or not math.isfinite(vw[-1]):
            return None
        side = (c[-24:-3] - vw[-24:-3]) * d
        if (side < 0).sum() < 8:  # was on the wrong side for a while
            return None
        cross = None
        for j in range(n - 3, n):
            if (c[j] - vw[j]) * d > 0.05 * a and (c[j - 1] - vw[j - 1]) * d <= 0:
                cross = j
        if cross is None:
            return None
        dist = self.beyond(ctx.price, vw[-1])
        if dist < -0.1 * a or dist > 0.9 * a:
            return None
        vs = v.col("vol_sma20")[cross]
        rvol = v.v[cross] / vs if math.isfinite(vs) and vs > 0 else 1.0
        dr = (2 * v.tb[cross] - v.v[cross]) / v.v[cross] if v.v[cross] > 0 else 0.0
        if dr * d < 0:
            return None
        ev = [self.ev("structure", "struct:vwap_reclaim", 0.45, f"Session VWAP {'reclaimed' if d > 0 else 'lost'} after {int((side < 0).sum())} bars on the other side", features=("vwap",))]
        if rvol >= 1.2:
            ev.append(self.ev("volume", "vol:reclaim", 0.25, f"Reclaim candle volume {rvol:.1f}x", features=("rvol",)))
        ev.append(self.ev("order_flow", "of:reclaim_delta", clamp(dr * d / 0.2, 0, 1) * 0.4, f"Reclaim candle taker delta {dr * 100:+.0f}%", features=("kline_delta",)))
        for k, val in ctx.levels.anchors.items():
            if k.startswith("AVWAP") and self.beyond(ctx.price, val) > 0 and abs(ctx.price - val) <= 1.5 * a:
                ev.append(self.ev("entry", "entry:avwap", 0.15, f"Also {'above' if d > 0 else 'below'} {k}"))
                break
        poi = self.zone(vw[-1] - d * 0.1 * a, vw[-1] + d * 0.25 * a, "vwap")
        lo = max(0, cross - 1)
        swing_ext = float(v.l[lo:n].min()) if d > 0 else float(v.h[lo:n].max())
        vw_inv = vw[-1] - d * 0.35 * a
        # invalidation: acceptance back through VWAP or the reclaim retest extreme (whichever is closer to entry, max 1.2 ATR)
        inv = vw_inv if abs(swing_ext - vw[-1]) > 1.2 * a else (min(swing_ext, vw_inv) if d > 0 else max(swing_ext, vw_inv))
        return self.make_setup(ctx, poi, inv, f"back {'below' if d > 0 else 'above'} VWAP / reclaim swing", "VWAP retest hold + 1m confirmation",
                               ev, entry_style="level", stop_anchors=[(inv, "reclaim swing")], meta={"level": float(vw[-1])})


# ---------------------------------------------------------------------------
# 11. Demand / supply zone reaction (order blocks, breakers)
# ---------------------------------------------------------------------------
class DemandSupplyReaction(Strategy):
    name = "demand_supply_reaction"
    long_label = "DEMAND ZONE REACTION"
    short_label = "SUPPLY ZONE REACTION"
    default_expiry_bars = 5

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d = self.d
        v = ctx.v5
        ext2 = float(v.l[-2:].min()) if d > 0 else float(v.h[-2:].max())
        best = None
        for ob in ctx.levels.order_blocks:
            if ob.acts_as != d or ob.mitigation_count > 1:
                continue
            if ob.invalidated and ob.kind != "breaker":
                continue
            if ob.tf == "5m" and ctx.now_idx - ob.idx > 150:
                continue
            z = Zone(ob.low, ob.high, ob.kind)
            tapped = self.beyond(ext2, self.proximal(z)) <= 0 and self.beyond(ctx.price, self.distal(z)) > 0
            if not tapped:
                continue
            tfw = {"5m": 0.0, "15m": 0.15, "1h": 0.3}.get(ob.tf, 0.0)
            s = 0.5 + tfw + (0.15 if ob.displacement else 0) + (0.15 if ob.swept_liquidity else 0) - 0.15 * ob.mitigation_count
            if best is None or s > best[0]:
                best = (s, ob, z)
        if best is None:
            return None
        s, ob, z = best
        o, c, h, l = v.o[-1], v.c[-1], v.h[-1], v.l[-1]
        rngb = max(h - l, 1e-12)
        reacting = (c - o) * d > 0 or (d > 0 and (min(o, c) - l) / rngb >= 0.45) or (d < 0 and (h - max(o, c)) / rngb >= 0.45)
        if not reacting:
            return None
        kind_txt = "breaker block" if ob.kind == "breaker" else ("demand" if d > 0 else "supply") + " order block"
        ev = [self.ev("liquidity", f"ob:{ob.idx}", 0.35 + 0.5 * clamp(s, 0, 1.2) / 1.2,
                      f"{ob.tf} {kind_txt} {'first test' if ob.mitigation_count == 0 else 'second test'}", features=("orderblock",))]
        if ob.swept_liquidity:
            ev.append(self.ev("liquidity", "ob:swept", 0.25, "Zone origin swept liquidity", features=("sweep",)))
        if ob.displacement:
            ev.append(self.ev("structure", "struct:displacement", 0.3, "Zone produced displacement / BOS", features=("displacement",)))
        ev.append(self.ev("structure", "struct:reaction", 0.25, f"{'Bullish' if d > 0 else 'Bearish'} reaction candle inside the zone"))
        label = ("BREAKER RETEST" if ob.kind == "breaker" else self.label)
        return self.make_setup(ctx, z, self.distal(z), f"5m close beyond the zone {'low' if d > 0 else 'high'}", "reaction hold + 1m confirmation",
                               ev, label=label, entry_style="proximal", stop_anchors=[(self.distal(z), "zone distal edge")])


# ---------------------------------------------------------------------------
# 12. Pattern breakouts (double bottom/top, H&S, wedges, triangles, channels, trendlines, rounded)
# ---------------------------------------------------------------------------
PATTERN_NAMES = ("double_", "head_and_shoulders", "inverse_head_and_shoulders", "falling_wedge", "rising_wedge",
                 "ascending_triangle", "descending_triangle", "symmetrical_triangle", "channel_", "rounded_",
                 "trendline_break", "failed_breakout", "failed_breakdown")


class PatternBreakout(Strategy):
    name = "pattern_breakout"
    long_label = "PATTERN BREAKOUT"
    short_label = "PATTERN BREAKDOWN"
    default_expiry_bars = 5

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        best = None
        for p in ctx.patterns:
            if p.direction != d or p.status != "confirmed" or p.bars_since_confirm(ctx.now_idx) > 3:
                continue
            if not any(p.name.startswith(x) for x in PATTERN_NAMES):
                continue
            if best is None or p.quality > best.quality:
                best = p
        if best is None or best.quality < 0.45:
            return None
        p = best
        lvl = p.breakout_level
        dist = self.beyond(ctx.price, lvl)
        if dist < -0.2 * a or dist > 1.2 * a:
            return None
        name = p.name.replace("_", " ").upper()
        ev = [self.ev("structure", f"pat:{p.name}", 0.5 + 0.5 * p.quality, f"{p.name.replace('_', ' ').title()} confirmed ({p.notes[0] if p.notes else ''})", features=("breakout",))]
        poi = self.zone(lvl - d * 0.12 * a, lvl + d * 0.3 * a, "pattern_level")
        inv = p.invalidation
        if self.beyond(self.distal(poi), inv) <= 0:
            inv = self.distal(poi) - d * 0.3 * a
        return self.make_setup(ctx, poi, inv, f"pattern invalidation {inv:.8g}", f"retest of {lvl:.8g} + 1m hold", ev,
                               label=name, entry_style="level",
                               target_hints=[TargetHint(p.target, "pattern measured move", 0.45, "measured_move")] if p.target else [],
                               stop_anchors=[(inv, "pattern invalidation")], meta={"level": lvl})


# ---------------------------------------------------------------------------
# 13. Harmonic PRZ reversal (Bat / ABCD / Gartley / Butterfly / Crab), one strategy per family
# ---------------------------------------------------------------------------
class HarmonicPRZ(Strategy):
    """Completed harmonic pattern whose D point traded into the PRZ and a closed bar already confirmed the
    reversal. The pattern alone is never enough: the entry needs a pullback towards D, a 1m confirmation
    (REQUIRED) and the usual score / cost / R:R gates. Stop behind D (the reversal fails if D breaks)."""
    name = "harmonic"
    patterns: tuple[str, ...] = ()
    long_label = "HARMONIC PRZ REVERSAL"
    short_label = "HARMONIC PRZ REVERSAL"
    default_confirmation = ConfirmationPolicy.REQUIRED
    reversal = True
    default_expiry_bars = 6

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        best = None
        for p in ctx.harmonics:
            if p.direction != d or p.name not in self.patterns:
                continue
            key = (p.quality + (0.05 if p.tf == "15m" else 0.0))
            if best is None or key > best[0]:
                best = (key, p)
        if best is None or best[1].quality < 0.35:
            return None
        p = best[1]
        D = p.d
        if self.beyond(D, ctx.price) > 0:  # price back beyond D: the reversal already failed
            return None
        poi = self.zone(D + d * 0.12 * a, D + d * 0.55 * a, "harmonic_prz")
        if self.too_far(ctx, poi, 1.6):
            return None
        tag = p.name.replace("_", " ").upper()
        ev = [self.ev("structure", f"harm:{p.name}", 0.45 + 0.5 * p.quality,
                      f"{'Bullish' if d > 0 else 'Bearish'} {tag} ({p.tf}) completed in PRZ {p.prz_low:.8g}–{p.prz_high:.8g}: "
                      f"{p.notes[0] if p.notes else ''}", features=("harmonic",)),
              self.ev("structure", "harm:reversal_close", 0.25, f"Closed-bar reversal confirmed off D {D:.8g}", features=("harmonic",))]
        # liquidity taken at D (stops beyond a pool) makes the PRZ reversal more credible
        for sw in ctx.liq.sweeps:
            if sw.direction == d and sw.reclaimed and abs(sw.extreme - D) <= 0.3 * a:
                ev.append(self.ev("liquidity", "harm:sweep_at_d", 0.45, f"D swept {sw.pool.label} and reclaimed", features=("sweep",)))
                break
        if ctx.flow.cvd_divergence == d:
            ev.append(self.ev("order_flow", "harm:cvd_div", 0.2 + 0.3 * ctx.flow.cvd_divergence_strength, "CVD divergence into D",
                              features=("cvd",)))
        hints = [TargetHint(t, f"harmonic {lbl}", 0.55 if k == 0 else 0.45, "measured_move") for k, (t, lbl) in enumerate(p.targets)]
        anchors = [(D, "D point")]
        far = p.prz_low if d > 0 else p.prz_high
        anchors.append((far, "PRZ far edge"))
        return self.make_setup(
            ctx, poi, D, f"{'below' if d > 0 else 'above'} D {D:.8g} (pattern void beyond {p.invalidation:.8g})",
            f"pullback towards D + 1m {'bullish' if d > 0 else 'bearish'} confirmation", ev,
            label=f"HARMONIC {tag} {p.tf} PRZ", entry_style="ce", stop_anchors=anchors, target_hints=hints,
            meta={"pattern": p.name, "pattern_tf": p.tf, "prz": (p.prz_low, p.prz_high), "points": dict(p.points)},
        )


class HarmonicBat(HarmonicPRZ):
    name = "harmonic_bat"
    patterns = ("bat", "alt_bat")


class HarmonicABCD(HarmonicPRZ):
    name = "harmonic_abcd"
    patterns = ("abcd",)


class HarmonicGartley(HarmonicPRZ):
    name = "harmonic_gartley"
    patterns = ("gartley",)


class HarmonicButterflyCrab(HarmonicPRZ):
    name = "harmonic_butterfly_crab"
    patterns = ("butterfly", "crab", "deep_crab")


# ---------------------------------------------------------------------------
# 14. Hikkake: inside bar, false breakout, close back through the opposite side
# ---------------------------------------------------------------------------
class HikkakeReversal(Strategy):
    name = "hikkake"
    long_label = "HIKKAKE (FAILED INSIDE-BAR BREAKDOWN)"
    short_label = "HIKKAKE (FAILED INSIDE-BAR BREAKOUT)"
    reversal = True
    default_expiry_bars = 4

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        p = ctx.pattern("bull_hikkake" if d > 0 else "bear_hikkake", d, within=2)
        if p is None or p.quality < 0.35:
            return None
        lvl = p.breakout_level
        if self.beyond(p.invalidation, ctx.price) > 0:
            return None
        poi = self.zone(lvl - d * 0.15 * a, lvl + d * 0.25 * a, "hikkake_level")
        if self.too_far(ctx, poi, 1.5):
            return None
        ev = [self.ev("structure", "pat:hikkake", 0.45 + 0.5 * p.quality,
                      f"Hikkake: false {'breakdown' if d > 0 else 'breakout'} of an inside bar reversed ({p.notes[0] if p.notes else ''})",
                      features=("breakout",))]
        for sw in ctx.liq.sweeps:
            if sw.direction == d and sw.reclaimed and abs(sw.extreme - p.invalidation) <= 0.3 * a:
                ev.append(self.ev("liquidity", "hik:sweep", 0.35, f"False break swept {sw.pool.label}", features=("sweep",)))
                break
        return self.make_setup(ctx, poi, p.invalidation, f"{'below' if d > 0 else 'above'} the false-break extreme",
                               f"retest of the inside-bar {'high' if d > 0 else 'low'} {lvl:.8g} + 1m hold", ev, entry_style="level",
                               target_hints=[TargetHint(p.target, "hikkake mother-bar projection", 0.45, "measured_move")] if p.target else [],
                               stop_anchors=[(p.invalidation, "false-break extreme")], meta={"level": lvl})


STRATEGY_CLASSES: dict[str, type[Strategy]] = {
    cls.name: cls
    for cls in (
        LiquiditySweepReclaim, StructureShiftRetrace, BreakoutRetest, TrendPullback, FVGContinuation,
        OrderFlowAbsorption, RangeReversal, CompressionBreakout, FlagContinuation, VWAPReclaim,
        DemandSupplyReaction, PatternBreakout, HarmonicBat, HarmonicABCD, HarmonicGartley, HarmonicButterflyCrab,
        HikkakeReversal,
    )
}
