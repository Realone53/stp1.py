"""Support & Resistance Engine.

Collects level candidates from every analysis (multi-timeframe swings, previous day /
session extremes, volume profile, VWAP / anchored VWAP, EMAs, FVGs, order blocks,
breaker & mitigation blocks, liquidity pools, order book walls, pivots, psychological
numbers), clusters them into zones and scores each zone's strength from: source
diversity, timeframe, number of reactions, reaction size, volume, recency, and
break-and-retest polarity flips.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import numpy as np

from qse.analysis.indicators import anchored_vwap
from qse.analysis.liquidity import LiquidityMap
from qse.analysis.order_flow import BookFeatures
from qse.analysis.structure import StructureEvent, StructureState
from qse.analysis.volume_profile import VolumeState
from qse.config import AnalysisConfig
from qse.data.bars import BarView
from qse.models import Zone
from qse.utils.mathx import clamp, psych_step
from qse.utils.timeutil import DAY_MS, week_start

# categories that represent "hard" obstacles (dynamic averages, pivots, round numbers and FVGs alone are not)
HARD_CATEGORIES = {"structure", "volume", "orderblock", "liquidity"}

TF_WEIGHT = {"1m": 0.5, "5m": 1.0, "15m": 1.25, "1h": 1.5, "4h": 1.8, "1d": 1.8}

# Category of each source kind (diversity is counted per category, not per raw item)
CATEGORY = {
    "swing": "structure", "pd": "structure", "session": "structure", "range": "structure",
    "poc": "volume", "vah": "volume", "val": "volume", "hvn": "volume",
    "vwap": "vwap", "avwap": "vwap", "vwap_band": "vwap",
    "ema": "ema",
    "fvg": "imbalance", "ifvg": "imbalance",
    "ob": "orderblock", "breaker": "orderblock", "mitigation": "orderblock",
    "liquidity": "liquidity",
    "wall": "book",
    "pivot": "pivot", "psych": "psych",
}


@dataclass(slots=True)
class OrderBlock:
    direction: int  # +1 bullish (demand), -1 bearish (supply)
    low: float
    high: float
    idx: int
    tf: str
    event_idx: int
    mitigated: bool = False
    mitigation_count: int = 0
    invalidated: bool = False
    invalidated_idx: int = -1
    swept_liquidity: bool = False
    displacement: bool = False

    @property
    def kind(self) -> str:
        if self.invalidated:
            return "breaker" if self.swept_liquidity else "mitigation"
        return "ob"

    @property
    def acts_as(self) -> int:
        """+1 support, -1 resistance (flips once invalidated)."""
        return -self.direction if self.invalidated else self.direction

    @property
    def proximal(self) -> float:
        return self.high if self.acts_as > 0 else self.low

    @property
    def distal(self) -> float:
        return self.low if self.acts_as > 0 else self.high

    @property
    def mean_threshold(self) -> float:
        return 0.5 * (self.low + self.high)


@dataclass(slots=True)
class LevelMap:
    zones: list[Zone]
    order_blocks: list[OrderBlock]
    price: float
    atr: float
    anchors: dict[str, float] = field(default_factory=dict)

    def supports(self, price: float | None = None, min_strength: float = 0.0) -> list[Zone]:
        p = self.price if price is None else price
        zs = [z for z in self.zones if z.low < p and z.strength >= min_strength]
        return sorted(zs, key=lambda z: -z.high)

    def resistances(self, price: float | None = None, min_strength: float = 0.0) -> list[Zone]:
        p = self.price if price is None else price
        zs = [z for z in self.zones if z.high > p and z.strength >= min_strength]
        return sorted(zs, key=lambda z: z.low)

    def zone_at(self, price: float, pad: float = 0.0) -> Zone | None:
        cands = [z for z in self.zones if z.contains(price, pad)]
        return max(cands, key=lambda z: z.strength) if cands else None

    def obstacles(self, direction: int, start: float, end: float, min_strength: float) -> list[Zone]:
        """Zones strictly between start and end in trade direction with strength >= min_strength."""
        lo, hi = (start, end) if direction > 0 else (end, start)
        out = []
        for z in self.zones:
            if z.strength < min_strength:
                continue
            if direction > 0 and z.low > lo and z.low < hi:
                out.append(z)
            elif direction < 0 and z.high < hi and z.high > lo:
                out.append(z)
        out.sort(key=lambda z: z.low if direction > 0 else -z.high)
        return out

    def confluence(self, low: float, high: float) -> tuple[float, list[str]]:
        """Combined strength and sources of zones overlapping [low, high]."""
        s = 0.0
        srcs: list[str] = []
        for z in self.zones:
            if z.low <= high and z.high >= low:
                s = 1.0 - (1.0 - s) * (1.0 - z.strength)
                srcs.extend(z.sources)
        return s, srcs


class LevelEngine:
    def __init__(self, cfg: AnalysisConfig) -> None:
        self.cfg = cfg

    # ------------------------------------------------------------------
    def order_blocks(self, view: BarView, events: list[StructureEvent], tf: str) -> list[OrderBlock]:
        n = len(view)
        if n < 10:
            return []
        base = view.base
        o, h, l, c = view.o, view.h, view.l, view.c
        a_arr = view.atr
        out: list[OrderBlock] = []
        for ev in events:
            j = ev.idx - base
            k = ev.origin_idx - base
            if j <= 0 or k < 0 or k >= n or j >= n:
                continue
            a = a_arr[j] if math.isfinite(a_arr[j]) and a_arr[j] > 0 else float(np.nanmean(h - l))
            d = ev.direction
            # first displacement candle after the origin
            first_disp = j
            for i in range(k, j + 1):
                if (c[i] - o[i]) * d >= 0.6 * a:
                    first_disp = i
                    break
            ob_i = -1
            for i in range(first_disp, max(-1, k - 4), -1):
                if (c[i] - o[i]) * d < 0:  # opposite-colour candle
                    ob_i = i
                    break
            if ob_i < 0:
                ob_i = k
            ob = OrderBlock(d, float(l[ob_i]), float(h[ob_i]), base + ob_i, tf, ev.idx, displacement=ev.displacement)
            # did the origin leg sweep liquidity (take out a prior extreme in the last 20 bars)?
            lo20 = max(0, ob_i - 20)
            if ob_i > lo20:
                if d > 0:
                    ob.swept_liquidity = bool(l[k] < l[lo20:max(lo20 + 1, k - 1)].min())
                else:
                    ob.swept_liquidity = bool(h[k] > h[lo20:max(lo20 + 1, k - 1)].max())
            if j + 1 < n:
                after_l, after_h, after_c = l[j + 1 :], h[j + 1 :], c[j + 1 :]
                if d > 0:
                    touch = after_l <= ob.high
                    inv = np.nonzero(after_c < ob.low)[0]
                else:
                    touch = after_h >= ob.low
                    inv = np.nonzero(after_c > ob.high)[0]
                if touch.any():
                    ob.mitigated = True
                    # count separate touch episodes
                    edges = np.diff(np.concatenate(([0], touch.astype(np.int8))))
                    ob.mitigation_count = int((edges == 1).sum())
                if inv.size:
                    ob.invalidated = True
                    ob.invalidated_idx = base + j + 1 + int(inv[0])
            out.append(ob)
        return out

    # ------------------------------------------------------------------
    def build(self, view5: BarView, s5: StructureState, htf: dict[str, tuple[BarView, StructureState]],
              liq: LiquidityMap, vol: VolumeState, book: BookFeatures | None, day_view: BarView | None) -> LevelMap:
        cfg = self.cfg
        n = len(view5)
        price = float(view5.c[-1])
        a = view5.atr_last()
        items: list[tuple[float, float, float, str, str, str]] = []  # (low, high, weight, kind, tf, label)
        pad = 0.05 * a

        def add(lo: float, hi: float, w: float, kind: str, tf: str, label: str) -> None:
            if not (math.isfinite(lo) and math.isfinite(hi)):
                return
            if abs(lo - price) > 12 * a and abs(hi - price) > 12 * a:
                return
            items.append((min(lo, hi), max(lo, hi), w * TF_WEIGHT.get(tf, 1.0), kind, tf, label))

        # --- swings 5m (+ HTF)
        for s in s5.swings[-14:]:
            add(s.price - pad, s.price + pad, 0.45, "swing", "5m", f"5m swing {'high' if s.kind == 'H' else 'low'}")
        for s in s5.internal_swings[-6:]:
            add(s.price - pad, s.price + pad, 0.08, "swing", "5m", "5m internal swing")
        obs: list[OrderBlock] = self.order_blocks(view5, s5.events + s5.internal_events[-8:], "5m")
        for tf, (hv, hs) in htf.items():
            for s in hs.swings[-10:]:
                add(s.price - pad, s.price + pad, 0.45, "swing", tf, f"{tf} swing {'high' if s.kind == 'H' else 'low'}")
            if tf in ("15m", "1h"):
                hobs = self.order_blocks(hv, hs.events[-6:], tf)
                obs.extend(hobs)
        # --- previous day / session
        if math.isfinite(liq.pdh):
            add(liq.pdh - pad, liq.pdh + pad, 0.6, "pd", "1d", "previous day high")
            add(liq.pdl - pad, liq.pdl + pad, 0.6, "pd", "1d", "previous day low")
        if liq.prev_session:
            name, sh, sl = liq.prev_session
            add(sh - pad, sh + pad, 0.4, "session", "5m", f"{name} session high")
            add(sl - pad, sl + pad, 0.4, "session", "5m", f"{name} session low")
        if s5.range is not None:
            r = s5.range
            add(r.high - 0.15 * a, r.high + pad, 0.5, "range", "5m", "range high")
            add(r.low - pad, r.low + 0.15 * a, 0.5, "range", "5m", "range low")
        # --- volume profile
        for prof, tag, w in ((vol.rolling, "24h", 1.0), (vol.prev_day, "prev-day", 0.9), (vol.session, "session", 0.7)):
            if prof is None:
                continue
            st = prof.step
            add(prof.poc - st / 2, prof.poc + st / 2, 0.55 * w, "poc", "5m", f"{tag} POC")
            add(prof.vah - st / 2, prof.vah + st / 2, 0.42 * w, "vah", "5m", f"{tag} VAH")
            add(prof.val - st / 2, prof.val + st / 2, 0.42 * w, "val", "5m", f"{tag} VAL")
            if tag == "24h":
                for hv in prof.hvn[:4]:
                    add(hv - st / 2, hv + st / 2, 0.35, "hvn", "5m", "HVN")
        # --- VWAPs and anchored VWAPs
        vwap = view5.last("vwap")
        vsd = view5.last("vwap_sd")
        anchors: dict[str, float] = {}
        if math.isfinite(vwap):
            anchors["vwap"] = vwap
            add(vwap - pad, vwap + pad, 0.42, "vwap", "5m", "session VWAP")
            if math.isfinite(vsd) and vsd > 0:
                for k, w in ((2.0, 0.3),):
                    add(vwap + k * vsd - pad, vwap + k * vsd + pad, w, "vwap_band", "5m", f"VWAP +{k:g}σ")
                    add(vwap - k * vsd - pad, vwap - k * vsd + pad, w, "vwap_band", "5m", f"VWAP -{k:g}σ")
        if n > 20:
            h, l, c, v = view5.h, view5.l, view5.c, view5.v
            lh = s5.last_swing("H")
            ll = s5.last_swing("L")
            for sw, name in ((lh, "AVWAP(swing high)"), (ll, "AVWAP(swing low)")):
                if sw is not None and 0 <= sw.idx - view5.base < n - 3:
                    av = anchored_vwap(h, l, c, v, sw.idx - view5.base)
                    anchors[name] = av
                    add(av - pad, av + pad, 0.35, "avwap", "5m", name)
            ws = week_start(int(view5.t[-1]))
            k = int(np.searchsorted(view5.t, ws))
            if 0 < k < n - 3:
                av = anchored_vwap(h, l, c, v, k)
                anchors["AVWAP(week)"] = av
                add(av - pad, av + pad, 0.35, "avwap", "5m", "weekly AVWAP")
        # --- EMAs (dynamic)
        for name, w in (("ema50", 0.22), ("ema100", 0.25), ("ema200", 0.32)):
            e = view5.last(name)
            if math.isfinite(e):
                add(e - pad, e + pad, w, "ema", "5m", f"5m {name.upper()}")
        for tf, (hv, _) in htf.items():
            if tf in ("1h", "4h"):
                for name in ("ema50", "ema200"):
                    e = hv.last(name)
                    if math.isfinite(e):
                        add(e - pad, e + pad, 0.28, "ema", tf, f"{tf} {name.upper()}")
        # --- FVGs
        for f in liq.fvgs:
            if f.state in ("open", "partial"):
                add(f.low, f.high, 0.32 + 0.1 * (1.0 if f.displacement else 0.0), "fvg", f.tf, f"{f.tf} {'bullish' if f.direction > 0 else 'bearish'} FVG")
            elif f.state == "inverted":
                add(f.low, f.high, 0.3, "ifvg", f.tf, f"{f.tf} inverse FVG")
        # --- order blocks / breakers / mitigation blocks
        for ob in obs:
            if ob.invalidated:
                w = 0.38 if ob.kind == "breaker" else 0.32
            else:
                w = 0.48 if not ob.mitigated else max(0.2, 0.42 - 0.08 * ob.mitigation_count)
            if ob.displacement:
                w += 0.05
            add(ob.low, ob.high, w, ob.kind, ob.tf, f"{ob.tf} {('bullish' if ob.acts_as > 0 else 'bearish')} {ob.kind.replace('ob', 'order block')}")
        # --- liquidity pools as reaction areas
        for p in liq.pools:
            if not p.swept and p.kind in ("eq", "htf_swing"):
                add(p.price - pad, p.price + pad, 0.25, "liquidity", p.tf, p.label)
        # --- order book walls (resting intent, lower weight; L2 only)
        if book is not None and book.synced and book.walls:
            for w_ in book.walls:
                if w_.status == "active" and w_.distance_bps <= 80:
                    add(w_.price - pad, w_.price + pad, 0.25 * clamp(w_.multiple / 10.0, 0.3, 1.0), "wall", "5m",
                        f"{'bid' if w_.side == 'bid' else 'ask'} wall {w_.size_usd / 1e3:.0f}k")
        # --- classic pivots from the previous UTC day
        dv = day_view if day_view is not None else view5
        if len(dv):
            today = int(view5.t[-1]) - int(view5.t[-1]) % DAY_MS
            m = (dv.t >= today - DAY_MS) & (dv.t < today)
            if m.any():
                ph, pl = float(dv.h[m].max()), float(dv.l[m].min())
                pc = float(dv.c[m][-1])
                P = (ph + pl + pc) / 3.0
                for val, lab, w in ((P, "pivot P", 0.3), (2 * P - pl, "pivot R1", 0.25), (2 * P - ph, "pivot S1", 0.25),
                                    (P + (ph - pl), "pivot R2", 0.2), (P - (ph - pl), "pivot S2", 0.2)):
                    add(val - pad, val + pad, w, "pivot", "1d", lab)
        # --- psychological levels
        st = psych_step(price)
        if st > 0:
            base_lvl = math.floor(price / st) * st
            for k in range(-3, 5):
                lvl = base_lvl + k * st
                add(lvl - pad, lvl + pad, 0.2, "psych", "5m", f"round {lvl:g}")
        zones = self._cluster(items, a)
        self._reactions(view5, zones, a)
        return LevelMap(zones, obs, price, a, anchors)

    def _cluster(self, items: list[tuple[float, float, float, str, str, str]], a: float) -> list[Zone]:
        if not items:
            return []
        tol = self.cfg.level_cluster_tol_atr * a
        items = sorted(items, key=lambda x: 0.5 * (x[0] + x[1]))
        zones: list[Zone] = []
        cur: list[tuple[float, float, float, str, str, str]] = [items[0]]
        cur_hi = items[0][1]
        for it in items[1:]:
            if it[0] <= cur_hi + tol and (max(cur_hi, it[1]) - min(x[0] for x in cur)) <= 1.2 * a:
                cur.append(it)
                cur_hi = max(cur_hi, it[1])
            else:
                zones.append(self._make_zone(cur))
                cur = [it]
                cur_hi = it[1]
        zones.append(self._make_zone(cur))
        return zones

    @staticmethod
    def _make_zone(grp: list[tuple[float, float, float, str, str, str]]) -> Zone:
        lo = min(x[0] for x in grp)
        hi = max(x[1] for x in grp)
        cats = {CATEGORY.get(x[3], x[3]) for x in grp}
        # diminishing returns within a category so 5 EMAs don't outweigh one strong swing
        by_cat: dict[str, list[float]] = {}
        for x in grp:
            by_cat.setdefault(CATEGORY.get(x[3], x[3]), []).append(x[2])
        raw = 0.0
        for ws in by_cat.values():
            ws.sort(reverse=True)
            raw += sum(w * (0.5 ** i) for i, w in enumerate(ws))
        raw *= 1.0 + 0.12 * (len(cats) - 1)
        strength = 1.0 - math.exp(-raw / 2.2)
        best_tf = max((x[4] for x in grp), key=lambda t: TF_WEIGHT.get(t, 1.0))
        kinds = sorted({x[3] for x in grp})
        z = Zone(lo, hi, "+".join(kinds), best_tf, strength, [x[5] for x in grp])
        z.meta["categories"] = sorted(cats)
        z.meta["raw"] = raw
        hard = any(CATEGORY.get(x[3]) in HARD_CATEGORIES and (x[4] != "5m" or x[3] in ("pd", "session", "range", "poc", "vah", "val", "hvn") or x[2] >= 0.5)
                   for x in grp)
        z.meta["hard"] = hard
        return z

    @staticmethod
    def _reactions(view: BarView, zones: list[Zone], a: float) -> None:
        """Add reaction-based strength: count touch episodes with >= 0.8 ATR rejection, recency, polarity flips."""
        n = len(view)
        if n < 30 or not (a > 0):
            return
        h, l, c = view.h, view.l, view.c
        price = float(c[-1])
        for z in zones:
            if abs(z.mid - price) > 8 * a:
                continue
            touch = (h >= z.low) & (l <= z.high)
            if not touch.any():
                continue
            idx = np.nonzero(touch)[0]
            # episodes: groups of consecutive touching bars
            starts = idx[np.concatenate(([True], np.diff(idx) > 1))]
            ends = idx[np.concatenate((np.diff(idx) > 1, [True]))]
            reactions = 0
            best = 0.0
            last_touch = int(ends[-1])
            flips = 0
            for s, e in zip(starts, ends):
                if e + 1 >= n:
                    continue
                seg = slice(e + 1, min(n, e + 7))
                came_from_above = c[s - 1] > z.high if s > 0 else c[s] > z.mid
                if came_from_above:
                    r = (h[seg].max() - z.high) / a
                else:
                    r = (z.low - l[seg].min()) / a
                if r >= 1.0:
                    reactions += 1
                    best = max(best, r)
                # polarity flip: entered from one side and closed through to the other
                if s > 0 and ((c[s - 1] > z.high and c[e] < z.low) or (c[s - 1] < z.low and c[e] > z.high)):
                    flips += 1
            bonus = min(0.15, 0.04 * reactions) + min(0.06, 0.02 * best) + (0.04 if flips and reactions else 0.0)
            recency = math.exp(-(n - 1 - last_touch) / 150.0)
            z.strength = clamp(z.strength + bonus * (0.6 + 0.4 * recency), 0.0, 1.0)
            z.meta["touches"] = int(len(starts))
            z.meta["reactions"] = reactions
            z.meta["best_reaction_atr"] = round(best, 2)
            z.meta["flips"] = flips
