"""Liquidity Engine.

Maps where resting liquidity (stop clusters) is likely to sit and how price interacts with it:
buy-side / sell-side pools (swings, equal highs/lows, previous day & session extremes,
HTF swings), sweeps (wick through + close back), failed sweeps, reclaims, inducement,
fair value gaps (and inverse FVGs), liquidity voids, and *estimated* liquidation clusters.

A pool is a potential target / reaction area, never a guaranteed destination.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import numpy as np

from qse.analysis.swings import Swing
from qse.config import AnalysisConfig
from qse.data.bars import BarView
from qse.models import DataQuality, DerivativesSnapshot, Zone
from qse.utils.mathx import clamp
from qse.utils.timeutil import DAY_MS, last_completed_session

POOL_BASE_STRENGTH = {
    "swing_int": 0.30,
    "swing_ext": 0.55,
    "eq": 0.62,
    "pd": 0.78,
    "session": 0.58,
    "day": 0.50,
    "htf_swing": 0.70,
    "range": 0.65,
}


@dataclass(slots=True)
class LiquidityPool:
    price: float
    side: str  # 'BSL' (buy stops above highs) | 'SSL' (sell stops below lows)
    kind: str
    tf: str
    members: int
    idx: int
    strength: float
    swept: bool = False
    swept_idx: int = -1
    run: bool = False  # accepted beyond (broken) rather than swept
    label: str = ""

    @property
    def direction_if_swept(self) -> int:
        return -1 if self.side == "BSL" else 1


@dataclass(slots=True)
class SweepEvent:
    pool: LiquidityPool
    direction: int  # implication: +1 bullish (SSL swept), -1 bearish (BSL swept)
    idx: int
    extreme: float
    depth_atr: float
    reclaimed: bool
    reclaim_idx: int
    wick_ratio: float
    rvol: float
    delta_ratio: float
    quality: float
    failed: bool = False
    bars_since: int = 0


@dataclass(slots=True)
class FVG:
    direction: int
    low: float
    high: float
    idx: int
    size_atr: float
    tf: str = "5m"
    fill: float = 0.0
    state: str = "open"  # open | partial | filled | inverted
    inverted_idx: int = -1
    displacement: bool = False

    @property
    def ce(self) -> float:
        return 0.5 * (self.low + self.high)

    def as_zone(self) -> Zone:
        kind = "fvg_bull" if self.direction > 0 else "fvg_bear"
        if self.state == "inverted":
            kind = "ifvg_bear" if self.direction > 0 else "ifvg_bull"
        return Zone(self.low, self.high, kind, self.tf, 0.0, [kind], self.idx)


@dataclass(slots=True)
class LiquidationCluster:
    price: float
    side: str  # 'long_liq' (below price) | 'short_liq' (above price)
    weight_usd: float
    quality: DataQuality = DataQuality.ESTIMATED


@dataclass(slots=True)
class LiquidityMap:
    pools: list[LiquidityPool]
    sweeps: list[SweepEvent]
    fvgs: list[FVG]
    voids: list[Zone]
    liq_clusters: list[LiquidationCluster]
    pdh: float
    pdl: float
    day_high: float
    day_low: float
    prev_session: tuple[str, float, float] | None
    atr: float
    now_idx: int
    notes: list[str] = field(default_factory=list)

    def unswept(self, side: str, min_strength: float = 0.0) -> list[LiquidityPool]:
        return [p for p in self.pools if p.side == side and not p.swept and p.strength >= min_strength]

    def nearest_pool(self, side: str, price: float, min_strength: float = 0.0) -> LiquidityPool | None:
        cands = [p for p in self.unswept(side, min_strength) if (p.price > price if side == "BSL" else p.price < price)]
        if not cands:
            return None
        return min(cands, key=lambda p: abs(p.price - price))

    def magnets(self, direction: int, price: float, k: int = 3) -> list[tuple[LiquidityPool, float]]:
        side = "BSL" if direction > 0 else "SSL"
        out = []
        a = self.atr if self.atr > 0 else 1e-9
        for p in self.unswept(side):
            d = (p.price - price) * direction
            if d <= 0:
                continue
            out.append((p, p.strength / (1.0 + d / (3.0 * a))))
        out.sort(key=lambda x: -x[1])
        return out[:k]

    def recent_sweep(self, direction: int, within: int = 4, min_quality: float = 0.0) -> SweepEvent | None:
        best = None
        for s in self.sweeps:
            if s.direction == direction and s.bars_since <= within and s.quality >= min_quality and s.reclaimed and not s.failed:
                if best is None or s.quality * s.pool.strength > best.quality * best.pool.strength:
                    best = s
        return best

    def open_fvgs(self, direction: int, max_fill: float = 0.85) -> list[FVG]:
        return [f for f in self.fvgs if f.direction == direction and f.state in ("open", "partial") and f.fill <= max_fill]

    def inverse_fvgs(self, acts_as: int) -> list[FVG]:
        """Inverted FVGs acting as support (acts_as=+1) or resistance (-1)."""
        return [f for f in self.fvgs if f.state == "inverted" and -f.direction == acts_as]


class LiquidityEngine:
    def __init__(self, cfg: AnalysisConfig) -> None:
        self.cfg = cfg

    def analyze(self, view: BarView, ext_swings: list[Swing], int_swings: list[Swing],
                day_view: BarView | None = None, htf_swings: list[tuple[str, Swing]] | None = None,
                derivatives: list[DerivativesSnapshot] | None = None, mmr: float = 0.004) -> LiquidityMap:
        n = len(view)
        a = view.atr_last()
        base = view.base
        now_idx = base + n - 1
        pools: list[LiquidityPool] = []
        h, l, c = view.h, view.l, view.c
        # suffix extremes for O(1) "was it traded through after idx" queries
        suf_max = np.maximum.accumulate(h[::-1])[::-1]
        suf_min = np.minimum.accumulate(l[::-1])[::-1]
        suf_cmax = np.maximum.accumulate(c[::-1])[::-1]
        suf_cmin = np.minimum.accumulate(c[::-1])[::-1]

        def status(price: float, side: str, from_rel: int) -> tuple[bool, int, bool]:
            if from_rel >= n:
                return False, -1, False
            from_rel = max(0, from_rel)
            if side == "BSL":
                if suf_max[from_rel] <= price:
                    return False, -1, False
                k = int(np.argmax(h[from_rel:] > price)) + from_rel
                run = bool(suf_cmax[from_rel] > price + 0.1 * a)
                return True, base + k, run
            if suf_min[from_rel] >= price:
                return False, -1, False
            k = int(np.argmax(l[from_rel:] < price)) + from_rel
            run = bool(suf_cmin[from_rel] < price - 0.1 * a)
            return True, base + k, run

        def add(price: float, side: str, kind: str, tf: str, members: int, idx: int, label: str,
                check_from_rel: int | None = None) -> None:
            if not math.isfinite(price):
                return
            strength = POOL_BASE_STRENGTH.get(kind, 0.4)
            if kind == "eq":
                strength = min(0.88, strength + 0.08 * (members - 2))
            age = max(0, now_idx - idx)
            strength *= 0.75 + 0.25 * math.exp(-age / 200.0)
            frm = (idx - base + 1) if check_from_rel is None else check_from_rel
            swept, sidx, run = status(price, side, frm)
            pools.append(LiquidityPool(price, side, kind, tf, members, idx, strength, swept, sidx, run, label))

        # --- swing pools
        recent_cut = now_idx - self.cfg.fvg_lookback_bars
        for s in ext_swings:
            if s.idx < recent_cut:
                continue
            add(s.price, "BSL" if s.kind == "H" else "SSL", "swing_ext", view.tf.value, 1, s.idx, f"{view.tf.value} swing {'high' if s.kind == 'H' else 'low'}")
        ext_ids = {s.idx for s in ext_swings}
        for s in int_swings:
            if s.idx < recent_cut or s.idx in ext_ids:
                continue
            add(s.price, "BSL" if s.kind == "H" else "SSL", "swing_int", view.tf.value, 1, s.idx, f"{view.tf.value} internal {'high' if s.kind == 'H' else 'low'}")

        # --- equal highs / lows (clusters of swing extremes within tolerance)
        tol = self.cfg.eq_tolerance_atr * a if a > 0 else 0.0
        all_sw = [s for s in (ext_swings + [x for x in int_swings if x.idx not in ext_ids]) if s.idx >= recent_cut]
        for kind, side in (("H", "BSL"), ("L", "SSL")):
            pts = sorted((s for s in all_sw if s.kind == kind), key=lambda s: s.price)
            i = 0
            while i < len(pts):
                j = i + 1
                while j < len(pts) and pts[j].price - pts[i].price <= tol:
                    j += 1
                grp = pts[i:j]
                if len(grp) >= 2:
                    idxs = sorted(g.idx for g in grp)
                    if idxs[-1] - idxs[0] >= 3:
                        price = max(g.price for g in grp) if kind == "H" else min(g.price for g in grp)
                        add(price, side, "eq", view.tf.value, len(grp), idxs[-1], f"equal {'highs' if kind == 'H' else 'lows'} x{len(grp)}")
                i = j

        # --- previous day / current day extremes (from 1h bars when available)
        pdh = pdl = dh = dl = float("nan")
        now_t = int(view.t[-1]) if n else 0
        today = now_t - now_t % DAY_MS
        src = day_view if day_view is not None and len(day_view) else view
        st, sh, sl = src.t, src.h, src.l
        mask_prev = (st >= today - DAY_MS) & (st < today)
        mask_today = st >= today
        if mask_prev.any():
            pdh, pdl = float(sh[mask_prev].max()), float(sl[mask_prev].min())
            t0 = int(np.searchsorted(view.t, today))
            add(pdh, "BSL", "pd", "1d", 1, base + max(0, t0 - 1), "previous day high", check_from_rel=t0)
            add(pdl, "SSL", "pd", "1d", 1, base + max(0, t0 - 1), "previous day low", check_from_rel=t0)
        t0 = int(np.searchsorted(view.t, today))
        if t0 < n:
            dh, dl = float(h[t0:].max()), float(l[t0:].min())

        # --- previous completed session extremes (5m bars)
        prev_sess = None
        sess = last_completed_session(now_t + view.tf.ms)
        if sess is not None:
            name, s0, s1 = sess
            m = (view.t >= s0) & (view.t < s1)
            if m.sum() >= 6:
                shi, slo = float(h[m].max()), float(l[m].min())
                prev_sess = (name, shi, slo)
                end_rel = int(np.searchsorted(view.t, s1))
                add(shi, "BSL", "session", view.tf.value, 1, base + max(0, end_rel - 1), f"{name} session high", check_from_rel=end_rel)
                add(slo, "SSL", "session", view.tf.value, 1, base + max(0, end_rel - 1), f"{name} session low", check_from_rel=end_rel)

        # --- HTF swing pools (15m / 1h / 4h)
        if htf_swings:
            t_first = float(view.t[0]) if n else 0.0
            for tf_name, s in htf_swings:
                if s.t < t_first:
                    # formed before our 5m window: status from the whole window
                    add(s.price, "BSL" if s.kind == "H" else "SSL", "htf_swing", tf_name, 1, base, f"{tf_name} swing {'high' if s.kind == 'H' else 'low'}", check_from_rel=0)
                else:
                    rel = int(np.searchsorted(view.t, s.t))
                    add(s.price, "BSL" if s.kind == "H" else "SSL", "htf_swing", tf_name, 1, base + rel, f"{tf_name} swing {'high' if s.kind == 'H' else 'low'}")

        pools = self._dedupe_pools(pools, tol)
        sweeps = self._sweeps(view, pools, a)
        fvgs = self._fvgs(view, a)
        voids = self._voids(fvgs, a)
        clusters = self._liq_clusters(view, derivatives, mmr) if derivatives else []
        return LiquidityMap(pools, sweeps, fvgs, voids, clusters, pdh, pdl, dh, dl, prev_sess, a, now_idx)

    @staticmethod
    def _dedupe_pools(pools: list[LiquidityPool], tol: float) -> list[LiquidityPool]:
        """Merge pools at (nearly) the same price; keep the strongest description."""
        out: list[LiquidityPool] = []
        for side in ("BSL", "SSL"):
            ps = sorted((p for p in pools if p.side == side), key=lambda p: p.price)
            i = 0
            while i < len(ps):
                j = i + 1
                while j < len(ps) and ps[j].price - ps[i].price <= max(tol * 0.5, 1e-12):
                    j += 1
                grp = ps[i:j]
                best = max(grp, key=lambda p: p.strength)
                if len(grp) > 1:
                    best.strength = min(0.95, best.strength + 0.05 * (len(grp) - 1))
                    best.members = max(best.members, sum(p.members for p in grp))
                    best.swept = all(p.swept for p in grp) if grp else best.swept
                out.append(best)
                i = j
        return out

    def _sweeps(self, view: BarView, pools: list[LiquidityPool], a: float) -> list[SweepEvent]:
        cfg = self.cfg
        n = len(view)
        if n < 5 or not (a > 0):
            return []
        base = view.base
        o, h, l, c, v, tb = view.o, view.h, view.l, view.c, view.v, view.tb
        vs = view.col("vol_sma20")
        out: list[SweepEvent] = []
        look = cfg.sweep_lookback_bars + 2
        for p in pools:
            if not p.swept or p.swept_idx < 0:
                continue
            j = p.swept_idx - base
            if j < n - look or j < 0:
                continue
            if p.side == "BSL":
                extreme = float(h[j : min(n, j + 3)].max())
                depth = (extreme - p.price) / a
                reclaim_rel = -1
                for k in range(j, min(n, j + 3)):
                    if c[k] < p.price:
                        reclaim_rel = k
                        break
                rng = max(h[j] - l[j], 1e-12)
                wick = (h[j] - max(o[j], c[j])) / rng
                direction = -1
            else:
                extreme = float(l[j : min(n, j + 3)].min())
                depth = (p.price - extreme) / a
                reclaim_rel = -1
                for k in range(j, min(n, j + 3)):
                    if c[k] > p.price:
                        reclaim_rel = k
                        break
                rng = max(h[j] - l[j], 1e-12)
                wick = (min(o[j], c[j]) - l[j]) / rng
                direction = 1
            if depth > cfg.sweep_max_depth_atr:
                continue
            reclaimed = reclaim_rel >= 0
            rvol = v[j] / vs[j] if math.isfinite(vs[j]) and vs[j] > 0 else 1.0
            dr = (2 * tb[j] - v[j]) / v[j] if v[j] > 0 else 0.0
            # failed sweep: after reclaim, price closes beyond the sweep extreme
            failed = False
            if reclaimed and reclaim_rel + 1 < n:
                later = c[reclaim_rel + 1 :]
                failed = bool((later > extreme).any()) if direction < 0 else bool((later < extreme).any())
            depth_score = 1.0 - abs(clamp(depth, 0.0, 1.6) - 0.45) / 1.15
            post_delta = 0.0
            if reclaim_rel >= 0:
                seg = slice(reclaim_rel, n)
                vv = v[seg].sum()
                post_delta = ((2 * tb[seg] - v[seg]).sum() / vv) if vv > 0 else 0.0
            q = (
                0.30 * clamp(depth_score, 0.0, 1.0)
                + 0.20 * clamp(wick / 0.6, 0.0, 1.0)
                + 0.15 * clamp((rvol - 0.8) / 1.5, 0.0, 1.0)
                + 0.20 * clamp(post_delta * direction / 0.25 + 0.4, 0.0, 1.0)
                + 0.15 * (1.0 if reclaim_rel == j else (0.6 if reclaimed else 0.0))
            )
            out.append(SweepEvent(p, direction, base + j, extreme, depth, reclaimed,
                                  base + reclaim_rel if reclaimed else -1, wick, rvol, dr, q, failed,
                                  bars_since=n - 1 - j))
        out.sort(key=lambda s: s.idx)
        return out

    def _fvgs(self, view: BarView, a: float) -> list[FVG]:
        cfg = self.cfg
        n = len(view)
        if n < 5 or not (a > 0):
            return []
        base = view.base
        start = max(2, n - cfg.fvg_lookback_bars)
        h, l, c, o = view.h, view.l, view.c, view.o
        i = np.arange(start, n)
        bull = l[i] > h[i - 2]
        bear = h[i] < l[i - 2]
        out: list[FVG] = []
        suf_min = np.minimum.accumulate(l[::-1])[::-1]
        suf_max = np.maximum.accumulate(h[::-1])[::-1]
        for k in i[bull]:
            lo, hi = float(h[k - 2]), float(l[k])
            size = (hi - lo) / a
            if size < cfg.fvg_min_atr:
                continue
            f = FVG(1, lo, hi, base + k - 1, size, view.tf.value)
            f.displacement = abs(c[k - 1] - o[k - 1]) >= 0.9 * a
            if k + 1 < n:
                mn = float(suf_min[k + 1])
                f.fill = clamp((hi - mn) / (hi - lo), 0.0, 1.0)
                inv = np.nonzero(c[k + 1 :] < lo)[0]
                if inv.size:
                    f.state = "inverted"
                    f.inverted_idx = base + k + 1 + int(inv[0])
                elif f.fill >= 1.0:
                    f.state = "filled"
                elif f.fill > 0:
                    f.state = "partial"
            out.append(f)
        for k in i[bear]:
            lo, hi = float(h[k]), float(l[k - 2])
            size = (hi - lo) / a
            if size < cfg.fvg_min_atr:
                continue
            f = FVG(-1, lo, hi, base + k - 1, size, view.tf.value)
            f.displacement = abs(c[k - 1] - o[k - 1]) >= 0.9 * a
            if k + 1 < n:
                mx = float(suf_max[k + 1])
                f.fill = clamp((mx - lo) / (hi - lo), 0.0, 1.0)
                inv = np.nonzero(c[k + 1 :] > hi)[0]
                if inv.size:
                    f.state = "inverted"
                    f.inverted_idx = base + k + 1 + int(inv[0])
                elif f.fill >= 1.0:
                    f.state = "filled"
                elif f.fill > 0:
                    f.state = "partial"
            out.append(f)
        out.sort(key=lambda f: f.idx)
        return out

    @staticmethod
    def _voids(fvgs: list[FVG], a: float) -> list[Zone]:
        out: list[Zone] = []
        for d in (1, -1):
            seq = [f for f in fvgs if f.direction == d and f.state in ("open", "partial")]
            i = 0
            while i < len(seq):
                j = i + 1
                while j < len(seq) and seq[j].idx - seq[j - 1].idx <= 3:
                    j += 1
                grp = seq[i:j]
                lo = min(f.low for f in grp)
                hi = max(f.high for f in grp)
                if len(grp) >= 2 and a > 0 and (hi - lo) >= 1.0 * a:
                    out.append(Zone(lo, hi, "liquidity_void", grp[0].tf, 0.0, ["void"], grp[-1].idx, {"direction": d}))
                i = j
        return out

    def _liq_clusters(self, view: BarView, der: list[DerivativesSnapshot], mmr: float) -> list[LiquidationCluster]:
        """ESTIMATED liquidation levels from OI increases x assumed leverage distribution.

        For each 5m interval where open interest grew, the new notional is split into
        longs/shorts by that interval's taker-buy share, entered at the bar's typical price,
        and projected to liquidation prices for the configured leverage mix. Clusters already
        traded through are dropped; OI decreases shrink all clusters proportionally.
        """
        cfg = self.cfg
        n = len(view)
        if len(der) < 3 or n < 10:
            return []
        a = view.atr_last()
        if not (a > 0):
            return []
        t = view.t
        tp = (view.h + view.l + view.c) / 3.0
        tb, v, h, l = view.tb, view.v, view.h, view.l
        ts = np.fromiter((d.ts for d in der), dtype=np.float64, count=len(der))
        oi = np.fromiter((d.open_interest for d in der), dtype=np.float64, count=len(der))
        ok = np.isfinite(oi) & (oi > 0)
        ts, oi = ts[ok], oi[ok]
        if oi.size < 3:
            return []
        d_oi = np.diff(oi)
        rel = np.searchsorted(t, ts[1:]) - 1
        valid = (rel >= 0) & (rel < n)
        # cumulative shrink factor from OI decreases (positions closed reduce every cluster)
        f = np.where(d_oi < 0, oi[1:] / oi[:-1], 1.0)
        F = np.cumprod(f)
        inc = valid & (d_oi > 0)
        if not inc.any():
            return []
        r = rel[inc]
        entry = tp[r]
        with np.errstate(divide="ignore", invalid="ignore"):
            long_share = np.where(v[r] > 0, tb[r] / v[r], 0.5)
        notional = d_oi[inc] * entry * (F[-1] / F[inc])
        suf_min = np.minimum.accumulate(l[::-1])[::-1]
        suf_max = np.maximum.accumulate(h[::-1])[::-1]
        nxt = np.minimum(r + 1, n - 1)
        has_after = (r + 1) < n
        after_min = np.where(has_after, suf_min[nxt], np.inf)
        after_max = np.where(has_after, suf_max[nxt], -np.inf)
        step = 0.25 * a
        agg: dict[tuple[int, str], float] = {}
        for lev, w in zip(cfg.liq_leverages, cfg.liq_leverage_weights):
            lp = entry * (1 - 1 / lev + mmr)
            sp = entry * (1 + 1 / lev - mmr)
            lw = notional * long_share * w
            sw = notional * (1 - long_share) * w
            alive_l = after_min > lp
            alive_s = after_max < sp
            for price, wt in zip(lp[alive_l], lw[alive_l]):
                key = (int(price // step), "long_liq")
                agg[key] = agg.get(key, 0.0) + float(wt)
            for price, wt in zip(sp[alive_s], sw[alive_s]):
                key = (int(price // step), "short_liq")
                agg[key] = agg.get(key, 0.0) + float(wt)
        res = [LiquidationCluster((k[0] + 0.5) * step, k[1], w) for k, w in agg.items()]
        res.sort(key=lambda x: -x.weight_usd)
        return res[:12]


def inducement_between(int_swings: list[Swing], poi: Zone, price: float, direction: int, now_idx: int,
                       lookback: int = 30) -> Swing | None:
    """Find an internal swing between current price and the POI that would act as inducement.

    For a LONG into a demand POI below price, inducement is a minor internal swing *low*
    above the POI (traders' stops) that gets swept on the way into the POI.
    """
    best = None
    for s in reversed(int_swings):
        if now_idx - s.idx > lookback:
            break
        if direction > 0 and s.kind == "L" and poi.high < s.price < price:
            best = s
            break
        if direction < 0 and s.kind == "H" and price < s.price < poi.low:
            best = s
            break
    return best
