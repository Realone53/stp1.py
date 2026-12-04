"""Pattern Recognition Engine.

Geometric detection is only the first step: every pattern is validated with volume,
momentum (real taker delta), breakout quality, volatility and structure. Each pattern
carries explicit validity (``status``), failure conditions (``invalidation``) and a
measured-move target that the take-profit engine may use *only* if structure agrees.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import numpy as np

from qse.analysis.structure import StructureState
from qse.analysis.swings import Swing
from qse.data.bars import BarView
from qse.utils.mathx import clamp, linreg


@dataclass(slots=True)
class Pattern:
    name: str
    direction: int
    status: str  # forming | confirmed | failed
    start_idx: int
    end_idx: int
    breakout_level: float
    invalidation: float
    target: float | None
    quality: float
    confirm_idx: int = -1
    notes: list[str] = field(default_factory=list)

    def bars_since_confirm(self, now_idx: int) -> int:
        return now_idx - self.confirm_idx if self.confirm_idx >= 0 else 10**9


def _break_quality(view: BarView, j: int, direction: int) -> float:
    v, tb, o, c, h, l = view.v, view.tb, view.o, view.c, view.h, view.l
    vs = view.col("vol_sma20")[j]
    rvol = v[j] / vs if math.isfinite(vs) and vs > 0 else 1.0
    dr = (2 * tb[j] - v[j]) / v[j] if v[j] > 0 else 0.0
    rng = max(h[j] - l[j], 1e-12)
    body = (c[j] - o[j]) * direction / rng
    return clamp(0.4 * clamp((rvol - 0.8) / 1.2, 0, 1) + 0.35 * clamp(dr * direction / 0.25 + 0.3, 0, 1) + 0.25 * clamp(body, 0, 1), 0, 1)


class PatternEngine:
    def analyze(self, view: BarView, st: StructureState) -> list[Pattern]:
        n = len(view)
        if n < 60:
            return []
        a = view.atr_last()
        if not (a > 0):
            return []
        out: list[Pattern] = []
        for d in (1, -1):
            p = self._flag(view, a, d)
            if p:
                out.append(p)
        out.extend(self._converging(view, st, a))
        out.extend(self._double(view, st, a))
        out.extend(self._head_shoulders(view, st, a))
        out.extend(self._rounded(view, a))
        out.extend(self._range_break(view, st, a))
        out.extend(self._squeeze(view, a))
        out.extend(self._structure_derived(st))
        out.extend(self._trendline(view, st, a))
        out.extend(self._hikkake(view, a))
        return out

    # ------------------------------------------------------------------ hikkake (inside bar false breakout)
    def _hikkake(self, view: BarView, a: float, max_wait: int = 3, fresh: int = 2) -> list[Pattern]:
        """Inside bar (k) of a mother bar (k-1), a false breakout bar (k+1) that breaks the inside bar on one
        side only, then a close back beyond the inside bar's *opposite* extreme within ``max_wait`` bars.

        Bullish: the false break goes down (lower high and lower low than the inside bar) and a later close
        rises above the inside bar's high. Only fully closed bars are used; the pattern is reported while the
        confirming close is at most ``fresh`` bars old.
        """
        n = len(view)
        base = view.base
        h, l, c = view.h, view.l, view.c
        out: list[Pattern] = []
        for k in range(max(1, n - 2 - max_wait - fresh), n - 2):
            if not (h[k] < h[k - 1] and l[k] > l[k - 1]):
                continue  # k is not an inside bar
            mother = h[k - 1] - l[k - 1]
            if mother < 0.6 * a or (h[k] - l[k]) < 0.15 * a:
                continue
            f = k + 1
            for d in (1, -1):
                false_break = (h[f] < h[k] and l[f] < l[k]) if d > 0 else (l[f] > l[k] and h[f] > h[k])
                if not false_break:
                    continue
                trig = h[k] if d > 0 else l[k]
                for j in range(f + 1, min(n, f + 1 + max_wait)):
                    if (c[j] - trig) * d > 0:
                        if n - 1 - j > fresh:
                            break
                        ext = float(l[f:j + 1].min()) if d > 0 else float(h[f:j + 1].max())
                        depth = (l[k] - ext) / a if d > 0 else (ext - h[k]) / a
                        q = 0.45 * _break_quality(view, j, d) + 0.3 * clamp(depth / 0.8, 0, 1) + 0.25 * clamp(mother / (2 * a), 0, 1)
                        name = ("bull_" if d > 0 else "bear_") + "hikkake"
                        out.append(Pattern(name, d, "confirmed", base + k - 1, base + j, float(trig), ext, float(trig + d * mother), q,
                                           base + j, [f"inside bar {base + k}, false break {depth:.2f} ATR, confirmed after {j - f} bar(s)"]))
                        break
        return out

    # ------------------------------------------------------------------ flags / pennants
    def _flag(self, view: BarView, a: float, d: int) -> Pattern | None:
        n = len(view)
        base = view.base
        h, l, c, v, tb = view.h, view.l, view.c, view.v, view.tb
        look = 40
        seg_start = n - look
        ext = h if d > 0 else l
        sl = slice(seg_start, n - 3)
        if d > 0:
            top_rel = int(np.argmax(ext[sl])) + seg_start
        else:
            top_rel = int(np.argmin(ext[sl])) + seg_start
        k_cons = n - 1 - top_rel
        if k_cons < 4 or k_cons > 25:
            return None
        pole_lo = max(0, top_rel - 12)
        if d > 0:
            st_rel = int(np.argmin(l[pole_lo : top_rel + 1])) + pole_lo
            height = h[top_rel] - l[st_rel]
        else:
            st_rel = int(np.argmax(h[pole_lo : top_rel + 1])) + pole_lo
            height = h[st_rel] - l[top_rel]
        if height < 3.0 * a or top_rel - st_rel < 2:
            return None
        pv = float(v[st_rel : top_rel + 1].sum())
        pole_delta = float((2 * tb[st_rel : top_rel + 1] - v[st_rel : top_rel + 1]).sum() / pv) if pv > 0 else 0.0
        if pole_delta * d < 0:
            return None
        best: Pattern | None = None
        # evaluate breakout on each of the last 3 bars, consolidation = bars before it
        for j in range(n - 3, n):
            cs, ce = top_rel + 1, j  # consolidation [cs, ce)
            if ce - cs < 4:
                continue
            ch, cl = h[cs:ce], l[cs:ce]
            if d > 0:
                retr = (h[top_rel] - cl.min()) / height
            else:
                retr = (ch.max() - l[top_rel]) / height
            if retr > 0.5 or (ch.max() - cl.min()) > 0.65 * height:
                continue
            x = np.arange(ce - cs, dtype=float)
            su, iu, r2u = linreg(ch, x)
            sl_, il, r2l = linreg(cl, x)
            su_n, sl_n = su / a, sl_ / a
            parallel = abs(su_n - sl_n) <= 0.09
            if d > 0:
                is_flag = parallel and su_n <= 0.04 and sl_n <= 0.04
                is_pennant = su_n < -0.01 and sl_n > 0.01
            else:
                is_flag = parallel and su_n >= -0.04 and sl_n >= -0.04
                is_pennant = su_n < -0.01 and sl_n > 0.01
            if not (is_flag or is_pennant):
                continue
            cons_vol = float(v[cs:ce].mean())
            pole_vol = float(v[st_rel : top_rel + 1].mean())
            vol_ok = cons_vol <= 0.85 * pole_vol
            xb = float(ce - cs)
            upper = iu + su * xb
            lower = il + sl_ * xb
            name = ("bull_" if d > 0 else "bear_") + ("flag" if is_flag else "pennant")
            level = upper if d > 0 else lower
            broke = (c[j] > upper + 0.1 * a) if d > 0 else (c[j] < lower - 0.1 * a)
            inval = float(cl.min()) if d > 0 else float(ch.max())
            q = 0.35 * (1.0 if vol_ok else 0.3) + 0.25 * clamp(1.0 - retr / 0.5, 0, 1) + 0.2 * clamp(height / (6 * a), 0, 1) + 0.2 * clamp(pole_delta * d / 0.2, 0, 1)
            status = "forming"
            confirm = -1
            if broke:
                bq = _break_quality(view, j, d)
                q = 0.6 * q + 0.4 * bq
                status = "confirmed"
                confirm = base + j
            # failure: close beyond invalidation after the breakout / during formation
            if (d > 0 and c[-1] < inval) or (d < 0 and c[-1] > inval):
                status = "failed"
            p = Pattern(name, d, status, base + st_rel, base + j, float(level), inval, float(level + d * height), q, confirm,
                        [f"pole {height / a:.1f} ATR, retrace {retr * 100:.0f}%, vol ratio {cons_vol / max(pole_vol, 1e-12):.2f}"])
            if best is None or (p.status == "confirmed" and best.status != "confirmed") or p.quality > best.quality:
                best = p
        return best

    # ------------------------------------------------------------------ triangles / wedges / channels
    def _converging(self, view: BarView, st: StructureState, a: float) -> list[Pattern]:
        n = len(view)
        base = view.base
        now = base + n - 1
        sw = [s for s in (st.swings + st.internal_swings) if now - s.idx <= 90]
        highs = sorted({s.idx: s for s in sw if s.kind == "H"}.values(), key=lambda s: s.idx)[-4:]
        lows = sorted({s.idx: s for s in sw if s.kind == "L"}.values(), key=lambda s: s.idx)[-4:]
        if len(highs) < 2 or len(lows) < 2:
            return []
        xh = np.array([s.idx for s in highs], float)
        yh = np.array([s.price for s in highs])
        xl = np.array([s.idx for s in lows], float)
        yl = np.array([s.price for s in lows])
        su, iu, _ = linreg(yh, xh)
        sl, il, _ = linreg(yl, xl)
        if np.abs(yh - (su * xh + iu)).max() > 0.4 * a or np.abs(yl - (sl * xl + il)).max() > 0.4 * a:
            return []
        su_n, sl_n = su / a, sl / a
        start = int(min(xh[0], xl[0]))
        w_start = (su * start + iu) - (sl * start + il)
        w_end = (su * now + iu) - (sl * now + il)
        if w_start <= 0 or w_end <= 0:
            return []
        flat = 0.012
        name, bias = None, 0
        converging = w_end < 0.8 * w_start
        if abs(su_n) < flat and sl_n > 0.02 and converging:
            name, bias = "ascending_triangle", 1
        elif abs(sl_n) < flat and su_n < -0.02 and converging:
            name, bias = "descending_triangle", -1
        elif su_n < -flat and sl_n > flat and converging:
            name, bias = "symmetrical_triangle", 0
        elif su_n > 0 and sl_n > 0 and sl_n > su_n and converging:
            name, bias = "rising_wedge", -1
        elif su_n < 0 and sl_n < 0 and su_n < sl_n and converging:
            name, bias = "falling_wedge", 1
        elif su_n > flat and sl_n > flat and abs(su_n - sl_n) < 0.015:
            name, bias = "channel_up", 0
        elif su_n < -flat and sl_n < -flat and abs(su_n - sl_n) < 0.015:
            name, bias = "channel_down", 0
        if name is None:
            return []
        touches = len(highs) + len(lows)
        geom_q = clamp((touches - 3) / 4.0, 0.2, 1.0)
        out: list[Pattern] = []
        c = view.c
        for j in range(n - 3, n):
            x = base + j
            up, lo = su * x + iu, sl * x + il
            for d in (1, -1):
                broke = c[j] > up + 0.1 * a if d > 0 else c[j] < lo - 0.1 * a
                if not broke:
                    continue
                bq = _break_quality(view, j, d)
                align = 1.0 if bias == d else (0.6 if bias == 0 else 0.35)
                height = w_start
                inval = lo if d > 0 else up
                status = "confirmed"
                later = c[j + 1 :]
                if later.size and ((d > 0 and (later < up - 0.05 * a).any()) or (d < 0 and (later > lo + 0.05 * a).any())):
                    status = "failed"
                out.append(Pattern(f"{name}_break{'out' if d > 0 else 'down'}", d, status, base + start, x,
                                   float(up if d > 0 else lo), float(inval), float((up if d > 0 else lo) + d * height),
                                   0.4 * geom_q + 0.35 * bq + 0.25 * align, x,
                                   [f"{name}: {touches} touches, slopes {su_n:+.3f}/{sl_n:+.3f} ATR/bar"]))
                return out
        # forming: report bias with current boundaries
        if bias != 0:
            up, lo = su * now + iu, sl * now + il
            out.append(Pattern(name, bias, "forming", base + start, now, float(up if bias > 0 else lo),
                               float(lo if bias > 0 else up), float((up if bias > 0 else lo) + bias * w_start), 0.4 * geom_q, -1,
                               [f"{name} forming ({touches} touches)"]))
        return out

    # ------------------------------------------------------------------ double top / bottom
    def _double(self, view: BarView, st: StructureState, a: float) -> list[Pattern]:
        out: list[Pattern] = []
        n = len(view)
        base = view.base
        c, h, l, v = view.c, view.h, view.l, view.v
        rsi = view.col("rsi")
        for kind, d in (("H", -1), ("L", 1)):
            sw = [s for s in st.swings if s.kind == kind and 0 <= s.idx - base < n]
            if len(sw) < 2:
                continue
            s1, s2 = sw[-2], sw[-1]
            if abs(s1.price - s2.price) > 0.35 * a or s2.idx - s1.idx < 6:
                continue
            i1, i2 = s1.idx - base, s2.idx - base
            if d < 0:
                neck = float(l[i1:i2 + 1].min())
                depth = min(s1.price, s2.price) - neck
                peak = max(s1.price, s2.price)
            else:
                neck = float(h[i1:i2 + 1].max())
                depth = neck - max(s1.price, s2.price)
                peak = min(s1.price, s2.price)
            if depth < 1.5 * a:
                continue
            q = 0.3
            if v[i2] < v[i1]:
                q += 0.15
            if math.isfinite(rsi[i1]) and math.isfinite(rsi[i2]) and (rsi[i2] - rsi[i1]) * d > 0:
                q += 0.2
            status, confirm = "forming", -1
            for j in range(max(i2 + 1, n - 3), n):
                if (d < 0 and c[j] < neck - 0.05 * a) or (d > 0 and c[j] > neck + 0.05 * a):
                    status, confirm = "confirmed", base + j
                    q += 0.35 * _break_quality(view, j, d)
                    break
            if (d < 0 and c[-1] > peak + 0.1 * a) or (d > 0 and c[-1] < peak - 0.1 * a):
                status = "failed"
            name = "double_top" if d < 0 else "double_bottom"
            out.append(Pattern(name, d, status, s1.idx, base + n - 1, neck, peak - d * 0.1 * a,
                               neck + d * depth, clamp(q, 0, 1), confirm, [f"{name}: depth {depth / a:.1f} ATR"]))
        return out

    # ------------------------------------------------------------------ head & shoulders
    def _head_shoulders(self, view: BarView, st: StructureState, a: float) -> list[Pattern]:
        out: list[Pattern] = []
        sw = st.swings
        n = len(view)
        base = view.base
        c = view.c
        if len(sw) < 5:
            return out
        for d in (-1, 1):
            kind = "H" if d < 0 else "L"
            seq = sw[-6:]
            ext = [s for s in seq if s.kind == kind]
            opp = [s for s in seq if s.kind != kind]
            if len(ext) < 3 or len(opp) < 2:
                continue
            ls, hd, rs = ext[-3], ext[-2], ext[-1]
            if d < 0:
                ok = hd.price > ls.price + 0.5 * a and hd.price > rs.price + 0.5 * a
            else:
                ok = hd.price < ls.price - 0.5 * a and hd.price < rs.price - 0.5 * a
            if not ok or abs(ls.price - rs.price) > 1.2 * a:
                continue
            troughs = [s for s in opp if ls.idx < s.idx < rs.idx]
            if len(troughs) < 2:
                continue
            t1, t2 = troughs[0], troughs[-1]
            slope = (t2.price - t1.price) / max(1, t2.idx - t1.idx)
            neck_now = t2.price + slope * (base + n - 1 - t2.idx)
            neck_head = t1.price + slope * (hd.idx - t1.idx)
            height = abs(hd.price - neck_head)
            status, confirm, q = "forming", -1, 0.4
            for j in range(max(rs.idx - base + 1, n - 3), n):
                nk = t2.price + slope * (base + j - t2.idx)
                if (d < 0 and c[j] < nk - 0.05 * a) or (d > 0 and c[j] > nk + 0.05 * a):
                    status, confirm = "confirmed", base + j
                    q += 0.4 * _break_quality(view, j, d)
                    break
            if (d < 0 and c[-1] > rs.price) or (d > 0 and c[-1] < rs.price):
                status = "failed"
            name = "head_and_shoulders" if d < 0 else "inverse_head_and_shoulders"
            out.append(Pattern(name, d, status, ls.idx, base + n - 1, float(neck_now), float(rs.price - d * 0.15 * a),
                               float(neck_now + d * height), clamp(q, 0, 1), confirm, [f"{name}: height {height / a:.1f} ATR"]))
        return out

    # ------------------------------------------------------------------ rounded bottom / top
    def _rounded(self, view: BarView, a: float) -> list[Pattern]:
        n = len(view)
        W = 60
        if n < W + 5:
            return []
        base = view.base
        y = view.c[-W:]
        x = np.arange(W, dtype=float)
        coef = np.polyfit(x, y, 2)
        fit = np.polyval(coef, x)
        ss_res = float(((y - fit) ** 2).sum())
        ss_tot = float(((y - y.mean()) ** 2).sum())
        r2 = 1 - ss_res / ss_tot if ss_tot > 0 else 0.0
        if r2 < 0.75 or coef[0] == 0:
            return []
        vx = -coef[1] / (2 * coef[0])
        if not (0.25 * W <= vx <= 0.75 * W):
            return []
        d = 1 if coef[0] > 0 else -1
        rim = float(y[:10].max()) if d > 0 else float(y[:10].min())
        depth = abs(rim - float(np.polyval(coef, vx)))
        if depth < 2.0 * a:
            return []
        last = float(y[-1])
        status = "confirmed" if (last - rim) * d > 0.05 * a else "forming"
        name = "rounded_bottom" if d > 0 else "rounded_top"
        return [Pattern(name, d, status, base + n - W, base + n - 1, rim, float(np.polyval(coef, vx)),
                        rim + d * depth * 0.6, clamp(0.3 + 0.5 * (r2 - 0.75) / 0.25, 0, 0.8),
                        base + n - 1 if status == "confirmed" else -1, [f"{name}: R²={r2:.2f}, depth {depth / a:.1f} ATR"])]

    # ------------------------------------------------------------------ range breakout / breakdown
    def _range_break(self, view: BarView, st: StructureState, a: float) -> list[Pattern]:
        r = st.range
        if r is None:
            # a range that just broke is no longer "current": look at the previous window
            return []
        n = len(view)
        base = view.base
        c = view.c
        out = []
        for j in range(n - 3, n):
            for d in (1, -1):
                lvl = r.high if d > 0 else r.low
                if (c[j] - lvl) * d > 0.15 * a:
                    bq = _break_quality(view, j, d)
                    later = c[j + 1 :]
                    failed = bool(later.size and ((later - lvl) * d < -0.05 * a).any())
                    out.append(Pattern("range_breakout" if d > 0 else "range_breakdown", d, "failed" if failed else "confirmed",
                                       r.start_idx, base + j, lvl, r.mid, lvl + d * (r.high - r.low), 0.45 + 0.45 * bq,
                                       base + j, [f"range {r.width_atr:.1f} ATR wide"]))
                    return out
        return out

    # ------------------------------------------------------------------ squeeze / compression breakout
    def _squeeze(self, view: BarView, a: float) -> list[Pattern]:
        n = len(view)
        base = view.base
        sq = view.col("squeeze")
        c, h, l = view.c, view.h, view.l
        out: list[Pattern] = []
        for j in range(n - 3, n):
            run = 0
            k = j - 1
            while k >= 0 and sq[k] == 1.0:
                run += 1
                k -= 1
            if run < 6:
                continue
            box_hi = float(h[k + 1 : j].max())
            box_lo = float(l[k + 1 : j].min())
            for d in (1, -1):
                lvl = box_hi if d > 0 else box_lo
                if (c[j] - lvl) * d > 0.05 * a:
                    bq = _break_quality(view, j, d)
                    later = c[j + 1 :]
                    failed = bool(later.size and ((later - lvl) * d < -0.1 * a).any())
                    out.append(Pattern("volatility_squeeze_release", d, "failed" if failed else "confirmed", base + k + 1, base + j,
                                       lvl, 0.5 * (box_hi + box_lo), lvl + d * max(box_hi - box_lo, 1.5 * a), 0.4 + 0.5 * bq,
                                       base + j, [f"squeeze {run} bars, box {(box_hi - box_lo) / a:.1f} ATR"]))
                    return out
        # structure-based compression box (last 12 bars tight relative to long ATR)
        if n >= 112:
            long_atr = float(np.nanmean(view.atr[-100:]))
            for j in range(n - 2, n):
                bh, bl = float(h[j - 12 : j].max()), float(l[j - 12 : j].min())
                if bh - bl <= 2.0 * long_atr:
                    for d in (1, -1):
                        lvl = bh if d > 0 else bl
                        if (c[j] - lvl) * d > 0.1 * a:
                            bq = _break_quality(view, j, d)
                            out.append(Pattern("compression_breakout", d, "confirmed", base + j - 12, base + j, lvl,
                                               0.5 * (bh + bl), lvl + d * max(bh - bl, 1.5 * a), 0.35 + 0.5 * bq, base + j,
                                               [f"12-bar box {(bh - bl) / long_atr:.1f}x long ATR"]))
                            return out
        return out

    # ------------------------------------------------------------------ failed breakout / breakout retest
    @staticmethod
    def _structure_derived(st: StructureState) -> list[Pattern]:
        out = []
        now = st.now_idx
        for ev in st.events[-6:]:
            if ev.failed and now - ev.failed_idx <= 4:
                out.append(Pattern("failed_breakout" if ev.direction > 0 else "failed_breakdown", -ev.direction, "confirmed",
                                   ev.idx, ev.failed_idx, ev.level, ev.level + ev.direction * (ev.max_excursion_atr + 0.2) * st.atr,
                                   None, 0.5 + 0.3 * (1 - ev.quality), ev.failed_idx,
                                   [f"{ev.kind} {('up' if ev.direction > 0 else 'down')} failed back through {ev.level:.6g}"]))
            if ev.retested and ev.retest_held and now - ev.retest_idx <= 4 and not ev.failed:
                out.append(Pattern("breakout_retest", ev.direction, "confirmed", ev.idx, ev.retest_idx, ev.level,
                                   ev.level - ev.direction * 0.4 * st.atr, None, 0.45 + 0.4 * ev.quality, ev.retest_idx,
                                   [f"{ev.kind} level {ev.level:.6g} retested and held"]))
        return out

    # ------------------------------------------------------------------ trendline break
    def _trendline(self, view: BarView, st: StructureState, a: float) -> list[Pattern]:
        out: list[Pattern] = []
        n = len(view)
        base = view.base
        c = view.c
        now = base + n - 1
        for kind, d in (("L", -1), ("H", 1)):
            pts: list[Swing] = [s for s in st.swings if s.kind == kind and now - s.idx <= 120][-3:]
            if len(pts) < 2:
                continue
            # rising lows (kind L) or falling highs (kind H)
            mono = all((pts[i].price > pts[i - 1].price) if kind == "L" else (pts[i].price < pts[i - 1].price) for i in range(1, len(pts)))
            if not mono:
                continue
            x = np.array([p.idx for p in pts], float)
            y = np.array([p.price for p in pts])
            s, i0, _ = linreg(y, x)
            if len(pts) == 3 and np.abs(y - (s * x + i0)).max() > 0.5 * a:
                continue
            for j in range(n - 3, n):
                line = s * (base + j) + i0
                prev_line = s * (base + j - 1) + i0
                if d < 0 and c[j] < line - 0.1 * a and c[j - 1] >= prev_line - 0.05 * a:
                    out.append(Pattern("trendline_break", -1, "confirmed", pts[0].idx, base + j, float(line), float(max(view.h[j - 3 : j + 1])),
                                       None, 0.35 + 0.4 * _break_quality(view, j, -1) + 0.1 * (len(pts) - 2), base + j,
                                       [f"rising trendline ({len(pts)} touches) broken"]))
                    break
                if d > 0 and c[j] > line + 0.1 * a and c[j - 1] <= prev_line + 0.05 * a:
                    out.append(Pattern("trendline_break", 1, "confirmed", pts[0].idx, base + j, float(line), float(min(view.l[j - 3 : j + 1])),
                                       None, 0.35 + 0.4 * _break_quality(view, j, 1) + 0.1 * (len(pts) - 2), base + j,
                                       [f"falling trendline ({len(pts)} touches) broken"]))
                    break
        return out
