"""Harmonic pattern engine: XABCD (Gartley, Bat, Alternate Bat, Butterfly, Crab, Deep Crab) and AB=CD.

No repainting / no lookahead:

* X, A, B and C are zig-zag swings that were already *confirmed* at the evaluation bar (a fractal pivot
  needs ``length`` bars on its right, see ``qse.analysis.swings``).
* D is the extreme of the leg that started after C, measured only up to the evaluation bar.
* A pattern is reported only after D has traded into the potential reversal zone (PRZ), has not broken
  through it, and a *later* closed bar confirmed the reversal (close beyond the D bar's opposite extreme
  and at least ``confirm_atr`` ATR away from D). A pattern is never shown while D is still unfinished.

Ratios follow the standard (Carney) definitions; tolerances are fixed in ``TEMPLATES`` and were not
tuned on the backtest data.

Bullish orientation (long at D): X low, A high, B low, C high, D low. Bearish patterns are mirrored.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import numpy as np

from qse.analysis.swings import Swing, find_swings
from qse.data.bars import BarView

# name: (B as XA retracement range, C as AB retracement range, D as XA ratio (PRZ core), D tolerance (XA units),
#        BC projection range (|CD| / |BC|))
TEMPLATES: dict[str, tuple[tuple[float, float], tuple[float, float], float, float, tuple[float, float]]] = {
    "gartley": ((0.58, 0.66), (0.382, 0.886), 0.786, 0.035, (1.13, 1.618)),
    "bat": ((0.382, 0.50), (0.382, 0.886), 0.886, 0.035, (1.618, 2.618)),
    "alt_bat": ((0.30, 0.382), (0.382, 0.886), 1.13, 0.045, (2.0, 3.618)),
    "butterfly": ((0.75, 0.82), (0.382, 0.886), 1.27, 0.05, (1.618, 2.618)),
    "crab": ((0.382, 0.618), (0.382, 0.886), 1.618, 0.06, (2.24, 3.618)),
    "deep_crab": ((0.85, 0.92), (0.382, 0.886), 1.618, 0.06, (2.0, 3.618)),
}
ABCD_C = (0.382, 0.886)  # C as AB retracement
ABCD_TOL = 0.10  # |CD| / |AB| within 1 +- 0.10
ABCD_BC = (1.13, 2.618)

HARMONIC_NAMES = tuple(TEMPLATES) + ("abcd",)


@dataclass(slots=True)
class HarmonicPattern:
    name: str  # gartley | bat | alt_bat | butterfly | crab | deep_crab | abcd
    direction: int  # +1 bullish (buy at D), -1 bearish (sell at D)
    tf: str
    points: dict[str, float]  # X (absent for abcd), A, B, C, D prices
    idx: dict[str, int]  # absolute bar indices of the points (D = the extreme bar)
    prz_low: float
    prz_high: float
    invalidation: float  # a close beyond this voids the pattern
    targets: list[tuple[float, str]]  # (price, label): 0.382 AD, 0.618 AD, C
    ratios: dict[str, float]
    quality: float  # 0..1, closeness of the ratios to the template
    confirm_idx: int  # absolute index of the bar that confirmed the reversal
    notes: list[str] = field(default_factory=list)

    @property
    def d(self) -> float:
        return self.points["D"]

    def bars_since_confirm(self, now_idx: int) -> int:
        return now_idx - self.confirm_idx


def _closeness(v: float, lo: float, hi: float) -> float:
    """1 in the middle of [lo, hi], 0.5 at the edges, falls to 0 one range-width outside."""
    mid, half = (lo + hi) / 2, max((hi - lo) / 2, 1e-9)
    return max(0.0, 1.0 - 0.5 * abs(v - mid) / half)


class HarmonicEngine:
    def __init__(self, swing_length: int = 3, min_prominence_atr: float = 1.5, min_xa_atr: float = 4.0,
                 min_leg_atr: float = 1.0, max_span_bars: int = 180, confirm_atr: float = 0.35,
                 max_confirm_wait: int = 6, fresh_bars: int = 3, overshoot: float = 0.05) -> None:
        self.swing_length = swing_length
        self.min_prominence_atr = min_prominence_atr
        self.min_xa_atr = min_xa_atr
        self.min_leg_atr = min_leg_atr
        self.max_span_bars = max_span_bars
        self.confirm_atr = confirm_atr
        self.max_confirm_wait = max_confirm_wait
        self.fresh_bars = fresh_bars
        self.overshoot = overshoot  # how far (XA units) D may pierce the PRZ before the pattern is void

    def analyze(self, view: BarView, tf: str = "5m", swings: list[Swing] | None = None) -> list[HarmonicPattern]:
        n = len(view)
        if n < 60:
            return []
        a = view.atr_last()
        if not (math.isfinite(a) and a > 0):
            return []
        sw = swings if swings is not None else find_swings(view, self.swing_length, self.min_prominence_atr)
        if len(sw) < 3:
            return []
        out: list[HarmonicPattern] = []
        for d in (1, -1):
            out.extend(self._scan(view, sw, d, a, tf))
        return out

    # ------------------------------------------------------------------ core
    def _scan(self, view: BarView, sw: list[Swing], d: int, a: float, tf: str) -> list[HarmonicPattern]:
        """Bullish (d=+1): C is a swing high, D the lowest low after C. Bearish mirrored."""
        n, base = len(view), view.base
        now = base + n - 1
        h, l, c = view.h, view.l, view.c
        c_kind = "H" if d > 0 else "L"
        out: list[HarmonicPattern] = []
        cands = [k for k in range(len(sw) - 1, max(-1, len(sw) - 4), -1) if sw[k].kind == c_kind][:2]
        for k in cands:
            C = sw[k]
            if C.confirmed_at > now:
                continue
            j0 = C.idx - base + 1
            if j0 >= n - 1 or j0 < 1:
                continue
            # C must still be the leg's extreme: no trade beyond C since (else the leg is not C -> D)
            if (d > 0 and h[j0:].max() > C.price) or (d < 0 and l[j0:].min() < C.price):
                continue
            seg = l[j0:] if d > 0 else h[j0:]
            dj = int(np.argmin(seg)) if d > 0 else int(np.argmax(seg))
            dj += j0
            D = float(l[dj] if d > 0 else h[dj])
            # reversal confirmation after D: first close beyond the D bar's opposite extreme, >= confirm_atr from D
            conf = -1
            trig = h[dj] if d > 0 else l[dj]
            for j in range(dj + 1, min(n, dj + 1 + self.max_confirm_wait)):
                if (c[j] - trig) * d > 0 and (c[j] - D) * d >= self.confirm_atr * a:
                    conf = j
                    break
            if conf < 0 or (n - 1 - conf) > self.fresh_bars:
                continue
            if k >= 2:
                A, B = sw[k - 2], sw[k - 1]
                out.extend(self._abcd(A, B, C, D, dj, conf, d, a, tf, base))
            if k >= 3:
                X, A, B = sw[k - 3], sw[k - 2], sw[k - 1]
                if (C.idx - X.idx) + (dj + base - C.idx) <= self.max_span_bars:
                    out.extend(self._xabcd(X, A, B, C, D, dj, conf, d, a, tf, base))
        return out

    def _xabcd(self, X: Swing, A: Swing, B: Swing, C: Swing, D: float, dj: int, conf: int, d: int, a: float, tf: str,
               base: int) -> list[HarmonicPattern]:
        xa = (A.price - X.price) * d
        ab = (A.price - B.price) * d
        bc = (C.price - B.price) * d
        cd = (C.price - D) * d
        if xa < self.min_xa_atr * a or min(ab, bc, cd) < self.min_leg_atr * a:
            return []
        rb, rc = ab / xa, bc / ab
        rd = (A.price - D) * d / xa  # D as XA retracement / extension
        proj = cd / bc
        out = []
        for name, (b_rng, c_rng, d_core, d_tol, p_rng) in TEMPLATES.items():
            if not (b_rng[0] - 0.02 <= rb <= b_rng[1] + 0.02 and c_rng[0] - 0.02 <= rc <= c_rng[1] + 0.02):
                continue
            # D must have reached the PRZ (at least d_core - d_tol) and not pierced it by more than the overshoot
            if not (d_core - d_tol <= rd <= d_core + d_tol + self.overshoot):
                continue
            if not (p_rng[0] - 0.1 <= proj <= p_rng[1] + 0.25):
                continue
            # X must hold for the retracement patterns (D beyond X = a different pattern)
            if d_core < 1.0 and (D - X.price) * d <= 0:
                continue
            core = A.price - d * d_core * xa
            p1, p2 = core - d * d_tol * xa, core + d * d_tol * xa
            prz_low, prz_high = min(p1, p2), max(p1, p2)
            # PRZ confluence: the AB=CD completion if it lies within 1 ATR of the XA level
            abcd_lvl = C.price - d * ab
            if abs(abcd_lvl - core) <= a:
                prz_low, prz_high = min(prz_low, abcd_lvl), max(prz_high, abcd_lvl)
            inval = A.price - d * (d_core + d_tol + self.overshoot) * xa
            if d_core < 1.0:
                inval = X.price if (X.price - inval) * d > 0 else inval
            q = 0.3 * _closeness(rb, *b_rng) + 0.2 * _closeness(rc, *c_rng) + 0.3 * _closeness(rd, d_core - d_tol, d_core + d_tol) \
                + 0.2 * _closeness(proj, *p_rng)
            ad = (A.price - D) * d
            out.append(HarmonicPattern(
                name, d, tf, {"X": X.price, "A": A.price, "B": B.price, "C": C.price, "D": D},
                {"X": X.idx, "A": A.idx, "B": B.idx, "C": C.idx, "D": base + dj}, prz_low, prz_high, float(inval),
                [(D + d * 0.382 * ad, "0.382 AD"), (D + d * 0.618 * ad, "0.618 AD"), (C.price, "point C")],
                {"B_XA": rb, "C_AB": rc, "D_XA": rd, "BC_proj": proj}, float(min(1.0, q)), base + conf,
                [f"B {rb:.3f} XA, C {rc:.3f} AB, D {rd:.3f} XA, BC proj {proj:.2f}"]))
        return out

    def _abcd(self, A: Swing, B: Swing, C: Swing, D: float, dj: int, conf: int, d: int, a: float, tf: str,
              base: int) -> list[HarmonicPattern]:
        ab = (A.price - B.price) * d
        bc = (C.price - B.price) * d
        cd = (C.price - D) * d
        if ab < 2.0 * self.min_leg_atr * a or min(bc, cd) < self.min_leg_atr * a:
            return []
        rc, rcd, proj = bc / ab, cd / ab, cd / bc
        if not (ABCD_C[0] - 0.02 <= rc <= ABCD_C[1] + 0.02):
            return []
        if not (1.0 - ABCD_TOL <= rcd <= 1.0 + ABCD_TOL + self.overshoot):
            return []
        if not (ABCD_BC[0] - 0.1 <= proj <= ABCD_BC[1] + 0.25):
            return []
        # time symmetry: CD leg lasts 0.5 .. 2x the AB leg
        t_ab = max(1, B.idx - A.idx)
        t_cd = max(1, base + dj - C.idx)
        if not (0.5 <= t_cd / t_ab <= 2.0):
            return []
        core = C.price - d * ab
        p1, p2 = core - d * ABCD_TOL * ab, core + d * ABCD_TOL * ab
        inval = C.price - d * (1.0 + ABCD_TOL + self.overshoot) * ab
        q = 0.4 * _closeness(rcd, 1.0 - ABCD_TOL, 1.0 + ABCD_TOL) + 0.3 * _closeness(rc, *ABCD_C) + 0.3 * _closeness(t_cd / t_ab, 0.5, 1.5)
        ad = (A.price - D) * d
        return [HarmonicPattern(
            "abcd", d, tf, {"A": A.price, "B": B.price, "C": C.price, "D": D},
            {"A": A.idx, "B": B.idx, "C": C.idx, "D": base + dj}, min(p1, p2), max(p1, p2), float(inval),
            [(D + d * 0.382 * ad, "0.382 AD"), (D + d * 0.618 * ad, "0.618 AD"), (C.price, "point C")],
            {"C_AB": rc, "CD_AB": rcd, "BC_proj": proj, "time_CD_AB": t_cd / t_ab}, float(min(1.0, q)), base + conf,
            [f"C {rc:.3f} AB, CD {rcd:.2f} AB, BC proj {proj:.2f}, time {t_cd / t_ab:.2f}"])]
