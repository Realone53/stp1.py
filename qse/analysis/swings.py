"""Swing high / swing low detection (fractal pivots + ATR significance zig-zag).

A pivot at bar i with length L is only *confirmed* at bar i+L (it needs L bars on the
right), and every swing carries ``confirmed_at`` so downstream logic never uses a swing
before it was knowable (no lookahead).
"""

from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np
from numpy.lib.stride_tricks import sliding_window_view

from qse.data.bars import BarView


@dataclass(slots=True)
class Swing:
    idx: int  # absolute bar index of the pivot
    price: float
    kind: str  # 'H' or 'L'
    confirmed_at: int  # absolute index of the bar at which the pivot became known
    t: int  # open time (ms)
    prominence_atr: float
    volume: float = 0.0
    label: str = ""  # HH / LH / HL / LL / '' (first)
    swept: bool = False
    swept_idx: int = -1

    @property
    def is_high(self) -> bool:
        return self.kind == "H"


def _pivots(h: np.ndarray, l: np.ndarray, length: int) -> tuple[np.ndarray, np.ndarray]:
    """Return relative indices of pivot highs and pivot lows (confirmed only)."""
    n = h.size
    w = 2 * length + 1
    if n < w:
        return np.empty(0, dtype=np.int64), np.empty(0, dtype=np.int64)
    hw = sliding_window_view(h, w)  # rows correspond to centers length .. n-length-1
    lw = sliding_window_view(l, w)
    center_h = hw[:, length]
    center_l = lw[:, length]
    left_max = hw[:, :length].max(axis=1)
    right_max = hw[:, length + 1 :].max(axis=1)
    left_min = lw[:, :length].min(axis=1)
    right_min = lw[:, length + 1 :].min(axis=1)
    is_ph = (center_h > left_max) & (center_h >= right_max)
    is_pl = (center_l < left_min) & (center_l <= right_min)
    offs = np.arange(length, n - length)
    return offs[is_ph], offs[is_pl]


def find_swings(view: BarView, length: int, min_prominence_atr: float = 0.0, alternate: bool = True) -> list[Swing]:
    """Detect swings on a BarView.

    With ``alternate=True`` the result strictly alternates H/L (zig-zag): consecutive
    pivots of the same kind keep the more extreme one, and opposite pivots closer than
    ``min_prominence_atr`` x ATR to the previous kept swing are ignored as noise.
    """
    n = len(view)
    if n < 2 * length + 2:
        return []
    h, l, t, v = view.h, view.l, view.t, view.v
    atr = view.atr
    ph, pl = _pivots(h, l, length)
    if ph.size == 0 and pl.size == 0:
        return []
    kinds = np.concatenate([np.zeros(ph.size, dtype=np.int8), np.ones(pl.size, dtype=np.int8)])
    idxs = np.concatenate([ph, pl])
    order = np.lexsort((kinds, idxs))
    fallback_atr = float(np.nanmean(h[-50:] - l[-50:])) if n else 0.0
    base = view.base
    raw: list[Swing] = []
    for k in order:
        i = int(idxs[k])
        kind = "H" if kinds[k] == 0 else "L"
        a = atr[i]
        if not (math.isfinite(a) and a > 0):
            a = fallback_atr
        lo = max(0, i - length)
        hi = min(n, i + length + 1)
        if kind == "H":
            price = float(h[i])
            prom = (price - float(l[lo:hi].min())) / a if a > 0 else 0.0
        else:
            price = float(l[i])
            prom = (float(h[lo:hi].max()) - price) / a if a > 0 else 0.0
        raw.append(Swing(base + i, price, kind, base + i + length, int(t[i]), prom, float(v[i])))
    if not alternate:
        return raw
    kept: list[Swing] = []
    for s in raw:
        if not kept:
            kept.append(s)
            continue
        last = kept[-1]
        if s.kind == last.kind:
            if (s.kind == "H" and s.price >= last.price) or (s.kind == "L" and s.price <= last.price):
                kept[-1] = s
            continue
        a = atr[s.idx - base]
        if not (math.isfinite(a) and a > 0):
            a = fallback_atr
        if abs(s.price - last.price) >= min_prominence_atr * a:
            kept.append(s)
    _label(kept)
    return kept


def _label(swings: list[Swing]) -> None:
    last_h: Swing | None = None
    last_l: Swing | None = None
    for s in swings:
        if s.kind == "H":
            s.label = "" if last_h is None else ("HH" if s.price > last_h.price else "LH")
            last_h = s
        else:
            s.label = "" if last_l is None else ("HL" if s.price > last_l.price else "LL")
            last_l = s


def mark_swept(swings: list[Swing], view: BarView) -> None:
    """Mark swings whose price was traded through by a *later* bar (wick or close)."""
    h, l = view.h, view.l
    base = view.base
    n = len(view)
    for s in swings:
        start = s.idx - base + 1
        if start >= n or start < 0:
            continue
        if s.kind == "H":
            hit = np.nonzero(h[start:] > s.price)[0]
        else:
            hit = np.nonzero(l[start:] < s.price)[0]
        if hit.size:
            s.swept = True
            s.swept_idx = base + start + int(hit[0])


def last_of(swings: list[Swing], kind: str, before_abs: int | None = None) -> Swing | None:
    for s in reversed(swings):
        if s.kind == kind and (before_abs is None or s.confirmed_at <= before_abs):
            return s
    return None
