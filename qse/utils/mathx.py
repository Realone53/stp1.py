"""Small numeric helpers used across analysis modules (numpy based, no lookahead)."""

from __future__ import annotations

import math
from typing import Sequence

import numpy as np


def clamp(x: float, lo: float, hi: float) -> float:
    return lo if x < lo else hi if x > hi else x


def safe_div(a: float, b: float, default: float = 0.0) -> float:
    if b == 0 or not math.isfinite(b):
        return default
    r = a / b
    return r if math.isfinite(r) else default


def squash(x: float, scale: float = 1.0) -> float:
    """Map (-inf, inf) -> (-1, 1) smoothly (tanh)."""
    return math.tanh(x / scale) if scale > 0 else 0.0


def sigmoid(x: float) -> float:
    if x >= 0:
        z = math.exp(-x)
        return 1.0 / (1.0 + z)
    z = math.exp(x)
    return z / (1.0 + z)


def pct_rank(values: np.ndarray, x: float) -> float:
    """Percentile rank (0..100) of x within values (ignores NaN)."""
    v = values[np.isfinite(values)]
    if v.size == 0 or not math.isfinite(x):
        return 50.0
    return 100.0 * (np.count_nonzero(v < x) + 0.5 * np.count_nonzero(v == x)) / v.size


def cross_rank(values: Sequence[float]) -> np.ndarray:
    """Cross-sectional percentile rank in [0, 1] (NaN -> 0)."""
    a = np.asarray(values, dtype=float)
    out = np.zeros_like(a)
    ok = np.isfinite(a)
    if ok.sum() == 0:
        return out
    order = a[ok].argsort().argsort().astype(float)
    n = ok.sum()
    out[ok] = (order + 0.5) / n
    return out


def linreg(y: np.ndarray, x: np.ndarray | None = None) -> tuple[float, float, float]:
    """Least squares line: returns (slope, intercept, r2)."""
    y = np.asarray(y, dtype=float)
    n = y.size
    if n < 2:
        return 0.0, float(y[0]) if n else 0.0, 0.0
    if x is None:
        x = np.arange(n, dtype=float)
    x = np.asarray(x, dtype=float)
    xm, ym = x.mean(), y.mean()
    dx, dy = x - xm, y - ym
    sxx = float((dx * dx).sum())
    if sxx == 0:
        return 0.0, ym, 0.0
    slope = float((dx * dy).sum() / sxx)
    intercept = ym - slope * xm
    ss_tot = float((dy * dy).sum())
    resid = y - (slope * x + intercept)
    ss_res = float((resid * resid).sum())
    r2 = 1.0 - ss_res / ss_tot if ss_tot > 0 else 0.0
    return slope, float(intercept), r2


def rolling_corr(a: np.ndarray, b: np.ndarray) -> float:
    n = min(a.size, b.size)
    if n < 10:
        return 0.0
    a = a[-n:]
    b = b[-n:]
    ok = np.isfinite(a) & np.isfinite(b)
    if ok.sum() < 10:
        return 0.0
    a, b = a[ok], b[ok]
    sa, sb = a.std(), b.std()
    if sa == 0 or sb == 0:
        return 0.0
    return float(((a - a.mean()) * (b - b.mean())).mean() / (sa * sb))


def zscore_last(x: np.ndarray, window: int) -> float:
    if x.size < max(5, window // 2):
        return 0.0
    w = x[-window - 1 : -1] if x.size > window else x[:-1]
    if w.size < 3:
        return 0.0
    sd = w.std()
    if sd == 0 or not math.isfinite(sd):
        return 0.0
    return float((x[-1] - w.mean()) / sd)


def round_step(value: float, step: float) -> float:
    if step <= 0:
        return value
    return round(round(value / step) * step, 12)


def nice_step(raw: float) -> float:
    """Round a raw bin width to a 'nice' number (1, 2, 2.5, 5 x 10^k)."""
    if raw <= 0 or not math.isfinite(raw):
        return 1.0
    exp = math.floor(math.log10(raw))
    base = raw / 10 ** exp
    for nice in (1.0, 2.0, 2.5, 5.0, 10.0):
        if base <= nice:
            return nice * 10 ** exp
    return 10.0 ** (exp + 1)


def psych_step(price: float) -> float:
    """Major psychological level spacing for a price (e.g. 61234 -> 1000, 0.4523 -> 0.01)."""
    if price <= 0:
        return 1.0
    return 10.0 ** (math.floor(math.log10(price)) - 1)
