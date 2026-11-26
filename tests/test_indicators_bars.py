import math

import numpy as np
import pandas as pd

from qse.data.bars import AppendResult, BarSeries, bars_from_array
from qse.models import Bar, Timeframe


def _series(data, n=None):
    arr = data["BTCUSDT_5m"][: n or None]
    s = BarSeries("BTCUSDT", Timeframe.M5, 5000)
    for b in bars_from_array(arr, Timeframe.M5):
        assert s.append(b) == AppendResult.OK
    return s, arr


def test_ema_rsi_atr_match_reference(fixture_data):
    s, arr = _series(fixture_data)
    v = s.view()
    c = pd.Series(arr[:, 4])
    h, l = pd.Series(arr[:, 2]), pd.Series(arr[:, 3])
    # EMA(20) seeded with SMA
    e = np.full(len(c), np.nan)
    e[19] = c[:20].mean()
    for i in range(20, len(c)):
        e[i] = e[i - 1] + 2 / 21 * (c[i] - e[i - 1])
    assert np.allclose(v.col("ema20")[19:], e[19:], rtol=1e-10)
    # Wilder RSI(14)
    d = c.diff()
    g, lo = d.clip(lower=0), (-d).clip(lower=0)
    ag, al = g[1:15].mean(), lo[1:15].mean()
    rsi = [np.nan] * 14 + [100 - 100 / (1 + ag / al)]
    for i in range(15, len(c)):
        ag = (ag * 13 + g[i]) / 14
        al = (al * 13 + lo[i]) / 14
        rsi.append(100 - 100 / (1 + ag / al))
    assert np.allclose(v.col("rsi")[14:], np.array(rsi)[14:], rtol=1e-9)
    # Wilder ATR(14)
    pc = c.shift(1)
    tr = pd.concat([h - l, (h - pc).abs(), (l - pc).abs()], axis=1).max(axis=1)
    tr[0] = h[0] - l[0]
    atr = [np.nan] * 13 + [tr[:14].mean()]
    for i in range(14, len(c)):
        atr.append((atr[-1] * 13 + tr[i]) / 14)
    assert np.allclose(v.col("atr")[13:], np.array(atr)[13:], rtol=1e-9)
    # Bollinger mid = SMA20, CVD = cumulative real taker delta
    assert np.allclose(v.col("bb_mid")[19:], c.rolling(20).mean().to_numpy()[19:], rtol=1e-9)
    assert math.isclose(v.last("cvd"), float((2 * arr[:, 8] - arr[:, 5]).sum()), rel_tol=1e-9)


def test_series_rejects_gaps_and_keeps_absolute_index(fixture_data):
    s = BarSeries("X", Timeframe.M5, 60)
    bars = bars_from_array(fixture_data["BTCUSDT_5m"][:300], Timeframe.M5)
    for b in bars[:200]:
        assert s.append(b) == AppendResult.OK
    assert len(s) == 60 and s.total == 200
    v = s.view()
    assert v.base == 140 and int(v.t[-1]) == bars[199].open_time
    assert s.append(bars[199]) == AppendResult.DUPLICATE
    assert s.append(bars[201]) == AppendResult.GAP  # 200 missing
    assert s.append(bars[150]) == AppendResult.OUT_OF_ORDER
    bad = Bar(bars[200].open_time, 1.0, 0.5, 2.0, 1.0, 1.0, bars[200].close_time)  # high < low
    assert s.append(bad) == AppendResult.INVALID


def test_until_time_is_lookahead_free(fixture_data):
    s, arr = _series(fixture_data)
    v = s.view()
    cut = int(arr[100, 0]) + 300_000 - 1  # close time of bar 100
    w = v.until_time(cut)
    assert len(w) == 101 and int(w.t[-1]) == int(arr[100, 0])
