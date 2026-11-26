import numpy as np

from qse.analysis.liquidity import LiquidityEngine
from qse.analysis.structure import StructureEngine, acceptance, rejection
from qse.analysis.swings import find_swings
from qse.config import AnalysisConfig
from qse.data.bars import BarSeries
from qse.models import Bar, Timeframe


def build(prices, vol=100.0, tb_frac=0.5):
    s = BarSeries("T", Timeframe.M5, 2000)
    t0 = 1_700_000_000_000 - (1_700_000_000_000 % 300_000)
    prev = prices[0]
    for i, p in enumerate(prices):
        o = prev
        h = max(o, p) + 0.2
        l = min(o, p) - 0.2
        s.append(Bar(t0 + i * 300_000, o, h, l, p, vol, t0 + i * 300_000 + 299_999, vol * p, 10, vol * tb_frac, vol * tb_frac * p))
        prev = p
    return s


def zigzag(legs, step=1.0):
    out = [100.0]
    for target, n in legs:
        start = out[-1]
        for k in range(1, n + 1):
            out.append(start + (target - start) * k / n)
    return out


def test_swings_confirmed_after_right_bars():
    prices = zigzag([(110, 15), (104, 10), (116, 15), (108, 10), (120, 15), (112, 10)] * 2)
    v = build(prices).view()
    sw = find_swings(v, 5, 0.5)
    assert len(sw) >= 6
    kinds = [s.kind for s in sw]
    assert all(a != b for a, b in zip(kinds, kinds[1:])), "zig-zag must alternate"
    assert all(s.confirmed_at == s.idx + 5 for s in sw)
    labels = [s.label for s in sw if s.label]
    assert "HH" in labels and "HL" in labels


def test_bos_and_choch_detected_on_close():
    up = [(110, 12), (105, 8), (115, 12), (109, 8), (120, 12)]
    down = [(112, 10), (116, 6), (100, 14)]  # break of the last HL -> bearish CHoCH
    prices = zigzag(up + down + [(104, 6), (101, 6)])
    v = build(prices, vol=100, tb_frac=0.3).view()
    st = StructureEngine(AnalysisConfig()).analyze(v)
    kinds = [(e.kind, e.direction) for e in st.events]
    assert ("BOS", 1) in kinds
    assert ("CHOCH", -1) in kinds
    assert st.trend == -1
    ch = [e for e in st.events if e.kind == "CHOCH"][-1]
    # a break is only registered when a close exceeds the swing level
    j = ch.idx - v.base
    assert v.c[j] < ch.level


def test_sweep_and_fvg():
    cfg = AnalysisConfig()
    base = zigzag([(110, 12), (104, 10), (110.3, 10), (105, 8)] * 3)
    s = build(base)
    t = int(s.view().t[-1]) + 300_000
    last = base[-1]
    # wick above the equal highs that closes back below -> buy-side sweep
    s.append(Bar(t, last, 112.0, last - 0.3, 108.0, 300, t + 299_999, 300 * 108, 30, 200, 200 * 108))
    v = s.view()
    st = StructureEngine(cfg).analyze(v)
    liq = LiquidityEngine(cfg).analyze(v, st.swings, st.internal_swings)
    assert any(sw.direction == -1 and sw.reclaimed for sw in liq.sweeps)
    # bullish FVG: low[i] > high[i-2]
    s2 = build(zigzag([(100, 40)]) + [100, 101, 106, 107, 107.5])
    v2 = s2.view()
    liq2 = LiquidityEngine(cfg).analyze(v2, [], [])
    assert any(f.direction == 1 for f in liq2.fvgs)


def test_acceptance_rejection_helpers():
    s = build(zigzag([(110, 30)]))
    v = s.view()
    assert acceptance(v, 105.0, 1, bars=3)
    t = int(v.t[-1]) + 300_000
    s.append(Bar(t, 110, 113, 109.5, 110.2, 100, t + 299_999, 1.1e4, 10, 50, 5500))
    assert rejection(s.view(), 111.0, 1, lookback=2) >= 0
