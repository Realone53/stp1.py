"""Harmonic XABCD / AB=CD detection, Hikkake, no-lookahead guarantees and model compatibility."""

from __future__ import annotations

import json

import numpy as np

from qse.analysis.harmonics import HarmonicEngine
from qse.analysis.patterns import PatternEngine
from qse.analysis.structure import StructureEngine
from qse.config import AnalysisConfig
from qse.data.bars import BarSeries
from qse.learning.features import FEATURE_NAMES
from qse.learning.model import CalibratedModel, LogisticModel
from qse.models import Bar, Timeframe
from qse.strategy.library import STRATEGY_CLASSES
from test_structure_liquidity import build

T0 = 1_700_000_000_000 - (1_700_000_000_000 % 300_000)


def path(start, legs):
    out = [start]
    for target, n in legs:
        s = out[-1]
        out += [s + (target - s) * k / n for k in range(1, n + 1)]
    return out


BAT = path(104, [(102, 8), (104, 8), (100, 10), (110, 20), (105.5, 9), (108.2, 6), (101.14, 14)])
REVERSAL = [101.6, 102.4, 102.9]


def names(out):
    return [(p.name, p.direction) for p in out]


def test_bullish_bat_reported_only_after_a_confirmed_reversal():
    eng = HarmonicEngine()
    assert eng.analyze(build(BAT).view()) == []  # D just printed: no pattern without a reversal close
    assert eng.analyze(build(BAT + REVERSAL[:1]).view()) == []  # reversal not confirmed yet
    out = eng.analyze(build(BAT + REVERSAL[:2]).view())
    assert names(out) == [("bat", 1)]
    p = out[0]
    assert 0.38 <= p.ratios["B_XA"] <= 0.52 and 0.85 <= p.ratios["D_XA"] <= 0.97
    assert p.prz_low <= p.d <= p.prz_high + 0.05
    assert p.invalidation < p.prz_low  # void below the PRZ (bull)
    assert [lbl for _, lbl in p.targets] == ["0.382 AD", "0.618 AD", "point C"]
    assert p.targets[0][0] < p.targets[1][0] < p.targets[2][0]
    # stale after the freshness window
    later = BAT + REVERSAL + [103.2, 103.5, 103.8]
    assert eng.analyze(build(later).view()) == []


def test_bearish_bat_is_the_mirror():
    mirror = [200 - x for x in BAT + REVERSAL[:2]]
    out = HarmonicEngine().analyze(build(mirror).view())
    assert names(out) == [("bat", -1)]
    assert out[0].invalidation > out[0].prz_high


def test_pattern_void_when_d_overshoots_the_prz():
    deep = path(104, [(102, 8), (104, 8), (100, 10), (110, 20), (105.5, 9), (108.2, 6), (99.0, 16)]) + [99.6, 100.5, 101.0]
    assert all(p.name not in ("bat", "gartley") for p in HarmonicEngine().analyze(build(deep).view()))


def test_gartley_and_abcd():
    gart = path(104, [(102, 8), (104, 8), (100, 10), (110, 20), (103.8, 12), (107.52, 8), (102.14, 12)]) + [102.7, 103.4]
    assert ("gartley", 1) in names(HarmonicEngine().analyze(build(gart).view()))
    abcd = path(106, [(108, 8), (106, 8), (108, 8), (106, 8), (110, 12), (104, 12), (107.7, 8), (101.7, 12)]) + [102.3, 103.0]
    assert ("abcd", 1) in names(HarmonicEngine().analyze(build(abcd).view()))


def test_no_lookahead_on_a_random_walk():
    """Every point of every reported pattern is known at the evaluation bar."""
    rng = np.random.default_rng(3)
    prices = list(100 * np.exp(np.cumsum(rng.normal(0, 0.006, 1500))))
    s = BarSeries("T", Timeframe.M5, 2000)
    prev = prices[0]
    eng = HarmonicEngine(min_xa_atr=2.5, min_prominence_atr=1.0)
    found = 0
    for i, p in enumerate(prices):
        o = prev
        s.append(Bar(T0 + i * 300_000, o, max(o, p) * 1.0015, min(o, p) * 0.9985, p, 100.0, T0 + i * 300_000 + 299_999, 100 * p, 10, 50.0, 50 * p))
        prev = p
        if i < 80 or i % 3:
            continue
        v = s.view(400)
        now = v.base + len(v) - 1
        for pat in eng.analyze(v):
            found += 1
            assert all(ix <= now for ix in pat.idx.values()) and pat.confirm_idx <= now
            assert pat.idx["D"] < pat.confirm_idx
            assert now - pat.confirm_idx <= eng.fresh_bars
            ks = [k for k in ("X", "A", "B", "C", "D") if k in pat.idx]
            assert [pat.idx[k] for k in ks] == sorted(pat.idx[k] for k in ks)
    assert found > 0


def _bars(rows):
    s = BarSeries("T", Timeframe.M5, 500)
    for i, (o, h, l, c) in enumerate(rows):
        s.append(Bar(T0 + i * 300_000, o, h, l, c, 100.0, T0 + i * 300_000 + 299_999, 100 * c, 10, 50.0, 50 * c))
    return s.view()


def test_hikkake_bullish_and_bearish():
    base = [(100 + 0.3 * np.sin(k), 100.6 + 0.3 * np.sin(k), 99.4 + 0.3 * np.sin(k), 100 + 0.3 * np.sin(k + 1)) for k in range(70)]
    bull = base + [(100.0, 101.5, 98.5, 99.0),   # mother bar
                   (99.2, 100.8, 99.0, 100.2),   # inside bar
                   (100.0, 100.4, 98.3, 98.6),   # false breakdown: lower high + lower low
                   (98.7, 101.2, 98.6, 101.0)]   # close above the inside-bar high -> confirmed
    v = _bars(bull)
    st = StructureEngine(AnalysisConfig()).analyze(v, internal=True)
    pats = [p for p in PatternEngine().analyze(v, st) if p.name.endswith("hikkake")]
    assert [(p.name, p.direction) for p in pats] == [("bull_hikkake", 1)]
    p = pats[0]
    assert p.breakout_level == 100.8 and p.invalidation == 98.3 and p.target > p.breakout_level
    bear = [(200 - o, 200 - l, 200 - h, 200 - c) for o, h, l, c in bull]
    v2 = _bars(bear)
    st2 = StructureEngine(AnalysisConfig()).analyze(v2, internal=True)
    assert [(p.name, p.direction) for p in PatternEngine().analyze(v2, st2) if p.name.endswith("hikkake")] == [("bear_hikkake", -1)]
    # no confirmation (close stays below the inside-bar high): nothing
    v3 = _bars(bull[:-1] + [(98.7, 100.7, 98.6, 100.5)])
    st3 = StructureEngine(AnalysisConfig()).analyze(v3, internal=True)
    assert not [p for p in PatternEngine().analyze(v3, st3) if p.name.endswith("hikkake")]


def test_new_strategies_registered():
    for n in ("harmonic_bat", "harmonic_abcd", "harmonic_gartley", "harmonic_butterfly_crab", "hikkake"):
        assert n in STRATEGY_CLASSES


def test_model_trained_before_new_strategies_still_loads():
    old = [f for f in FEATURE_NAMES if f not in ("s_harmonic_bat", "s_hikkake")]
    rng = np.random.default_rng(0)
    lg = LogisticModel(3.0)
    lg.mu, lg.sd, lg.w, lg.b = rng.normal(size=len(old)), np.ones(len(old)), rng.normal(size=len(old)), 0.1
    js = json.dumps({"version": "v1", "logistic": lg.to_dict(), "next_lift": {"*": [1.0, 1.0]}, "n_train": 100, "meta": {},
                     "features": old})
    m = CalibratedModel.from_json(js)
    feats = {f: float(rng.normal()) for f in old}
    x_old = np.array([[feats[f] for f in old]])
    ref = float(lg.predict_logit(x_old)[0])
    x_new = np.array([[feats.get(f, 0.0) for f in FEATURE_NAMES]])
    assert abs(float(m.logistic.predict_logit(x_new)[0]) - ref) < 1e-9
    bad = json.dumps({"version": "v1", "logistic": lg.to_dict(), "next_lift": {}, "n_train": 1, "features": old[:-1] + ["unknown"]})
    try:
        CalibratedModel.from_json(bad)
        raise AssertionError("a model with unknown features must be refused")
    except ValueError:
        pass
