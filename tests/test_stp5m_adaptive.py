"""Adaptive quality gate: decayed scorecard, brake, walk-forward replay (causality), evidence block."""
from __future__ import annotations

import re
import shutil
import sys
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import stp5m as m  # noqa: E402

DAY = m.DAY
H = 90 * DAY


# ----------------------------------------------------------------------------- scorecard
def test_decay_halves_the_weight_after_one_half_life():
    sc = m.AdaptiveScorecard(90.0, 30.0)
    sc.add("fvg_retest", 1, "RANGE", "AAAUSDT", 1.0, 0)
    for key in sc.keys("fvg_retest", 1, "RANGE", "AAAUSDT"):
        n, s, w = sc.cell(key, H)
        assert n == pytest.approx(0.5) and s == pytest.approx(0.5) and w == pytest.approx(0.5)
    # a second trade at H: old one weighs 0.5, new one 1.0
    sc.add("fvg_retest", 1, "RANGE", "AAAUSDT", -1.0, H)
    n, s, w = sc.cell("ALL", H)
    assert n == pytest.approx(1.5) and s == pytest.approx(-0.5) and w == pytest.approx(0.5)
    # a trade reported late counts as of its own close time
    sc.add("fvg_retest", 1, "RANGE", "AAAUSDT", 2.0, 0)
    n, s, _ = sc.cell("ALL", H)
    assert n == pytest.approx(2.0) and s == pytest.approx(0.5)


def test_without_decay_equals_the_plain_scorecard():
    rng = np.random.default_rng(5)
    a, b = m.AdaptiveScorecard(0.0, 30.0), m.Scorecard()
    for k in range(400):
        st = ("fvg_retest", "sweep_reclaim")[k % 2]
        d = (1, -1)[k % 3 == 0]
        reg = ("RANGE", "WEAK_UPTREND")[k % 5 == 0]
        sym = f"S{k % 7}USDT"
        r = float(rng.normal(0.0, 1.0))
        a.add(st, d, reg, sym, r, k * 3_600_000)
        b.add(st, d, reg, sym, r)
    ea = a.estimate("fvg_retest", 1, "RANGE", "S3USDT", 10 ** 13)
    eb = b.estimate("fvg_retest", 1, "RANGE", "S3USDT")
    assert ea["ev"] == pytest.approx(eb["ev"])
    assert ea["coin"]["n"] == pytest.approx(eb["coin"]["n"])


def test_snapshot_roundtrip():
    sc = m.AdaptiveScorecard(90.0, 30.0)
    rng = np.random.default_rng(1)
    for k in range(300):
        sc.add("liquidation_flush", (1, -1)[k % 2], "RANGE", f"S{k % 4}USDT", float(rng.normal(0.1, 1)), k * DAY // 3)
    t = 120 * DAY
    sc2 = m.AdaptiveScorecard.from_snapshot(sc.snapshot(t, min_n=0.0), t, 90.0, 30.0)
    for tt in (t, t + 30 * DAY):
        e1 = sc.estimate("liquidation_flush", 1, "RANGE", "S2USDT", tt)
        e2 = sc2.estimate("liquidation_flush", 1, "RANGE", "S2USDT", tt)
        assert e2["ev"] == pytest.approx(e1["ev"], abs=1e-3)


# ----------------------------------------------------------------------------- gate
def test_gate_threshold_brake_and_grades():
    Q = m.QualitySettings(brake_window=40)
    g = m.QualityGate(Q)
    assert g.level()[:2] == (pytest.approx(0.05), 0)
    assert not g.evaluate("fvg_retest", 1, "RANGE", "AAAUSDT", DAY)["ok"]        # empty memory: EV 0 < 0.05
    for _ in range(39):
        g.sent_closed(-1.0)
    assert g.level()[1] == 0                                                     # window not full yet
    g.sent_closed(-1.0)
    assert g.level()[:2] == (pytest.approx(0.15), 2)                             # mean -1 < -0.30
    for _ in range(40):
        g.sent_closed(-0.2)
    assert g.level()[:2] == (pytest.approx(0.10), 1)                             # -0.30 <= mean < -0.15
    for _ in range(40):
        g.sent_closed(0.3)
    assert g.level()[:2] == (pytest.approx(0.05), 0)                             # recovered
    assert (g.grade(0.2), g.grade(0.12), g.grade(0.06)) == ("A", "B", "C")
    Q0 = m.QualitySettings(brake_window=0)
    g0 = m.QualityGate(Q0)
    for _ in range(100):
        g0.sent_closed(-1.0)
    assert g0.level()[1] == 0


def test_gate_learns_good_and_bad_cells():
    g = m.QualityGate(m.QualitySettings())
    for k in range(200):
        g.learn("fvg_retest", 1, "RANGE", f"S{k % 5}USDT", 0.6, k * 600_000)
        g.learn("fvg_retest", -1, "RANGE", f"S{k % 5}USDT", -0.6, k * 600_000)
    t = 200 * 600_000
    good = g.evaluate("fvg_retest", 1, "RANGE", "S1USDT", t)
    bad = g.evaluate("fvg_retest", -1, "RANGE", "S1USDT", t)
    assert good["ok"] and good["ev"] > 0.3 and good["grade"] == "A"
    assert not bad["ok"] and bad["ev"] < -0.3


# ----------------------------------------------------------------------------- walk-forward replay
def _rec(name, d, t, r, sym="AAAUSDT", regime="RANGE", hold=2 * 3_600_000, published=True, filled=True):
    return {"symbol": sym, "strategy": name, "dir": d, "t": t, "regime": regime, "score": 60.0, "published": published,
            "publish_t": t if published else None, "filled": filled, "fill_t": t if filled else None,
            "final_state": "CLOSED" if filled else "CANCELLED", "reason": "TP1" if r > 0 else "stop loss",
            "exit_t": t + hold, "r": r if filled else 0.0, "tp_hits": int(r > 0), "fees_r": 0.05, "funding_r": 0.0,
            "tp1_net_r": 1.2, "mfe_r": 1.3 if r > 0 else 0.3, "mae_r": 0.3 if r > 0 else 1.0}


def _stream(rng, a, b, name, d, p_win, step, syms=5, hold=2 * 3_600_000, prefix="S"):
    out = []
    for k, t in enumerate(range(a, b, step)):
        out.append(_rec(name, d, t, 1.0 if rng.random() < p_win else -1.0, sym=f"{prefix}{k % syms}USDT", hold=hold))
    return out


def test_replay_uses_only_trades_closed_before_each_decision():
    rng = np.random.default_rng(4)
    a, b = m.parse_day("2026-01-01"), m.parse_day("2026-03-01")
    recs = _stream(rng, a, b, "fvg_retest", 1, 0.65, 3 * 3_600_000, hold=5 * 3_600_000) + \
        _stream(rng, a, b, "fvg_retest", -1, 0.35, 3 * 3_600_000, hold=5 * 3_600_000)
    Q = m.QualitySettings()
    sent, evald, _ = m.adaptive_replay(recs, m.EngineSettings(), Q, a, b)
    shadow = m.shadow_trades(recs)
    for y in evald[::17]:
        sc = m.AdaptiveScorecard(Q.half_life_days, Q.shrink_k)
        for z in shadow:
            if z["exit_t"] < y["t"]:
                sc.add(z["strategy"], z["dir"], z["regime"], z["symbol"], z["r"], z["exit_t"])
        assert y["gate"]["ev"] == pytest.approx(sc.estimate(y["strategy"], y["dir"], y["regime"], y["symbol"], y["t"])["ev"])
    # nothing is sent before anything is known, then the good side is sent and the bad side is not
    assert min(x["t"] for x in sent) > a
    sides = {x["dir"] for x in sent}
    assert sides == {1}
    assert all(x["gate"]["ok"] for x in sent)


def test_replay_brake_reduces_sending_after_losses():
    rng = np.random.default_rng(9)
    a, mid, b = m.parse_day("2026-01-01"), m.parse_day("2026-02-01"), m.parse_day("2026-03-01")
    # good for a month (the gate learns to send), then the same setup turns bad
    recs = _stream(rng, a, mid, "sweep_reclaim", 1, 0.75, 2 * 3_600_000, syms=8) + \
        _stream(rng, mid, b, "sweep_reclaim", 1, 0.10, 2 * 3_600_000, syms=8)
    on, _, _ = m.adaptive_replay(recs, m.EngineSettings(), m.QualitySettings(), a, b)
    off, _, _ = m.adaptive_replay(recs, m.EngineSettings(), m.QualitySettings(brake_window=0), a, b)
    late_on = [x for x in on if x["t"] >= mid]
    late_off = [x for x in off if x["t"] >= mid]
    assert len(late_on) < len(late_off)
    assert any(x["gate"]["brake"] > 0 for x in late_on)


def test_analyze_adaptive_and_evidence_block(tmp_path):
    rng = np.random.default_rng(2)
    a, e1, b1 = m.parse_day("2025-07-01"), m.parse_day("2025-09-01"), m.parse_day("2026-01-01")
    a2, b2 = m.parse_day("2026-03-01"), m.parse_day("2026-06-01")
    recs = []
    for lo, hi in ((a, b1), (a2, b2)):
        recs += _stream(rng, lo, hi, "fvg_retest", 1, 0.62, 5 * 3_600_000, syms=6)
        recs += _stream(rng, lo, hi, "harmonic_bat", -1, 0.30, 5 * 3_600_000, syms=6, prefix="B")
    S = m.Settings()
    res = m.analyze_adaptive(recs, S, a, b2, [("2025-H2", e1, b1), ("2026", a2, b2)])
    assert res["sent"]["combined"]["filled"] > 100
    assert res["sent"]["combined"]["avg_r"] > res["unfiltered"]["combined"]["avg_r"]
    assert res["verdict"]["positive"], res["verdict"]["fails"]
    keys = {z["key"] for z in res["strategies"]}
    assert keys == {"fvg_retest:LONG"}
    assert len(res["sensitivity"]) == 8 and len(res["calibration"]) == len(m.ADAPTIVE_EV_BINS)
    assert [x["month"] for x in res["months"]][:2] == ["2025-09", "2025-10"]
    m.write_report_adaptive(res, tmp_path / "report.md", {"y": {"jobs": 1, "with_oi": 1, "with_depth": 1,
                                                                  "with_funding": 1, "gaps_1m": 0, "bars_1m": 10}})
    assert "Kalibrasyon" in (tmp_path / "report.md").read_text()
    # evidence block: written into a copy, decoded back
    py = tmp_path / "stp5m_copy.py"
    shutil.copy(ROOT / "stp5m.py", py)
    m.write_adaptive_block(res, py)
    src = py.read_text()
    assert len(re.findall(r"^# >>> adaptive evidence:", src, re.M)) == 1
    assert len(re.findall(r"^# <<< adaptive evidence$", src, re.M)) == 1
    ns: dict = {"Any": object}
    blk = src[src.index("\n# >>> adaptive evidence:"):src.index("\n# <<< adaptive evidence\n")]
    exec(compile(blk, "blk", "exec"), ns)
    assert ns["ADAPTIVE_ASOF"] == b2 and ns["ADAPTIVE_EVIDENCE"]["positive"] is True
    import base64
    import json
    import zlib
    snap = json.loads(zlib.decompress(base64.b64decode("".join(ns["ADAPTIVE_SCORECARD_Z"]))).decode())
    assert snap["ALL"][0] == pytest.approx(res["scorecard"]["ALL"][0])
