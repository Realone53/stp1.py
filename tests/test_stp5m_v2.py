"""Tests for the v2 confluence engines of stp5m.py (liquidity map, three engines, scorecard, research, messages).

No network. Synthetic klines are used only to exercise the code paths; they never produce a performance figure.
"""

from __future__ import annotations

import importlib.util
import io
import math
import re
import sys
import zipfile
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import stp5m as m  # noqa: E402

DAY = m.DAY


def _features(days: float = 20, seed: int = 11) -> tuple[m.Bars, m.Features]:
    m1 = m.synthetic_1m(days, seed=seed)
    return m1, m.features_from_1m("TESTUSDT", m1, m.ExtSeries(), None)


# ----------------------------------------------------------------------------- engines: live == batch, causal
@pytest.mark.parametrize("seed", [11, 12, 13])
def test_v2_batch_detection_equals_bar_by_bar(seed):
    """The research runs a detector over many bars at once, the live engine one bar at a time: same setups."""
    _, F = _features(20, seed)
    idx = np.arange(F.n // 3, F.n - 1)
    for name in m.V2_NAMES:
        det = m.DETECTORS[name]
        batch = sorted((x.i, x.direction, round(x.ideal, 9), x.label) for x in det.detect(F, idx))
        single = sorted((x.i, x.direction, round(x.ideal, 9), x.label)
                        for k in idx for x in det.detect(F, np.array([k])))
        assert batch == single, name


def test_v2_setups_are_causal_on_prefixes():
    """A setup found with the whole history must be found identically when the data ends at its bar."""
    m1, F = _features(20, 12)
    idx = np.arange(F.n // 3, F.n - 1)
    found = 0
    for name in m.V2_NAMES:
        det = m.DETECTORS[name]
        for st in det.detect(F, idx)[:6]:
            cut = int(F.t[st.i]) + m.MIN5
            pre = m1.slice(0, int(np.searchsorted(m1.t, cut, side="left")))
            P = m.features_from_1m("TESTUSDT", pre, m.ExtSeries(), None)
            assert P.n == st.i + 1
            key = (st.direction, round(st.ideal, 9), round(st.stop_anchor, 9), st.label, round(st.quality, 9))
            assert key in [(x.direction, round(x.ideal, 9), round(x.stop_anchor, 9), x.label, round(x.quality, 9))
                           for x in det.detect(P, np.array([st.i]))], name
            found += 1
    assert found >= 4                  # the synthetic series does produce v2 setups to check


def test_v2_setup_geometry_and_meta():
    _, F = _features(20, 13)
    idx = np.arange(F.n // 3, F.n - 1)
    n = 0
    for name in m.V2_NAMES:
        for st in m.DETECTORS[name].detect(F, idx):
            d = st.direction
            assert d * (F.c[st.i] - st.ideal) > 0                   # never a marketable (chasing) limit
            assert d * (st.ideal - st.stop_anchor) > 0              # stop on the losing side
            assert st.zone_lo <= st.ideal <= st.zone_hi
            assert st.meta["v2_targets"] and st.meta["tp1_cap_r"] == m.V2_TP1_CAP_R
            assert 0 <= st.meta["n_of"] <= st.meta["of_max"] and len(st.meta["of"]) == st.meta["n_of"]
            assert st.meta["n_of"] >= m.DETECTORS[name].MIN_OF
            n += 1
    assert n > 0


# ----------------------------------------------------------------------------- liquidity map
def test_pool_cluster_label_and_weight():
    p = m._mk_pool([(100.0, "15m"), (100.05, "15m"), (99.98, "1h"), (100.02, "pd")], -1)
    assert p.price == 99.98 and p.kind == -1                 # lows: stops sit below the lowest level
    assert p.weight == pytest.approx(1.0 + 1.0 + 1.5 + 1.5)
    assert p.touches == 3
    assert p.label.startswith("eşit dipler (1h, 15m×2)") and "önceki gün dibi" in p.label
    q = m._mk_pool([(5.0, "pw")], 1)
    assert q.touches == 0 and q.label == "önceki hafta tepesi" and q.weight == 2.0


def test_pools_known_at_bar_and_unswept():
    _, F = _features(20, 11)
    for i in range(F.n // 2, F.n - 1, 97):
        for kind in (1, -1):
            for p in m.v2_pools(F, i, kind):
                # a pool is still untouched at bar i: price has not traded beyond it since it formed
                if kind == 1:
                    assert p.price >= F.h[i] - 1e-12
                else:
                    assert p.price <= F.l[i] + 1e-12
            ws = [p.weight for p in m.v2_pools(F, i, kind)]
            assert ws == sorted(ws, reverse=True)


def test_reduce_book_depth_without_02_level():
    """2025 archive files only have ±1..±5 %: the ±1 % imbalance is kept, ±0.2 % stays NaN (not estimated)."""
    rows = ["timestamp,percentage,depth,notional"]
    for ts in ("2025-08-01 00:00:08", "2025-08-01 00:00:53"):
        for pct, dep in ((-2, 50.0), (-1, 30.0), (1, 10.0), (2, 40.0)):
            rows.append(f"{ts},{pct},{dep},{dep * 100}")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("x.csv", "\n".join(rows))
    arr = m.reduce_book_depth(buf.getvalue())
    assert arr.shape == (2, 3)
    assert np.all(np.isnan(arr[:, 1])) and np.allclose(arr[:, 2], (30 - 10) / 40)


# ----------------------------------------------------------------------------- planner: realistic TP1
def test_far_first_liquidity_gets_a_fixed_partial_tp1():
    _, F = _features(12, 11)
    i = F.n - 50
    a = float(F.atr[i])
    c = float(F.c[i])
    S = m.Settings()
    st = m.Setup("TESTUSDT", "lq_sweep_mss", 1, i, int(F.tc[i]), c - 1.2 * a, c - 0.6 * a, c - 0.9 * a, c - 2.0 * a,
                 c - 2.5 * a, [(c + 12 * a, "far pool"), (c + 20 * a, "farther pool")], "none", 12, 0.6, "test",
                 meta={"v2_targets": True, "tp1_cap_r": 2.0, "tp1_fixed_r": 1.2})
    plan, why = m.TradePlanner(S).plan(F, st)
    assert plan is not None, why
    assert plan.targets[0][1].startswith("kısmi kâr 1.2R")
    assert plan.tp_net_r[0] == pytest.approx(1.2, abs=0.05)
    assert [t[1] for t in plan.targets[1:]] == ["far pool", "farther pool"]
    assert plan.alloc == [0.5, 0.3, 0.2]
    # only the engine's own targets are used (no VWAP bands / minor swings slipped in)
    st2 = m.Setup(**{**st.__dict__, "meta": {"v2_targets": True}})
    plan2, _ = m.TradePlanner(S).plan(F, st2)
    assert plan2 is not None and [t[1] for t in plan2.targets] == ["far pool", "farther pool"]


def test_v2_score_components():
    _, F = _features(12, 11)
    i = F.n - 50
    p = m._test_plan()
    p.setup.strategy, p.setup.i = "lq_sweep_mss", i
    p.setup.meta = {"pool_w": 4.0, "n_of": 3, "of_max": 6, "ctx": 0.8, "of_missing": ["open interest"]}
    m.score_plan(F, p, 0.2)
    assert set(p.components) == set(m.V2_WEIGHTS)
    assert p.components["level"] == 1.0 and p.components["orderflow"] == 0.5 and p.components["context"] == 0.8
    assert "open interest" in p.missing and 0 <= p.score <= 100


# ----------------------------------------------------------------------------- scorecard + approvals
def test_scorecard_shrinkage():
    sc = m.Scorecard()
    for _ in range(30):
        sc.add("lq_sweep_mss", 1, "RANGE", "AAAUSDT", 1.0)
    for _ in range(30):
        sc.add("lq_sweep_mss", 1, "RANGE", "BBBUSDT", -1.0)
    est = sc.estimate("lq_sweep_mss", 1, "RANGE", "AAAUSDT")
    # all: 0; setup: (0 + 30*0)/90 = 0; regime: 0; coin: (30 + 30*0) / 60 = 0.5
    assert est["ev"] == pytest.approx(0.5)
    assert est["coin"] == {"n": 30, "avg_r": 1.0, "win": 1.0}
    new = sc.estimate("lq_sweep_mss", 1, "RANGE", "NEWUSDT")      # unseen coin -> regime estimate
    assert new["ev"] == pytest.approx(0.0) and new["coin"]["n"] == 0
    other = sc.estimate("h15_prz", -1, "RANGE", "AAAUSDT")         # unseen engine -> global mean
    assert other["ev"] == pytest.approx(0.0)


def test_scorecard_from_records_uses_only_closed_before():
    recs = [{"strategy": "h15_prz", "dir": 1, "regime": "RANGE", "symbol": "X", "filled": True,
             "final_state": "CLOSED", "exit_t": t, "r": r} for t, r in ((10, 1.0), (20, -1.0), (30, 2.0))]
    recs.append({**recs[0], "filled": False, "final_state": "CANCELLED"})
    sc = m.Scorecard.from_records(recs, until=25)
    assert sc.cell("ALL") == (2.0, 0.0, 1.0)


def _v2_fake_result(approve: bool) -> dict:
    hold = {"filled": 150, "win_rate": 0.55, "avg_r": 0.12, "ci95": [0.02, 0.22], "signals_per_day": 3.0}
    out = {"period": {"dev_start": "2026-03-01", "dev_end": "2026-12-01", "wf_start": "2026-06-01",
                      "hold_start": "2025-07-01", "hold_mid": "2025-10-01", "hold_end": "2026-01-01"},
           "strategies": {}, "scorecard": {"ALL": [100, -5.0, 40], "lq_sweep_mss:LONG": [60, 6.0, 33],
                                           "lq_sweep_mss:LONG|RANGE": [40, 6.0, 24],
                                           "lq_sweep_mss:LONG|@AAAUSDT": [20, 8.0, 14]}}
    for name in m.V2_NAMES:
        for side in ("LONG", "SHORT"):
            ok = approve and name == "lq_sweep_mss" and side == "LONG"
            out["strategies"][f"{name}:{side}"] = {
                "selection": {"eligible": ok, "min_score": 55.0, "ev_min": 0.0, "dev": {"avg_r": 0.08}},
                "holdout": hold if ok else None, "holdout_all": {**hold, "avg_r": -0.1, "ci95": None},
                "halves": ({"avg_r": 0.1}, {"avg_r": 0.14}) if ok else None,
                "approved": ok, "fails": [] if ok else ["no score / EV threshold"]}
    return out


def test_write_v2_approvals_roundtrip(tmp_path):
    copy = tmp_path / "stp5m_v2copy.py"
    copy.write_text((ROOT / "stp5m.py").read_text(encoding="utf-8"), encoding="utf-8")
    assert m.write_v2_approvals(_v2_fake_result(True), copy) == 1
    spec = importlib.util.spec_from_file_location("stp5m_v2copy", copy)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["stp5m_v2copy"] = mod
    try:
        spec.loader.exec_module(mod)
    finally:
        sys.modules.pop("stp5m_v2copy", None)
    assert mod.V2_PERIOD == "2025-07-01 .. 2026-01-01"
    assert mod.V2_APPROVED["lq_sweep_mss:LONG"]["ev_min"] == 0.0
    # AAAUSDT: all -0.05 -> setup (6 - 1.5)/90 = 0.05 -> regime (6 + 1.5)/70 ~ 0.107 -> coin (8 + 3.21)/50 ~ 0.224
    assert mod.approval_for("lq_sweep_mss", 1, 0, 60.0, "AAAUSDT")[0]
    assert not mod.approval_for("lq_sweep_mss", 1, 0, 50.0, "AAAUSDT")[0]          # score below the minimum
    assert not mod.approval_for("lq_sweep_mss", -1, 0, 90.0, "AAAUSDT")[0]         # direction not approved
    bad = mod.Scorecard({"ALL": [100, -30.0, 30]})
    ok, why = mod.approval_for("lq_sweep_mss", 1, 0, 60.0, "ZZZUSDT", bad)
    assert not ok and "estimated EV" in why
    assert mod.V2_EVIDENCE["h15_prz:SHORT"]["approved"] is False
    # the old APPROVED block is untouched and a second write replaces the v2 block only
    assert m.write_v2_approvals(_v2_fake_result(False), copy) == 0
    src = copy.read_text(encoding="utf-8")
    assert len(re.findall(r"^# >>> v2 evidence", src, re.M)) == 1
    assert len(re.findall(r"^# <<< v2 evidence$", src, re.M)) == 1
    assert len(re.findall(r"^V2_SCORECARD: dict", src, re.M)) == 1
    assert len(re.findall(r"^APPROVALS_PERIOD = ", src, re.M)) == 1


# ----------------------------------------------------------------------------- research analysis
def _rec(name, d, t, r, score=60.0, sym="AAAUSDT", regime="RANGE"):
    return {"symbol": sym, "strategy": name, "dir": d, "t": t, "regime": regime, "score": score, "published": True,
            "publish_t": t, "filled": True, "fill_t": t, "final_state": "CLOSED", "reason": "TP1" if r > 0 else "stop loss",
            "exit_t": t + 600_000, "r": r, "tp_hits": int(r > 0), "fees_r": 0.05, "funding_r": 0.0,
            "tp1_net_r": 1.2, "mfe_r": 1.3 if r > 0 else 0.4, "mae_r": 0.3 if r > 0 else 1.0}


def test_analyze_v2_selection_and_gate():
    S = m.Settings()
    dev_start, wf_start, dev_end = m.parse_day("2026-03-01"), m.parse_day("2026-06-01"), m.parse_day("2026-12-01")
    hold_start, hold_end = m.parse_day("2025-07-01"), m.parse_day("2026-01-01")
    rng = np.random.default_rng(3)

    def stream(a, b, name, d, p_win, step=7 * 3_600_000):
        out = []
        for k, t in enumerate(range(a, b, step)):
            out.append(_rec(name, d, t, 1.2 if rng.random() < p_win else -1.0, sym=f"S{k % 5}USDT"))
        return out
    dev = stream(dev_start, dev_end, "lq_sweep_mss", 1, 0.62) + stream(dev_start, dev_end, "h15_prz", -1, 0.30)
    hold = stream(hold_start, hold_end, "lq_sweep_mss", 1, 0.62) + stream(hold_start, hold_end, "h15_prz", -1, 0.30)
    res = m.analyze_v2(dev, hold, S, dev_start, dev_end, wf_start, hold_start, hold_end)
    good, bad = res["strategies"]["lq_sweep_mss:LONG"], res["strategies"]["h15_prz:SHORT"]
    assert good["selection"]["eligible"] and good["approved"], good["fails"]
    assert not bad["selection"]["eligible"] and not bad["approved"]
    assert res["portfolio"]["approved"]["filled"] > 0
    assert len(res["tradeoff"]["holdout"]) == len(m.V2_SCORE_GRID) * len(m.V2_EV_GRID)
    assert res["scorecard"]["ALL"][0] == sum(1 for x in dev + hold if x["filled"])
    for k in ("tr_break_retest:LONG", "tr_break_retest:SHORT"):
        assert res["strategies"][k]["setups_dev"] == 0 and not res["strategies"][k]["approved"]
    # cost diagnostics: commissions added back = net + fees; nothing for an engine without trades
    dg = res["diagnostics"]["holdout"]
    hold_lq = [x for x in hold if x["strategy"] == "lq_sweep_mss"]
    assert dg["lq_sweep_mss"]["n"] == len(hold_lq)
    assert dg["lq_sweep_mss"]["pre_fee"] == pytest.approx(np.mean([x["r"] for x in hold_lq]) + 0.05)
    assert dg["lq_sweep_mss"]["mfe_tp1"] == pytest.approx(np.mean([x["r"] > 0 for x in hold_lq]))
    assert dg["tr_break_retest"] is None and dg["ALL"]["n"] == len(hold)


def test_ev_walk_forward_uses_only_the_past():
    a, wf, b = m.parse_day("2026-03-01"), m.parse_day("2026-05-01"), m.parse_day("2026-07-01")
    recs = [_rec("lq_sweep_mss", 1, t, 1.0) for t in range(a, b, DAY)]
    out = m.v2_ev_walk_forward(recs, a, wf, b)
    assert {x["t"] for x in out} == {x["t"] for x in recs if x["t"] >= wf}
    may = [x for x in out if x["t"] < m.parse_day("2026-06-01")]
    # in May the scorecard only knows March + April (61 trades, all +1R) -> shrunk estimate below 1
    est = (61 + 30 * ((61 + 30 * 1.0) / 91)) / 91
    assert all(x["ev"] == pytest.approx(est) for x in may)


# ----------------------------------------------------------------------------- message
def test_v2_signal_message_has_confluence_and_quality_lines():
    p = m._test_plan()
    p.setup.strategy = "lq_sweep_mss"
    p.setup.evidence = ["15m dip 0.40 ATR süpürüldü", "mikro BOS"]
    p.setup.meta = {"of": ["hacim anomalisi", "CVD uyumsuzluğu"], "of_max": 6}
    s = m.Signal(id="V2", plan=p, approved=True, shadow=False)
    sc = m.AdaptiveScorecard.from_snapshot({"ALL": [10, 1.0, 5], "lq_sweep_mss:LONG": [10, 1.0, 5]}, 0, 90.0, 30.0)
    g = m.QualityGate(m.QualitySettings(), sc)
    p.setup.meta["gate"] = m.gate_meta(g.evaluate("lq_sweep_mss", 1, "WEAK_UPTREND", "TESTUSDT", 0))
    txt = m.format_signal(s, {})
    assert "Konfluens" in txt and "Order flow teyidi: 2/6" in txt and "Kalite kontrol" in txt
    assert "Bu coinde (TESTUSDT): kayıt yok" in txt and "Tahmini beklenti" in txt
    assert txt.count("<b>") == txt.count("</b>") and len(txt) < 4096
    assert "Saklı dönem testi" in txt


def test_v2_names_registered_and_research_filter():
    assert all(n in m.DETECTORS and m.DETECTORS[n].v2 for n in m.V2_NAMES)
    assert not any(getattr(d, "v2", False) for k, d in m.DETECTORS.items() if k not in m.V2_NAMES)
    assert m.Settings().research.strategies == []
    assert math.isclose(sum(m.V2_WEIGHTS.values()), 1.0)


def test_v2_rejection_reason_names_the_holdout_result(monkeypatch):
    monkeypatch.setattr(m, "V2_APPROVED", {})
    monkeypatch.setattr(m, "V2_PERIOD", "2025-07-01 .. 2026-01-01")
    monkeypatch.setattr(m, "V2_EVIDENCE", {"lq_sweep_mss:SHORT": {"n": 256, "avg_r": -0.0214, "approved": False}})
    ok, why = m.approval_for("lq_sweep_mss", -1, 0, 90.0, "SOLUSDT")
    assert not ok and "holdout" in why and "n=256" in why and "-0.021R" in why
    ok, why = m.approval_for("h15_prz", 1, 0, 90.0, "SOLUSDT")
    assert not ok and why == "not approved (no out-of-sample evidence)"
