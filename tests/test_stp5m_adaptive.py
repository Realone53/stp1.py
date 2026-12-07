"""Adaptive quality gate: decayed scorecard, brake, walk-forward replay (causality), evidence block."""
from __future__ import annotations

import asyncio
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


# ----------------------------------------------------------------------------- live engine
sys.path.insert(0, str(ROOT / "tests"))
import test_stp5m as T  # noqa: E402


def _positive_scorecard(t: int) -> m.AdaptiveScorecard:
    snap = {"ALL": [200.0, 40.0, 120.0], "fake_test:LONG": [200.0, 40.0, 120.0]}
    return m.AdaptiveScorecard.from_snapshot(snap, t, 90.0, 30.0)


NEG_EVIDENCE = {"period": "2025-09-01 .. 2026-12-01", "positive": False, "signals_per_day": 3.6, "win": 0.26,
                "avg_r": -0.199, "ci": [-0.305, -0.099], "filled": 890, "fails": ["mean -0.199R <= 0"]}


def test_live_adaptive_policy_sends_gated_setup_and_learns(tmp_path, monkeypatch):
    """Default policy: a setup whose learned expectation clears the gate is sent with the DENEYSEL grade header,
    the quality lines and the policy's measured record; every closed shadow trade is learned."""
    start = 1_780_012_800_000
    hist_end = start + 3 * m.DAY
    btc = m.synthetic_1m(3.1, seed=41, start=start, price=60000.0)
    alt = m.synthetic_1m(3.1, seed=42, start=start, price=50.0)
    data = {"BTCUSDT": btc, T.T_TEST: alt}
    clock = {"t": hist_end + 1000}
    t_det = hist_end + 2 * m.MIN5
    monkeypatch.setattr(m, "DETECTORS", {"fake_test": T.FakeDetector(t_det)})
    monkeypatch.setattr(m, "APPROVED", {})
    monkeypatch.setattr(m, "ADAPTIVE_EVIDENCE", NEG_EVIDENCE)
    monkeypatch.setattr(m, "adaptive_scorecard_embedded", lambda Q: _positive_scorecard(hist_end))
    monkeypatch.setattr(m, "target_levels", lambda F, i, d, entry, hints, only_hints=False: list(hints))
    tg_http = T.FakeTelegramHTTP()

    async def go():
        hub = T.Hub()
        S = T._settings(tmp_path / "a.sqlite3")
        assert S.quality.policy == "adaptive"                 # the default
        rest = T.FakeRest(data, lambda: clock["t"])
        eng = m.LiveEngine(S, rest=rest, tg=m.Telegram(S.telegram, http=tg_http), connect=hub.connect,
                           clock=lambda: clock["t"])
        task = asyncio.create_task(eng.run())
        await T._until(lambda: hub.connects["market"] >= 1 and hub.connects["public"] >= 1)
        for sym in ("BTCUSDT", T.T_TEST):
            hub.push("public", f"{sym.lower()}@depth@500ms",
                     {"e": "depthUpdate", "s": sym, "E": 0, "U": 999, "u": 1001, "pu": 998, "b": [], "a": []})
        await T._until(lambda: all(eng.syms[s].book.synced for s in ("BTCUSDT", T.T_TEST)))
        k0 = int(np.searchsorted(btc.t, hist_end))
        for k in range(k0, k0 + 10):
            clock["t"] = int(btc.t[k]) + m.MIN1 + 1000
            for sym, b in (("BTCUSDT", btc), (T.T_TEST, alt)):
                row = {f: (float(getattr(b, f)[k]) if f != "t" else int(b.t[k])) for f in m.BAR_FIELDS}
                hub.push("market", f"{sym.lower()}@kline_1m", T._ws_kline(sym, row))
            await T._until(lambda: eng.syms["BTCUSDT"].last_1m_t == int(btc.t[k]))
        await T._until(lambda: any(not s.shadow for s in eng.active.values()) or
                       eng.store.db.execute("SELECT COUNT(*) FROM signals WHERE shadow=0").fetchone()[0] >= 1, timeout=20)
        real = eng.store.db.execute("SELECT id, approved FROM signals WHERE shadow=0").fetchall()
        shadow = eng.store.db.execute("SELECT COUNT(*) FROM signals WHERE shadow=1").fetchone()[0]
        # a closed shadow trade teaches the gate; a closed sent trade feeds the brake
        sig = next(s for s in eng.active.values() if s.shadow)
        n0, rec0 = eng.gate.learned, len(eng.gate.recent)
        sig.state, sig.fill_t, sig.exit_t, sig.close_reason = m.SState.CLOSED, clock["t"], clock["t"], "stop loss"
        eng.handle_events(sig, [m.Event(clock["t"], "state", "CLOSED", "stop loss", {})], None)
        learned = eng.gate.learned - n0
        rs = next((s for s in eng.active.values() if not s.shadow), None)
        if rs is not None:
            rs.publish_t = rs.publish_t or clock["t"]
            rs.state, rs.fill_t, rs.exit_t, rs.close_reason = m.SState.CLOSED, clock["t"], clock["t"], "stop loss"
            eng.handle_events(rs, [m.Event(clock["t"], "state", "CLOSED", "stop loss", {})], None)
        eng.request_stop()
        assert await task == 0
        eng.store.close()
        return real, shadow, learned, len(eng.gate.recent) - rec0, rs is not None

    real, shadow, learned, recent_added, had_real = asyncio.run(go())
    assert real and all(ap == 0 for _, ap in real) and shadow >= 1
    assert learned == 1
    assert had_real and recent_added == 1
    pubs = [x["text"] for x in tg_http.messages if "LIMIT giriş" in x["text"]]
    assert len(pubs) == 1
    txt = pubs[0]
    assert txt.startswith("🧪 <b>DENEYSEL · KALİTE A</b>") and "zarar ettirdi" in txt and "Kalite kontrol" in txt
    assert "Tahmini beklenti" in txt and "ONAYSIZ" not in txt.split("\n")[0]
    assert txt.count("<b>") == txt.count("</b>") and len(txt) < 4096


def test_select_real_policies():
    class P:
        def __init__(self, score):
            self.score = score
    good = (P(50), False, {"ok": True, "ev": 0.20})
    ok2 = (P(90), False, {"ok": True, "ev": 0.06})
    bad = (P(99), False, {"ok": False, "ev": -0.3})
    appr = (P(10), True, {"ok": False, "ev": -0.1})
    cands = [bad, ok2, good, appr]
    assert m.select_real(cands, "adaptive", False) == [appr, good, ok2]
    assert m.select_real(cands, "approved", False) == [appr]
    assert m.select_real(cands, "approved", True) == [bad, ok2, good, appr]
    assert m.select_real(cands, "all", False) == [bad, ok2, good, appr]


def test_signal_header_by_policy(monkeypatch):
    monkeypatch.setattr(m, "ADAPTIVE_EVIDENCE", NEG_EVIDENCE)
    p = m._test_plan()
    sc = _positive_scorecard(0)
    g = m.QualityGate(m.QualitySettings(), sc)
    p.setup.meta["gate"] = m.gate_meta(g.evaluate("fake_test", 1, "RANGE", "TESTUSDT", 0))
    txt = m.format_signal(m.Signal(id="A", plan=p, approved=False, shadow=False), {})
    assert txt.startswith("🧪 <b>DENEYSEL · KALİTE A</b>") and "3.6 sinyal/gün" in txt and "-0.20R/işlem" in txt
    assert "Bu kurulum: ≈200 işlem" in txt and "Bu coinde (TESTUSDT): kayıt yok" in txt
    p.setup.meta["gate"]["ok"] = False
    txt = m.format_signal(m.Signal(id="B", plan=p, approved=False, shadow=False), {})
    assert txt.startswith("⚠️ <b>ONAYSIZ STRATEJİ</b>")
    txt = m.format_signal(m.Signal(id="C", plan=p, approved=True, shadow=False), {})
    head = txt.split("\n")[0]
    assert "ONAYSIZ" not in head and "DENEYSEL" not in head and head.startswith("<b>TESTUSDT</b>")
    monkeypatch.setattr(m, "ADAPTIVE_EVIDENCE", {**NEG_EVIDENCE, "positive": True, "avg_r": 0.12, "ci": [0.02, 0.2]})
    p.setup.meta["gate"]["ok"] = True
    txt = m.format_signal(m.Signal(id="D", plan=p, approved=False, shadow=False), {})
    assert txt.startswith("✅ <b>KALİTE A</b>") and "zarar" not in txt.split("\n")[1]


def test_startup_message_adaptive(monkeypatch):
    monkeypatch.setattr(m, "ADAPTIVE_EVIDENCE", NEG_EVIDENCE)
    msg = m.startup_message(20, 0, True, "adaptive", (0.10, 1, -0.2))
    assert "öğrenen kalite kapısı" in msg and "+0.10R" in msg and "fren seviyesi 1" in msg and "DENEYSEL" in msg
    assert "hepsi" in m.startup_message(20, 0, False, "all")


def test_daily_report_text_and_once_per_day(tmp_path):
    day0 = m.parse_day("2026-12-08")
    y = day0 - DAY
    rows = [
        {"id": "a", "symbol": "X", "strategy": "s", "dir": 1, "shadow": 0, "state": "CLOSED", "publish_t": y + 1,
         "fill_t": y + 2, "exit_t": y + 3, "r": 1.5},
        {"id": "b", "symbol": "X", "strategy": "s", "dir": 1, "shadow": 0, "state": "CLOSED", "publish_t": y + 5,
         "fill_t": y + 6, "exit_t": y + 7, "r": -1.0},
        {"id": "c", "symbol": "X", "strategy": "s", "dir": 1, "shadow": 0, "state": "CANCELLED", "publish_t": y + 9,
         "fill_t": None, "exit_t": y + 10, "r": None},
        {"id": "d", "symbol": "Y", "strategy": "s", "dir": -1, "shadow": 1, "state": "CLOSED", "publish_t": y + 1,
         "fill_t": y + 2, "exit_t": y + 3, "r": -0.5},
    ]
    g = m.QualityGate(m.QualitySettings())
    txt = m.daily_report_text(rows, day0, g)
    assert "2026-12-07" in txt and "Dün gönderilen: 3 sinyal · 2 doldu" in txt
    assert "2 kapanan · kazanma %50 · ort. +0.25R · toplam +0.5R" in txt
    assert "gölge): 1 kapanan" in txt and "fren yok" in txt and txt.count("<b>") == txt.count("</b>")

    class TG:
        def __init__(self):
            self.sent = []

        def send(self, text):
            self.sent.append(text)
            f = asyncio.get_running_loop().create_future()
            f.set_result(7)
            return f

    async def go():
        S = m.Settings()
        st = m.Storage(str(tmp_path / "d.sqlite3"))
        eng = m.LiveEngine.__new__(m.LiveEngine)
        eng.S, eng.store, eng.tg, eng.gate, eng.tasks = S, st, TG(), g, set()
        eng.clock = lambda: day0 + 2 * m.MIN1                         # before 00:05 UTC: nothing yet
        eng.daily_report_tick()
        assert eng.tg.sent == []
        eng.clock = lambda: day0 + 6 * m.MIN1
        eng.daily_report_tick()
        eng.daily_report_tick()                                       # same day again: not resent
        await asyncio.sleep(0.05)
        n = len(eng.tg.sent)
        status = st.sent_status(f"daily:{m.utc(day0, '%Y-%m-%d')}")
        st.close()
        return n, status
    n, status = asyncio.run(go())
    assert n == 1 and status == "sent"


def test_load_gate_from_sqlite(tmp_path, monkeypatch):
    monkeypatch.setattr(m, "ADAPTIVE_ASOF", m.parse_day("2026-12-01"))
    monkeypatch.setattr(m, "adaptive_scorecard_embedded", lambda Q: m.AdaptiveScorecard(Q.half_life_days, Q.shrink_k))
    S = m.Settings()
    S.engine.db_path = str(tmp_path / "l.sqlite3")
    st = m.Storage(S.engine.db_path)
    p = m._test_plan()
    asof, hr = m.parse_day("2026-12-01"), m.HOUR
    base = asof - DAY
    rows = [(1, 1.0, asof - hr), (1, -1.0, asof + hr), (1, 0.5, asof + 2 * hr), (0, -1.0, asof - 2 * hr), (0, 0.7, asof + 3 * hr)]
    for k, (shadow, r, ex) in enumerate(rows):
        s = m.Signal(id=f"S{k}", plan=p, approved=False, shadow=bool(shadow))
        s.state, s.publish_t, s.fill_t, s.exit_t = m.SState.CLOSED, base, base, ex
        s.pnl = r * p.risk_net
        st.save_signal(s)
    st.close()
    eng = m.LiveEngine.__new__(m.LiveEngine)
    eng.S, eng.store = S, m.Storage(S.engine.db_path)
    g = eng.load_gate()
    eng.store.close()
    # shadow trades closed after ADAPTIVE_ASOF are learned, the one before it is already in the research scorecard
    assert g.learned == 2
    assert list(g.recent) == [pytest.approx(-1.0, abs=0.01), pytest.approx(0.7, abs=0.01)]
