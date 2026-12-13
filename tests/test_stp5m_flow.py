"""Flow engine: the live code gives the same numbers as the research code (features, model inputs, predictions,
threshold, trade arithmetic), messages, defaults, and a live end-to-end run with a restart in the middle of a
trade. No network: Binance and Telegram are local fakes."""
from __future__ import annotations

import asyncio
import dataclasses
import json
import math
import sys
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tools" / "flow_research"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import stp5m as m  # noqa: E402
import test_stp5m as T  # noqa: E402

panel = pytest.importorskip("panel")
flowlab = pytest.importorskip("flowlab")
sim = pytest.importorskip("sim")

START = 1_780_012_800_000


def _same(a: np.ndarray, b: np.ndarray, tol: float = 1e-9) -> bool:
    a, b = np.asarray(a, float), np.asarray(b, float)
    if a.shape != b.shape or not np.array_equal(np.isfinite(a), np.isfinite(b)):
        return False
    f = np.isfinite(a)
    return bool(np.all(np.abs(a[f] - b[f]) <= tol * np.maximum(1.0, np.abs(b[f]))))


def _bars_with_gaps(days: float, seed: int, price: float) -> m.Bars:
    b = m.synthetic_1m(days, seed=seed, start=START, price=price)
    keep = np.ones(len(b), bool)
    keep[[700, 701, 2500, 4000]] = False                       # missing minutes -> incomplete 5m buckets
    return m.Bars(m.MIN1, {f: getattr(b, f)[keep] for f in m.BAR_FIELDS})


def _metrics(a: int, e: int, seed: int) -> np.ndarray:
    """rows: stamp, OI, OI value, top acc, top pos, global acc, taker (synthetic, OFFLINE TEST ONLY)."""
    rng = np.random.default_rng(seed)
    t = np.arange(a, e, m.MIN5, dtype=np.int64)
    k = t.size
    oi = 1e6 * np.exp(np.cumsum(rng.normal(0, 0.002, k)))
    rows = np.column_stack([t, oi, oi * 50, np.exp(rng.normal(0.1, 0.05, k)), np.exp(rng.normal(0.2, 0.08, k)),
                            np.exp(rng.normal(0.05, 0.06, k)), np.exp(rng.normal(0, 0.3, k))])
    rows = np.delete(rows, [100, 101, 500], axis=0)             # missing rows stay missing
    return rows


def _depth(a: int, e: int, seed: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    rng = np.random.default_rng(seed)
    t = np.arange(a, e, 30_000, dtype=np.int64)
    return t, np.full(t.size, np.nan), np.clip(rng.normal(0, 0.1, t.size), -1, 1)


def _funding(a: int, e: int) -> tuple[np.ndarray, np.ndarray]:
    t = np.arange(a - a % (8 * m.HOUR), e, 8 * m.HOUR, dtype=np.int64)
    return t, 1e-4 * np.sin(np.arange(t.size))


# ----------------------------------------------------------------------------- research parity
def test_features_equal_the_research_panel(monkeypatch):
    monkeypatch.setenv("METRICS_DELAY_MIN", "10")               # research: known = create_time + 5 + 10 min
    a, e = START, START + 5 * m.DAY
    alt = _bars_with_gaps(5, 11, 3.0).aggregate(m.MIN5)
    btc = m.synthetic_1m(5, seed=12, start=START, price=60000.0).aggregate(m.MIN5)
    g_r, g_l = panel.regular_5m(alt, a, e), m.flow_grid(alt, a, e)
    for k in g_r:
        assert _same(g_r[k], g_l[k], 0), k
    assert np.isnan(g_l["c"]).sum() >= 2                         # the gaps really are there
    met = _metrics(a - m.DAY, e, 3)
    dep, fu = _depth(a, e, 4), _funding(a - m.DAY, e)
    t_close = g_r["t"] + m.MIN5
    F_r = panel.base_features(g_r)
    met_r = met.copy()
    met_r[:, 0] += m.MIN5                                        # the panel stores create_time + 5 min
    F_r.update(panel.ext_features(t_close, met_r, dep, fu))
    bg = panel.regular_5m(btc, a, e)
    # the research panel's BTC block (panel.build), verbatim
    bl = np.log(bg["c"])
    al_ = np.log(g_r["c"])
    br1, ar1 = bl - panel.lag(bl, 1), al_ - panel.lag(al_, 1)
    cov = panel.roll_mean_prior(br1 * ar1, 864) - panel.roll_mean_prior(br1, 864) * panel.roll_mean_prior(ar1, 864)
    var = panel.roll_mean_prior(br1 * br1, 864) - panel.roll_mean_prior(br1, 864) ** 2
    beta = cov / var
    F_r["beta"] = beta
    for k in (1, 3, 12):
        br = bl - panel.lag(bl, k)
        F_r[f"btc_r{k}"] = br / (F_r["atr"] * math.sqrt(k))
        F_r[f"resid{k}"] = (F_r[f"r{k}"] - beta * br) / (F_r["atr"] * math.sqrt(k))
    bd = 2 * bg["tbq"] - bg["qv"]
    F_r["btc_dl3"] = panel.roll_sum(bd, 3) / panel.roll_sum(bg["qv"], 3)

    F_l = m.flow_features(g_l, met, dep, fu, m.flow_grid(btc, a, e), delay_ms=15 * m.MIN1)
    for k, v in F_r.items():
        assert k in F_l, k
        assert _same(F_l[k], v), k
    # every model input is produced and most of them are finite once warmed up
    X = m.flow_design(F_l, m.FLOW_MODEL["names"])
    assert X.shape == (g_l["t"].size, len(m.FLOW_MODEL["names"]))
    assert np.isfinite(X[-1]).mean() > 0.9
    # the live tail window (FLOW_HIST_BARS) gives the same last row as the full history
    t5 = int(g_l["t"][-1]) + m.MIN5
    row = m.flow_live_row(alt, met, dep, fu, btc, t5, 15 * m.MIN1)
    assert row is not None and _same(row["x"], X[-1], 1e-7)


def test_a_gap_or_zero_open_interest_does_not_break_later_rows(monkeypatch):
    """The 2026-12-07 bug: log(0) = -inf entered the cumulative sums and broke every later rolling value
    (volz3 after a >= 15 min data gap, doiz3/doiz12 after an open interest of 0)."""
    monkeypatch.setenv("METRICS_DELAY_MIN", "10")
    a, e = START, START + 5 * m.DAY
    b = m.synthetic_1m(5, seed=31, start=START, price=2.0)
    keep = np.ones(len(b), bool)
    keep[2000:2020] = False                                     # 20 minutes without any trade data
    alt = m.Bars(m.MIN1, {f: getattr(b, f)[keep] for f in m.BAR_FIELDS}).aggregate(m.MIN5)
    met = _metrics(a - m.DAY, e, 7)
    met[400, 1] = 0.0                                           # an open interest of 0 in the statistics
    g = m.flow_grid(alt, a, e)
    F = m.flow_features(g, met, None, None, None, delay_ms=15 * m.MIN1)
    tail = slice(-200, None)
    for k in ("volz3", "doiz3", "doiz12", "volz", "cvdz12"):
        assert np.isfinite(F[k][tail]).all(), k
    met_r = met.copy()
    met_r[:, 0] += m.MIN5
    F_r = panel.base_features(panel.regular_5m(alt, a, e))
    F_r.update(panel.ext_features(g["t"] + m.MIN5, met_r, None, None))
    for k in ("volz3", "doiz3", "doiz12"):
        assert _same(F[k], F_r[k]), k


def test_design_and_prediction_equal_the_research_model():
    rng = np.random.default_rng(5)
    n = 500
    keys = ["atr", "rn1", "rn3", "rn12", "rn48", "dl1", "dl3", "dl12", "cvdz12", "volz", "volz3", "atsz", "vwapd",
            "rpos", "absorb", "uwick", "lwick", "btc_r1", "btc_r3", "btc_r12", "resid1", "resid3", "resid12",
            "btc_dl3", "beta", "dimb", "dimb_m12", "dimb_d12", "doiz3", "doiz12", "topacc_z", "toppos_z", "glacc_z",
            "topacc_d12", "toppos_d12", "glacc_d12", "smart", "fund"]
    D = {k: rng.normal(0, 1.5, n) for k in keys}
    D["atr"] = np.abs(D["atr"]) * 0.004 + 0.001
    D["fund"] = D["fund"] * 1e-4
    D["dimb"][::7] = np.nan
    D["toppos_z"][::11] = np.nan
    names = m.FLOW_MODEL["names"]
    X_r = flowlab.design(D, names)
    X_l = m.flow_design(D, names)
    assert _same(X_l, X_r, 0)
    model = json.load(open(ROOT / "reports" / "flow_research" / "model_dev.json"))
    mm = {k: np.array(model[k]) for k in ("lo", "hi", "mu", "sd", "w")}
    mm["b"] = model["b"]
    assert _same(m.flow_predict(X_l), flowlab.predict(mm, X_r), 1e-12)
    for k in ("lo", "hi", "mu", "sd", "w"):                       # the embedded model IS the pre-registered one
        assert np.allclose(m.FLOW_MODEL[k], model[k], rtol=0, atol=0)
    assert m.FLOW_MODEL["names"] == model["names"] and m.FLOW_MODEL["b"] == model["b"]
    # the start threshold reproduces the research value for the pre-registered rate
    assert m.flow_thr0(120) == pytest.approx(model["thr0"], abs=2e-3)
    assert m.flow_thr0(160) < m.flow_thr0(120)


def test_threshold_rule_equals_the_research_rule():
    rng = np.random.default_rng(9)
    day0 = START + 10 * m.DAY
    preds = []
    for dd in range(1, 8):
        for j in range(3000):
            preds.append((day0 - dd * m.DAY + j * 20_000, abs(float(rng.normal(0, 0.08)))))
    ap = np.array([x for _, x in preds])
    q = 1 - 160 * 7 / len(preds)
    thr, n, nd = m.flow_threshold_from(preds, 160, 0.5)
    assert (n, nd) == (len(preds), 7) and thr == pytest.approx(float(np.quantile(ap, q)), rel=1e-12)
    # too little history: the start value
    assert m.flow_threshold_from(preds[:900], 160, 0.5)[0] == 0.5
    assert m.flow_threshold_from([(day0 - m.DAY + j, 0.1) for j in range(2000)], 160, 0.5)[0] == 0.5


@pytest.mark.parametrize("target_x", [1.5, 0.5])   # 1.5 the default, 0.5 a closer target users may set in the config
@pytest.mark.parametrize("seed", [1, 2, 3, 4])
def test_trade_tracker_equals_the_research_simulator(seed, target_x):
    rng = np.random.default_rng(seed)
    n = 400
    t = START + np.arange(n, dtype=np.int64) * m.MIN1
    c = 50 * np.exp(np.cumsum(rng.normal(0, 0.004, n)))
    o = np.concatenate([[c[0]], c[:-1]]) * (1 + rng.normal(0, 0.0005, n))
    h = np.maximum(o, c) * (1 + np.abs(rng.normal(0, 0.002, n)))
    l = np.minimum(o, c) * (1 - np.abs(rng.normal(0, 0.002, n)))
    fmap = [(int(t[0] + 37 * m.MIN1), 3e-4), (int(t[0] + 250 * m.MIN1), -2e-4)]
    S = m.Settings()
    FS, C = dataclasses.replace(S.flow, target_x=target_x), S.costs

    def fund(sym, a, b):
        return [(ft, r) for ft, r in fmap if a < ft <= b]
    checked = 0
    for k0 in range(5, n - FS.hold_bars * 5 - 1, 7):
        for d in (1, -1):
            atr = float(rng.uniform(0.002, 0.01))
            ref = sim.sim_one(o, h, l, c, t, k0, d, o[k0], FS.stop_atr * atr * o[k0], FS.target_x,
                              FS.hold_bars * 5, fmap)
            tr = m.FlowTrade(id="x", symbol="X", d=d, t=int(t[k0]), atr=atr, ref=float(c[k0 - 1]), pred=0.3 * d, thr=0.2)
            for k in range(k0, n):
                if m.flow_on_bar(tr, int(t[k]), float(o[k]), float(h[k]), float(l[k]), float(c[k]), C, FS, fund):
                    break
            assert tr.state == "CLOSED"
            why = {"stop": "stop", "hedef": "target", "süre doldu": "time"}[tr.reason]
            mins = (tr.exit_t - tr.entry_t) // m.MIN1
            assert (why, mins) == (ref[2], ref[3])
            assert tr.bps == pytest.approx(ref[0], abs=1e-9) and tr.r == pytest.approx(ref[1], abs=1e-12)
            assert tr.mfe == pytest.approx(ref[4], abs=1e-12) and tr.mae == pytest.approx(ref[5], abs=1e-12)
            checked += 1
    assert checked > 50


def test_missing_entry_minute_cancels():
    S = m.Settings()
    tr = m.FlowTrade(id="x", symbol="X", d=1, t=START, atr=0.005, ref=10.0, pred=0.3, thr=0.2)
    assert m.flow_on_bar(tr, START + m.MIN1, 10, 10.1, 9.9, 10, S.costs, S.flow) is True
    assert tr.state == "CANCELLED" and tr.r is None


# ----------------------------------------------------------------------------- defaults and messages
def test_defaults_publish_flow_and_shadow_the_detectors():
    S = m.Settings()
    assert S.quality.policy == "shadow" and m.select_real([("p", True, {"ok": True, "ev": 1.0})], "shadow", True) == []
    assert S.flow.enabled and S.flow.publish and S.flow.per_day_raw == 160 and S.flow.metrics_delay_min == 15
    assert (S.flow.stop_atr, S.flow.target_x, S.flow.hold_bars, S.flow.atr_min_bps) == (3.0, 1.5, 24, 40.0)
    assert m.FLOW_EVIDENCE["positive"] is False and m.FLOW_EVIDENCE["live_rate"]["avg_r"] < 0
    s = m.startup_message(20, 0, False, "shadow") + m.flow_startup_text(S.flow, 0.17, "araştırma başlangıç eşiği")
    assert "gölge" in s and "AKIŞ" in s and "DENEYSEL" in s and "-0.022R" in s


def test_flow_messages():
    S = m.Settings()
    tr = m.FlowTrade(id="FL-X", symbol="SOLUSDT", d=-1, t=START, atr=0.006, ref=142.31, pred=-0.31, thr=0.17, tick=0.01,
                     seq=7, drivers=[{"name": "dl3", "label": "Taker alış-satış farkı (15 dk)", "text": "%-21", "c": -0.05}],
                     levels={"hh": 145.0, "ll": 139.5, "vwap": 141.2}, spread_bps=1.2)
    txt = m.format_flow_signal(tr, S.flow)
    assert "DENEYSEL · AKIŞ" in txt and "SOLUSDT SHORT" in txt and "#7" in txt and "piyasa" in txt
    assert "Stop: <code>144.87</code>" in txt and "Hedef: <code>138.47</code>" in txt     # 3 ATR, 1.5 x stop
    assert "Taker alış-satış farkı" in txt and "24s tepe" in txt and "kâr kanıtı yok" in txt and "emir göndermez" in txt
    tr.state, tr.reason, tr.r, tr.bps, tr.entry_ref, tr.exit_price = "CLOSED", "stop", -1.05, -190.0, 142.3, 144.9
    out = m.format_flow_close(tr)
    assert "❌" in out and "kapandı (stop)" in out and "-1.05R" in out
    x = np.zeros(len(m.FLOW_MODEL["names"]))
    x[m.FLOW_MODEL["names"].index("dl3")] = -0.4
    ex = m.flow_explain(x, -0.3)
    assert len(ex) <= 4 and all(np.sign(d["c"]) == -1 for d in ex)


def test_daily_report_has_a_flow_section():
    day0 = START + 5 * m.DAY
    rows = [{"t": day0 - 3 * m.HOUR, "state": "CLOSED", "r": 0.8, "exit_t": day0 - 2 * m.HOUR},
            {"t": day0 - 2 * m.HOUR, "state": "CLOSED", "r": -1.0, "exit_t": day0 - m.HOUR},
            {"t": day0 - 40 * m.HOUR, "state": "CLOSED", "r": 0.2, "exit_t": day0 - 39 * m.HOUR}]
    gate = m.QualityGate(m.Settings().quality, m.AdaptiveScorecard(90.0, 30.0))
    txt = m.daily_report_text([], day0, gate, rows)
    assert "Akış motoru</b> dün: 2 sinyal · 2 kapanan" in txt and "son 30 gün: 3 sinyal · 3 kapanan" in txt
    assert "-0.10R" in txt


# ----------------------------------------------------------------------------- live end-to-end
class FlowRest(T.FakeRest):
    """FakeRest + 5m OI / long-short statistics (synthetic, OFFLINE TEST ONLY)."""

    def __init__(self, data, now):
        super().__init__(data, now)
        self.met = {s: _metrics(START, START + 10 * m.DAY, 21 + i) for i, s in enumerate(sorted(data))}

    async def futures_data(self, path, symbol, limit=30, end=None):
        self.calls["futures_data"] += 1
        rows = self.met[symbol]
        hi = min(end if end is not None else 1 << 62, self.now() - m.MIN5)
        rows = rows[rows[:, 0] <= hi][-limit:]
        col = {"openInterestHist": None, "topLongShortAccountRatio": 3, "topLongShortPositionRatio": 4,
               "globalLongShortAccountRatio": 5}[path]
        if col is None:
            return [{"symbol": symbol, "sumOpenInterest": str(r[1]), "sumOpenInterestValue": str(r[2]),
                     "timestamp": int(r[0])} for r in rows]
        return [{"symbol": symbol, "longShortRatio": str(r[col]), "timestamp": int(r[0])} for r in rows]


def _flow_settings(db: Path) -> m.Settings:
    S = T._settings(db)
    S.quality.policy = "shadow"
    S.flow.enabled = True
    S.flow.atr_min_bps = 0.0
    S.engine.history_5m = 1400
    return S


def test_live_flow_signal_publish_restart_and_close(tmp_path, monkeypatch):
    hist_end = START + 4 * m.DAY
    btc = m.synthetic_1m(4.2, seed=61, start=START, price=60000.0)
    alt = m.synthetic_1m(4.2, seed=62, start=START, price=50.0)
    cut = hist_end + 10 * m.MIN5
    data = {"BTCUSDT": btc.slice(0, int(np.searchsorted(btc.t, cut))),
            T.T_TEST: alt.slice(0, int(np.searchsorted(alt.t, cut)))}
    clock = {"t": hist_end + 1000}
    monkeypatch.setattr(m, "DETECTORS", {})
    monkeypatch.setattr(m, "flow_thr0", lambda per_day, model=None: 0.0)   # every eligible bar passes (test only)
    tg_http = T.FakeTelegramHTTP()
    db = tmp_path / "flow.sqlite3"

    async def phase_a():
        hub = T.Hub()
        S = _flow_settings(db)
        rest = FlowRest(data, lambda: clock["t"])
        eng = m.LiveEngine(S, rest=rest, tg=m.Telegram(S.telegram, http=tg_http), connect=hub.connect,
                           clock=lambda: clock["t"])
        task = asyncio.create_task(eng.run())
        await T._until(lambda: hub.connects["market"] >= 1 and hub.connects["public"] >= 1)
        assert len(eng.syms[T.T_TEST].met) >= 864                # 3 days of 5m statistics loaded at start
        for sym in ("BTCUSDT", T.T_TEST):
            hub.push("public", f"{sym.lower()}@depth@500ms",
                     {"e": "depthUpdate", "s": sym, "E": 0, "U": 999, "u": 1001, "pu": 998, "b": [], "a": []})
        await T._until(lambda: all(eng.syms[s].book.synced for s in ("BTCUSDT", T.T_TEST)))
        eng.sample_depth()
        k0 = int(np.searchsorted(btc.t, hist_end))
        for k in range(k0, k0 + 10):
            clock["t"] = int(btc.t[k]) + m.MIN1 + 1000
            for sym, b in (("BTCUSDT", btc), (T.T_TEST, alt)):
                row = {f: (float(getattr(b, f)[k]) if f != "t" else int(b.t[k])) for f in m.BAR_FIELDS}
                hub.push("market", f"{sym.lower()}@kline_1m", T._ws_kline(sym, row))
            await T._until(lambda: eng.syms[T.T_TEST].last_1m_t == int(alt.t[k]))
        await T._until(lambda: any(x.symbol == T.T_TEST for x in eng.flow_open.values()), timeout=30)
        tr = next(x for x in eng.flow_open.values() if x.symbol == T.T_TEST)
        assert tr.t == hist_end + m.MIN5 and tr.thr == 0.0 and tr.drivers
        await T._until(lambda: tr.entry is not None)
        assert tr.entry_t == tr.t and tr.entry_ref == pytest.approx(float(alt.o[k0 + 5]))
        await T._until(lambda: sum("DENEYSEL · AKIŞ" in x["text"] for x in tg_http.messages) >= 2)
        # the next 5m close: one open signal per coin (the flow worker may still be on that close here)
        await T._until(lambda: eng.stats["flow_blocked"] >= 1, timeout=10)
        # 2 coins x 2 closes recorded for the threshold
        await T._until(lambda: len(eng.store.flow_preds(0, 1 << 62)) >= 4, timeout=10)
        eng.request_stop()
        assert await task == 0
        eng.store.close()
        return tr.id, tr.d, tr.stop

    sid, d, stop = asyncio.run(phase_a())
    pubs = [x for x in tg_http.messages if "DENEYSEL · AKIŞ" in x["text"]]
    my_pub = next(x for x in pubs if T.T_TEST in x["text"])
    # while the engine is down the price runs through the stop
    t_x = cut
    crash = T._bar(t_x, stop, stop * (1.01 if d < 0 else 1.0), stop * (0.99 if d > 0 else 1.0), stop)
    data[T.T_TEST] = T._append(data[T.T_TEST], crash)
    data["BTCUSDT"] = T._append(data["BTCUSDT"], T._bar(t_x, 60000.0, 60001.0, 59999.0, 60000.0))
    clock["t"] = t_x + m.MIN1 + 1000

    async def phase_b():
        hub = T.Hub()
        S = _flow_settings(db)
        rest = FlowRest(data, lambda: clock["t"])
        eng = m.LiveEngine(S, rest=rest, tg=m.Telegram(S.telegram, http=tg_http), connect=hub.connect,
                           clock=lambda: clock["t"])
        task = asyncio.create_task(eng.run())
        await T._until(lambda: eng.store.db.execute("SELECT state FROM flow_signals WHERE id=?", (sid,)).fetchone()[0]
                       == "CLOSED", timeout=20)
        await T._until(lambda: any("kapandı (stop)" in x["text"] for x in tg_http.messages), timeout=10)
        eng.request_stop()
        assert await task == 0
        row = eng.store.db.execute("SELECT state, r, reason FROM flow_signals WHERE id=?", (sid,)).fetchone()
        eng.store.close()
        return row

    state, r, reason = asyncio.run(phase_b())
    assert state == "CLOSED" and reason == "stop" and -1.2 < r < -1.0
    texts = [x["text"] for x in tg_http.messages]
    assert sum(T.T_TEST in t and "DENEYSEL · AKIŞ" in t for t in texts) == 1, "publication was sent again"
    close = [x for x in tg_http.messages if "kapandı (stop)" in x["text"] and T.T_TEST in x["text"]]
    assert len(close) == 1 and close[0].get("reply_to_message_id") == 100 + tg_http.messages.index(my_pub) + 1


def test_example_config_loads_and_keeps_credentials_out(monkeypatch):
    """stp5m_config.example.json (the file sent to the user as stp5m_config.json) loads with the real loader,
    holds no credential and selects the flow engine with the detectors in shadow."""
    for names in m._SECRET_ENV.values():
        for n in names:
            monkeypatch.delenv(n, raising=False)
    p = ROOT / "stp5m_config.example.json"
    raw = json.loads(p.read_text(encoding="utf-8"))
    assert "bot_token" not in raw.get("telegram", {}) and "chat_id" not in raw.get("telegram", {})
    assert "api_key" not in raw.get("binance", {})
    S = m.load_settings(p, dotenv=None, secrets=None)
    assert S.quality.policy == "shadow" and S.flow.enabled and S.flow.publish and S.flow.per_day_raw == 160
    assert S.universe.top_n == 20                                 # the research universe was the daily top 20
    assert S.telegram.bot_token == "" and S.telegram.chat_id == ""


def test_btc_arriving_last_does_not_stall_the_round(tmp_path, monkeypatch):
    """Live: when BTC's 1m kline arrives AFTER the other coins' (common on a real stream), both the flow engine and
    the detector analysis finish the 5m round within seconds. The old single worker blocked up to 20 s per coin
    queued ahead of BTC."""
    import time as _time
    hist_end = START + 4 * m.DAY
    btc = m.synthetic_1m(4.1, seed=71, start=START, price=60000.0)
    alt = m.synthetic_1m(4.1, seed=72, start=START, price=50.0)
    data = {"BTCUSDT": btc.slice(0, int(np.searchsorted(btc.t, hist_end + 10 * m.MIN5))),
            T.T_TEST: alt.slice(0, int(np.searchsorted(alt.t, hist_end + 10 * m.MIN5)))}
    clock = {"t": hist_end + 1000}
    monkeypatch.setattr(m, "DETECTORS", {})
    tg_http = T.FakeTelegramHTTP()

    async def main():
        hub = T.Hub()
        S = _flow_settings(tmp_path / "late.sqlite3")
        eng = m.LiveEngine(S, rest=FlowRest(data, lambda: clock["t"]), tg=m.Telegram(S.telegram, http=tg_http),
                           connect=hub.connect, clock=lambda: clock["t"])
        task = asyncio.create_task(eng.run())
        await T._until(lambda: hub.connects["market"] >= 1 and hub.connects["public"] >= 1)
        for sym in ("BTCUSDT", T.T_TEST):
            hub.push("public", f"{sym.lower()}@depth@500ms",
                     {"e": "depthUpdate", "s": sym, "E": 0, "U": 999, "u": 1001, "pu": 998, "b": [], "a": []})
        await T._until(lambda: all(eng.syms[s].book.synced for s in ("BTCUSDT", T.T_TEST)))
        k0 = int(np.searchsorted(btc.t, hist_end))
        took = []
        for k in range(k0, k0 + 10):
            clock["t"] = int(btc.t[k]) + m.MIN1 + 1000
            for sym, b in ((T.T_TEST, alt), ("BTCUSDT", btc)):          # BTC last
                row = {f: (float(getattr(b, f)[k]) if f != "t" else int(b.t[k])) for f in m.BAR_FIELDS}
                hub.push("market", f"{sym.lower()}@kline_1m", T._ws_kline(sym, row))
            if (int(alt.t[k]) + m.MIN1) % m.MIN5 == 0:
                t5 = int(alt.t[k]) + m.MIN1
                t0 = _time.monotonic()
                await T._until(lambda: eng.syms[T.T_TEST].last_analyzed == t5 and
                               len(eng.store.flow_preds(t5 - m.MIN5, t5)) == 2, timeout=15)
                took.append(_time.monotonic() - t0)
            else:
                await T._until(lambda: eng.syms[T.T_TEST].last_1m_t == int(alt.t[k]))
        eng.request_stop()
        assert await task == 0
        eng.store.close()
        return took

    took = asyncio.run(main())
    assert len(took) == 2 and max(took) < 5.0, took


def test_report_command_shows_the_flow_signals(tmp_path, capsys):
    """`python stp5m.py report` lists the flow engine's live results (it showed only the pattern detectors before)."""
    db = tmp_path / "rep.sqlite3"
    st = m.Storage(str(db))
    day0 = START + 3 * m.DAY
    rs = [0.9, -1.05, 0.2, -0.3, 1.4, -1.05, 0.1, 0.05, -0.2, 0.6, -1.05, 0.3]
    for i, r in enumerate(rs):
        t = day0 + i * 2 * m.HOUR
        tr = m.FlowTrade(id=f"FL-X{i}", symbol=f"C{i}USDT", d=1 if i % 3 else -1, t=t, atr=0.005, ref=1.0, pred=0.2,
                         thr=0.17)
        tr.state, tr.r, tr.reason, tr.entry_t, tr.exit_t = "CLOSED", r, ("stop" if r < -1 else "süre doldu"), t, t + m.HOUR
        st.save_flow(tr)
    st.save_flow(m.FlowTrade(id="FL-OPEN", symbol="OPENUSDT", d=-1, t=day0 + 30 * m.HOUR, atr=0.005, ref=1.0,
                             pred=-0.2, thr=0.17))
    st.close()
    assert m.main(["report", "--db", str(db)]) == 0
    out = capsys.readouterr().out
    assert "AKIŞ motoru (Telegram'a giden sinyaller): 13 sinyal · 12 kapanan · 1 açık · 0 iptal" in out
    assert f"ort. {np.mean(rs):+.3f}R" in out and f"toplam {np.sum(rs):+.1f}R" in out
    assert "LONG" in out and "SHORT" in out and "stop 3" in out and "süre doldu 9" in out
    assert "saklı test beklentisi" in out and "Formasyon dedektörleri" in out


def test_evidence_follows_the_configured_exit():
    """A user who sets target_x 0.5 sees the holdout result of that exit, not the default's; an untested exit says so."""
    S = m.Settings()
    E, note = m.flow_evidence_for(S.flow)
    assert note == "" and E is m.FLOW_EVIDENCE["live_rate"]
    near = dataclasses.replace(S.flow, target_x=0.5)
    E, note = m.flow_evidence_for(near)
    assert E is m.FLOW_EVIDENCE["exits"]["3.0|0.5|24"] and "çıkış testi" in note
    assert E["avg_r"] < 0 and E["win"] > m.FLOW_EVIDENCE["live_rate"]["win"]
    txt = m.format_flow_signal(m.FlowTrade(id="x", symbol="SOLUSDT", d=-1, t=START, atr=0.006, ref=142.31, pred=-0.31,
                                           thr=0.17, tick=0.01), near)
    assert "Hedef: <code>141.03</code> (0.5× stop" in txt and "%64 kazanma" in txt and "-0.015R" in txt
    assert "kâr kanıtı yok" in txt
    odd = dataclasses.replace(S.flow, target_x=0.6)
    E, note = m.flow_evidence_for(odd)
    assert E is m.FLOW_EVIDENCE["live_rate"] and "test edilmedi" in note
    assert "test edilmedi" in m.flow_evidence_line(odd) and "test edilmedi" in m.flow_startup_text(odd, 0.17, "x")
    assert "0.75× stop" in m.format_flow_signal(m.FlowTrade(id="x", symbol="X", d=1, t=START, atr=0.006, ref=1.0,
                                                             pred=0.3, thr=0.2), dataclasses.replace(S.flow, target_x=0.75))


def test_report_splits_results_when_the_target_was_changed(tmp_path, capsys):
    """Signals tracked with target 1.5x and later with 0.5x (config changed while running) are shown apart."""
    db = tmp_path / "mix.sqlite3"
    st = m.Storage(str(db))
    S = m.Settings()
    for i, (kt, r, why) in enumerate([(1.5, -1.05, "stop"), (1.5, 1.4, "hedef"), (1.5, 0.3, "süre doldu"),
                                      (0.5, 0.45, "hedef"), (0.5, 0.45, "hedef"), (0.5, -1.05, "stop")]):
        t = START + i * m.HOUR
        tr = m.FlowTrade(id=f"FL-M{i}", symbol=f"M{i}USDT", d=1, t=t, atr=0.005, ref=1.0, pred=0.2, thr=0.17)
        FS = dataclasses.replace(S.flow, target_x=kt)
        assert m.flow_on_bar(tr, t, 1.0, 1.0, 1.0, 1.0, S.costs, FS) is False      # entry: sets the target
        tr.state, tr.r, tr.reason, tr.exit_t = "CLOSED", r, why, t + m.HOUR
        st.save_flow(tr)
    rows = st.flow_since(0)
    assert sorted(x["target_x"] for x in rows) == [0.5, 0.5, 0.5, 1.5, 1.5, 1.5]
    st.close()
    assert m.main(["report", "--db", str(db)]) == 0
    out = capsys.readouterr().out
    assert "hedef 1.5× stop ile: 3 kapanan · kazanma %67 · ort. +0.217R" in out
    assert "hedef 0.5× stop ile: 3 kapanan · kazanma %67 · ort. -0.050R" in out


def test_messages_show_the_independent_h0_result():
    """The 2025-01..06 check of the live model (combo study) is shown next to the holdout result."""
    S = m.Settings()
    assert "bağımsız test 2025-01→06: -0.040R" in m.flow_evidence_line(S.flow)
    assert "bağımsız test 2025-01→06: -0.032R" in m.flow_evidence_line(dataclasses.replace(S.flow, target_x=0.5))
    assert "bağımsız test 2025-01→06" not in m.flow_evidence_line(dataclasses.replace(S.flow, target_x=0.75))
    assert any("bağımsız test (2025-01→06" in x for x in m.flow_report_lines([], FS=S.flow))


def test_messages_show_the_second_independent_result():
    """The 2024-07..12 check of the live model (level-entry study) is shown next to the 2025-01..06 one."""
    S = m.Settings()
    assert "bağımsız test 2025-01→06: -0.040R, 2024-07→12: -0.059R/işlem" in m.flow_evidence_line(S.flow)
    assert "2024-07→12: -0.049R" in m.flow_evidence_line(dataclasses.replace(S.flow, target_x=0.5))
    lines = m.flow_report_lines([], FS=S.flow)
    assert any("bağımsız test (2024-07→12" in x and "[-0.085, -0.033]" in x for x in lines)


def test_startup_shows_which_config_was_read(tmp_path):
    """A config saved under the wrong name (e.g. .py) silently falls back to the defaults; the startup line shows it.
    Credentials are never listed, even when they are written in the config file."""
    cfg = tmp_path / "stp5m_config.json"
    cfg.write_text(json.dumps({"universe": {"top_n": 30}, "quality": {"policy": "adaptive"},
                               "flow": {"target_x": 0.5, "per_day_raw": 160},
                               "telegram": {"bot_token": "123456:SECRET-TOKEN", "chat_id": "-100777"}}), encoding="utf-8")
    S = m.load_settings(cfg, dotenv=None, secrets=None)
    line = m.settings_line(S)
    assert line.startswith("ayar dosyası: stp5m_config.json okundu")
    assert "universe.top_n=30" in line and "quality.policy=adaptive" in line and "flow.target_x=0.5" in line
    assert "per_day_raw" not in line                      # equal to the default: not listed
    assert "SECRET" not in line and "-100777" not in line and "token" not in line and "chat_id" not in line
    none = m.settings_line(m.Settings())
    assert none.startswith("ayar dosyası yok (stp5m_config.json bulunamadı): varsayılan ayarlar")
    assert none.endswith("tüm ayarlar varsayılan")
