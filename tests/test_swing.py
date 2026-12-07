"""4h swing mode: indicators, the entry rule (must match the research rule exactly), the trade tracker,
the Telegram text and the live engine (scan -> publish -> track -> restore)."""

from __future__ import annotations

import asyncio
import importlib.util
import math

import numpy as np
import pytest

from conftest import ROOT
from qse.config import AppConfig, SwingConfig
from qse.models import Bar, SymbolInfo
from qse.swing.core import (SW_BAR_MS, SwingSetup, sw_atr, sw_ema, sw_rsi, swing_detect, swing_make_signal,
                            swing_update)
from qse.swing.engine import SwingEngine, swing_message, swing_reply

T0 = 1_735_689_600_000  # 2025-01-01 00:00 UTC


def _walk(n: int = 3000, seed: int = 7):
    """Geometric random walk with alternating trend regimes (plenty of downtrends with relief rallies)."""
    rng = np.random.default_rng(seed)
    drift = np.repeat(rng.choice([-0.004, -0.002, 0.0, 0.002, 0.003], size=n // 150 + 1), 150)[:n]
    r = drift + rng.normal(0, 0.018, n)
    c = 100 * np.exp(np.cumsum(r))
    o = np.concatenate(([c[0]], c[:-1]))
    span = np.abs(rng.normal(0, 0.01, n)) * c
    h = np.maximum(o, c) + span
    l = np.minimum(o, c) - span * rng.uniform(0.3, 1.2, n)
    t = T0 + np.arange(n, dtype=np.int64) * SW_BAR_MS
    return t, o, h, l, c


# ---------------------------------------------------------------------------- indicators + rule vs research


def test_indicators_match_pandas_definitions():
    pd = pytest.importorskip("pandas")
    t, o, h, l, c = _walk(600)
    cs, hs, ls = pd.Series(c), pd.Series(h), pd.Series(l)
    ema = cs.ewm(span=50, adjust=False, min_periods=50).mean().values
    tr = pd.concat([hs - ls, (hs - cs.shift()).abs(), (ls - cs.shift()).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean().values
    d = cs.diff()
    rs = d.clip(lower=0).ewm(alpha=1 / 14, adjust=False).mean() / (-d).clip(lower=0).ewm(alpha=1 / 14, adjust=False).mean()
    rsi = (100 - 100 / (1 + rs)).values
    for mine, ref in ((sw_ema(c, 50), ema), (sw_atr(h, l, c, 14), atr), (sw_rsi(c, 14), rsi)):
        assert np.array_equal(np.isnan(mine), np.isnan(ref))
        ok = ~np.isnan(ref)
        assert np.allclose(mine[ok], ref[ok], rtol=1e-10, atol=1e-10)


def test_rsi_extremes():
    up = np.linspace(1, 2, 40)
    assert sw_rsi(up, 14)[-1] == 100.0
    assert sw_rsi(up[::-1], 14)[-1] == pytest.approx(0.0)
    assert math.isnan(sw_rsi(np.ones(40), 14)[-1])  # no movement at all: undefined, never a signal


def test_live_rule_is_identical_to_the_research_rule():
    """qse/swing/core.py must reproduce the backtested rule (tools/swing/research.py, config PB_short_only):
    the same bars fire and the stop distances are equal."""
    pd = pytest.importorskip("pandas")
    spec = importlib.util.spec_from_file_location("swing_research", ROOT / "tools" / "swing" / "research.py")
    res = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(res)
    t, o, h, l, c = _walk(3000)
    df = res.ind(pd.DataFrame({"t": t, "o": o, "h": h, "l": l, "c": c, "v": np.ones(len(c))}))
    dirn, stop = res.signals(res.CONFIGS["PB_short_only"], df)
    dirn = np.where(dirn < 0, dirn, 0)  # side filter applied in run_config
    elig = np.isfinite(df.atr.values) & np.isfinite(df.ema200.values) & (df.atr.values >= 0.001 * c)
    ref = {int(t[i]): float(stop[i] - c[i]) for i in np.nonzero((dirn != 0) & elig)[0]}
    mine = {s.bar_open_ts: s.stop_distance for s in swing_detect(SwingConfig(), "TESTUSDT", t, h, l, c)}
    assert len(ref) >= 20
    assert set(mine) == set(ref)
    for k, dist in ref.items():
        assert mine[k] == pytest.approx(dist, rel=1e-9)


def test_detected_setups_respect_the_rule():
    sc = SwingConfig()
    t, o, h, l, c = _walk(3000, seed=11)
    setups = swing_detect(sc, "TESTUSDT", t, h, l, c)
    assert setups
    for s in setups:
        assert s.direction == -1  # short only by default
        assert s.ema_fast < s.ema_slow and s.close < s.ema_slow
        assert s.rsi_prev > sc.rsi_short_level >= s.rsi
        assert sc.min_stop_atr * s.atr - 1e-9 <= s.stop_distance <= sc.max_stop_atr * s.atr + 1e-9
    longs = swing_detect(SwingConfig(direction="long"), "TESTUSDT", t, h, l, c)
    assert all(s.direction == 1 and s.ema_fast > s.ema_slow and s.rsi_prev < 40 <= s.rsi for s in longs)
    assert swing_detect(sc, "TESTUSDT", t[:150], h[:150], l[:150], c[:150]) == []  # no EMA200 yet


# ---------------------------------------------------------------------------- plan + tracker


def _setup(direction: int = -1, dist: float = 2.0, bar_ts: int = T0) -> SwingSetup:
    return SwingSetup("TESTUSDT", direction, bar_ts, 100.0, 1.5, 63.0, 58.0, 99.0, 104.0, dist, 101.0)


def _bars(*rows, start: int = T0 + SW_BAR_MS):
    return [(start + k * 60_000, *r) for k, r in enumerate(rows)]


def test_make_signal_levels_and_tick_rounding():
    sc = SwingConfig()
    s = swing_make_signal(sc, _setup(dist=2.0), 100.0, T0 + SW_BAR_MS)
    assert (s.stop, s.tp1, s.tp2) == (102.0, 98.0, 95.0)
    assert s.risk == pytest.approx(2.0)
    assert s.expiry_ts == T0 + SW_BAR_MS + 240 * 3_600_000
    assert s.id.startswith("SW-TEST-S-")
    r = swing_make_signal(sc, _setup(dist=1.234), 100.003, T0, tick=0.01)
    assert r.stop == pytest.approx(101.24)  # rounded away from the entry
    assert r.tp1 == pytest.approx(98.77) and r.tp2 == pytest.approx(96.92)  # rounded towards the entry
    lg = swing_make_signal(sc, _setup(direction=1, dist=1.234), 100.003, T0, tick=0.01)
    assert lg.stop == pytest.approx(98.76) and lg.tp1 == pytest.approx(101.23)


def test_tracker_tp1_then_break_even_then_tp2():
    sc = SwingConfig()
    s = swing_make_signal(sc, _setup(), 100.0, T0 + SW_BAR_MS)
    ev = swing_update(sc, s, _bars((100.0, 100.5, 99.0, 99.2), (99.2, 99.3, 97.9, 98.1)))
    assert [e[0] for e in ev] == ["TP1"]
    assert s.tp_hit == 1 and s.remaining == pytest.approx(0.5)
    assert s.stop == pytest.approx(100 - 2 * sc.taker_fee * 100)  # break-even incl. fees
    ev = swing_update(sc, s, _bars((98.1, 98.2, 94.9, 95.0), start=T0 + SW_BAR_MS + 2 * 60_000))
    assert [e[0] for e in ev] == ["TP2"] and s.status == "CLOSED" and s.close_reason == "TP2"
    expect = -sc.taker_fee * 100 + 0.5 * (2 - sc.maker_fee * 98) + 0.5 * (5 - sc.maker_fee * 95)
    assert s.pnl == pytest.approx(expect)
    assert s.realized_r == pytest.approx(expect / 2)
    assert swing_update(sc, s, _bars((95, 96, 90, 91))) == []  # closed signals do not move


def test_tracker_stop_is_checked_before_targets_and_gaps_fill_at_the_open():
    sc = SwingConfig()
    s = swing_make_signal(sc, _setup(), 100.0, T0)
    ev = swing_update(sc, s, _bars((100.0, 102.5, 97.0, 101.0)))  # stop and TP1 inside the same bar
    assert ev == [("STOP", 102.0, T0 + SW_BAR_MS)] and s.tp_hit == 0
    assert s.realized_r == pytest.approx((-sc.taker_fee * 100 - 2 - sc.taker_fee * 102) / 2)
    g = swing_make_signal(sc, _setup(), 100.0, T0)
    ev = swing_update(sc, g, _bars((100.0, 100.4, 99.6, 100.1), (103.0, 103.5, 102.8, 103.2)))
    assert ev[0][0] == "STOP" and ev[0][1] == 103.0  # gapped through: filled at the worse open


def test_tracker_break_even_stop_time_exit_and_touch_is_not_a_fill():
    sc = SwingConfig()
    s = swing_make_signal(sc, _setup(), 100.0, T0)
    assert swing_update(sc, s, _bars((99.5, 99.6, 98.0, 98.3))) == []  # touched TP1 exactly, not traded through
    ev = swing_update(sc, s, _bars((98.3, 98.4, 97.9, 98.0), (98.0, 100.2, 98.0, 100.1), start=T0 + SW_BAR_MS + 60_000))
    assert [e[0] for e in ev] == ["TP1", "BE_STOP"]
    assert s.close_reason == "BE_STOP" and s.realized_r > 0.4
    t = swing_make_signal(sc, _setup(), 100.0, T0)
    late = t.expiry_ts
    ev = swing_update(sc, t, [(late - 60_000, 100, 100.5, 99.5, 99.0), (late, 99.0, 99.4, 98.9, 99.1)])
    assert ev == [("TIME", 99.0, late)] and t.close_reason == "TIME"
    assert t.realized_r == pytest.approx((-sc.taker_fee * 100 + 1.0 - sc.taker_fee * 99) / 2)


def test_tracker_ignores_bars_it_has_already_seen():
    sc = SwingConfig()
    s = swing_make_signal(sc, _setup(), 100.0, T0)
    rows = _bars((100.0, 100.5, 97.9, 98.0))
    assert [e[0] for e in swing_update(sc, s, rows)] == ["TP1"]
    assert swing_update(sc, s, rows) == []  # the same bar fetched again must not count twice
    assert s.remaining == pytest.approx(0.5)


def test_long_signal_mirror():
    sc = SwingConfig()
    s = swing_make_signal(sc, _setup(direction=1), 100.0, T0)
    assert (s.stop, s.tp1, s.tp2) == (98.0, 102.0, 105.0)
    ev = swing_update(sc, s, _bars((100, 102.1, 99.5, 102), (102, 105.1, 101.9, 105)))
    assert [e[0] for e in ev] == ["TP1", "TP2"] and s.realized_r > 1.6


# ---------------------------------------------------------------------------- messages


def test_swing_message_and_replies():
    cfg = AppConfig()
    s = swing_make_signal(cfg.swing, _setup(dist=2.0), 100.0, T0 + SW_BAR_MS, tick=0.01)
    s.meta["rsi_prev"] = 63.0
    msg = swing_message(cfg, s, 0.01)
    for part in ("SWING SIGNAL — SHORT (4h)", "#TESTUSDT", "Entry: 100.00", "102.00  (+2.00%", "TP1: 98.00 (-2.00%)",
                 "TP2: 95.00 (-5.00%)", "RSI14 back below 60 (63 → 58)", "Time exit:", s.id, "Not a guarantee",
                 "notional ≈ 12% of equity", "Max leverage: 20× isolated"):
        assert part in msg, part
    assert "%80" not in msg and "%90" not in msg and "guaranteed" not in msg.lower()
    swing_update(cfg.swing, s, _bars((100, 100.2, 97.9, 98)))
    assert "TP1 hit @ 98.00" in swing_reply(s, "TP1", 98.0, 0.01) and "break-even" in swing_reply(s, "TP1", 98.0, 0.01)
    swing_update(cfg.swing, s, _bars((98, 98.1, 94.9, 95), start=T0 + SW_BAR_MS + 60_000))
    assert "TP2 hit" in swing_reply(s, "TP2", 95.0, 0.01) and "+1.70R" in swing_reply(s, "TP2", 95.0, 0.01)


# ---------------------------------------------------------------------------- engine


class _Rest:
    def __init__(self, series: dict[str, tuple], minute_bars: dict[str, list[Bar]] | None = None) -> None:
        self.series = series
        self.minute = minute_bars or {}
        self.calls: list[tuple[str, str, int]] = []

    async def exchange_info(self):
        out = {s: SymbolInfo(s, 0.01, 0.001) for s in self.series}
        out["DELISTUSDT"] = SymbolInfo("DELISTUSDT", 0.01, 0.001, status="SETTLING")
        return out

    async def tickers_24h(self):
        rows = [{"symbol": s, "quoteVolume": str(1e9 - k)} for k, s in enumerate(self.series)]
        return rows + [{"symbol": "DELISTUSDT", "quoteVolume": "5e9"}, {"symbol": "TINYUSDT", "quoteVolume": "1e5"}]

    async def klines(self, sym: str, interval: str, limit: int = 500):
        self.calls.append((sym, interval, limit))
        if interval == "1m":
            return self.minute.get(sym, [])[-limit:]
        t, o, h, l, c = self.series[sym]
        return [Bar(int(t[i]), o[i], h[i], l[i], c[i], 1.0, int(t[i]) + SW_BAR_MS - 1) for i in range(len(c))][-limit:]


class _Tg:
    def __init__(self) -> None:
        self.sent: list[tuple[str, int | None]] = []

    def send(self, text: str, chat_id=None, reply_to=None):
        self.sent.append((text, reply_to))
        f = asyncio.get_running_loop().create_future()
        f.set_result(500 + len(self.sent))
        return f


class _Db:
    def __init__(self) -> None:
        self.kv: dict = {}

    async def kv_set(self, k, v):
        import json
        self.kv[k] = json.loads(json.dumps(v))  # must be JSON-serialisable like the SQLite store

    async def kv_get(self, k):
        return self.kv.get(k)


def _series_ending_in_setup():
    t, o, h, l, c = _walk(3000)
    setups = swing_detect(SwingConfig(), "AAAUSDT", t, h, l, c)
    i = next(k for k, x in enumerate(t) if x == setups[-1].bar_open_ts)
    # closed bars up to the setup bar plus the still-open next bar (live price = its current close)
    cut = slice(0, i + 2)
    return (t[cut], o[cut], h[cut], l[cut], c[cut]), setups[-1]


def test_engine_scan_publish_dedupe_track_and_restore():
    cfg = AppConfig()
    ser, setup = _series_ending_in_setup()
    t, o, h, l, c = ser
    flat = (t, o, np.full(len(c), 101.0), np.full(len(c), 99.0), np.full(len(c), 100.0))
    rest = _Rest({"AAAUSDT": ser, "BBBUSDT": flat})
    tg, db = _Tg(), _Db()
    eng = SwingEngine(cfg, rest, tg, db)
    now = int(t[-1]) + 5 * 60_000  # 5 minutes after the setup bar closed

    async def run():
        new, snaps = await eng.scan_once(now)
        assert [s.symbol for s in new] == ["AAAUSDT"] and len(snaps) == 2
        assert {x for x, _, _ in rest.calls} == {"AAAUSDT", "BBBUSDT"}  # filtered universe
        assert all(lim >= 1000 for _, iv, lim in rest.calls if iv == "4h")  # long warm-up for EMA200
        sig = eng.open[0]
        assert sig.entry == pytest.approx(c[-1]) and sig.direction == -1
        assert sig.risk == pytest.approx(setup.stop_distance, abs=0.02)
        assert sig.msg_id == 501 and "SWING SIGNAL — SHORT" in tg.sent[0][0]
        assert db.kv["swing_state"]["open"][0]["id"] == sig.id
        again, _ = await eng.scan_once(now + 60_000)
        assert again == [] and len(tg.sent) == 1  # de-duplicated

        # price falls through TP1 and TP2 on 1m bars after the entry
        m0 = now - now % 60_000
        e = sig.entry
        rows = [(e, e * 1.001, e * 0.999, e), (e, e, sig.tp1 * 0.999, sig.tp1), (sig.tp1, sig.tp1, sig.tp2 * 0.999, sig.tp2)]
        rest.minute["AAAUSDT"] = [Bar(m0 + k * 60_000, *r, 1.0, m0 + k * 60_000 + 59_999) for k, r in enumerate(rows)]
        ev = await eng.track_once(m0 + 3 * 60_000 + 1)
        assert [k for _, k, _ in ev] == ["TP1", "TP2"]
        assert [r for _, r in tg.sent[1:]] == [501, 501]  # replies thread under the signal
        assert eng.open == [] and eng.history[-1]["reason"] == "TP2" and eng.history[-1]["r"] > 1.5
        assert db.kv["swing_state"]["open"] == []

        # a fresh engine (restart) restores open signals from the store
        eng2 = SwingEngine(cfg, _Rest({"AAAUSDT": ser}), _Tg(), db)
        db.kv["swing_state"]["open"] = [sig.to_dict() | {"status": "OPEN", "remaining": 1.0, "tp_hit": 0}]
        await eng2.start()
        assert [s.id for s in eng2.open] == [sig.id] and eng2.open[0].msg_id == 501
        assert f"AAAUSDT:{setup.bar_open_ts}" in eng2.seen

    asyncio.run(run())


def test_engine_skips_late_setups_and_respects_max_open():
    cfg = AppConfig()
    ser, _ = _series_ending_in_setup()
    t = ser[0]

    async def run():
        late = SwingEngine(cfg, _Rest({"AAAUSDT": ser}), None, None)
        new, snaps = await late.scan_once(int(t[-1]) + 45 * 60_000)  # 45 min after the close: missed, not chased
        assert new == [] and snaps[0]["setup"] == "SHORT"
        cfg.swing.max_open = 0
        full = SwingEngine(cfg, _Rest({"AAAUSDT": ser}), None, None)
        new, snaps = await full.scan_once(int(t[-1]) + 60_000)
        assert new == [] and "max open" in snaps[0]["skipped"]
        cfg.swing.max_open = 10
        dry = SwingEngine(cfg, _Rest({"AAAUSDT": ser}), None, None)
        new, _ = await dry.scan_once(int(t[-1]) + 60_000, publish=False)  # console scan: reports, keeps no state
        assert len(new) == 1 and dry.open == []

    asyncio.run(run())
