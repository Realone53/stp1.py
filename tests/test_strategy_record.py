"""Per-strategy backtest record in the Telegram message, the unproven policy and the top-of-book line."""

import asyncio
from types import SimpleNamespace

from qse.config import AppConfig
from qse.core.context import ContextBuilder
from qse.core.pipeline import SignalPipeline
from qse.models import BookTicker, SymbolInfo
from qse.notify import formatter as F
from qse.notify import strategy_record as SR
from qse.signals.manager import SignalManager
from qse.signals.portfolio import PortfolioManager
from qse.storage.database import Database
from test_lifecycle import T0, make_plan, published
from test_signal_manager import FakeTG

PROVEN = {"n": 412, "win": 0.55, "avg_r": 0.08, "ci": [0.01, 0.15], "proven": True}
REJECTED = {"n": 950, "win": 0.41, "avg_r": -0.11, "ci": [-0.16, -0.06], "proven": False}


def test_record_line_and_banner(monkeypatch):
    monkeypatch.setattr(SR, "STRATEGY_RECORD", {})
    assert SR.record_line("fvg_continuation") == "Backtest record: none yet for this strategy — unproven"
    _, sig = published(make_plan())
    msg = F.signal_message(sig)
    assert "UNPROVEN STRATEGY</b> (no backtest record yet)" in msg and "none yet for this strategy" in msg

    monkeypatch.setattr(SR, "STRATEGY_RECORD", {"fvg_continuation": REJECTED})
    monkeypatch.setattr(SR, "STUDY_PERIOD", "2026-08-01..2026-11-25")
    line = SR.record_line("fvg_continuation")
    assert line == ("Backtest record (2026-08-01..2026-11-25, tested alone, fees incl.): 950 trades · win 41% · "
                    "avg -0.11R [-0.16, -0.06] → NOT PROVEN")
    msg = F.signal_message(sig)
    assert "UNPROVEN STRATEGY</b> (backtest avg -0.11R per trade)" in msg

    monkeypatch.setattr(SR, "STRATEGY_RECORD", {"fvg_continuation": PROVEN})
    assert SR.is_proven("fvg_continuation") and not SR.is_proven("hikkake")
    msg = F.signal_message(sig)
    assert "UNPROVEN" not in msg and "412 trades · win 55% · avg +0.08R [+0.01, +0.15] → PROVEN" in msg


def test_book_line_only_when_present():
    _, sig = published(make_plan())
    assert "Book at publication" not in F.signal_message(sig)
    sig.meta["book"] = {"bid": 99.98, "ask": 100.0, "spread_bps": 2.0, "ts": T0}
    assert "Book at publication: bid 99.98 / ask 100.00 · spread 2.0 bps" in F.signal_message(sig)


def _run_manager(tmp_path, policy, book, name, send_observations=False, ev=None):
    async def run():
        cfg = AppConfig()
        cfg.telegram.unproven_policy = policy
        cfg.telegram.send_observations = send_observations
        db = Database(str(tmp_path / f"{name}.sqlite3"))
        await db.init()
        tg = FakeTG()
        mgr = SignalManager(cfg, SignalPipeline(cfg, ContextBuilder(cfg)), PortfolioManager(cfg.portfolio), db, tg,
                            micro_fn=lambda s: True, book_fn=lambda s: book)
        ctx = SimpleNamespace(price=100.6, info=SymbolInfo("TESTUSDT", 0.01, 0.001), symbol="TESTUSDT")
        plan = make_plan()
        if ev is not None:                       # as if a calibrated model had produced this expected value
            plan.risk.calibration_n, plan.risk.expected_value_r = 50_000, ev
        await mgr._consider(plan, ctx, T0)
        await mgr.on_minute("TESTUSDT", 100.5, T0 + 60_000)
        sig = next(iter(mgr.active.values()))
        await db.close()
        return tg, sig

    return asyncio.run(run())


def test_observations_are_not_sent_by_default(tmp_path, monkeypatch):
    """'observation only, not a trade candidate' signals (unproven strategy or negative calibrated EV) are
    tracked and stored but never reach Telegram unless telegram.send_observations is switched on."""
    monkeypatch.setattr(SR, "STRATEGY_RECORD", {"fvg_continuation": REJECTED})
    tg, sig = _run_manager(tmp_path, "mark", None, "d")
    assert not tg.sent and sig.meta.get("shadow") is True and sig.published
    assert sig.meta["observation"] == ["unproven strategy (backtest avg -0.11R per trade)"]

    monkeypatch.setattr(SR, "STRATEGY_RECORD", {"fvg_continuation": PROVEN})
    tg, sig = _run_manager(tmp_path, "mark", None, "e", ev=-0.13)        # proven strategy, negative EV
    assert not tg.sent and sig.meta.get("shadow") is True
    assert sig.meta["observation"] == ["negative expected value (-0.13R)"]
    tg, sig = _run_manager(tmp_path, "mark", None, "f", ev=0.05)         # proven strategy, positive EV
    assert len(tg.sent) == 1 and not sig.meta.get("shadow") and "observation" not in sig.meta
    assert "NEGATIVE EXPECTED VALUE" not in tg.sent[0] and "UNPROVEN" not in tg.sent[0]
    tg, sig = _run_manager(tmp_path, "mark", None, "g", send_observations=True, ev=-0.13)
    assert len(tg.sent) == 1 and "NEGATIVE EXPECTED VALUE (-0.13R)" in tg.sent[0]


def test_observation_reasons_match_the_banners(monkeypatch):
    monkeypatch.setattr(SR, "STRATEGY_RECORD", {})
    plan = make_plan()
    assert SR.observation_reasons(plan) == ["unproven strategy (no backtest record yet)"]
    plan.risk.calibration_n, plan.risk.expected_value_r = 10, -0.2
    assert SR.observation_reasons(plan)[1] == "negative expected value (-0.20R)"
    monkeypatch.setattr(SR, "STRATEGY_RECORD", {"fvg_continuation": PROVEN})
    plan.risk.expected_value_r = 0.0
    assert SR.observation_reasons(plan) == []
    plan.risk.calibration_n, plan.risk.expected_value_r = 0, -0.5      # uncalibrated prior EV carries no information
    assert SR.observation_reasons(plan) == []


def test_unproven_policy_mark_sends_and_suppress_holds(tmp_path, monkeypatch):
    """With send_observations switched on, unproven_policy still decides about unproven strategies."""
    monkeypatch.setattr(SR, "STRATEGY_RECORD", {"fvg_continuation": REJECTED})
    fresh = BookTicker(T0 + 55_000, 100.49, 3.0, 100.51, 2.0)
    tg, sig = _run_manager(tmp_path, "mark", fresh, "a", send_observations=True)
    assert len(tg.sent) == 1 and "UNPROVEN STRATEGY" in tg.sent[0] and not sig.meta.get("shadow")
    assert sig.meta["book"]["bid"] == 100.49 and abs(sig.meta["book"]["spread_bps"] - 1.99) < 0.01
    assert "Book at publication: bid 100.49 / ask 100.51" in tg.sent[0]

    stale = BookTicker(T0 + 60_000 - 20_000, 100.49, 3.0, 100.51, 2.0)
    tg, sig = _run_manager(tmp_path, "suppress", stale, "b", send_observations=True)
    assert not tg.sent and sig.meta.get("shadow") is True  # tracked and stored, not sent
    assert "book" not in sig.meta  # a stale quote is never shown

    monkeypatch.setattr(SR, "STRATEGY_RECORD", {"fvg_continuation": PROVEN})
    tg, sig = _run_manager(tmp_path, "suppress", None, "c")
    assert len(tg.sent) == 1 and "UNPROVEN" not in tg.sent[0] and "book" not in sig.meta


def test_max_safe_leverage_and_message_line():
    from qse.planning.risk import max_safe_leverage
    # the AZTEC example: long, entry zone up to 0.01102, stop 0.01053 -> 4.45% from the far edge of the zone
    assert max_safe_leverage((0.01102 - 0.01053) / 0.01102) == 13
    assert max_safe_leverage(0.07) == 8                 # a typical 4h swing stop (6-8% of the price)
    assert max_safe_leverage(0.002) == 20               # capped at max_leverage_display
    assert max_safe_leverage(0.9) == 1 and max_safe_leverage(0.0) == 1
    for lev, stop in ((13, 0.0445), (8, 0.07)):         # liquidation stays >= 1.5x the stop distance away
        assert 1 / lev - 0.01 >= 1.5 * stop
    _, sig = published(make_plan())
    assert "Max leverage" not in F.signal_message(sig)  # older stored signals without the value: no line
    sig.meta["max_leverage"] = 13
    assert "Max leverage: 13× isolated — more can liquidate the position before the stop is reached" in F.signal_message(sig)


def test_five_minute_policy_line():
    from qse.core.app import five_minute_policy
    cfg = AppConfig()
    txt = five_minute_policy(cfg)
    assert txt.startswith("5m: only trade candidates are sent") and "min_ev_r" not in txt
    cfg.planning.risk.min_ev_r = -9
    assert "min_ev_r=-9 lets negative-EV plans through" in five_minute_policy(cfg)
    cfg.telegram.send_observations = True
    assert five_minute_policy(cfg).startswith("5m: observations are sent too")
