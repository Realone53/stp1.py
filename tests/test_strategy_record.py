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


def _run_manager(tmp_path, policy, book, name):
    async def run():
        cfg = AppConfig()
        cfg.telegram.unproven_policy = policy
        db = Database(str(tmp_path / f"{name}.sqlite3"))
        await db.init()
        tg = FakeTG()
        mgr = SignalManager(cfg, SignalPipeline(cfg, ContextBuilder(cfg)), PortfolioManager(cfg.portfolio), db, tg,
                            micro_fn=lambda s: True, book_fn=lambda s: book)
        ctx = SimpleNamespace(price=100.6, info=SymbolInfo("TESTUSDT", 0.01, 0.001), symbol="TESTUSDT")
        await mgr._consider(make_plan(), ctx, T0)
        await mgr.on_minute("TESTUSDT", 100.5, T0 + 60_000)
        sig = next(iter(mgr.active.values()))
        await db.close()
        return tg, sig

    return asyncio.run(run())


def test_unproven_policy_mark_sends_and_suppress_holds(tmp_path, monkeypatch):
    monkeypatch.setattr(SR, "STRATEGY_RECORD", {"fvg_continuation": REJECTED})
    fresh = BookTicker(T0 + 55_000, 100.49, 3.0, 100.51, 2.0)
    tg, sig = _run_manager(tmp_path, "mark", fresh, "a")
    assert len(tg.sent) == 1 and "UNPROVEN STRATEGY" in tg.sent[0] and not sig.meta.get("shadow")
    assert sig.meta["book"]["bid"] == 100.49 and abs(sig.meta["book"]["spread_bps"] - 1.99) < 0.01
    assert "Book at publication: bid 100.49 / ask 100.51" in tg.sent[0]

    stale = BookTicker(T0 + 60_000 - 20_000, 100.49, 3.0, 100.51, 2.0)
    tg, sig = _run_manager(tmp_path, "suppress", stale, "b")
    assert not tg.sent and sig.meta.get("shadow") is True  # tracked and stored, not sent
    assert "book" not in sig.meta  # a stale quote is never shown

    monkeypatch.setattr(SR, "STRATEGY_RECORD", {"fvg_continuation": PROVEN})
    tg, sig = _run_manager(tmp_path, "suppress", None, "c")
    assert len(tg.sent) == 1 and "UNPROVEN" not in tg.sent[0] and "book" not in sig.meta
