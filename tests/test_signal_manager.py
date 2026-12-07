"""SignalManager: dedup, publication, tick tracking, Telegram create/edit/reply, persistence, restore."""

import asyncio
from types import SimpleNamespace

from qse.config import AppConfig
from qse.core.context import ContextBuilder
from qse.core.pipeline import SignalPipeline
from qse.models import SignalState, SymbolInfo
from qse.notify import strategy_record as SR
from qse.signals.manager import SignalManager
from qse.signals.portfolio import PortfolioManager
from qse.storage.database import Database
from test_lifecycle import T0, make_plan


class FakeTG:
    def __init__(self):
        self.sent, self.edits, self.replies = [], [], []
        self.n = 0

    def _done(self, v):
        f = asyncio.get_event_loop().create_future()
        f.set_result(v)
        return f

    def send(self, text, chat_id=None, reply_to=None):
        if reply_to:
            self.replies.append((reply_to, text))
            return self._done(None)
        self.n += 1
        self.sent.append(text)
        return self._done(self.n)

    def edit(self, mid, text, chat_id=None):
        self.edits.append((mid, text))
        return self._done(True)

    def admin(self, text):
        pass


PROVEN = {"n": 412, "win": 0.55, "avg_r": 0.08, "ci": [0.01, 0.15], "proven": True}


def test_manager_flow(tmp_path, monkeypatch):
    # a trade candidate: the strategy passed the backtest (observations are not sent, see test_strategy_record)
    monkeypatch.setattr(SR, "STRATEGY_RECORD", {"fvg_continuation": PROVEN})

    async def run():
        cfg = AppConfig()
        db = Database(str(tmp_path / "m.sqlite3"))
        await db.init()
        tg = FakeTG()
        pipe = SignalPipeline(cfg, ContextBuilder(cfg))
        mgr = SignalManager(cfg, pipe, PortfolioManager(cfg.portfolio), db, tg, micro_fn=lambda s: True)
        ctx = SimpleNamespace(price=100.6, info=SymbolInfo("TESTUSDT", 0.01, 0.001), symbol="TESTUSDT")
        plan = make_plan()
        await mgr._consider(plan, ctx, T0)
        assert ("TESTUSDT", "LONG") in mgr.pending and not tg.sent  # setups are never published early
        # a weaker duplicate does not replace the pending setup
        weaker = make_plan()
        weaker.score.total = 65.0
        await mgr._consider(weaker, ctx, T0)
        assert mgr.pending[("TESTUSDT", "LONG")].plan is plan
        # price comes near the entry -> armed and published
        await mgr.on_minute("TESTUSDT", 100.5, T0 + 60_000)
        assert len(tg.sent) == 1 and "QUANT SIGNAL — LONG" in tg.sent[0]
        assert "Max leverage: " in tg.sent[0] and "UNPROVEN" not in tg.sent[0]
        sig = next(iter(mgr.active.values()))
        assert sig.state is SignalState.ENTRY_ARMED and sig.telegram_msg_id == 1
        # ticks: fill (trade-through), TP1, then protective stop
        for ts, p in ((T0 + 61_000, 100.3), (T0 + 62_000, 99.98), (T0 + 63_000, 101.0), (T0 + 64_000, 101.55),
                      (T0 + 65_000, 100.5), (T0 + 66_000, 99.9)):
            mgr.on_trade("TESTUSDT", ts, p)
            await asyncio.sleep(0)
        await asyncio.sleep(0.05)
        assert sig.state is SignalState.CLOSED and sig.tp_hit == 1
        assert any("ENTRY FILLED" in t for _, t in tg.edits) and any("TP1 HIT" in t for _, t in tg.edits)
        assert len(tg.replies) >= 2
        assert sig.id not in mgr.active
        rows = await db.closed_since(0)
        assert rows and rows[0]["state"] == "CLOSED" and rows[0]["realized_r"] > 0
        await db.close()

    asyncio.run(run())


def test_restore_after_restart(tmp_path):
    async def run():
        cfg = AppConfig()
        path = str(tmp_path / "r.sqlite3")
        db = Database(path)
        await db.init()
        tg = FakeTG()
        pipe = SignalPipeline(cfg, ContextBuilder(cfg))
        mgr = SignalManager(cfg, pipe, PortfolioManager(cfg.portfolio), db, tg, micro_fn=lambda s: True)
        ctx = SimpleNamespace(price=100.6, info=SymbolInfo("TESTUSDT", 0.01, 0.001), symbol="TESTUSDT")
        await mgr._consider(make_plan(), ctx, T0)
        await mgr.on_minute("TESTUSDT", 100.5, T0 + 60_000)
        mgr.on_trade("TESTUSDT", T0 + 61_000, 99.98)
        await asyncio.sleep(0.05)
        await db.close()
        db2 = Database(path)
        await db2.init()
        mgr2 = SignalManager(cfg, pipe, PortfolioManager(cfg.portfolio), db2, FakeTG(), micro_fn=lambda s: True)
        n = await mgr2.restore()
        assert n == 1 and "TESTUSDT" in mgr2.pinned_symbols()
        s = next(iter(mgr2.active.values()))
        assert s.state is SignalState.ENTRY_FILLED
        mgr2.on_trade("TESTUSDT", T0 + 70_000, 98.9)  # stop
        await asyncio.sleep(0.05)
        assert s.state is SignalState.STOPPED and s.realized_r < 0
        await db2.close()

    asyncio.run(run())


def test_shadow_mode_tracks_but_does_not_send(tmp_path):
    async def run():
        cfg = AppConfig()
        db = Database(str(tmp_path / "s.sqlite3"))
        await db.init()
        tg = FakeTG()
        pipe = SignalPipeline(cfg, ContextBuilder(cfg))
        mgr = SignalManager(cfg, pipe, PortfolioManager(cfg.portfolio), db, tg, micro_fn=lambda s: True, shadow_fn=lambda: True)
        ctx = SimpleNamespace(price=100.6, info=SymbolInfo("TESTUSDT", 0.01, 0.001), symbol="TESTUSDT")
        await mgr._consider(make_plan(), ctx, T0)
        await mgr.on_minute("TESTUSDT", 100.5, T0 + 60_000)
        sig = next(iter(mgr.active.values()))
        assert sig.meta.get("shadow") and not tg.sent and sig.telegram_msg_id is None
        mgr.on_trade("TESTUSDT", T0 + 61_000, 99.98)
        await asyncio.sleep(0.05)
        assert sig.state is SignalState.ENTRY_FILLED and not tg.edits
        await db.close()

    asyncio.run(run())


def test_profit_protection_is_announced_and_closes_flat(tmp_path, monkeypatch):
    monkeypatch.setattr(SR, "STRATEGY_RECORD", {"fvg_continuation": PROVEN})

    async def run():
        cfg = AppConfig()
        cfg.planning.risk.be_trigger_r = 1.0
        db = Database(str(tmp_path / "p.sqlite3"))
        await db.init()
        tg = FakeTG()
        pipe = SignalPipeline(cfg, ContextBuilder(cfg))
        mgr = SignalManager(cfg, pipe, PortfolioManager(cfg.portfolio), db, tg, micro_fn=lambda s: True)
        ctx = SimpleNamespace(price=100.6, info=SymbolInfo("TESTUSDT", 0.01, 0.001), symbol="TESTUSDT")
        await mgr._consider(make_plan(tps=(102.5,)), ctx, T0)
        await mgr.on_minute("TESTUSDT", 100.5, T0 + 60_000)
        assert "Profit protection: SL→BE at +1R" in tg.sent[0]
        sig = next(iter(mgr.active.values()))
        for ts, p in ((T0 + 61_000, 100.3), (T0 + 62_000, 99.98), (T0 + 63_000, 101.1), (T0 + 64_000, 100.5),
                      (T0 + 65_000, 99.9)):
            mgr.on_trade("TESTUSDT", ts, p)
            await asyncio.sleep(0)
        await asyncio.sleep(0.05)
        assert any("🛡 stop moved to break-even" in t for _, t in tg.replies)
        assert any("stop at break-even" in t and "Stop now:" in t for _, t in tg.edits)
        assert sig.state is SignalState.CLOSED and -0.1 < sig.realized_r <= 0.0
        await db.close()

    asyncio.run(run())
