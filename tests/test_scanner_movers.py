"""Scanner "movers" group (top 24h gainers / losers) and mover-aware liquidity gates."""

import asyncio
import math
import types

import numpy as np

from qse.config import AppConfig
from qse.models import Bar, SymbolInfo
from qse.scanner.universe import Scanner
from qse.scoring.gates import FatalGates

# symbol -> (24h quote volume, 24h change %, 15m ATR %, spread bps, near-touch depth USD)
MARKET = {
    **{f"Q{i}USDT": (100e6 + i * 5e6, 1.0 + 0.1 * i, 0.6, 1.0, 400_000.0) for i in range(8)},
    "PUMPUSDT": (25e6, 45.0, 6.0, 8.0, 40_000.0),  # below the TOP volume floor, fine as a mover
    "WIDEUSDT": (25e6, 60.0, 5.0, 30.0, 40_000.0),  # mover, but the spread is too wide
    "TINYUSDT": (5e6, 80.0, 5.0, 5.0, 40_000.0),  # far too little volume for anything
    "DUMPUSDT": (50e6, -30.0, 5.0, 4.0, 200_000.0),  # liquid loser, ATR too high for the TOP list
}


def _klines(atr_pct: float, n: int = 99) -> list[Bar]:
    rng = np.random.default_rng(1)
    c = 100.0 * np.exp(np.cumsum(rng.normal(0, atr_pct / 300, n)))
    out = []
    for i, px in enumerate(c):
        half = px * atr_pct / 200
        out.append(Bar(i * 900_000, px, px + half, px - half, px, 1000.0, i * 900_000 + 899_999, quote_volume=1e6 * (1 + i % 5)))
    return out


class FakeRest:
    async def book_tickers(self):
        out = []
        for sym, (_, _, _, sp, _) in MARKET.items():
            b = 100.0
            out.append({"symbol": sym, "bidPrice": str(b), "askPrice": str(b * (1 + sp / 1e4))})
        return out

    async def klines(self, sym, interval, limit=99):
        return _klines(MARKET[sym][2], limit)

    async def depth(self, sym, limit=100):
        _, _, _, sp, d = MARKET[sym]
        q = d / 100.0 / 5
        bids = [[str(100.0 - 0.01 * k), str(q)] for k in range(5)]
        asks = [[str(100.0 * (1 + sp / 1e4) + 0.01 * k), str(q)] for k in range(5)]
        return {"bids": bids, "asks": asks}


def _scan(direction: str = "both", movers_n: int = 3):
    cfg = AppConfig()
    sc = cfg.scanner
    sc.top_n, sc.movers_n, sc.movers_direction, sc.context_symbols = 5, movers_n, direction, []
    infos = {s: SymbolInfo(s, 0.01, 0.001) for s in MARKET}
    tickers = {s: {"symbol": s, "last": 100.0, "high": 100.0 * (1 + abs(ch) / 100), "low": 100.0, "quote_volume": qv,
                   "change_pct": ch} for s, (qv, ch, _, _, _) in MARKET.items()}
    scanner = Scanner(cfg, FakeRest())
    top, added, removed = asyncio.run(scanner.scan(infos, tickers, set()))
    return scanner, top


def test_movers_are_added_on_top_of_the_quality_list():
    sc, top = _scan()
    quality = [s for s in top if s not in sc.movers]
    assert len(quality) == 5 and all(s.startswith("Q") for s in quality)
    assert set(sc.movers) == {"PUMPUSDT", "DUMPUSDT"}
    assert sc.movers["PUMPUSDT"] == 45.0 and sc.movers["DUMPUSDT"] == -30.0
    rows = {r.symbol: r for r in sc.last_rows}
    assert "spread" in rows["WIDEUSDT"].mover_excluded
    assert "TINYUSDT" not in rows  # below movers_min_quote_volume: never considered
    # the movers stay out of the strict TOP ranking
    assert rows["PUMPUSDT"].excluded and rows["DUMPUSDT"].excluded


def test_movers_direction_filter():
    sc, top = _scan("gainers")
    assert set(sc.movers) == {"PUMPUSDT"} and "DUMPUSDT" not in top
    sc, top = _scan("losers")
    assert set(sc.movers) == {"DUMPUSDT"} and "PUMPUSDT" not in top


def test_movers_disabled():
    sc, top = _scan(movers_n=0)
    assert sc.movers == {} and len(top) == 5 and all(s.startswith("Q") for s in top)
    assert {r.symbol for r in sc.last_rows} == {f"Q{i}USDT" for i in range(8)} | {"DUMPUSDT"}


def test_mover_signal_is_flagged_in_telegram():
    from qse.notify import formatter as F
    from qse.signals.lifecycle import SignalTracker
    from test_lifecycle import T0, make_plan

    plan = make_plan()
    plan.setup.meta.update(mover=True, mover_chg=45.0)
    tr = SignalTracker(AppConfig())
    sig = tr.create(plan, T0)
    assert "TOP MOVER: 24h +45.0%" in F.signal_message(sig)
    plan2 = make_plan()
    assert "TOP MOVER" not in F.signal_message(tr.create(plan2, T0))


def test_lite_streams_drop_book_ticker_and_derive_it_from_l2():
    from qse.data.market_data import MarketDataEngine
    from qse.data.order_book import LocalOrderBook

    cfg = AppConfig()
    cfg.binance.lite_streams = "on"
    md = MarketDataEngine(cfg, rest=None)
    st = md.streams_for("BTCUSDT")
    assert md.lite and "btcusdt@depth@500ms" in st and not any("bookTicker" in x for x in st)
    cfg.binance.lite_streams = "off"
    md2 = MarketDataEngine(cfg, rest=None)
    assert not md2.lite and "btcusdt@bookTicker" in md2.streams_for("BTCUSDT")
    book = LocalOrderBook("BTCUSDT")
    book.load_snapshot({"lastUpdateId": 1, "bids": [["99.9", "2"], ["100.0", "1.5"]], "asks": [["100.2", "3"], ["100.1", "0.5"]]})
    bt = book.ticker(123)
    assert (bt.bid, bt.bid_qty, bt.ask, bt.ask_qty, bt.ts) == (100.0, 1.5, 100.1, 0.5, 123)
    assert abs(bt.spread_bps - 0.1 / 100.05 * 1e4) < 1e-9


def test_liquidity_gate_uses_mover_limits_only_for_movers():
    cfg = AppConfig()
    g = FatalGates(cfg)
    qv = np.full(288, 25e6 / 288)
    ctx = types.SimpleNamespace(spread_bps=9.0, v5=types.SimpleNamespace(qv=qv), tags=set())
    normal = g.liquidity(ctx)
    assert any("spread" in x for x in normal)  # 9 bps > max_spread_bps 6
    ctx.tags.add("mover")
    assert g.liquidity(ctx) == []  # 9 bps <= 12, 25M >= 0.6 * 20M
    ctx.spread_bps = math.nan
    ctx.v5.qv = np.full(288, 5e6 / 288)
    assert any("volume" in x for x in g.liquidity(ctx))


def test_plan_gate_rejects_stops_too_tight_for_costs():
    from qse.models import EntryPlan, ExecutionType, RiskMetrics, StopPlan, TargetLevel

    cfg = AppConfig()
    g = FatalGates(cfg)
    ctx = types.SimpleNamespace(price=100.2)
    entry = EntryPlan(100.0, 99.9, 100.1, None, "limit", 99.0, ExecutionType.LIMIT, 0.0, 0.5)
    tp = [TargetLevel(101.0, 1.0, 2.0, 1.6, "level")]

    def risk(risk_net: float) -> RiskMetrics:
        # fees 0.02 + 0.02 price units: 8% of a 0.5 risk, 4% of a 1.0 risk
        return RiskMetrics(0.02, 0.02, 0.05, 0.0, 0.0, 0.0, risk_net, [2.0], [1.6], [1.0], 0.5, [], "prior",
                           0.0, 1.0, 0.8, 10.0, 1.0)

    stop = StopPlan(99.0, 1.0, 1.0, 99.1, "swing", 0.1, 1.5)
    assert not any("too tight" in x for x in g.plan(ctx, entry, stop, tp, risk(1.0)))
    tight = g.plan(ctx, entry, stop, tp, risk(0.4))  # 0.04 / 0.4 = 10% > 8%
    assert any("stop too tight" in x for x in tight)
