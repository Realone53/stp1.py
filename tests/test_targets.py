"""Target engine: a fresh (not yet confirmed) extreme caps TP1."""

from types import SimpleNamespace

import numpy as np

from qse.config import AppConfig
from qse.models import ConfirmationPolicy, Direction, EntryPlan, ExecutionType, Regime, Setup, StopPlan, SymbolInfo, Zone
from qse.planning.targets import TargetEngine


class _V(SimpleNamespace):
    def __len__(self):
        return 60


def _ctx(recent_high: float):
    h = np.full(60, 100.2)
    h[-5] = recent_high  # fresh high 5 bars ago (swing logic would not have confirmed it yet)
    zone = Zone(103.0, 103.3, "swing", "1h", 0.8, ["1h swing high"])
    zone.meta["hard"] = True
    return SimpleNamespace(
        atr5=1.0, v5=_V(h=h, l=np.full(60, 99.5)),
        liq=SimpleNamespace(unswept=lambda side, s: [], liq_clusters=[], day_high=float("nan"), day_low=float("nan")),
        levels=SimpleNamespace(resistances=lambda e: [zone], supports=lambda e: []),
        regime=SimpleNamespace(regime=Regime.SIDEWAYS), info=SymbolInfo("TESTUSDT", 0.01, 0.001))


def test_fresh_high_caps_tp1_in_front_of_it():
    cfg = AppConfig()
    eng = TargetEngine(cfg)
    setup = Setup("TESTUSDT", Direction.LONG, "demand_supply_reaction", "T", 0, 0, Zone(99.8, 100.1, "ob"), 99.5, "x", "t",
                  ConfirmationPolicy.PREFERRED, [])
    entry = EntryPlan(100.0, 99.8, 100.1, None, "t", 99.0, ExecutionType.LIMIT, 0.0, 1.0)
    stop = StopPlan(99.0, 1.0, 1.0, 99.0, "r", 0.1, 1.0)
    cost = lambda price, k: (price - 100.0) * 0.95  # noqa: E731
    for recent, expect_cap in ((101.6, True), (100.2, False)):
        ctx = _ctx(recent)
        tg = eng.plan(ctx, setup, entry, stop, cost)
        assert isinstance(tg, list) and tg, tg
        if expect_cap:
            assert tg[0].price < 101.6 and "recent 4h high" in tg[0].reason
        else:
            assert tg[0].price > 102.5  # no fresh obstacle: the 1h swing high zone is the target


def test_entry_proximal_bias_moves_limit_to_the_near_zone_edge():
    import types

    from qse.config import AppConfig
    from qse.models import ConfirmationPolicy, Direction, Setup, SymbolInfo, Zone
    from qse.planning.entry import EntryEngine

    def plan(bias: float, direction: Direction):
        cfg = AppConfig()
        cfg.planning.entry.proximal_bias = bias
        long_ = direction is Direction.LONG
        ctx = types.SimpleNamespace(atr5=10.0, atr1=4.0, price=905.0 if long_ else 855.0, spread_bps=1.0, book=None,
                                    info=SymbolInfo("ZECUSDT", 0.01, 0.0))
        setup = Setup("ZECUSDT", direction, "test", "t", 0, 0, Zone(875.0, 880.0, "demand" if long_ else "supply"),
                      850.0 if long_ else 900.0, "zone", "reaction hold", ConfirmationPolicy.PREFERRED, [],
                      entry_style="ce")
        return EntryEngine(cfg).plan(ctx, setup, None)

    assert plan(0.0, Direction.LONG).preferred == 877.5  # zone mid
    assert plan(1.0, Direction.LONG).preferred == 880.0  # near edge for a long = zone top
    assert plan(0.5, Direction.LONG).preferred == 878.75
    assert plan(1.0, Direction.SHORT).preferred == 875.0  # near edge for a short = zone bottom
