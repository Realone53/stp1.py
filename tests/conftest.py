from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from qse.backtest.feed import ReplayFeed, SymbolHistory  # noqa: E402
from qse.config import AppConfig  # noqa: E402
from qse.data.symbol_data import SymbolData  # noqa: E402
from qse.models import DerivativesSnapshot, SymbolInfo, Timeframe  # noqa: E402

TFS = (Timeframe.M1, Timeframe.M5, Timeframe.M15, Timeframe.H1, Timeframe.H4)
TICK = {"BTCUSDT": 0.1, "ETHUSDT": 0.01}


@pytest.fixture(scope="session")
def fixture_data():
    return dict(np.load(ROOT / "tests" / "data" / "fixture.npz"))


@pytest.fixture()
def cfg():
    c = AppConfig()
    c.telegram.enabled = False
    return c


def make_history(data, sym: str) -> SymbolHistory:
    kl = {tf: data[f"{sym}_{tf.value}"] for tf in TFS}
    met = [DerivativesSnapshot(int(r[0]), r[1], r[2], r[3], r[4]) for r in data[f"{sym}_metrics"]]
    return SymbolHistory(sym, kl, met, [])


def make_feed(data, sym: str, cfg: AppConfig) -> tuple[SymbolData, ReplayFeed, int, int]:
    hist = make_history(data, sym)
    sd = SymbolData.create(SymbolInfo(sym, TICK[sym], 0.001), cfg.analysis)
    feed = ReplayFeed(hist, sd)
    start, end = int(data["start"][0]), int(data["end"][0])
    feed.warm_until(start)
    return sd, feed, start, end
