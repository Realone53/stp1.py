"""Build the small real-data test fixture from Binance's public archive (data.binance.vision).

Usage: python tests/make_fixture.py   (writes tests/data/fixture.npz)
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from qse.backtest.data_loader import ArchiveClient  # noqa: E402
from qse.models import Timeframe  # noqa: E402
from qse.utils.timeutil import DAY_MS, parse_date  # noqa: E402

START, END = "2026-11-21", "2026-11-24"
WARM = {Timeframe.M1: 1, Timeframe.M5: 4, Timeframe.M15: 7, Timeframe.H1: 12, Timeframe.H4: 40}


def main() -> None:
    ac = ArchiveClient("data_cache")
    s, e = parse_date(START), parse_date(END)
    out = {"start": np.array([s]), "end": np.array([e])}
    for sym in ("BTCUSDT", "ETHUSDT"):
        for tf, w in WARM.items():
            out[f"{sym}_{tf.value}"] = ac.klines(sym, tf, s - w * DAY_MS, e)
        met = ac.metrics(sym, s - DAY_MS, e)
        out[f"{sym}_metrics"] = np.array([[m.ts, m.open_interest, m.open_interest_value, m.top_trader_ls_ratio, m.global_ls_ratio] for m in met])
    path = Path(__file__).parent / "data" / "fixture.npz"
    np.savez_compressed(path, **out)
    print(path, path.stat().st_size)


if __name__ == "__main__":
    main()
