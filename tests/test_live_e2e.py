"""End-to-end test of the live engine against a local fake Binance (real archive klines)."""

import asyncio
import logging
import socket

import pytest

from fake_exchange import FakeBinance
from qse.config import AppConfig
from qse.core.app import LiveApp


class _Errors(logging.Handler):
    def __init__(self):
        super().__init__(logging.ERROR)
        self.records = []

    def emit(self, record):
        self.records.append(record)


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


async def _wait(cond, timeout):
    t = 0.0
    while not cond():
        await asyncio.sleep(0.1)
        t += 0.1
        if t > timeout:
            return False
    return True


@pytest.mark.timeout(120)
@pytest.mark.parametrize("ws_client,lite", [("auto", "off"), ("builtin", "on")])
def test_live_engine_end_to_end(fixture_data, tmp_path, ws_client, lite):
    run_live_e2e(fixture_data, tmp_path, ws_client, lite)


def run_live_e2e(fixture_data, tmp_path, ws_client="auto", lite="off"):
    async def run():
        start = int(fixture_data["start"][0]) + 6 * 3_600_000
        fx = FakeBinance(fixture_data, ["BTCUSDT", "ETHUSDT"], start, speed_min_per_s=40)
        port = await fx.start()
        cfg = AppConfig()
        cfg.binance.rest_base_url = f"http://127.0.0.1:{port}"
        cfg.binance.ws_public_url = f"ws://127.0.0.1:{port}/public"
        cfg.binance.ws_market_url = f"ws://127.0.0.1:{port}/market"
        cfg.binance.derivatives_poll_s = 5
        cfg.binance.ws_client = ws_client
        cfg.binance.lite_streams = lite
        cfg.binance.ws_stale_timeout_s = 10
        cfg.telegram.bot_token = "123456:TEST"
        cfg.telegram.chat_id = "1"
        cfg.telegram.api_base = f"http://127.0.0.1:{port}"
        cfg.telegram.min_interval_s = 0.0
        cfg.database.path = str(tmp_path / "live.sqlite3")
        cfg.health.port = _free_port()
        cfg.scanner.min_quote_volume_24h = 1e6
        cfg.scanner.min_book_depth_usd = 1_000
        cfg.scanner.top_n = 2
        cfg.scanner.full_interval_s = 20
        cfg.scanner.fast_interval_s = 1
        cfg.market_risk.stale_data_s = 1e9  # simulated clock runs 40x faster than wall time
        cfg.market_risk.events_file = str(tmp_path / "none.yaml")
        cfg.analysis.eval_delay_s = 0.05
        cfg.learning.models_dir = str(tmp_path / "models")
        fx.inject_gap_at["BTCUSDT"] = start + 20 * 60_000
        app = LiveApp(cfg)
        errs = _Errors()
        logging.getLogger().addHandler(errs)
        task = asyncio.create_task(app.run())
        ok = await _wait(lambda: all(s in app.md.symbols for s in ("BTCUSDT", "ETHUSDT"))
                         and all(b.synced for b in app.md.books.values()) and len(app.md.books) == 2, 30)
        assert ok, "symbols were not added / books not synced"
        snaps_before = fx.depth_snapshots
        fx.start_clock()
        await asyncio.sleep(14)  # ~9 simulated hours
        # health endpoint
        import aiohttp
        async with aiohttp.ClientSession() as s:
            async with s.get(f"http://127.0.0.1:{cfg.health.port}/health") as r:
                health = await r.json()
        app._stop.set()
        await asyncio.wait_for(task, 20)
        await fx.stop()
        logging.getLogger().removeHandler(errs)
        return app, fx, health, errs, snaps_before

    app, fx, health, errs, snaps_before = asyncio.run(run())
    assert not errs.records, [(r.getMessage(), getattr(r, "data", None)) for r in errs.records][:5]
    assert app.eval_stats["evaluations"] >= 60, app.eval_stats
    assert "BTCUSDT" in app.top
    assert fx.depth_snapshots > snaps_before, "sequence gap must trigger an order-book resync"
    assert app.md.symbols["BTCUSDT"].flow is not None and len(app.md.symbols["BTCUSDT"].flow.bars) > 100
    assert health["ws"] and health["evaluator"]["evaluations"] >= 1
    assert app.md.lite == (lite == "on")
    if lite == "on":  # no bookTicker stream: best bid / ask comes from the local L2 book
        assert not any("bookTicker" in s for s in app.md.streams_for("BTCUSDT"))
        assert app.md.symbols["BTCUSDT"].book_ticker is not None
    # every Telegram message the engine sent is a real, complete signal or a status update
    for m in fx.telegram:
        if m["method"] == "sendMessage" and "QUANT SIGNAL" in m.get("text", ""):
            assert "Preferred Entry" in m["text"] and "STOP LOSS" in m["text"] and "TP1:" in m["text"]
