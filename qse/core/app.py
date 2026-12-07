"""Live application orchestrator.

Wires exchange connectivity, market data, the dynamic scanner, the shared signal pipeline,
signal lifecycle management, persistence, Telegram delivery, health monitoring and model
management into one asyncio process with graceful shutdown and automatic recovery.

Signal generation is completely separate from order execution: this process never sends
orders to the exchange.
"""

from __future__ import annotations

import asyncio
import logging
import signal
import time

import numpy as np

from qse.analysis.market_risk import EventCalendar
from qse.config import AppConfig
from qse.core.context import ContextBuilder
from qse.core.pipeline import SignalPipeline
from qse.data.market_data import MarketDataEngine
from qse.exchange.rest import BinanceRest
from qse.learning.registry import ModelRegistry
from qse.models import Bar, Timeframe, Trade
from qse.planning.risk import PriorModel
from qse.monitoring.health import HealthMonitor
from qse.notify.strategy_record import STRATEGY_RECORD
from qse.notify.telegram import TelegramManager
from qse.scanner.universe import Scanner
from qse.signals.manager import SignalManager
from qse.signals.portfolio import PortfolioManager, log_returns
from qse.signals.state import Signal
from qse.storage.database import Database
from qse.swing.engine import SwingEngine

log = logging.getLogger(__name__)



def five_minute_policy(cfg: AppConfig) -> str:
    """One line on which 5m signals reach Telegram (logged and sent to the admin chat at start-up)."""
    n_proven = sum(1 for r in STRATEGY_RECORD.values() if r.get("proven"))
    if cfg.telegram.send_observations:
        txt = ("5m: observations are sent too (telegram.send_observations=true): unproven strategies and negative "
               "expected value, with warning banners")
    else:
        txt = (f"5m: only trade candidates are sent (proven strategy and calibrated EV >= 0); {n_proven} of "
               f"{len(STRATEGY_RECORD)} 5m strategies are proven, the rest are tracked as observations, not sent")
    if cfg.planning.risk.min_ev_r < 0:
        txt += f" · planning.risk.min_ev_r={cfg.planning.risk.min_ev_r:g} lets negative-EV plans through the EV filter"
    return txt

class LiveApp:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.rest = BinanceRest(cfg.binance)
        self.md = MarketDataEngine(cfg, self.rest)
        self.scanner = Scanner(cfg, self.rest)
        self.calendar = EventCalendar(cfg.market_risk.events_file)
        self.builder = ContextBuilder(cfg, self.calendar)
        self.registry = ModelRegistry(cfg.learning.models_dir)
        self.pipeline = SignalPipeline(cfg, self.builder, self.registry.load_active())
        self.portfolio = PortfolioManager(cfg.portfolio, self._returns)
        self.db = Database(cfg.database.path)
        self.tg = TelegramManager(cfg.telegram)
        self.health = HealthMonitor(cfg.health)
        self.signals = SignalManager(cfg, self.pipeline, self.portfolio, self.db, self.tg, self._micro_ok, on_drift=self._on_drift,
                                     shadow_fn=self._shadow, book_fn=self._book)
        self.swing = SwingEngine(cfg, self.rest, self.tg, self.db) if cfg.swing.enabled else None
        self.top: list[str] = []
        self.eval_q: asyncio.Queue[tuple[str, int]] = asyncio.Queue()
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task] = []
        self.eval_stats = {"evaluations": 0, "skipped_data": 0, "last_eval_ms": 0.0, "plans": 0}
        self._ws_down_since: dict[str, float] = {}

    # ------------------------------------------------------------------ lifecycle
    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        for s in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(s, self._stop.set)
            except NotImplementedError:  # pragma: no cover (Windows)
                pass
        if not self.tg.enabled:
            log.warning("Telegram disabled or not configured: signals will only be logged")
        log.info("starting QSE live engine", extra={"data": {"model": self.registry.active_version() or "prior (uncalibrated)",
                                                             "publish_mode": self.cfg.telegram.publish_mode, "shadow": self._shadow(),
                                                             "lite_streams": self.md.lite,
                                                             "movers_n": self.cfg.scanner.movers_n,
                                                             "swing_4h": self.cfg.swing.enabled}})
        if self._shadow():
            log.warning("SHADOW MODE: signals are tracked and stored but NOT sent to Telegram "
                        "(no validated calibration model; run `python main.py backtest` or set telegram.publish_mode)")
        five_m_note = five_minute_policy(self.cfg)
        log.info(five_m_note)
        await self.db.init()
        await self.tg.start()
        self._register_health()
        await self.health.start()
        self.md.bar_callbacks.append(self._on_bar)
        self.md.trade_callbacks.append(self._on_trade)
        await self.md.start()
        await self.signals.restore()
        for sym in self.signals.pinned_symbols() | set(self.cfg.scanner.context_symbols):
            await self.md.add_symbol(sym)
        self._tasks = [
            asyncio.create_task(self._scan_loop(), name="scanner"),
            asyncio.create_task(self._eval_worker(), name="evaluator"),
            asyncio.create_task(self._housekeeping(), name="housekeeping"),
        ]
        if self.swing is not None:
            await self.swing.start()
            self._tasks.append(asyncio.create_task(self.swing.run(self._stop), name="swing"))
        self.tg.admin("QSE live engine started · " + five_m_note)
        await self._stop.wait()
        await self.shutdown()

    async def shutdown(self) -> None:
        log.info("shutting down")
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await self.md.stop()
        await self.health.stop()
        await self.tg.stop()
        await self.db.close()
        await self.rest.close()
        log.info("shutdown complete")

    # ------------------------------------------------------------------ callbacks
    def _on_bar(self, sym: str, tf: Timeframe, bar: Bar) -> None:
        ts = bar.close_time + 1
        if tf is Timeframe.M1:
            asyncio.ensure_future(self.signals.on_minute(sym, bar.close, ts))
        elif tf is Timeframe.M5:
            asyncio.get_running_loop().call_later(self.cfg.analysis.eval_delay_s, self.eval_q.put_nowait, (sym, ts))

    def _on_trade(self, sym: str, tr: Trade) -> None:
        self.signals.on_trade(sym, tr.ts, tr.price)

    def _micro_ok(self, sig: Signal) -> bool:
        sd = self.md.symbols.get(sig.symbol)
        if sd is None:
            return False
        mc = self.builder.micro.confirm(sd.series[Timeframe.M1].view(120), sig.d, sig.plan.setup.poi,
                                        sd.flow.recent(30) if sd.flow else None, sd.book)
        return mc.confirmed

    def _returns(self, sym: str, ts: int) -> np.ndarray | None:
        sd = self.md.symbols.get(sym)
        if sd is None or len(sd.series[Timeframe.M5]) < 40:
            return None
        return log_returns(sd.series[Timeframe.M5].view(self.cfg.portfolio.corr_window_bars + 1).c)

    def _book(self, sym: str):
        sd = self.md.symbols.get(sym)
        return sd.book_ticker if sd is not None else None

    def _shadow(self) -> bool:
        mode = self.cfg.telegram.publish_mode
        if mode == "shadow":
            return True
        if mode == "calibrated_only":
            return isinstance(self.pipeline.risk.model, PriorModel)
        return False

    def _on_drift(self, strategy: str) -> None:
        prev = self.registry.rollback(f"drift detected on {strategy}")
        self.pipeline.set_model(self.registry.load_active())
        msg = f"⚠️ Model drift detected ({strategy}); rolled back to {prev or 'prior (uncalibrated)'}"
        log.warning(msg)
        self.tg.admin(msg)

    # ------------------------------------------------------------------ evaluation
    async def _eval_worker(self) -> None:
        cfg = self.cfg
        while True:
            sym, ts = await self.eval_q.get()
            sd = self.md.symbols.get(sym)
            if sd is None:
                continue
            now = int(time.time() * 1000) + self.rest.server_time_offset_ms
            issues = self.md.data_issues(sym, now)
            m1_last = sd.series[Timeframe.M1].last_open_time + 60_000
            if m1_last < ts:
                issues.append("1m bar for this 5m close not received")
            if issues:
                self.eval_stats["skipped_data"] += 1
                log.info("evaluation skipped (data integrity)", extra={"data": {"symbol": sym, "issues": issues}})
                continue
            t0 = time.perf_counter()
            try:
                btc = self.md.symbols.get(cfg.market_risk.btc_symbol)
                eth = self.md.symbols.get(cfg.market_risk.eth_symbol)
                spread = sd.book_ticker.spread_bps if sd.book_ticker else None
                live_px = sd.last_price if now - sd.last_price_ts < 10_000 else None
                ctx = self.builder.build(sd, btc, eth, live_price=live_px, spread_bps=spread, live=True,
                                         exchange_degraded=self.health.degraded, degraded_reason=self.health.degraded_reason)
                if ctx is None:
                    continue
                mover_chg = self.scanner.movers.get(sym)
                if mover_chg is not None:
                    ctx.tags.add("mover")
                res = self.pipeline.evaluate(ctx, now)
                if mover_chg is not None:
                    for p in res.plans:
                        p.setup.meta["mover"] = True
                        p.setup.meta["mover_chg"] = round(mover_chg, 2)
                if sym not in self.top:
                    res.plans = []  # symbols kept only for tracking open signals do not generate new ones
                self.eval_stats["plans"] += len(res.tradable())
                await self.signals.on_evaluation(res, now)
            except Exception:
                log.exception("evaluation failed for %s", sym)
            finally:
                self.eval_stats["evaluations"] += 1
                self.eval_stats["last_eval_ms"] = round((time.perf_counter() - t0) * 1000, 1)
            await asyncio.sleep(0)

    # ------------------------------------------------------------------ scanner
    async def _scan_loop(self) -> None:
        sc = self.cfg.scanner
        n_perp = sum(1 for i in self.md.infos.values() if i.status == "TRADING" and i.contract_type == "PERPETUAL")
        need = max(1, min(50, int(0.8 * n_perp)))
        for _ in range(30):  # wait for the all-market ticker stream
            if len(self.md.tickers) >= need:
                break
            await asyncio.sleep(1.0)
        if len(self.md.tickers) < need:
            try:
                for d in await self.rest.tickers_24h():
                    self.md.tickers[d["symbol"]] = {"symbol": d["symbol"], "last": float(d["lastPrice"]), "open": float(d["openPrice"]),
                                                    "high": float(d["highPrice"]), "low": float(d["lowPrice"]),
                                                    "quote_volume": float(d["quoteVolume"]), "volume": float(d["volume"]),
                                                    "trades": int(d.get("count", 0)), "change_pct": float(d["priceChangePercent"]), "ts": 0}
            except Exception:
                log.exception("REST ticker fallback failed")
        last_full = 0.0
        while True:
            try:
                if time.monotonic() - last_full >= sc.full_interval_s or not self.top:
                    pinned = self.signals.pinned_symbols()
                    top, added, removed = await self.scanner.scan(self.md.infos, self.md.tickers, pinned)
                    last_full = time.monotonic()
                    for s in sorted(added):
                        await self.md.add_symbol(s)
                    keep = pinned | set(sc.context_symbols) | set(top)
                    for s in sorted(removed):
                        if s not in keep:
                            await self.md.remove_symbol(s)
                    self.top = top
                    await self.db.kv_set("scanner_top", {"ts": int(time.time() * 1000), "top": top,
                                                         "rows": [{"s": r.symbol, "score": round(r.score, 3), "excluded": r.excluded,
                                                                   "atr_pct": r.atr_pct, "rvol": r.rvol, "spread_bps": r.spread_bps}
                                                                  for r in self.scanner.last_rows[:60]]})
                    log.info("scanner TOP updated", extra={"data": {"top": [s for s in top if s not in self.scanner.movers],
                                                                    "movers": self.scanner.movers,
                                                                    "added": sorted(added), "removed": sorted(removed)}})
            except Exception:
                log.exception("scanner iteration failed")
            await asyncio.sleep(sc.fast_interval_s)

    # ------------------------------------------------------------------ housekeeping / health
    async def _housekeeping(self) -> None:
        while True:
            await asyncio.sleep(60)
            self.calendar.reload()
            for sym in self.signals.pinned_symbols():
                if sym not in self.md.symbols:
                    await self.md.add_symbol(sym)

    def _register_health(self) -> None:
        h = self.health
        h.register("ws", self.md.ws.health)
        h.register("rest", lambda: dict(self.rest.stats, weight_usage=round(self.rest.weights.usage, 3),
                                        breakers={k: b.state for k, b in self.rest.breakers.items()}))
        h.register("market_data", lambda: {"symbols": len(self.md.symbols), "degraded": dict(self.md.degraded),
                                           "books_synced": sum(1 for b in self.md.books.values() if b.synced)})
        h.register("signals", self.signals.snapshot)
        h.register("telegram", lambda: dict(self.tg.stats))
        h.register("db", lambda: dict(self.db.stats))
        h.register("scanner", lambda: {"top": self.top, "last_scan": self.scanner.last_scan_ts})
        h.register("evaluator", lambda: dict(self.eval_stats, queue=self.eval_q.qsize()))
        h.register("model", lambda: {"active": self.registry.active_version() or "prior"})

        def ws_check() -> tuple[bool, str]:
            now = time.monotonic()
            for c in self.md.ws.conns:
                if not c.stats.connected:
                    t0 = self._ws_down_since.setdefault(c.name, now)
                    if now - t0 > 30:
                        return False, f"websocket {c.name} down {now - t0:.0f}s"
                else:
                    self._ws_down_since.pop(c.name, None)
            return True, ""

        def data_check() -> tuple[bool, str]:
            now = int(time.time() * 1000)
            syms = list(self.md.symbols)
            if not syms:
                return True, ""
            bad = [s for s in syms if self.md.data_issues(s, now)]
            btc = self.cfg.market_risk.btc_symbol
            if btc in self.md.symbols and self.md.data_issues(btc, now):
                return False, "BTC context data unavailable"
            if len(bad) / len(syms) > self.cfg.health.degraded_symbol_fraction:
                return False, f"{len(bad)}/{len(syms)} symbols with data issues"
            return True, ""

        h.add_check(ws_check)
        h.add_check(data_check)
        h.on_degraded_change.append(lambda bad, why: self.tg.admin(("⚠️ DEGRADED: " + why) if bad else "✅ Engine healthy again"))


async def run_scan_once(cfg: AppConfig) -> int:
    rest = BinanceRest(cfg.binance)
    try:
        infos = await rest.exchange_info()
        tickers = {}
        for d in await rest.tickers_24h():
            tickers[d["symbol"]] = {"symbol": d["symbol"], "last": float(d["lastPrice"]), "open": float(d["openPrice"]),
                                    "high": float(d["highPrice"]), "low": float(d["lowPrice"]), "quote_volume": float(d["quoteVolume"]),
                                    "volume": float(d["volume"]), "trades": int(d.get("count", 0)),
                                    "change_pct": float(d["priceChangePercent"]), "ts": 0}
        sc = Scanner(cfg, rest)
        top, _, _ = await sc.scan(infos, tickers, set())
        print(f"{'symbol':16s} {'score':>6s} {'ATR%15m':>8s} {'RVOL':>6s} {'spread':>7s}  excluded")
        for r in sorted(sc.last_rows, key=lambda r: -r.score)[:40]:
            print(f"{r.symbol:16s} {r.score:6.3f} {r.atr_pct:8.3f} {r.rvol:6.2f} {r.spread_bps:7.2f}  {r.excluded}")
        quality = [s for s in top if s not in sc.movers]
        print(f"TOP ({len(quality)}/{cfg.scanner.top_n}):", ", ".join(quality))
        if len(quality) < cfg.scanner.top_n:
            print(f"Only {len(quality)} symbols passed the liquidity / spread / depth / volatility filters right now "
                  "(reasons in the last column above).")
        if sc.movers:
            print("MOVERS (24h):", ", ".join(f"{s} {c:+.1f}%" for s, c in sc.movers.items()))
        rejected = [r for r in sc.last_rows if r.mover and r.mover_excluded]
        if rejected:
            print("Movers not taken:", ", ".join(f"{r.symbol} {r.change_pct:+.1f}% ({r.mover_excluded})" for r in rejected[:12]))
        return 0
    finally:
        await rest.close()
