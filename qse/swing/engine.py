"""Live 4h swing signal engine: scans the top USDT perpetuals at every 4h close, publishes setups to
Telegram and follows each signal on 1m klines (TP1 -> break-even -> TP2 / stop / time exit).

It never sends orders. State (open signals, recent history, de-duplication keys) is kept in the
SQLite key-value table so a restart resumes tracking.
"""

from __future__ import annotations

import asyncio
import html
import logging
import math
import time
from typing import Any

import numpy as np

from qse.config import AppConfig
from qse.planning.risk import max_safe_leverage
from qse.swing.core import (SW_BAR_MS, SwingSetup, SwingSignal, sw_ema, sw_rsi, swing_detect, swing_make_signal,
                            swing_update)
from qse.utils.timeutil import fmt_ts

log = logging.getLogger(__name__)

SWING_EVIDENCE = ("Backtest, top-60 USDT perps, fees incl., avg per signal: 2024 −0.01R · 2025 +0.17R · 2026 (Jan–Nov) "
                  "+0.19R, ≈55% winners. Taking max 10 at once: +0.01 / +0.07 / +0.07R, worst drawdown ≈48R. "
                  "Works while altcoins trend down; flat in the 2024 bull market. Not a guarantee.")


def _sw_decimals(tick: float, price: float) -> int:
    if 0 < tick < 1:
        s = f"{tick:.10f}".rstrip("0")
        return len(s.split(".")[1]) if "." in s else 0
    if tick >= 1:
        return 0
    return 2 if price >= 10 else 6


def _sw_px(v: float, dec: int) -> str:
    return f"{v:,.{dec}f}"


def swing_message(cfg: AppConfig, sig: SwingSignal, tick: float = 0.0) -> str:
    sc = cfg.swing
    rc = cfg.planning.risk
    dec = _sw_decimals(tick, sig.entry)
    side = "SHORT" if sig.direction < 0 else "LONG"
    risk_pct = sig.risk / sig.entry * 100
    notional = sc.risk_pct / risk_pct * 100 if risk_pct > 0 else 0.0
    pct = lambda p: (p - sig.entry) / sig.entry * 100  # noqa: E731
    trend = "EMA50 < EMA200, close < EMA200" if sig.direction < 0 else "EMA50 > EMA200, close > EMA200"
    trig = (f"RSI14 back below {sc.rsi_short_level:.0f} ({sig.meta.get('rsi_prev', 0):.0f} → {sig.rsi:.0f})" if sig.direction < 0
            else f"RSI14 back above {sc.rsi_long_level:.0f} ({sig.meta.get('rsi_prev', 0):.0f} → {sig.rsi:.0f})")
    lines = [
        f"<b>🌊 SWING SIGNAL — {side} (4h)</b>",
        "",
        f"Symbol: #{html.escape(sig.symbol)}",
        "Timeframe: 4h · holding up to " f"{sc.max_hold_hours / 24:.0f} days",
        f"Setup: {'fade the relief rally inside a 4h downtrend' if sig.direction < 0 else 'buy the dip inside a 4h uptrend'}",
        f"• Trend: {trend}",
        f"• Trigger: {trig} on the 4h close {fmt_ts(sig.setup_bar_ts + SW_BAR_MS)}",
        "",
        "<b>📍 ENTRY</b>",
        f"Entry: {_sw_px(sig.entry, dec)} (market, now)",
        "",
        "<b>🛑 STOP LOSS</b>",
        f"{_sw_px(sig.stop, dec)}  ({pct(sig.stop):+.2f}%, {sig.risk / sig.atr:.1f} ATR4h) — beyond the last 3 bars "
        f"{'high' if sig.direction < 0 else 'low'} + 0.5 ATR",
        f"Sizing: risk {sc.risk_pct:g}% of the account → notional ≈ {notional:.0f}% of equity",
        f"Max leverage: {max_safe_leverage(sig.risk / sig.entry, rc.maintenance_margin_rate, rc.liquidation_buffer, rc.max_leverage_display)}× "
        "isolated — more can liquidate the position before the stop is reached",
        "",
        "<b>🎯 TAKE PROFIT</b>",
        f"TP1: {_sw_px(sig.tp1, dec)} ({pct(sig.tp1):+.2f}%) — {sc.tp1_r:g}R · close {sig.tp1_frac * 100:.0f}%, then stop → break-even",
        f"TP2: {_sw_px(sig.tp2, dec)} ({pct(sig.tp2):+.2f}%) — {sc.tp2_r:g}R · close the rest",
        f"Time exit: {fmt_ts(sig.expiry_ts)} at market if neither is hit",
        "",
        "<b>📊 EVIDENCE</b>",
        html.escape(SWING_EVIDENCE),
        f"⚠️ Max {sc.max_open} swing signals open at once; they are correlated (altcoins move together).",
        "",
        f"Signal ID: <code>{html.escape(sig.id)}</code>",
        f"Generated At: {fmt_ts(sig.created_ts)}",
    ]
    return "\n".join(lines)


def swing_reply(sig: SwingSignal, kind: str, price: float, tick: float = 0.0) -> str:
    dec = _sw_decimals(tick, sig.entry)
    tag = f"#{sig.symbol} {('SHORT' if sig.direction < 0 else 'LONG')} 4h ({sig.id})"
    if kind == "TP1":
        return (f"✅ TP1 hit @ {_sw_px(price, dec)} — {tag}\n{sig.tp1_frac * 100:.0f}% closed; stop moved to break-even "
                f"{_sw_px(sig.stop, dec)}. Remaining target TP2 {_sw_px(sig.tp2, dec)}.")
    res = f"result {sig.realized_r:+.2f}R (fees incl.)"
    if kind == "TP2":
        return f"🎯 TP2 hit @ {_sw_px(price, dec)} — {tag}\nSignal closed, {res}."
    if kind == "BE_STOP":
        return f"🛡 Break-even stop hit @ {_sw_px(price, dec)} — {tag}\nSignal closed after TP1, {res}."
    if kind == "STOP":
        return f"🛑 Stop loss hit @ {_sw_px(price, dec)} — {tag}\nSignal closed, {res}."
    if kind == "TIME":
        return f"⏱ Time exit @ {_sw_px(price, dec)} — {tag}\nHolding limit reached, {res}."
    return f"{kind} @ {_sw_px(price, dec)} — {tag}"


class SwingEngine:
    STATE_KEY = "swing_state"

    def __init__(self, cfg: AppConfig, rest, tg=None, db=None) -> None:
        self.cfg = cfg
        self.sc = cfg.swing
        self.rest = rest
        self.tg = tg
        self.db = db
        self.open: list[SwingSignal] = []
        self.history: list[dict[str, Any]] = []
        self.seen: list[str] = []
        self.info: dict[str, Any] = {}
        self.stats = {"scans": 0, "signals": 0, "last_scan_ms": 0, "errors": 0}

    # ------------------------------------------------------------------ state
    async def start(self) -> None:
        if self.db is not None:
            st = await self.db.kv_get(self.STATE_KEY) or {}
            self.open = [SwingSignal.from_dict(d) for d in st.get("open", [])]
            self.history = st.get("history", [])
            self.seen = st.get("seen", [])
            if self.open:
                log.info("swing signals restored", extra={"data": {"open": [s.id for s in self.open]}})

    async def _save(self) -> None:
        if self.db is not None:
            await self.db.kv_set(self.STATE_KEY, {"open": [s.to_dict() for s in self.open], "history": self.history[-300:],
                                                  "seen": self.seen[-1000:]})

    def tick(self, sym: str) -> float:
        i = self.info.get(sym)
        return float(getattr(i, "tick_size", 0.0) or 0.0) if i is not None else 0.0

    # ------------------------------------------------------------------ universe + scan
    async def universe(self) -> list[str]:
        if not self.info:
            self.info = await self.rest.exchange_info()
        excl = set(self.cfg.scanner.exclude_symbols)
        rows = []
        for t in await self.rest.tickers_24h():
            s = t.get("symbol", "")
            i = self.info.get(s)
            if i is None or s in excl or not s.endswith("USDT"):
                continue
            if getattr(i, "contract_type", "PERPETUAL") not in ("PERPETUAL", "") or getattr(i, "status", "TRADING") not in ("TRADING", ""):
                continue
            qv = float(t.get("quoteVolume", 0.0) or 0.0)
            if qv >= self.sc.min_quote_volume_24h:
                rows.append((qv, s))
        rows.sort(reverse=True)
        return [s for _, s in rows[: self.sc.universe_top_n]]

    async def evaluate(self, sym: str, now_ms: int) -> tuple[SwingSetup | None, dict[str, Any]]:
        """Setup on the last *closed* 4h bar (if any) and a status snapshot for the watchlist."""
        bars = await self.rest.klines(sym, "4h", limit=max(self.sc.history_bars, self.sc.min_history_bars + 1))
        closed = [b for b in bars if b.close_time < now_ms]
        live_px = bars[-1].close if bars else math.nan
        snap: dict[str, Any] = {"symbol": sym, "bars": len(closed), "price": live_px}
        if len(closed) < self.sc.min_history_bars:
            snap["note"] = "history too short"
            return None, snap
        t = np.array([b.open_time for b in closed], dtype=np.int64)
        h = np.array([b.high for b in closed])
        l = np.array([b.low for b in closed])
        c = np.array([b.close for b in closed])
        setups = swing_detect(self.sc, sym, t, h, l, c)
        es, ef, r = sw_ema(c, self.sc.ema_slow), sw_ema(c, self.sc.ema_fast), sw_rsi(c, self.sc.rsi_period)
        snap.update({"downtrend": bool(ef[-1] < es[-1] and c[-1] < es[-1]), "uptrend": bool(ef[-1] > es[-1] and c[-1] > es[-1]),
                     "rsi": float(r[-1]), "last_close_ts": int(t[-1]) + SW_BAR_MS})
        last = setups[-1] if setups and setups[-1].bar_open_ts == int(t[-1]) else None
        return last, snap

    async def scan_once(self, now_ms: int | None = None, publish: bool = True) -> tuple[list[SwingSignal], list[dict[str, Any]]]:
        now_ms = now_ms or int(time.time() * 1000)
        uni = await self.universe()
        new: list[SwingSignal] = []
        snaps: list[dict[str, Any]] = []
        open_syms = {s.symbol for s in self.open}
        for sym in uni:
            try:
                setup, snap = await self.evaluate(sym, now_ms)
            except Exception as e:  # one bad symbol must not stop the scan
                self.stats["errors"] += 1
                log.warning("swing evaluate failed", extra={"data": {"symbol": sym, "error": repr(e)}})
                continue
            snaps.append(snap)
            if setup is None:
                continue
            key = f"{sym}:{setup.bar_open_ts}"
            late = now_ms - (setup.bar_open_ts + SW_BAR_MS)
            snap["setup"] = "SHORT" if setup.direction < 0 else "LONG"
            if key in self.seen or sym in open_syms or late > 30 * 60_000:
                continue
            if len(self.open) >= self.sc.max_open:
                snap["skipped"] = "max open swing signals reached"
                continue
            entry = float(snap["price"]) if math.isfinite(snap["price"]) else setup.close
            sig = swing_make_signal(self.sc, setup, entry, now_ms, self.tick(sym))
            sig.meta["rsi_prev"] = setup.rsi_prev
            sig.last_check_ts = now_ms - now_ms % 60_000
            self.seen.append(key)
            new.append(sig)
            if publish:
                self.open.append(sig)
                open_syms.add(sym)
                self.stats["signals"] += 1
                log.info("swing signal", extra={"data": {"id": sig.id, "symbol": sym, "entry": sig.entry, "stop": sig.stop,
                                                         "tp1": sig.tp1, "tp2": sig.tp2}})
                if self.tg is not None:
                    try:
                        sig.msg_id = await self.tg.send(swing_message(self.cfg, sig, self.tick(sym)))
                    except Exception as e:
                        log.warning("swing telegram send failed: %r", e)
        self.stats["scans"] += 1
        self.stats["last_scan_ms"] = now_ms
        if publish:
            await self._save()
        return new, snaps

    # ------------------------------------------------------------------ tracking
    async def track_once(self, now_ms: int | None = None) -> list[tuple[SwingSignal, str, float]]:
        now_ms = now_ms or int(time.time() * 1000)
        out = []
        for sig in list(self.open):
            minutes = int((now_ms - sig.last_check_ts) / 60_000) + 2
            if minutes < 2:
                continue
            try:
                bars = await self.rest.klines(sig.symbol, "1m", limit=min(1000, max(minutes, 2)))
            except Exception as e:
                self.stats["errors"] += 1
                log.warning("swing track failed", extra={"data": {"symbol": sig.symbol, "error": repr(e)}})
                continue
            rows = [(b.open_time, b.open, b.high, b.low, b.close) for b in bars if b.close_time < now_ms]
            for kind, price, ts in swing_update(self.sc, sig, rows):
                out.append((sig, kind, price))
                log.info("swing event", extra={"data": {"id": sig.id, "event": kind, "price": price, "r": round(sig.realized_r, 3)}})
                if self.tg is not None:
                    try:
                        self.tg.send(swing_reply(sig, kind, price, self.tick(sig.symbol)), reply_to=sig.msg_id)
                    except Exception as e:
                        log.warning("swing telegram reply failed: %r", e)
            if sig.status != "OPEN":
                self.open.remove(sig)
                self.history.append({"id": sig.id, "symbol": sig.symbol, "direction": sig.direction, "created_ts": sig.created_ts,
                                     "close_ts": sig.close_ts, "reason": sig.close_reason, "r": round(sig.realized_r, 4),
                                     "tp_hit": sig.tp_hit})
        if out:
            await self._save()
        return out

    # ------------------------------------------------------------------ loop
    async def run(self, stop: asyncio.Event) -> None:
        log.info("swing engine started", extra={"data": {"direction": self.sc.direction, "top_n": self.sc.universe_top_n,
                                                         "open": len(self.open)}})
        next_scan = 0.0
        while not stop.is_set():
            now = time.time()
            if now >= next_scan:
                bar_close = (int(now * 1000) // SW_BAR_MS) * SW_BAR_MS
                if int(now * 1000) - bar_close >= self.sc.scan_delay_s * 1000:
                    try:
                        await self.scan_once()
                    except Exception as e:
                        self.stats["errors"] += 1
                        log.warning("swing scan failed: %r", e)
                        await asyncio.sleep(30)
                        continue
                    next_scan = (bar_close + SW_BAR_MS) / 1000 + self.sc.scan_delay_s
                else:
                    next_scan = bar_close / 1000 + self.sc.scan_delay_s
            try:
                await self.track_once()
            except Exception as e:
                self.stats["errors"] += 1
                log.warning("swing tracking failed: %r", e)
            try:
                await asyncio.wait_for(stop.wait(), timeout=max(5.0, min(self.sc.check_interval_s, next_scan - time.time())))
            except asyncio.TimeoutError:
                pass


async def run_swing_scan(cfg: AppConfig) -> int:
    """One-off scan printed to the console (no Telegram, no state change)."""
    from qse.exchange.rest import BinanceRest

    rest = BinanceRest(cfg.binance)
    eng = SwingEngine(cfg, rest)
    now = int(time.time() * 1000)
    try:
        new, snaps = await eng.scan_once(now, publish=False)
    except Exception as e:  # network / exchange errors: explain instead of a traceback
        print(f"4h swing scan failed: {str(e)[:300]}")
        if "451" in str(e):
            print("HTTP 451: Binance blocks this network location. Run it from a network that can reach Binance.")
        return 1
    finally:
        await rest.close()
    print(f"\n4h swing scan — {fmt_ts(now)} — universe {len(snaps)} symbols (direction: {cfg.swing.direction})")
    print("Signals on the last closed 4h bar:" if new else "No new signal on the last closed 4h bar.")
    for s in new:
        print(f"  {s.symbol:14s} {'SHORT' if s.direction < 0 else 'LONG'} entry {s.entry:.6g} stop {s.stop:.6g} "
              f"TP1 {s.tp1:.6g} TP2 {s.tp2:.6g}")
    lvl = cfg.swing.rsi_short_level
    watch = sorted([x for x in snaps if x.get("downtrend") and math.isfinite(x.get("rsi", math.nan)) and x["rsi"] > lvl],
                   key=lambda x: x["rsi"])
    print(f"\nWatchlist — 4h downtrend with RSI above {lvl:.0f} (a SHORT fires when a 4h bar closes back at/below {lvl:.0f}):")
    for x in watch[:15]:
        print(f"  {x['symbol']:14s} RSI {x['rsi']:5.1f}  price {x['price']:.6g}")
    if not watch:
        print("  (none right now)")
    dn = sum(1 for x in snaps if x.get("downtrend"))
    print(f"\nMarket breadth: {dn}/{len(snaps)} symbols in a 4h downtrend.")
    return 0
