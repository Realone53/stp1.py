"""Live Signal Manager.

Turns pipeline output into managed signals: de-duplication, replacement of weaker pending
setups, opposite-direction handling, portfolio checks, publication when actionable,
tick-level lifecycle tracking (fills, targets, stops), Telegram create/edit/reply, atomic
persistence, outcome feedback to the adaptive threshold and drift monitor, and recovery of
active signals after a restart.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import defaultdict
from typing import Any, Callable

from qse.analysis.regime import regime_fit
from qse.config import AppConfig
from qse.core.context import AnalysisContext
from qse.core.pipeline import PipelineResult, SignalPipeline
from qse.learning.drift import DriftMonitor
from qse.models import SignalState, TradePlan
from qse.notify.strategy_record import is_proven, observation_reasons
from qse.planning.risk import max_safe_leverage
from qse.notify.formatter import event_reply, signal_message, status_line
from qse.notify.telegram import TelegramManager
from qse.signals.lifecycle import SignalTracker
from qse.signals.portfolio import PortfolioManager
from qse.signals.state import Signal, StateEvent
from qse.storage.database import Database

log = logging.getLogger(__name__)


class SignalManager:
    def __init__(self, cfg: AppConfig, pipeline: SignalPipeline, portfolio: PortfolioManager, db: Database,
                 telegram: TelegramManager, micro_fn: Callable[[Signal], bool], drift: DriftMonitor | None = None,
                 on_drift: Callable[[str], None] | None = None, shadow_fn: Callable[[], bool] | None = None,
                 book_fn: Callable[[str], Any] | None = None) -> None:
        self.cfg = cfg
        self.pipeline = pipeline
        self.tracker = SignalTracker(cfg)
        self.portfolio = portfolio
        self.db = db
        self.tg = telegram
        self.micro_fn = micro_fn
        self.drift = drift or DriftMonitor(cfg.learning.drift_delta, cfg.learning.drift_lambda, cfg.learning.min_samples)
        self.on_drift = on_drift
        self.shadow_fn = shadow_fn or (lambda: False)
        self.book_fn = book_fn  # symbol -> live BookTicker (best bid / ask) or None
        self.pending: dict[tuple[str, str], Signal] = {}
        self.active: dict[str, Signal] = {}
        self.by_symbol: dict[str, set[str]] = defaultdict(set)
        self.rejections: dict[str, int] = defaultdict(int)
        self._lock = asyncio.Lock()

    # ------------------------------------------------------------------ helpers
    def pinned_symbols(self) -> set[str]:
        return {s.symbol for s in self.active.values()} | {k[0] for k in self.pending}

    def _index(self, sig: Signal) -> None:
        self.by_symbol[sig.symbol].add(sig.id)

    def _drop(self, sig: Signal) -> None:
        self.active.pop(sig.id, None)
        self.by_symbol[sig.symbol].discard(sig.id)
        for k, v in list(self.pending.items()):
            if v.id == sig.id:
                del self.pending[k]

    async def restore(self) -> int:
        sigs = await self.db.load_active()
        for s in sigs:
            if s.published:
                self.active[s.id] = s
                self.portfolio.open(s.id, s.symbol, s.d, s.plan.risk.risk_multiplier, s.published_ts or s.created_ts)
                if s.state.is_filled:
                    self.portfolio.mark_filled(s.id)
            else:
                self.pending[(s.symbol, s.direction.value)] = s
            self._index(s)
        log.info("signals restored", extra={"data": {"active": len(self.active), "pending": len(self.pending)}})
        return len(sigs)

    # ------------------------------------------------------------------ evaluation results
    async def on_evaluation(self, res: PipelineResult, now_ms: int) -> None:
        ctx = res.ctx
        async with self._lock:
            await self._structure_checks(ctx, now_ms)
            for plan in res.tradable():
                await self._consider(plan, ctx, now_ms)

    async def _structure_checks(self, ctx: AnalysisContext, now_ms: int) -> None:
        close5 = float(ctx.v5.c[-1])
        for sid in list(self.by_symbol.get(ctx.symbol, ())):
            sig = self.active.get(sid) or next((p for p in self.pending.values() if p.id == sid), None)
            if sig is None or not sig.is_active:
                continue
            d = sig.d
            opp = any(e.direction == -d and e.kind == "CHOCH" and e.mss and ctx.now_idx - e.idx <= 1 for e in ctx.s5.events[-3:])
            fit = regime_fit(sig.plan.setup.strategy, d, ctx.regime)
            evs = self.tracker.on_structure(sig, now_ms, close5, opp, fit)
            if evs:
                await self._handle(sig, evs)

    async def _consider(self, plan: TradePlan, ctx: AnalysisContext, now_ms: int) -> None:
        pc = self.cfg.portfolio
        sym, dkey = plan.symbol, plan.direction.value
        # 1) active (published) signals on the same symbol
        for sid in list(self.by_symbol.get(sym, ())):
            old = self.active.get(sid)
            if old is None or not old.is_active:
                continue
            if old.direction == plan.direction:
                if not old.state.is_filled and plan.score.total >= old.plan.score.total + pc.replace_margin:
                    evs = [old.transition(SignalState.CANCELLED, now_ms, f"replaced by a stronger setup ({plan.setup.label})")]
                    await self._handle(old, evs)
                else:
                    self.rejections["duplicate"] += 1
                    return
            else:
                if not old.state.is_filled:
                    if plan.score.total >= old.plan.score.total + pc.opposite_replace_margin:
                        evs = [old.transition(SignalState.CANCELLED, now_ms, "opposite setup with higher quality")]
                        await self._handle(old, evs)
                    else:
                        self.rejections["opposite_weaker"] += 1
                        return
                elif pc.close_on_opposite_filled and plan.score.grade.value in ("A+", "A"):
                    evs = self.tracker.close_market(old, now_ms, ctx.price, f"opposite {plan.score.grade.value} signal")
                    await self._handle(old, evs)
                else:
                    self.rejections["opposite_open_position"] += 1
                    return
        # 2) pending (unpublished) setup for the same symbol/direction: keep the better one
        cur = self.pending.get((sym, dkey))
        if cur is not None and cur.is_active:
            if plan.score.total <= cur.plan.score.total:
                return
            cur.transition(SignalState.CANCELLED, now_ms, "replaced by a better pending setup")
            await self.db.save_signal(cur, cur.events[-1:])
            self._drop(cur)
        dec = self.portfolio.check(sym, plan.direction.sign, now_ms)
        if not dec.ok:
            self.rejections["portfolio"] += 1
            log.info("portfolio rejected", extra={"data": {"symbol": sym, "dir": dkey, "reasons": dec.reasons}})
            return
        plan.risk.risk_multiplier = dec.risk_multiplier
        plan.setup.meta["decimals"] = ctx.info.price_decimals()
        sig = self.tracker.create(plan, now_ms)
        rc = self.cfg.planning.risk
        sig.meta["risk_pct"] = rc.account_risk_pct
        far = plan.entry.zone_high if plan.direction.sign > 0 else plan.entry.zone_low   # worst fill in the zone
        if far > 0:
            sig.meta["max_leverage"] = max_safe_leverage(abs(far - plan.stop.price) / far, rc.maintenance_margin_rate,
                                                         rc.liquidation_buffer, rc.max_leverage_display)
        self.pending[(sym, dkey)] = sig
        self._index(sig)
        await self.db.save_signal(sig, sig.events)
        if plan.entry.execution.value == "MARKET":
            await self._try_publish(sig, ctx.price, now_ms)

    # ------------------------------------------------------------------ publication
    async def on_minute(self, sym: str, close: float, now_ms: int) -> None:
        """1m close: expiry / time stops / arming of pending setups."""
        async with self._lock:
            for sid in list(self.by_symbol.get(sym, ())):
                sig = self.active.get(sid) or next((p for p in self.pending.values() if p.id == sid), None)
                if sig is None:
                    continue
                evs = self.tracker.on_time(sig, now_ms, close)
                if evs:
                    await self._handle(sig, evs)
            for key, sig in list(self.pending.items()):
                if key[0] != sym or not sig.is_active:
                    continue
                await self._try_publish(sig, close, now_ms)

    async def _try_publish(self, sig: Signal, price: float, now_ms: int) -> None:
        p = sig.plan
        chased = self.pipeline.gates.chased(price, p.entry, p.stop, p.targets)
        ok, why = self.tracker.ready_to_publish(sig, price, now_ms, chased, lambda: self.micro_fn(sig))
        if not ok:
            return
        dec = self.portfolio.check(sig.symbol, sig.d, now_ms)
        if not dec.ok:
            evs = [sig.transition(SignalState.CANCELLED, now_ms, "portfolio limits at publication: " + "; ".join(dec.reasons))]
            await self._handle(sig, evs)
            return
        ev = self.tracker.publish(sig, now_ms, why)
        if self.book_fn is not None:
            try:
                bt = self.book_fn(sig.symbol)
            except Exception:
                bt = None
            # only a fresh top of book is shown (never a stale or invented quote)
            if bt is not None and bt.bid > 0 and bt.ask >= bt.bid and abs(now_ms - bt.ts) <= 15_000:
                sig.meta["book"] = {"bid": bt.bid, "ask": bt.ask, "spread_bps": (bt.ask - bt.bid) / bt.mid * 1e4, "ts": bt.ts}
        self.pending.pop((sig.symbol, sig.direction.value), None)
        self.active[sig.id] = sig
        self.portfolio.open(sig.id, sig.symbol, sig.d, p.risk.risk_multiplier, now_ms)
        self.pipeline.threshold.record_signal(now_ms)
        obs = observation_reasons(p)
        held = bool(obs) and not self.cfg.telegram.send_observations
        held = held or (self.cfg.telegram.unproven_policy == "suppress" and not is_proven(p.setup.strategy))
        if obs:
            sig.meta["observation"] = obs
        if self.shadow_fn() or held:
            sig.meta["shadow"] = True  # tracked and stored for calibration, not sent
        else:
            msg_id = await self.tg.send(signal_message(sig))
            if isinstance(msg_id, int):
                sig.telegram_msg_id = msg_id
        await self.db.save_signal(sig, [ev])
        log.info("signal published" + (" (shadow)" if sig.meta.get("shadow") else ""), extra={"data": {"id": sig.id, "symbol": sig.symbol, "dir": sig.direction.value,
                                                     "strategy": p.setup.strategy, "score": round(p.score.total, 1),
                                                     "observation": obs,
                                                     "entry": p.entry.preferred, "stop": p.stop.price,
                                                     "tps": [t.price for t in p.targets]}})

    # ------------------------------------------------------------------ ticks
    def on_trade(self, sym: str, ts: int, price: float) -> None:
        for sid in list(self.by_symbol.get(sym, ())):
            sig = self.active.get(sid)
            if sig is None or not sig.is_active:
                continue
            evs = self.tracker.on_price(sig, ts, price)
            if evs:
                # render the Telegram texts now: by the time the handler runs the state may have moved on
                texts = self._render(sig, evs)
                asyncio.ensure_future(self._handle_locked(sig, evs, texts))

    async def _handle_locked(self, sig: Signal, evs: list[StateEvent], texts: tuple[str, str] | None = None) -> None:
        async with self._lock:
            await self._handle(sig, evs, texts)

    @staticmethod
    def _render(sig: Signal, evs: list[StateEvent]) -> tuple[str, str]:
        reason = evs[-1].reason
        return signal_message(sig, status_line(sig, reason)), event_reply(sig, reason, evs[-1].data.get("kind", ""))

    async def _handle(self, sig: Signal, evs: list[StateEvent], texts: tuple[str, str] | None = None) -> None:
        for ev in evs:
            if ev.new is SignalState.ENTRY_FILLED:
                self.portfolio.mark_filled(sig.id)
        if not sig.is_active:
            self.portfolio.close(sig.id, sig.close_ts or int(time.time() * 1000), sig.realized_r, sig.state.value)
            if sig.fill_ts is not None and sig.realized_r is not None:
                hit = sig.tp_hit >= 1
                if self.drift.observe(sig.plan.setup.strategy, hit, sig.plan.risk.p_tp1, sig.close_ts or 0) and self.on_drift:
                    self.on_drift(sig.plan.setup.strategy)
            self._drop(sig)
        await self.db.save_signal(sig, evs)
        if sig.published and sig.telegram_msg_id and self.cfg.telegram.edit_on_update:
            full, reply = texts or self._render(sig, evs)
            self.tg.edit(sig.telegram_msg_id, full)
            if any((e.new.value in self.cfg.telegram.reply_on_events and e.new is not e.old)
                   or (e.data.get("kind") == "stop_moved" and "STOP_MOVED" in self.cfg.telegram.reply_on_events) for e in evs):
                self.tg.send(reply, reply_to=sig.telegram_msg_id)

    def snapshot(self) -> dict:
        return {"pending": len(self.pending), "active": len(self.active),
                "filled": sum(1 for s in self.active.values() if s.state.is_filled), "rejections": dict(self.rejections),
                "portfolio": self.portfolio.snapshot()}
