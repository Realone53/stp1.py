"""Signal lifecycle tracking — shared by the live engine and the backtester.

* Pending setups are *not published* until they are actionable: price within the arming
  distance of the preferred entry, not already run away (await retest), and — when the
  strategy requires it — 1m confirmation inside the zone (bounded waiting time).
* After publication: LIMIT fills require a trade-through (queue-position realism);
  MARKET entries fill at the next available price plus slippage.
* Exits: TP limits (maker), stop-market (taker + slippage), break-even after TP1,
  stop to TP1 after TP2, time stop, structural invalidation, opposite structure shift.
* Intra-bar ordering: when one bar touches several critical prices, *both* possible paths
  are simulated and the worse outcome is kept (conservative).
"""

from __future__ import annotations

import copy
import math
from typing import Callable

from qse.config import AppConfig
from qse.models import ConfirmationPolicy, ExecutionType, TradePlan
from qse.models import SignalState as S
from qse.signals.state import Exit, Signal, StateEvent
from qse.utils.ids import signal_id

MicroFn = Callable[[Signal], bool]


class SignalTracker:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.rc = cfg.planning.risk
        self.bt = cfg.backtest

    # ------------------------------------------------------------------ creation / publication
    def create(self, plan: TradePlan, now_ts: int) -> Signal:
        sid = signal_id(plan.symbol, plan.direction.value, plan.setup.strategy, plan.setup.ts)
        expiry = plan.setup.ts + plan.setup.expiry_bars * 300_000
        sig = Signal(id=sid, plan=plan, state=S.RAW_CANDIDATE, created_ts=now_ts, expiry_ts=expiry, updated_ts=now_ts)
        sig.current_stop = plan.stop.price
        sig.transition(S.ANALYZING, now_ts, "candidate received")
        sig.transition(S.SETUP_VALIDATED, now_ts, f"score {plan.score.total:.1f} ({plan.score.grade.value})" if plan.score else "validated")
        return sig

    def through(self, sig: Signal, price: float) -> float:
        tick = sig.plan.setup.meta.get("tick", 0.0)
        return max(self.bt.limit_trade_through_ticks * tick, price * self.bt.limit_trade_through_bps / 1e4)

    def ready_to_publish(self, sig: Signal, price: float, now_ts: int, chased: bool, micro_ok: Callable[[], bool] | None) -> tuple[bool, str]:
        """Decide whether a pending setup is actionable now (it is never published before)."""
        p = sig.plan
        if p.entry.execution is ExecutionType.MARKET:
            return True, "market execution"
        dist = abs(price - p.entry.preferred)
        if dist > p.entry.arm_distance:
            return False, "price not near entry"
        gap = (price - p.entry.preferred) * sig.d  # >0: price still on the favourable side of the limit
        conf = p.setup.confirmation
        if conf is not ConfirmationPolicy.REQUIRED and gap < self.cfg.planning.entry.min_arm_gap_atr * p.entry.arm_distance / max(self.cfg.planning.entry.arm_distance_atr, 1e-9):
            return False, "price at/through the limit: a fresh limit here would be an adverse fill"
        if chased:
            return False, "price already left the zone (await retest)"
        if conf is ConfirmationPolicy.REQUIRED:
            in_zone = p.entry.zone_low - 0.1 * p.stop.distance <= price <= p.entry.zone_high + 0.1 * p.stop.distance
            if not in_zone:
                return False, "waiting for price to reach the zone"
            if sig.zone_touch_ts is None:
                sig.zone_touch_ts = now_ts
            if micro_ok is None or not micro_ok():
                return False, "waiting for 1m confirmation"
            return True, "1m confirmation in zone"
        return True, "armed near entry"

    def publish(self, sig: Signal, now_ts: int, reason: str) -> StateEvent:
        sig.published_ts = now_ts
        sig.armed_ts = now_ts
        sig.expiry_ts = max(sig.expiry_ts, now_ts + 3 * 300_000)  # a published limit stays valid >= 15 minutes
        if sig.plan.entry.execution is ExecutionType.MARKET:
            return sig.transition(S.ENTRY_TRIGGERED, now_ts, reason)
        return sig.transition(S.ENTRY_ARMED, now_ts, reason)

    def confirmation_timed_out(self, sig: Signal, now_ts: int) -> bool:
        if sig.zone_touch_ts is None:
            return False
        return now_ts - sig.zone_touch_ts > self.cfg.strategies.max_confirmation_wait_1m * 60_000

    # ------------------------------------------------------------------ price processing
    def critical_prices(self, sig: Signal) -> list[float]:
        p = sig.plan
        if sig.state.is_filled:
            out = [sig.current_stop]
            if sig.tp_hit < len(p.targets):
                out.append(p.targets[sig.tp_hit].price)
            return out
        return [p.entry.preferred, p.targets[0].price, p.stop.price]

    def on_bar(self, sig: Signal, ts_open: int, o: float, h: float, l: float, c: float, bar_ms: int = 60_000,
               market_fill_price: float | None = None) -> list[StateEvent]:
        """Process one bar of prices for an active signal (conservative intra-bar ordering)."""
        if not sig.is_active:
            return []
        ts_close = ts_open + bar_ms
        crit = [x for x in self.critical_prices(sig) if l <= x <= h]
        paths = [[o, l, h, c], [o, h, l, c]] if len(crit) >= 2 else ([[o, l, h, c]] if c >= o else [[o, h, l, c]])
        if len(paths) == 1:
            return self._run_path(sig, paths[0], ts_open, ts_close, market_fill_price)
        results = []
        for path in paths:
            s2 = copy.deepcopy(sig, {id(sig.plan): sig.plan})
            evs = self._run_path(s2, path, ts_open, ts_close, market_fill_price)
            results.append((self._mark_value(s2, c), s2, evs))
        results.sort(key=lambda x: x[0])
        worst = results[0]
        # copy the worse simulation's state back into the live object
        sig.__dict__.update(worst[1].__dict__)
        return worst[2]

    def on_price(self, sig: Signal, ts: int, price: float) -> list[StateEvent]:
        """Live tick-by-tick processing (trade prices)."""
        return self._run_path(sig, [price], ts, ts, None)

    def _mark_value(self, sig: Signal, mark: float) -> float:
        """Value of the signal (realised + mark-to-market of the remainder), per unit, in price units."""
        realized = sum(e.pnl for e in sig.exits)
        if sig.state.is_filled and sig.fill_price is not None:
            realized += sig.remaining * (mark - sig.fill_price) * sig.d
        return realized

    def _run_path(self, sig: Signal, path: list[float], ts0: int, ts1: int, market_fill: float | None) -> list[StateEvent]:
        evs: list[StateEvent] = []
        p = sig.plan
        d = sig.d
        prev = path[0]
        # MARKET entries fill at the first price after publication
        if sig.state is S.ENTRY_TRIGGERED:
            fill = market_fill if market_fill is not None else path[0]
            fill = fill + d * p.entry.expected_slippage
            evs.append(self._fill(sig, ts0, fill, "market fill"))
        for x in path:
            seg_lo, seg_hi = min(prev, x), max(prev, x)
            if sig.state is S.SETUP_VALIDATED:
                tgt = p.targets[0].price
                if (seg_hi >= tgt) if d > 0 else (seg_lo <= tgt):
                    evs.append(sig.transition(S.MISSED, ts1, "move happened before the setup became actionable"))
                    return evs
            if sig.state in (S.ENTRY_ARMED,):
                tgt = p.targets[0].price
                th = self.through(sig, p.entry.preferred)
                fill_hit = (seg_lo <= p.entry.preferred - th) if d > 0 else (seg_hi >= p.entry.preferred + th)
                tp_hit = (seg_hi >= tgt) if d > 0 else (seg_lo <= tgt)
                # within one monotone segment the order is determined by direction of travel
                moving_up = x >= prev
                if fill_hit and tp_hit:
                    first_fill = (not moving_up) if d > 0 else moving_up
                    if not first_fill:
                        evs.append(sig.transition(S.MISSED, ts1, "TP1 reached before fill"))
                        return evs
                if fill_hit:
                    evs.append(self._fill(sig, ts0, p.entry.preferred, "limit filled (trade-through)"))
                elif tp_hit:
                    evs.append(sig.transition(S.MISSED, ts1, "TP1 reached before fill"))
                    return evs
            if sig.state.is_filled:
                self._excursion(sig, seg_lo, seg_hi)
                evs.extend(self._exits_on_segment(sig, prev, x, ts1))
                if not sig.is_active:
                    return evs
            prev = x
        return evs

    def _fill(self, sig: Signal, ts: int, price: float, reason: str) -> StateEvent:
        sig.fill_ts = ts
        sig.fill_price = price
        sig.remaining = 1.0
        fee_rate = self.rc.maker_fee if sig.plan.entry.execution is ExecutionType.LIMIT else self.rc.taker_fee
        sig.meta["entry_fee"] = price * fee_rate
        return sig.transition(S.ENTRY_FILLED, ts, reason, price=price)

    def _excursion(self, sig: Signal, lo: float, hi: float) -> None:
        e = sig.fill_price
        R = sig.plan.stop.distance
        if e is None or R <= 0:
            return
        d = sig.d
        adverse = (e - lo) if d > 0 else (hi - e)
        favorable = (hi - e) if d > 0 else (e - lo)
        sig.mae_r = max(sig.mae_r, adverse / R)
        sig.mfe_r = max(sig.mfe_r, favorable / R)

    def _exit(self, sig: Signal, ts: int, price: float, fraction: float, reason: str, maker: bool, slippage: float) -> None:
        d = sig.d
        px = price - d * slippage
        fee = px * (self.rc.maker_fee if maker else self.rc.taker_fee)
        entry_fee = sig.meta.get("entry_fee", 0.0)
        pnl = fraction * ((px - sig.fill_price) * d - fee - entry_fee)
        sig.exits.append(Exit(ts, px, fraction, reason, pnl))
        sig.remaining = max(0.0, sig.remaining - fraction)

    def _exits_on_segment(self, sig: Signal, a: float, b: float, ts: int) -> list[StateEvent]:
        evs: list[StateEvent] = []
        p = sig.plan
        d = sig.d
        lo, hi = min(a, b), max(a, b)
        favorable = (b > a) if d > 0 else (b < a)
        stop_hit = (lo <= sig.current_stop) if d > 0 else (hi >= sig.current_stop)
        if not favorable and stop_hit:
            return self._stop_out(sig, ts)
        # favorable segment: take targets in order
        n = len(p.targets)
        fr = p.risk.tp_fractions if p.risk.tp_fractions else [1.0]
        while sig.tp_hit < n:
            t = p.targets[sig.tp_hit]
            th = self.through(sig, t.price)
            reached = (hi >= t.price + th) if d > 0 else (lo <= t.price - th)
            if not reached:
                break
            k = sig.tp_hit
            frac = min(fr[k] if k < len(fr) else sig.remaining, sig.remaining)
            if k == n - 1:
                frac = sig.remaining
            self._exit(sig, ts, t.price, frac, f"TP{k + 1}", maker=True, slippage=0.0)
            sig.tp_hit += 1
            new_state = (S.TP1_HIT, S.TP2_HIT, S.TP3_HIT)[k]
            if k == n - 1:
                evs.append(sig.transition(new_state, ts, f"TP{k + 1}", price=t.price))
                if new_state is not S.TP3_HIT:
                    evs.append(sig.transition(S.CLOSED, ts, f"final target TP{k + 1}"))
                self._finalize(sig)
                return evs
            evs.append(sig.transition(new_state, ts, f"TP{k + 1}", price=t.price))
            # stop management
            if k == 0 and self.rc.move_stop_to_be_after_tp1:
                be = sig.fill_price + d * (sig.meta.get("entry_fee", 0.0) + sig.fill_price * self.rc.maker_fee)
                sig.current_stop = be
            elif k == 1:
                sig.current_stop = p.targets[0].price
        if favorable and stop_hit:
            # favorable move that started beyond the stop (gap); treat as stop
            return evs + self._stop_out(sig, ts)
        return evs

    def _stop_out(self, sig: Signal, ts: int) -> list[StateEvent]:
        evs = []
        slip = sig.plan.risk.slippage_stop
        at_be = sig.tp_hit > 0
        self._exit(sig, ts, sig.current_stop, sig.remaining, "stop" if not at_be else "protective stop", maker=False, slippage=slip)
        if at_be:
            evs.append(sig.transition(S.CLOSED, ts, f"protective stop after TP{sig.tp_hit}"))
        else:
            evs.append(sig.transition(S.STOPPED, ts, "stop loss"))
        self._finalize(sig)
        return evs

    def close_market(self, sig: Signal, ts: int, price: float, reason: str) -> list[StateEvent]:
        if not sig.state.is_filled:
            return []
        self._exit(sig, ts, price, sig.remaining, reason, maker=False, slippage=sig.plan.risk.slippage_stop)
        ev = sig.transition(S.CLOSED, ts, reason)
        self._finalize(sig)
        return [ev]

    def partial_exit(self, sig: Signal, ts: int, price: float, fraction: float, reason: str) -> list[StateEvent]:
        if sig.state is not S.ENTRY_FILLED:
            return []
        self._exit(sig, ts, price, fraction * sig.remaining, reason, maker=False, slippage=sig.plan.risk.slippage_stop)
        sig.current_stop = sig.fill_price + sig.d * (sig.meta.get("entry_fee", 0.0) * 2)
        return [sig.transition(S.PARTIAL_EXIT, ts, reason)]

    def apply_funding(self, sig: Signal, rate: float, price: float) -> None:
        if sig.state.is_filled and math.isfinite(rate):
            cost = sig.remaining * price * rate * sig.d  # long pays positive funding
            sig.funding_paid += cost

    def _finalize(self, sig: Signal) -> None:
        R = sig.plan.risk.risk_net
        total = sum(e.pnl for e in sig.exits) - sig.funding_paid
        sig.realized_r = total / R if R > 0 else 0.0

    # ------------------------------------------------------------------ time / structure
    def on_time(self, sig: Signal, now_ts: int, last_price: float) -> list[StateEvent]:
        evs: list[StateEvent] = []
        if not sig.is_active:
            return evs
        if sig.state is S.SETUP_VALIDATED and (last_price - sig.plan.stop.price) * sig.d <= 0:
            evs.append(sig.transition(S.INVALIDATED, now_ts, "price traded beyond the stop before entry"))
        elif not sig.state.is_filled and now_ts >= sig.expiry_ts:
            evs.append(sig.transition(S.EXPIRED, now_ts, "entry window expired"))
        elif sig.state is S.SETUP_VALIDATED and sig.plan.setup.confirmation is ConfirmationPolicy.REQUIRED and self.confirmation_timed_out(sig, now_ts):
            evs.append(sig.transition(S.EXPIRED, now_ts, "1m confirmation did not arrive in time"))
        elif sig.state.is_filled and sig.fill_ts is not None and now_ts - sig.fill_ts >= self.rc.max_hold_bars_5m * 300_000:
            evs.extend(self.close_market(sig, now_ts, last_price, "time stop"))
        return evs

    def on_structure(self, sig: Signal, now_ts: int, close5: float, opposite_shift: bool, regime_fit: float) -> list[StateEvent]:
        """5m-close checks: structural invalidation, opposite MSS, regime change."""
        if not sig.is_active:
            return []
        p = sig.plan
        d = sig.d
        inv = p.setup.structural_invalidation
        if not sig.state.is_filled:
            if (close5 - inv) * d < 0:
                return [sig.transition(S.INVALIDATED, now_ts, f"5m close beyond invalidation {inv:.8g}")]
            if opposite_shift:
                return [sig.transition(S.CANCELLED, now_ts, "opposite market structure shift")]
            if regime_fit < 0.3:
                return [sig.transition(S.CANCELLED, now_ts, f"regime changed (fit {regime_fit:.2f})")]
            return []
        if opposite_shift and sig.state is S.ENTRY_FILLED and sig.fill_price is not None:
            r_now = (close5 - sig.fill_price) * d / p.stop.distance
            if r_now >= 0.3:
                return self.partial_exit(sig, now_ts, close5, 0.5, "opposite MSS: reduce 50%, stop to break-even")
            return self.close_market(sig, now_ts, close5, "opposite MSS after fill: exit")
        return []


def make_signal_id(plan: TradePlan) -> str:
    return signal_id(plan.symbol, plan.direction.value, plan.setup.strategy, plan.setup.ts)
