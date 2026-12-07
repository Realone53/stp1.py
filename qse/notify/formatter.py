"""Telegram message formatting (HTML parse mode)."""

from __future__ import annotations

import html
import math

from qse.models import ConfirmationPolicy, ExecutionType, SignalState
from qse.notify.strategy_record import is_proven, record_line, strategy_record
from qse.signals.state import Signal
from qse.utils.timeutil import fmt_hm, fmt_ts

STATUS_TEXT = {
    SignalState.ENTRY_ARMED: "⏳ ARMED — waiting for entry",
    SignalState.ENTRY_TRIGGERED: "⚡ TRIGGERED — market entry",
    SignalState.ENTRY_FILLED: "✅ ENTRY FILLED",
    SignalState.PARTIAL_EXIT: "🟡 PARTIAL EXIT",
    SignalState.TP1_HIT: "🎯 TP1 HIT — stop to break-even",
    SignalState.TP2_HIT: "🎯 TP2 HIT — stop to TP1",
    SignalState.TP3_HIT: "🏁 TP3 HIT — closed",
    SignalState.CLOSED: "🏁 CLOSED",
    SignalState.STOPPED: "🛑 STOPPED OUT",
    SignalState.INVALIDATED: "❌ INVALIDATED",
    SignalState.EXPIRED: "⌛ EXPIRED — entry not reached",
    SignalState.CANCELLED: "🚫 CANCELLED",
    SignalState.MISSED: "💨 MISSED — moved without a fill (await new retest)",
}


def esc(s: str) -> str:
    return html.escape(str(s), quote=False)


def px(sig: Signal, p: float | None) -> str:
    if p is None:
        return "-"
    dec = sig.plan.setup.meta.get("decimals")
    if dec is None:
        tick = sig.plan.setup.meta.get("tick", 0.0) or 0.0
        dec = 0
        if 0 < tick < 1:
            s = f"{tick:.10f}".rstrip("0")
            dec = len(s.split(".")[1]) if "." in s else 0
        elif tick == 0:
            dec = 2 if p >= 10 else 6
    return f"{p:,.{dec}f}"


def signal_message(sig: Signal, status_line: str | None = None) -> str:
    p = sig.plan
    s = p.setup
    e = p.entry
    st = p.stop
    r = p.risk
    sc = p.score
    long_ = p.direction.sign > 0
    head = "🚀 QUANT SIGNAL — LONG" if long_ else "🔻 QUANT SIGNAL — SHORT"
    lines: list[str] = []
    if status_line:
        lines += [f"<b>STATUS: {esc(status_line)}</b>", ""]
    lines += [f"<b>{head}</b>"]
    rec = strategy_record(s.strategy)
    if not is_proven(s.strategy):
        why = f"backtest avg {rec['avg_r']:+.2f}R per trade" if rec else "no backtest record yet"
        lines.append(f"⚠️ <b>UNPROVEN STRATEGY</b> ({why}) — observation only, not a trade candidate")
    if r.calibration_n > 0:
        if r.expected_value_r < 0:
            lines.append(f"⚠️ <b>NEGATIVE EXPECTED VALUE ({r.expected_value_r:+.2f}R)</b> — observation only, not a trade candidate")
        else:
            lines.append(f"ℹ️ Model EV {r.expected_value_r:+.2f}R (estimate only — an edge is not proven out-of-sample)")
    lines.append("")
    lines.append(f"Symbol: #{esc(p.symbol)}")
    lines.append("Timeframe: 5m")
    lines.append(f"Market Regime: {esc(p.regime_label)}")
    label = s.label + (" + " + s.meta["also"][0] if s.meta.get("also") else "")
    lines.append(f"Strategy: {esc(label)}")
    lines.append(esc(record_line(s.strategy)))
    if s.meta.get("mover"):
        lines.append(f"⚡ TOP MOVER: 24h {float(s.meta.get('mover_chg', 0.0)):+.1f}% — high volatility, reduce position size")
    lines.append("")
    if sc is not None:
        lines.append(f"Quality Score: <b>{math.floor(sc.total)}/100</b> ({sc.grade.value})")
    if r.calibration_n > 0:
        lines.append(f"Confidence: CALIBRATED (n={r.calibration_n}, P(TP1)={r.p_tp1 * 100:.0f}%)")
    else:
        lines.append(f"Confidence: PRIOR — uncalibrated (driftless P(TP1)≈{r.p_tp1 * 100:.0f}%)")
    lines += ["", "<b>📍 ENTRY PLAN</b>"]
    lines.append(f"Preferred Entry: {px(sig, e.preferred)}")
    lines.append(f"Entry Zone: {px(sig, e.zone_low)} – {px(sig, e.zone_high)}")
    if e.alternative is not None:
        lines.append(f"Alternative Entry: {px(sig, e.alternative)}")
    bk = sig.meta.get("book")
    if bk:
        lines.append(f"Book at publication: bid {px(sig, bk['bid'])} / ask {px(sig, bk['ask'])} · spread {bk['spread_bps']:.1f} bps")
    lines.append(f"Execution: {e.execution.value}")
    trig = e.trigger
    if s.confirmation is ConfirmationPolicy.REQUIRED:
        trig += " (published only after the 1m confirmation)"
    elif "1m confirmation" in trig:
        trig = trig.replace(" + 1m confirmation", "").replace("1m confirmation", "").strip(" +") + \
            " — resting limit; 1m confirmation is not awaited"
    lines.append(f"Entry Trigger: {esc(trig)}")
    if e.execution is ExecutionType.LIMIT:
        lines.append(f"Valid Until: {fmt_hm(sig.expiry_ts)}")
    lines += ["", "<b>🛑 STOP LOSS</b>"]
    lines.append(f"{px(sig, st.price)}  ({'-' if long_ else '+'}{st.pct:.2f}%, {st.atr_multiple:.1f} ATR)")
    if sig.meta.get("protected") and sig.state.is_filled:
        lines.append(f"🛡 Stop now: {px(sig, sig.current_stop)} (break-even — profit protection)")
    lines.append(f"Structural Invalidation: {px(sig, s.structural_invalidation)}")
    lines.append(f"Basis: {esc(st.reason)}")
    lev = r.leverage_needed
    lines.append(f"Sizing: {r.risk_multiplier * 100:.0f}% of base risk → notional ≈ {lev:.1f}× equity per {sig.meta.get('risk_pct', 1.0):g}% account risk")
    if sig.meta.get("max_leverage"):
        lines.append(f"Max leverage: {int(sig.meta['max_leverage'])}× isolated — more can liquidate the position before "
                     "the stop is reached")
    lines += ["", "<b>🎯 TAKE PROFIT</b>"]
    for i, t in enumerate(p.targets):
        lines.append(f"TP{i + 1}: {px(sig, t.price)} ({'+' if long_ else '-'}{t.pct:.2f}%) — {t.rr_gross:.2f}R — {esc(t.reason)}")
    if r.rr_net:
        lines.append("Net R/R (fees+slippage): " + " / ".join(f"{x:.2f}R" for x in r.rr_net))
    plan_bits = []
    for i, f in enumerate(r.tp_fractions):
        plan_bits.append(f"TP{i + 1} {f * 100:.0f}%")
    if plan_bits:
        lines.append("Exits: " + " · ".join(plan_bits) + (" · SL→BE after TP1" if len(p.targets) > 1 else ""))
    if sig.meta.get("protect_rule"):
        lines.append(f"Profit protection: {esc(sig.meta['protect_rule'])}")
    if r.calibration_n > 0:
        lines.append(f"Expected Value: {r.expected_value_r:+.2f}R (calibrated)")
    else:
        lines.append("Expected Value: n/a until the model is calibrated on outcomes")
    if sc is not None:
        lines += ["", "<b>📊 MARKET EVIDENCE</b>"]
        for text, pts in sc.positives[:6]:
            lines.append(f"• {esc(text)}")
        if sc.negatives:
            lines += ["", "<b>⚖️ RISKS</b>"]
            for text, pts in sc.negatives[:3]:
                lines.append(f"• {esc(text)}")
    lines += ["", "<b>⚠️ INVALIDATION</b>"]
    lines.append(f"Before entry: setup cancelled on a 5m close {'below' if long_ else 'above'} "
                 f"{px(sig, s.structural_invalidation)} ({esc(s.invalidation_reason)}).")
    lines.append(f"After entry: the stop {px(sig, sig.current_stop)} manages the risk (do not widen it).")
    lines += ["", f"Signal ID: <code>{esc(sig.id)}</code>", f"Generated At: {fmt_ts(sig.published_ts or sig.created_ts)}"]
    return "\n".join(lines)


def status_line(sig: Signal, reason: str = "") -> str:
    base = STATUS_TEXT.get(sig.state, sig.state.value)
    extra = ""
    if sig.state is SignalState.ENTRY_FILLED and sig.fill_price is not None:
        extra = f" @ {px(sig, sig.fill_price)}"
    if sig.meta.get("protected") and sig.state.is_filled and sig.tp_hit == 0:
        extra += " · 🛡 stop at break-even"
    if sig.realized_r is not None and sig.state.is_terminal:
        extra += f" | result {sig.realized_r:+.2f}R"
    if reason and sig.state in (SignalState.INVALIDATED, SignalState.CANCELLED, SignalState.CLOSED, SignalState.PARTIAL_EXIT):
        extra += f" — {reason}"
    return base + extra


def event_reply(sig: Signal, reason: str, kind: str = "") -> str:
    if kind == "stop_moved":
        head = f"🛡 {reason} — new stop {px(sig, sig.current_stop)}"
    else:
        head = status_line(sig, reason)
    return f"{esc(head)}\n#{esc(sig.symbol)} · <code>{esc(sig.id)}</code>"
