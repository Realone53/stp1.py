import pytest

from qse.config import AppConfig
from qse.models import (ConfirmationPolicy, Direction, EntryPlan, ExecutionType, Grade, RiskMetrics, ScoreCard, Setup,
                        SignalState, StopPlan, TargetLevel, TradePlan, Zone)
from qse.signals.lifecycle import SignalTracker
from qse.signals.state import InvalidTransition

T0 = 1_700_000_100_000 - (1_700_000_100_000 % 300_000)


def make_plan(direction=Direction.LONG, entry=100.0, stop=99.0, tps=(101.5, 103.0), conf=ConfirmationPolicy.PREFERRED):
    d = direction.sign
    setup = Setup("TESTUSDT", direction, "fvg_continuation", "TEST", T0, 10, Zone(entry - 0.2 * d, entry + 0.2 * d, "fvg"),
                  stop + 0.1 * d, "test", "trigger", conf, [], expiry_bars=6, meta={"tick": 0.01})
    e = EntryPlan(entry, min(entry - 0.2 * d, entry + 0.2 * d), max(entry - 0.2 * d, entry + 0.2 * d), None, "t", stop, ExecutionType.LIMIT, 0.0, 1.0)
    s = StopPlan(stop, abs(entry - stop), abs(entry - stop) / entry * 100, stop, "r", 0.1, 1.0)
    tgs = [TargetLevel(p, abs(p - entry) / entry * 100, abs(p - entry), abs(p - entry) * 0.9, "x") for p in tps]
    fr = [0.6, 0.4] if len(tps) == 2 else [1.0]
    risk_net = abs(entry - stop) * 1.05
    r = RiskMetrics(entry * 0.0002, tps[0] * 0.0002, stop * 0.0005, 0.0, 0.01, 0.0, risk_net, [t.rr_gross for t in tgs],
                    [t.rr_net for t in tgs], fr, 0.45, [0.5] * (len(tps) - 1), "prior", 0.1, 1.2, 0.5, 100.0, 1.0)
    sc = ScoreCard(70.0, Grade.B, {}, [], [], 60.0)
    return TradePlan(setup, e, s, tgs, r, sc, "TEST")


def published(plan, ts=T0):
    tr = SignalTracker(AppConfig())
    sig = tr.create(plan, ts)
    tr.publish(sig, ts, "test")
    return tr, sig


def test_limit_needs_trade_through_then_tp_and_breakeven():
    tr, sig = published(make_plan())
    tr.on_bar(sig, T0, 100.5, 100.6, 100.0, 100.4)  # touches 100.0 exactly: no trade-through -> no fill
    assert sig.state is SignalState.ENTRY_ARMED
    tr.on_bar(sig, T0 + 60_000, 100.4, 100.45, 99.95, 100.3)
    assert sig.state is SignalState.ENTRY_FILLED and sig.fill_price == 100.0
    tr.on_bar(sig, T0 + 120_000, 100.3, 101.6, 100.2, 101.4)
    assert sig.state is SignalState.TP1_HIT and sig.current_stop > 100.0  # break-even (+fees)
    tr.on_bar(sig, T0 + 180_000, 101.4, 101.5, 99.9, 100.0)
    assert sig.state is SignalState.CLOSED and "protective" in sig.close_reason
    assert sig.realized_r is not None and sig.realized_r > 0  # TP1 partial locked in


def test_ambiguous_bar_takes_the_worse_path():
    tr, sig = published(make_plan())
    tr.on_bar(sig, T0, 100.3, 100.35, 99.9, 100.2)
    assert sig.state is SignalState.ENTRY_FILLED
    # one bar touches both the stop and TP1 -> conservative: stop first
    tr.on_bar(sig, T0 + 60_000, 100.2, 101.7, 98.9, 101.0)
    assert sig.state is SignalState.STOPPED
    assert sig.realized_r < -0.9


def test_missed_when_tp_before_fill_and_expiry():
    tr, sig = published(make_plan())
    tr.on_bar(sig, T0, 100.3, 101.8, 100.2, 101.6)
    assert sig.state is SignalState.MISSED
    tr2, sig2 = published(make_plan())
    tr2.on_time(sig2, sig2.expiry_ts + 1, 100.5)
    assert sig2.state is SignalState.EXPIRED


def test_short_mirror_and_invalid_transitions():
    plan = make_plan(Direction.SHORT, 100.0, 101.0, (98.5, 97.0))
    tr, sig = published(plan)
    tr.on_bar(sig, T0, 99.7, 100.05, 99.6, 99.8)
    assert sig.state is SignalState.ENTRY_FILLED
    tr.on_bar(sig, T0 + 60_000, 99.8, 99.9, 96.9, 97.1)
    assert sig.state is SignalState.CLOSED and sig.tp_hit == 2
    with pytest.raises(InvalidTransition):
        sig.transition(SignalState.ENTRY_FILLED, T0, "nope")


def test_publication_rules():
    tr = SignalTracker(AppConfig())
    sig = tr.create(make_plan(), T0)
    ok, why = tr.ready_to_publish(sig, 100.02, T0, False, None)
    assert not ok and "adverse" in why  # price at the limit: no instant toxic fill
    ok, _ = tr.ready_to_publish(sig, 100.5, T0, False, None)
    assert ok
    ok, why = tr.ready_to_publish(sig, 100.5, T0, True, None)
    assert not ok and "retest" in why
    sig_r = tr.create(make_plan(conf=ConfirmationPolicy.REQUIRED), T0)
    ok, why = tr.ready_to_publish(sig_r, 100.1, T0, False, lambda: False)
    assert not ok and "confirmation" in why
    ok, _ = tr.ready_to_publish(sig_r, 100.1, T0, False, lambda: True)
    assert ok


def _tracker(**risk):
    cfg = AppConfig()
    for k, v in risk.items():
        setattr(cfg.planning.risk, k, v)
    return SignalTracker(cfg)


def test_break_even_trigger_turns_a_reversal_into_a_flat_exit():
    # SHORT 100 -> stop 101, single TP 97.75 (2.25R): price runs +1.2R, then reverses through the stop
    plan = make_plan(Direction.SHORT, 100.0, 101.0, (97.75,))
    tr = _tracker(be_trigger_r=1.0)
    sig = tr.create(plan, T0)
    assert "SL→BE at +1R" in sig.meta["protect_rule"]
    tr.publish(sig, T0, "t")
    tr.on_bar(sig, T0, 99.7, 100.05, 99.6, 99.8)
    assert sig.state is SignalState.ENTRY_FILLED
    evs = tr.on_bar(sig, T0 + 60_000, 99.8, 99.85, 98.8, 98.9)  # +1.2R
    assert any(e.data.get("kind") == "stop_moved" for e in evs)
    assert sig.meta["protected"] and 99.9 < sig.current_stop < 100.0  # break-even incl. fees
    tr.on_bar(sig, T0 + 120_000, 98.9, 101.5, 98.9, 101.4)
    assert sig.state is SignalState.CLOSED and "profit protection" in sig.close_reason
    assert -0.1 < sig.realized_r <= 0.0
    # without the rule the same path is a full loss
    tr0, sig0 = published(make_plan(Direction.SHORT, 100.0, 101.0, (97.75,)))
    for i, bar in enumerate([(99.7, 100.05, 99.6, 99.8), (99.8, 99.85, 98.8, 98.9), (98.9, 101.5, 98.9, 101.4)]):
        tr0.on_bar(sig0, T0 + i * 60_000, *bar)
    assert sig0.state is SignalState.STOPPED and sig0.realized_r < -0.9


def test_trigger_and_stop_in_one_bar_is_conservative():
    plan = make_plan(Direction.LONG, 100.0, 99.0, (102.25,))
    tr = _tracker(be_trigger_r=1.0)
    sig = tr.create(plan, T0)
    tr.publish(sig, T0, "t")
    tr.on_bar(sig, T0, 100.3, 100.35, 99.9, 100.2)
    tr.on_bar(sig, T0 + 60_000, 100.2, 101.2, 98.8, 100.0)  # +1.2R and the stop in the same bar
    assert sig.state is SignalState.STOPPED and sig.realized_r < -0.9


def test_scale_out_then_target_and_tp1_fraction_tracking():
    plan = make_plan(Direction.LONG, 100.0, 99.0, (102.0,))
    tr = _tracker(scale_out_r=1.0, scale_out_frac=0.5)
    sig = tr.create(plan, T0)
    tr.publish(sig, T0, "t")
    tr.on_bar(sig, T0, 100.3, 100.35, 99.9, 100.2)
    tr.on_bar(sig, T0 + 60_000, 100.2, 101.1, 100.1, 101.0)
    assert sig.state is SignalState.PARTIAL_EXIT and abs(sig.remaining - 0.5) < 1e-9 and sig.meta["protected"]
    tr.on_bar(sig, T0 + 120_000, 101.0, 102.2, 100.9, 102.1)
    assert sig.state is SignalState.CLOSED and sig.tp_hit == 1 and sig.remaining == 0.0
    assert 1.3 < sig.realized_r < 1.5  # half at ~1R + half at ~2R, net of fees


def test_no_second_partial_after_an_opposite_structure_reduction():
    plan = make_plan(Direction.LONG, 100.0, 99.0, (102.5,))
    tr = _tracker(scale_out_r=1.0)
    sig = tr.create(plan, T0)
    tr.publish(sig, T0, "t")
    tr.on_bar(sig, T0, 100.3, 100.35, 99.9, 100.2)
    tr.on_structure(sig, T0 + 300_000, 100.5, True, 1.0)  # opposite MSS while +0.5R: reduce 50%
    assert sig.state is SignalState.PARTIAL_EXIT
    tr.on_bar(sig, T0 + 360_000, 100.5, 101.2, 100.4, 101.1)  # scale-out price: must not partial again
    assert sig.state is SignalState.PARTIAL_EXIT and abs(sig.remaining - 0.5) < 1e-9
