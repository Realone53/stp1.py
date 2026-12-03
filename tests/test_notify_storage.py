import asyncio

from qse.config import AppConfig
from qse.models import SignalState
from qse.notify import formatter as F
from qse.signals.lifecycle import SignalTracker
from qse.storage.database import Database
from test_lifecycle import T0, make_plan


def test_message_contains_required_sections_and_escapes_html():
    plan = make_plan()
    plan.setup.label = "SWEEP <&> RECLAIM"
    tr = SignalTracker(AppConfig())
    sig = tr.create(plan, T0)
    tr.publish(sig, T0, "x")
    msg = F.signal_message(sig)
    for part in ("QUANT SIGNAL — LONG", "#TESTUSDT", "ENTRY PLAN", "Preferred Entry", "Entry Zone", "Execution: LIMIT",
                 "STOP LOSS", "Structural Invalidation", "TAKE PROFIT", "TP1:", "TP2:", "INVALIDATION", "Signal ID",
                 "PRIOR — uncalibrated"):
        assert part in msg, part
    assert "SWEEP &lt;&amp;&gt; RECLAIM" in msg
    assert "EXPECTED VALUE" not in msg.upper().split("TAKE PROFIT")[0]  # uncalibrated: no EV banner
    plan.risk.calibration_n, plan.risk.expected_value_r = 26603, -0.22
    assert "NEGATIVE EXPECTED VALUE (-0.22R)" in F.signal_message(sig)
    plan.risk.expected_value_r = 0.15
    assert "Positive expected value (+0.15R" in F.signal_message(sig)
    plan.risk.calibration_n = 0
    tr.on_bar(sig, T0, 100.3, 100.35, 99.9, 100.2)
    edited = F.signal_message(sig, F.status_line(sig))
    assert edited.startswith("<b>STATUS: ✅ ENTRY FILLED")


def test_signal_persistence_roundtrip(tmp_path):
    async def run():
        db = Database(str(tmp_path / "t.sqlite3"))
        await db.init()
        tr = SignalTracker(AppConfig())
        sig = tr.create(make_plan(), T0)
        tr.publish(sig, T0, "armed")
        sig.telegram_msg_id = 42
        await db.save_signal(sig, sig.events)
        tr.on_bar(sig, T0, 100.3, 100.35, 99.9, 100.2)
        await db.save_signal(sig, sig.events[-1:])
        restored = await db.load_active()
        await db.close()
        return sig, restored

    sig, restored = asyncio.run(run())
    assert len(restored) == 1
    r = restored[0]
    assert r.id == sig.id and r.state is SignalState.ENTRY_FILLED and r.telegram_msg_id == 42
    assert r.plan.direction == sig.plan.direction and r.plan.targets[1].price == sig.plan.targets[1].price
    assert r.plan.setup.confirmation == sig.plan.setup.confirmation and r.fill_price == 100.0
    # the restored signal keeps working with the tracker
    tr = SignalTracker(AppConfig())
    tr.on_bar(r, T0 + 60_000, 100.2, 101.6, 100.1, 101.5)
    assert r.state is SignalState.TP1_HIT
