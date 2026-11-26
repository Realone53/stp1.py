import numpy as np

from qse.data.flow import FlowAggregator, flow_bars_from_trades
from qse.data.order_book import LocalOrderBook, WallTracker
from qse.models import Trade


def snap(uid):
    return {"lastUpdateId": uid, "bids": [["100.0", "5"], ["99.9", "3"], ["99.8", "2"]], "asks": [["100.1", "4"], ["100.2", "6"], ["100.3", "1"]]}


def ev(U, u, pu, b=(), a=()):
    return {"e": "depthUpdate", "E": 1, "U": U, "u": u, "pu": pu, "b": [list(x) for x in b], "a": [list(x) for x in a]}


def test_book_sync_and_sequence_gap():
    ob = LocalOrderBook("X")
    # buffered before snapshot; first event is older than the snapshot and dropped
    assert ob.on_event(ev(90, 95, 89, b=[("99.0", "1")]))
    assert ob.on_event(ev(96, 105, 95, b=[("100.0", "7")]))
    assert ob.load_snapshot(snap(100))
    assert ob.bids[100.0] == 7.0 and 99.0 not in ob.bids
    assert ob.on_event(ev(106, 110, 105, a=[("100.1", "0")]))  # qty 0 removes the level
    assert 100.1 not in ob.asks
    # pu mismatch -> resync required
    assert not ob.on_event(ev(115, 120, 112))
    assert not ob.synced and ob.gaps == 1


def test_first_event_must_bridge_snapshot():
    ob = LocalOrderBook("X")
    ob.on_event(ev(120, 130, 119))
    assert not ob.load_snapshot(snap(100))  # U > lastUpdateId: missing events
    assert not ob.synced


def test_wall_tracker_classifies_pulled_and_consumed():
    ob = LocalOrderBook("X")
    ob.load_snapshot({"lastUpdateId": 1, "bids": [[f"{100 - i * 0.1:.1f}", "1"] for i in range(30)] + [["99.5", "400"]],
                      "asks": [[f"{100.1 + i * 0.1:.1f}", "1"] for i in range(30)] + [["100.6", "400"]]})
    wt = WallTracker(multiple=6, min_usd=1000, band_pct=1.2, near_bps=80)
    wt.update(ob, 1000, float("-inf"), float("inf"))
    assert {w.side for w in wt.walls.values()} == {"bid", "ask"}
    ob.bids[99.5] = 1.0  # bid wall cancelled without trades -> pulled (near price -> spoof suspicion)
    ob.asks[100.6] = 1.0  # ask wall traded through
    wt.update(ob, 3000, 100.7, 99.9)
    st = {w.side: w.status for w in wt.events}
    assert st["ask"] == "consumed" and st["bid"] in ("pulled_near", "pulled")
    f = wt.features(ob, 3000, 1.0)
    assert set(f.imbalance) == {"0.1%", "0.25%", "0.5%", "1%"}


def test_flow_aggregator_matches_vectorised_builder_and_detects_gaps():
    rng = np.random.default_rng(1)
    n = 3000
    ts = np.sort(rng.integers(0, 10 * 60_000, n)) + 1_700_000_040_000 - (1_700_000_040_000 % 60_000)
    px = 100 + np.cumsum(rng.normal(0, 0.01, n))
    q = rng.exponential(1.0, n)
    ibm = rng.random(n) < 0.45
    ids = np.arange(n) + 10
    fa = FlowAggregator("X", 0.05, floor_usd=1e9)
    for i in range(n):
        fa.on_trade(Trade(int(ts[i]), float(px[i]), float(q[i]), bool(ibm[i]), int(ids[i])))
    fa.flush_until(int(ts[-1]) + 60_000)
    vb = flow_bars_from_trades(px, q, ts, ibm, ids, 0.05, floor_usd=1e9)
    assert len(fa.bars) == len(vb)
    for a, b in zip(fa.bars, vb):
        assert abs(a.delta - b.delta) < 1e-9 and a.n_trades == b.n_trades
    # an aggTrade id gap marks the minute incomplete
    fb = FlowAggregator("Y", 0.05)
    fb.on_trade(Trade(1_700_000_040_000, 1.0, 1.0, False, 1))
    fb.on_trade(Trade(1_700_000_041_000, 1.0, 1.0, False, 5))
    assert fb.current is not None and not fb.current.complete
