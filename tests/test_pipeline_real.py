"""End-to-end analysis -> plan invariants on real Binance data (fixture)."""

import math

import pytest

from conftest import make_feed
from qse.core.context import ContextBuilder
from qse.core.pipeline import SignalPipeline
from qse.models import Timeframe


@pytest.fixture(scope="module")
def plans(fixture_data):
    from qse.config import AppConfig

    cfg = AppConfig()
    sd, feed, start, end = make_feed(fixture_data, "BTCUSDT", cfg)
    eth, feed2, _, _ = make_feed(fixture_data, "ETHUSDT", cfg)
    cb = ContextBuilder(cfg)
    pipe = SignalPipeline(cfg, cb)
    out = []
    n_ctx = 0
    for ts, closed in feed.iter_steps():
        while eth.series[Timeframe.M1].last_open_time + 60_000 < ts and feed2.step() is not None:
            pass
        if Timeframe.M5 not in closed:
            continue
        ctx = cb.build(sd, eth=eth)
        if ctx is None:
            continue
        n_ctx += 1
        res = pipe.evaluate(ctx, score_floor=0)
        out.extend((ctx, p) for p in res.plans)
        if n_ctx >= 600:
            break
    assert n_ctx > 100
    return out


def test_pipeline_produces_plans(plans):
    assert len(plans) > 10


def test_plan_invariants(plans):
    for ctx, p in plans:
        d = p.direction.sign
        e, st, tgs = p.entry, p.stop, p.targets
        assert e.zone_low <= e.preferred <= e.zone_high + 1e-9
        # stop beyond the structural invalidation, on the losing side, within limits
        assert (e.preferred - st.price) * d > 0
        assert (p.setup.structural_invalidation - st.price) * d >= -1e-9
        assert st.atr_multiple <= 3.0 * 1.2 + 1e-6
        # targets strictly ordered in trade direction, 1..3 of them
        assert 1 <= len(tgs) <= 3
        prev = e.preferred
        for t in tgs:
            assert (t.price - prev) * d > 0
            prev = t.price
        # net R:R below gross (costs are charged) and consistent with the risk metrics
        assert all(t.rr_net < t.rr_gross for t in tgs)
        assert p.risk.rr_net[0] >= 0.65 - 1e-9
        assert 0 < p.risk.p_tp1 < 1 and p.risk.prob_source == "prior"
        assert p.score is not None and 0 <= p.score.total <= 100
        assert not p.gate_failures


def test_tp1_never_beyond_a_hard_obstacle(plans):
    for ctx, p in plans:
        d = p.direction.sign
        e, tp1 = p.entry.preferred, p.targets[0].price
        for z in ctx.levels.zones:
            if not z.meta.get("hard") or z.strength < 0.68:
                continue
            near = z.low if d > 0 else z.high
            # a strong zone strictly between entry and TP1 would be a violation
            if (near - e) * d > p.stop.distance * 0.3 + 0.25 * ctx.atr5 and (tp1 - near) * d > 0.05 * ctx.atr5:
                assert z.contains(e, 0.3 * ctx.atr5) or (near - e) * d <= 0.3 * p.stop.distance + 0.25 * ctx.atr5, \
                    f"TP1 {tp1} beyond hard obstacle {z.low}-{z.high}"


def test_evidence_is_explainable(plans):
    ctx, p = plans[0]
    assert p.score.positives or p.score.negatives
    assert set(p.score.group_points) == {"structure", "liquidity", "order_flow", "volume", "mtf", "entry", "momentum", "rr"}
    assert math.isfinite(p.risk.expected_value_r)
