from qse.backtest.engine import CandidateRecord, PortfolioSimulator
from qse.config import AppConfig
from qse.signals.portfolio import PortfolioManager

H = 3_600_000


def rec(i, sym, d, t, close, r, score=70.0, filled=True, state="CLOSED"):
    return CandidateRecord(id=f"r{i}", symbol=sym, direction=d, strategy="fvg_continuation", label="x", regime="SIDEWAYS",
                           vol_regime="NORMAL_VOLATILITY", regime_fit=1.0, score=score, group_points={}, threshold=60.0,
                           execution="LIMIT", confirmation="PREFERRED", entry=100, stop=99, targets=[101.5], rr_net=[1.2],
                           rr_gross=[1.5], fractions=[1.0], p_tp1_prior=0.4, p_next_prior=[], be_r=-0.05, ev_prior=0.0,
                           stop_atr=1.2, created_ts=t, published_ts=t, fill_ts=t + 60_000 if filled else None, close_ts=close,
                           state=state, close_reason="", tp_hit=1 if r > 0 else 0, realized_r=r if filled else None, mae_r=0.5,
                           mfe_r=1.0, funding_r=0.0, micro_score=0.3, await_retest=False, day="2026-11-01")


def test_dedupe_threshold_and_opposite_rules():
    cfg = AppConfig()
    sim = PortfolioSimulator(cfg)
    t = 1_790_000_000_000
    recs = [
        rec(1, "AUSDT", "LONG", t, t + 2 * H, 1.0),
        rec(2, "AUSDT", "LONG", t + H, t + 3 * H, -1.0),  # same symbol/direction while active -> skipped
        rec(3, "BUSDT", "LONG", t + H, t + 2 * H, -1.0, score=50.0),  # below threshold
        rec(4, "CUSDT", "SHORT", t, t + 5 * H, 0.0, filled=False, state="EXPIRED"),
        rec(5, "CUSDT", "LONG", t + H, t + 4 * H, 0.8, score=80.0),  # replaces the unfilled weaker opposite
    ]
    res = sim.run(recs, start=t - 1, end=t + 10 * H)
    ids = [x.rec.id for x in res]
    assert "r2" not in ids and "r3" not in ids
    assert "r1" in ids and "r5" in ids
    c4 = next(x for x in res if x.rec.id == "r4")
    assert c4.rec.state == "CANCELLED" and c4.r == 0.0


def test_daily_loss_limit_and_consecutive_loss_throttle():
    cfg = AppConfig()
    cfg.portfolio.daily_loss_limit_r = 2.0
    pm = PortfolioManager(cfg.portfolio)
    t = 1_790_000_000_000
    for i in range(3):
        pm.open(f"s{i}", f"S{i}USDT", 1, 1.0, t)
        pm.mark_filled(f"s{i}")
        pm.close(f"s{i}", t + i, -1.0, "STOPPED")
    mult, bump = pm.throttle()
    assert pm.consecutive_losses == 3 and mult < 1.0 and bump > 0
    dec = pm.check("NEWUSDT", 1, t + 10)
    assert not dec.ok and any("daily loss" in r for r in dec.reasons)
    dec2 = pm.check("S0USDT", 1, t + 10)
    assert any("cooldown" in r for r in dec2.reasons)


def test_scanner_book_quality_uses_price_band_and_min_spread():
    from qse.scanner.universe import book_quality

    mid, tick = 0.0057, 1e-7  # tiny tick: 100 levels span only ~0.18% of price
    dp = {"bids": [[f"{mid - tick * (i + 1):.7f}", "30000000"] for i in range(100)],
          "asks": [[f"{mid + tick * (i + 1):.7f}", "30000000"] for i in range(100)]}
    spread, depth = book_quality({"bidPrice": "0.0056995", "askPrice": "0.0057005"}, dp, 0.5)
    assert depth > 1_000_000 and spread < 1.0
    far = {"bids": [["100.0", "1"], ["95.0", "1000"]], "asks": [["100.1", "1"], ["105.0", "1000"]]}
    _, d2 = book_quality(None, far, 0.5)  # levels outside +-0.5% do not count as near-touch depth
    assert d2 == 100.0
