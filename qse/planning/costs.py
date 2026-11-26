"""Transaction cost model: fees, spread, slippage, funding."""

from __future__ import annotations

import math

from qse.config import RiskConfig
from qse.core.context import AnalysisContext
from qse.models import Direction, ExecutionType


def half_spread(ctx: AnalysisContext) -> float:
    """Half spread in price units (live book ticker when available, else 1 tick / 0.5 bps)."""
    if math.isfinite(ctx.spread_bps) and ctx.spread_bps > 0:
        return ctx.price * ctx.spread_bps / 2e4
    return max(ctx.info.tick_size, ctx.price * 0.5e-4) / 2.0


def market_slippage(ctx: AnalysisContext, cfg: RiskConfig, direction: Direction, notional_usd: float = 20_000.0) -> float:
    """Expected price slippage for a market order (price units, adverse).

    With a live L2 book we walk the depth within the 0.25% band (impact ~ notional / depth);
    otherwise we use half-spread + base bps + a volatility term (1m ATR).
    """
    hs = half_spread(ctx)
    base = ctx.price * cfg.base_slippage_bps / 1e4
    vol_term = 0.05 * ctx.atr1 if math.isfinite(ctx.atr1) else 0.0
    impact = 0.0
    b = ctx.book
    if b is not None and b.synced:
        side_depth = (b.ask_depth_usd if direction is Direction.LONG else b.bid_depth_usd).get("0.25%", 0.0)
        if side_depth > 0:
            impact = ctx.price * 0.0025 * min(1.0, notional_usd / side_depth) * 0.5
    return hs + base + vol_term + impact


def stop_slippage(ctx: AnalysisContext, cfg: RiskConfig) -> float:
    return half_spread(ctx) + cfg.stop_slippage_atr1 * (ctx.atr1 if math.isfinite(ctx.atr1) else ctx.atr5 / 2.2)


def entry_fee_rate(cfg: RiskConfig, execution: ExecutionType) -> float:
    return cfg.maker_fee if execution is ExecutionType.LIMIT else cfg.taker_fee


def funding_cost(ctx: AnalysisContext, direction: Direction, price: float, hold_ms: int) -> float:
    """Expected funding paid (price units per contract) if a funding timestamp falls inside the hold.

    Only *costs* are counted (received funding is not assumed, to stay conservative).
    """
    fr = ctx.risk.funding_rate
    if not math.isfinite(fr):
        return 0.0
    nft = ctx.risk.next_funding_ts
    if nft <= 0:
        # Binance standard funding schedule: 00:00, 08:00, 16:00 UTC
        eight = 8 * 3_600_000
        nft = (ctx.ts // eight + 1) * eight
    if nft > ctx.ts + hold_ms:
        return 0.0
    pays = fr * direction.sign > 0
    return abs(fr) * price if pays else 0.0
