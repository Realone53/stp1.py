"""Core domain models shared by every layer of the engine.

All prices are floats in quote currency (USDT). All timestamps are integer
milliseconds since the Unix epoch (UTC), mirroring Binance conventions.
"""

from __future__ import annotations

import enum
import math
from dataclasses import asdict, dataclass, field
from typing import Any


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------


class Direction(str, enum.Enum):
    LONG = "LONG"
    SHORT = "SHORT"

    @property
    def sign(self) -> int:
        return 1 if self is Direction.LONG else -1

    @property
    def opposite(self) -> "Direction":
        return Direction.SHORT if self is Direction.LONG else Direction.LONG


class Timeframe(str, enum.Enum):
    M1 = "1m"
    M5 = "5m"
    M15 = "15m"
    H1 = "1h"
    H4 = "4h"
    D1 = "1d"

    @property
    def ms(self) -> int:
        return TF_MS[self]

    @property
    def minutes(self) -> int:
        return TF_MS[self] // 60_000


TF_MS: dict[Timeframe, int] = {
    Timeframe.M1: 60_000,
    Timeframe.M5: 300_000,
    Timeframe.M15: 900_000,
    Timeframe.H1: 3_600_000,
    Timeframe.H4: 14_400_000,
    Timeframe.D1: 86_400_000,
}

ANALYSIS_TFS: tuple[Timeframe, ...] = (Timeframe.M1, Timeframe.M5, Timeframe.M15, Timeframe.H1, Timeframe.H4)


class DataQuality(str, enum.Enum):
    """Provenance of a datum. Never mix these silently.

    REAL_TICK   — computed from individual exchange trades (aggTrade stream).
    REAL_BAR    — exchange-aggregated per bar (e.g. kline taker-buy volume).
    REAL_BOOK   — live L2 order book (resting intentions, NOT executions).
    COARSE_BOOK — historical percentage-depth snapshots (data.binance.vision bookDepth).
    SAMPLED     — real but incomplete (e.g. forceOrder stream pushes max 1 order/s/symbol).
    APPROX      — approximation from OHLCV (e.g. volume profile distributed over bar range).
    ESTIMATED   — model output (e.g. liquidation cluster heatmap from OI + leverage).
    UNAVAILABLE — not available in this context.
    """

    REAL_TICK = "real_tick"
    REAL_BAR = "real_bar"
    REAL_BOOK = "real_book"
    COARSE_BOOK = "coarse_book"
    SAMPLED = "sampled"
    APPROX = "approx"
    ESTIMATED = "estimated"
    UNAVAILABLE = "unavailable"


class SignalState(str, enum.Enum):
    RAW_CANDIDATE = "RAW_CANDIDATE"
    ANALYZING = "ANALYZING"
    SETUP_VALIDATED = "SETUP_VALIDATED"
    ENTRY_ARMED = "ENTRY_ARMED"
    ENTRY_TRIGGERED = "ENTRY_TRIGGERED"
    ENTRY_FILLED = "ENTRY_FILLED"
    PARTIAL_EXIT = "PARTIAL_EXIT"
    TP1_HIT = "TP1_HIT"
    TP2_HIT = "TP2_HIT"
    TP3_HIT = "TP3_HIT"
    CLOSED = "CLOSED"
    STOPPED = "STOPPED"
    INVALIDATED = "INVALIDATED"
    EXPIRED = "EXPIRED"
    CANCELLED = "CANCELLED"
    MISSED = "MISSED"

    @property
    def is_terminal(self) -> bool:
        return self in TERMINAL_STATES

    @property
    def is_filled(self) -> bool:
        return self in FILLED_STATES


TERMINAL_STATES = frozenset(
    {
        SignalState.CLOSED,
        SignalState.STOPPED,
        SignalState.INVALIDATED,
        SignalState.EXPIRED,
        SignalState.CANCELLED,
        SignalState.MISSED,
        SignalState.TP3_HIT,
    }
)
FILLED_STATES = frozenset(
    {
        SignalState.ENTRY_FILLED,
        SignalState.PARTIAL_EXIT,
        SignalState.TP1_HIT,
        SignalState.TP2_HIT,
    }
)


class ExecutionType(str, enum.Enum):
    LIMIT = "LIMIT"
    MARKET = "MARKET"


class ConfirmationPolicy(str, enum.Enum):
    """How strictly a strategy needs 1m micro confirmation before the signal is published."""

    REQUIRED = "REQUIRED"  # wait for the 1m trigger (bounded by a max delay) before publishing
    PREFERRED = "PREFERRED"  # publish when armed; 1m trigger is described as the execution trigger
    NONE = "NONE"  # momentum entries: publish immediately


class Grade(str, enum.Enum):
    A_PLUS = "A+"
    A = "A"
    B = "B"
    C = "C"
    REJECT = "REJECT"

    @property
    def tradable(self) -> bool:
        return self in (Grade.A_PLUS, Grade.A, Grade.B)


class Regime(str, enum.Enum):
    STRONG_BULL = "STRONG_BULLISH_TREND"
    WEAK_BULL = "WEAK_BULLISH_TREND"
    STRONG_BEAR = "STRONG_BEARISH_TREND"
    WEAK_BEAR = "WEAK_BEARISH_TREND"
    SIDEWAYS = "SIDEWAYS"
    ACCUMULATION = "ACCUMULATION"
    DISTRIBUTION = "DISTRIBUTION"
    TRANSITIONAL = "TRANSITIONAL"

    @property
    def trend_sign(self) -> int:
        if self in (Regime.STRONG_BULL, Regime.WEAK_BULL):
            return 1
        if self in (Regime.STRONG_BEAR, Regime.WEAK_BEAR):
            return -1
        return 0

    @property
    def is_strong_trend(self) -> bool:
        return self in (Regime.STRONG_BULL, Regime.STRONG_BEAR)

    @property
    def is_range_like(self) -> bool:
        return self in (Regime.SIDEWAYS, Regime.ACCUMULATION, Regime.DISTRIBUTION)


class VolRegime(str, enum.Enum):
    COMPRESSION = "VOLATILITY_COMPRESSION"
    EXPANSION = "VOLATILITY_EXPANSION"
    HIGH = "HIGH_VOLATILITY"
    LOW = "LOW_VOLATILITY"
    NORMAL = "NORMAL_VOLATILITY"


# Score factor groups. Every Evidence belongs to exactly one group.
FACTOR_GROUPS: tuple[str, ...] = (
    "structure",
    "liquidity",
    "order_flow",
    "volume",
    "mtf",
    "entry",
    "momentum",
    "rr",
)


# ---------------------------------------------------------------------------
# Market data primitives
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class Bar:
    open_time: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    close_time: int
    quote_volume: float = 0.0
    trades: int = 0
    taker_buy_volume: float = 0.0
    taker_buy_quote: float = 0.0
    closed: bool = True

    @property
    def delta(self) -> float:
        """Real taker delta (aggressive buy volume minus aggressive sell volume) for the bar."""
        return 2.0 * self.taker_buy_volume - self.volume

    def is_valid(self) -> bool:
        vals = (self.open, self.high, self.low, self.close, self.volume)
        if any(not math.isfinite(v) for v in vals):
            return False
        if self.low <= 0 or self.high < self.low:
            return False
        if not (self.low - 1e-12 <= self.open <= self.high + 1e-12):
            return False
        if not (self.low - 1e-12 <= self.close <= self.high + 1e-12):
            return False
        if self.volume < 0 or self.taker_buy_volume < -1e-12 or self.taker_buy_volume > self.volume * (1 + 1e-9) + 1e-12:
            return False
        return True


@dataclass(slots=True)
class Trade:
    """A single aggregated trade (Binance aggTrade)."""

    ts: int
    price: float
    qty: float
    is_buyer_maker: bool  # True => aggressive SELL (taker sold into bid)
    agg_id: int = 0

    @property
    def is_aggressive_buy(self) -> bool:
        return not self.is_buyer_maker

    @property
    def notional(self) -> float:
        return self.price * self.qty


@dataclass(slots=True)
class BookTicker:
    ts: int
    bid: float
    bid_qty: float
    ask: float
    ask_qty: float

    @property
    def mid(self) -> float:
        return 0.5 * (self.bid + self.ask)

    @property
    def spread(self) -> float:
        return self.ask - self.bid

    @property
    def spread_bps(self) -> float:
        m = self.mid
        return (self.ask - self.bid) / m * 1e4 if m > 0 else float("inf")


@dataclass(slots=True)
class LiquidationEvent:
    """forceOrder snapshot. side = 'SELL' means a LONG position was liquidated."""

    ts: int
    side: str
    price: float
    qty: float

    @property
    def notional(self) -> float:
        return self.price * self.qty

    @property
    def is_long_liquidation(self) -> bool:
        return self.side == "SELL"


@dataclass(slots=True)
class DerivativesSnapshot:
    """Open interest / ratio sample (5 minute granularity from Binance)."""

    ts: int
    open_interest: float  # contracts
    open_interest_value: float = 0.0  # USDT
    top_trader_ls_ratio: float = float("nan")  # positions
    global_ls_ratio: float = float("nan")  # accounts
    taker_ls_vol_ratio: float = float("nan")


@dataclass(slots=True)
class SymbolInfo:
    symbol: str
    tick_size: float
    step_size: float
    min_qty: float = 0.0
    min_notional: float = 5.0
    price_precision: int = 8
    qty_precision: int = 8
    onboard_date: int = 0
    underlying_type: str = "COIN"
    status: str = "TRADING"
    contract_type: str = "PERPETUAL"
    quote_asset: str = "USDT"
    maint_margin_pct: float = 0.004

    def round_price(self, price: float, mode: str = "nearest") -> float:
        if self.tick_size <= 0:
            return price
        q = price / self.tick_size
        if mode == "down":
            n = math.floor(q + 1e-9)
        elif mode == "up":
            n = math.ceil(q - 1e-9)
        else:
            n = round(q)
        decimals = max(0, -int(math.floor(math.log10(self.tick_size)))) if self.tick_size < 1 else 0
        return round(n * self.tick_size, decimals + 2)

    def round_away(self, price: float, direction: "Direction", reference: float) -> float:
        """Round a stop-like price *away* from a reference (never tighter than computed)."""
        if price < reference:
            return self.round_price(price, "down")
        return self.round_price(price, "up")

    def round_toward(self, price: float, reference: float) -> float:
        """Round a target-like price *toward* a reference (never more optimistic)."""
        if price > reference:
            return self.round_price(price, "down")
        return self.round_price(price, "up")

    def price_decimals(self) -> int:
        if self.tick_size <= 0 or self.tick_size >= 1:
            return 0 if self.tick_size >= 1 else self.price_precision
        return max(0, -int(math.floor(math.log10(self.tick_size) + 1e-9)))


# ---------------------------------------------------------------------------
# Analysis primitives
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class Evidence:
    """One explainable piece of evidence that supports (score>0) or weakens (score<0) a setup.

    ``key`` identifies the underlying *information* so the scoring engine can avoid
    counting the same fact twice. ``features`` lists the raw data features the evidence
    was derived from (used for correlation control across groups).
    """

    group: str
    key: str
    score: float
    text: str
    quality: DataQuality = DataQuality.REAL_BAR
    features: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.group not in FACTOR_GROUPS:
            raise ValueError(f"unknown factor group {self.group!r}")
        self.score = max(-1.5, min(1.5, float(self.score)))


@dataclass(slots=True)
class Zone:
    low: float
    high: float
    kind: str
    tf: str = "5m"
    strength: float = 0.0
    sources: list[str] = field(default_factory=list)
    created_idx: int = -1
    meta: dict[str, Any] = field(default_factory=dict)

    @property
    def mid(self) -> float:
        return 0.5 * (self.low + self.high)

    @property
    def width(self) -> float:
        return self.high - self.low

    def contains(self, price: float, pad: float = 0.0) -> bool:
        return self.low - pad <= price <= self.high + pad

    def distance(self, price: float) -> float:
        if price < self.low:
            return self.low - price
        if price > self.high:
            return price - self.high
        return 0.0

    def overlaps(self, other: "Zone", pad: float = 0.0) -> bool:
        return self.low - pad <= other.high and other.low - pad <= self.high


@dataclass(slots=True)
class TargetHint:
    """A target suggestion emitted by an analysis/strategy (e.g. a pattern's measured move)."""

    price: float
    reason: str
    strength: float = 0.5
    kind: str = "hint"


@dataclass(slots=True)
class Setup:
    """A strategy-level trade hypothesis before execution planning."""

    symbol: str
    direction: Direction
    strategy: str
    label: str
    ts: int  # close time of the 5m bar that produced the setup
    bar_index: int
    poi: Zone
    structural_invalidation: float
    invalidation_reason: str
    trigger: str
    confirmation: ConfirmationPolicy
    evidence: list[Evidence]
    execution_hint: ExecutionType = ExecutionType.LIMIT
    expiry_bars: int = 6
    entry_style: str = "level"  # level | ce | proximal | confluence | momentum
    target_hints: list[TargetHint] = field(default_factory=list)
    stop_anchors: list[tuple[float, str]] = field(default_factory=list)
    regime_fit: float = 1.0
    meta: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class EntryPlan:
    preferred: float
    zone_low: float
    zone_high: float
    alternative: float | None
    trigger: str
    invalidation: float
    execution: ExecutionType
    expected_slippage: float  # price units
    arm_distance: float  # price must be within this distance of the preferred entry to arm
    rationale: list[str] = field(default_factory=list)


@dataclass(slots=True)
class StopPlan:
    price: float
    distance: float
    pct: float
    structural_level: float
    reason: str
    buffer: float
    atr_multiple: float


@dataclass(slots=True)
class TargetLevel:
    price: float
    pct: float
    rr_gross: float
    rr_net: float
    reason: str
    evidence: list[str] = field(default_factory=list)
    reach_prob: float = 0.0
    kind: str = ""


@dataclass(slots=True)
class RiskMetrics:
    entry_fee: float
    exit_fee_tp: float
    exit_fee_sl: float
    slippage_entry: float
    slippage_stop: float
    funding_cost: float
    risk_net: float  # price units per 1 contract incl. costs
    rr_gross: list[float]
    rr_net: list[float]
    tp_fractions: list[float]
    p_tp1: float
    p_next: list[float]
    prob_source: str  # "calibrated(n=..)" | "prior"
    expected_value_r: float
    profit_factor_est: float
    tp1_net_return_pct: float
    position_notional_pct: float  # % of equity notional for the configured account risk
    leverage_needed: float
    risk_multiplier: float = 1.0
    calibration_n: int = 0
    p_tp1_prior: float = 0.0
    p_next_prior: list[float] = field(default_factory=list)


@dataclass(slots=True)
class ScoreCard:
    total: float
    grade: Grade
    group_points: dict[str, float]
    positives: list[tuple[str, float]]  # (text, points)
    negatives: list[tuple[str, float]]
    threshold: float
    penalties: list[str] = field(default_factory=list)


@dataclass(slots=True)
class TradePlan:
    setup: Setup
    entry: EntryPlan
    stop: StopPlan
    targets: list[TargetLevel]
    risk: RiskMetrics
    score: ScoreCard | None = None
    regime_label: str = ""
    gate_failures: list[str] = field(default_factory=list)

    @property
    def symbol(self) -> str:
        return self.setup.symbol

    @property
    def direction(self) -> Direction:
        return self.setup.direction


def to_jsonable(obj: Any) -> Any:
    """Convert dataclasses / enums recursively into JSON-friendly structures."""
    if isinstance(obj, enum.Enum):
        return obj.value
    if hasattr(obj, "__dataclass_fields__"):
        return {k: to_jsonable(v) for k, v in asdict(obj).items()}
    if isinstance(obj, dict):
        return {str(to_jsonable(k)): to_jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set, frozenset)):
        return [to_jsonable(v) for v in obj]
    if isinstance(obj, float):
        if math.isnan(obj) or math.isinf(obj):
            return None
        return obj
    return obj
