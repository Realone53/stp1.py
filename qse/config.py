"""Configuration Manager.

Configuration comes from (lowest to highest precedence):

1. Defaults defined in the pydantic models below.
2. A YAML file (``config/config.yaml``), with ``${VAR}`` / ``${VAR:-default}`` env expansion.
3. Environment variables for secrets (``TELEGRAM_BOT_TOKEN``, ``TELEGRAM_CHAT_ID``, ...),
   optionally loaded from a ``.env`` file that is never committed.

Secrets are never written back to disk and are masked in ``safe_dump``.
"""

from __future__ import annotations

import dataclasses
import json
import os
import re
import types
import typing
from dataclasses import dataclass
from dataclasses import field as Field
from pathlib import Path
from typing import Any, Literal


def _coerce(tp: Any, v: Any, path: str) -> Any:
    """Validate / coerce a value parsed from YAML/JSON/env into the annotated type (strict, no extras)."""
    origin = typing.get_origin(tp)
    args = typing.get_args(tp)
    if tp is Any:
        return v
    if origin is Literal:
        if v not in args:
            raise ValueError(f"{path}: {v!r} is not one of {list(args)}")
        return v
    if origin in (typing.Union, types.UnionType):
        if v is None and type(None) in args:
            return None
        errors = []
        for a in args:
            if a is type(None):
                continue
            try:
                return _coerce(a, v, path)
            except (TypeError, ValueError) as e:
                errors.append(str(e))
        raise ValueError(f"{path}: {v!r} does not match {tp}: {errors}")
    if isinstance(tp, type) and issubclass(tp, _Base):
        return tp.model_validate(v, path)
    if origin is dict:
        if not isinstance(v, dict):
            raise ValueError(f"{path}: expected a mapping, got {type(v).__name__}")
        kt, vt = args if len(args) == 2 else (Any, Any)
        return {_coerce(kt, k, f"{path}.{k}"): _coerce(vt, x, f"{path}.{k}") for k, x in v.items()}
    if origin is list:
        if not isinstance(v, (list, tuple)):
            raise ValueError(f"{path}: expected a list, got {type(v).__name__}")
        (et,) = args or (Any,)
        return [_coerce(et, x, f"{path}[{i}]") for i, x in enumerate(v)]
    if origin is tuple:
        if not isinstance(v, (list, tuple)):
            raise ValueError(f"{path}: expected a list, got {type(v).__name__}")
        if len(args) == 2 and args[1] is Ellipsis:
            return tuple(_coerce(args[0], x, path) for x in v)
        if len(args) != len(v):
            raise ValueError(f"{path}: expected {len(args)} items, got {len(v)}")
        return tuple(_coerce(a, x, f"{path}[{i}]") for i, (a, x) in enumerate(zip(args, v)))
    if tp is bool:
        if isinstance(v, bool):
            return v
        if isinstance(v, str) and v.strip().lower() in ("true", "false", "1", "0", "yes", "no", "on", "off"):
            return v.strip().lower() in ("true", "1", "yes", "on")
        raise ValueError(f"{path}: expected true/false, got {v!r}")
    if tp is int:
        if isinstance(v, bool):
            raise ValueError(f"{path}: expected an integer, got {v!r}")
        if isinstance(v, int):
            return v
        if isinstance(v, float) and v.is_integer():
            return int(v)
        if isinstance(v, str) and re.fullmatch(r"\s*-?\d+\s*", v):
            return int(v)
        raise ValueError(f"{path}: expected an integer, got {v!r}")
    if tp is float:
        if isinstance(v, bool):
            raise ValueError(f"{path}: expected a number, got {v!r}")
        if isinstance(v, (int, float)):
            return float(v)
        if isinstance(v, str):
            try:
                return float(v)
            except ValueError:
                pass
        raise ValueError(f"{path}: expected a number, got {v!r}")
    if tp is str:
        if isinstance(v, str):
            return v
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            return str(v)  # e.g. a Telegram chat id written as a number in YAML
        raise ValueError(f"{path}: expected a string, got {v!r}")
    return v


def _dump(v: Any, json_mode: bool) -> Any:
    if isinstance(v, _Base):
        return {f.name: _dump(getattr(v, f.name), json_mode) for f in dataclasses.fields(v)}
    if isinstance(v, dict):
        return {(str(k) if json_mode else k): _dump(x, json_mode) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        out = [_dump(x, json_mode) for x in v]
        return out if (json_mode or isinstance(v, list)) else tuple(out)
    return v


class _Base:
    """Config node: a dataclass with strict validation (unknown keys and wrong types are errors).

    Implemented with the standard library only, so the engine also runs where compiled
    packages such as pydantic-core are unavailable (e.g. Android / Pydroid 3).
    """

    @classmethod
    def model_validate(cls, data: Any, path: str = "") -> Any:
        if isinstance(data, cls):
            return data
        name = path or cls.__name__
        if not isinstance(data, dict):
            raise ValueError(f"{name}: expected a mapping, got {type(data).__name__}")
        hints = typing.get_type_hints(cls)
        names = {f.name for f in dataclasses.fields(cls)}  # type: ignore[arg-type]
        unknown = sorted(set(data) - names)
        if unknown:
            raise ValueError(f"{name}: unknown setting(s) {unknown}")
        kwargs = {k: _coerce(hints[k], v, f"{name}.{k}" if path else k) for k, v in data.items()}
        return cls(**kwargs)

    def model_dump(self, mode: str = "python") -> dict[str, Any]:
        return _dump(self, mode == "json")


# ---------------------------------------------------------------------------
# Exchange
# ---------------------------------------------------------------------------


@dataclass
class BinanceConfig(_Base):
    rest_base_url: str = "https://fapi.binance.com"
    # Binance routed WS endpoints (legacy /ws and /stream paths were retired 2026-04-23):
    #   /public  -> depth, bookTicker
    #   /market  -> aggTrade, kline, markPrice, ticker, forceOrder
    ws_public_url: str = "wss://fstream.binance.com/public"
    ws_market_url: str = "wss://fstream.binance.com/market"
    api_key: str = ""  # not required: the engine only uses public market data
    request_timeout_s: float = 10.0
    max_weight_per_min: int = 2400
    weight_safety_fraction: float = 0.70
    futures_data_max_per_5min: int = 1000
    futures_data_safety_fraction: float = 0.5
    ws_max_streams_per_conn: int = 200
    ws_max_msgs_per_sec: float = 4.0
    ws_proactive_reconnect_s: float = 23 * 3600
    ws_stale_timeout_s: float = 30.0
    ws_open_timeout_s: float = 15.0
    ws_ping_interval_s: float = 60.0
    ws_client: Literal["auto", "websockets", "builtin"] = "auto"  # auto: websockets package if installed, else built-in
    # lite streams (phones): no per-symbol bookTicker stream (best bid/ask taken from the local L2 book)
    # and order-book diffs every 500 ms instead of 100 ms -> several times less traffic / CPU. auto = on Android.
    lite_streams: Literal["auto", "on", "off"] = "auto"
    ws_max_backoff_s: float = 60.0
    depth_snapshot_limit: int = 1000
    depth_stream_speed: Literal["100ms", "250ms", "500ms"] = "100ms"
    use_l2_book: bool = True
    use_agg_trades: bool = True
    backfill_limits: dict[str, int] = Field(
        default_factory=lambda: {"1m": 1500, "5m": 1000, "15m": 600, "1h": 500, "4h": 300}
    )
    derivatives_poll_s: float = 300.0
    circuit_failure_threshold: int = 5
    circuit_reset_s: float = 60.0
    max_retries: int = 4


# ---------------------------------------------------------------------------
# Scanner
# ---------------------------------------------------------------------------


@dataclass
class ScannerConfig(_Base):
    top_n: int = 20
    fast_interval_s: float = 60.0
    full_interval_s: float = 300.0
    stage2_candidates: int = 60
    min_quote_volume_24h: float = 30_000_000.0
    max_spread_bps: float = 6.0
    min_book_depth_usd: float = 75_000.0  # min(bid, ask) notional within +-depth_band_pct of mid, USDT
    depth_band_pct: float = 0.5
    # "movers": the biggest 24h gainers / losers, added on top of the TOP-N with looser (but sane) filters.
    # Their signals are flagged as high-volatility in Telegram.
    movers_n: int = 8
    movers_direction: Literal["both", "gainers", "losers"] = "both"
    movers_min_change_pct: float = 5.0  # |24h change| needed to count as a mover
    movers_min_quote_volume: float = 20_000_000.0
    movers_max_spread_bps: float = 12.0
    movers_min_book_depth_usd: float = 25_000.0
    movers_max_atr_pct_15m: float = 12.0
    min_listing_age_days: float = 3.0
    exclude_symbols: list[str] = Field(
        default_factory=lambda: ["USDCUSDT", "BTCDOMUSDT", "FDUSDUSDT", "TUSDUSDT", "USDPUSDT", "DEFIUSDT"]
    )
    exclude_underlying_types: list[str] = Field(default_factory=lambda: ["INDEX"])
    context_symbols: list[str] = Field(default_factory=lambda: ["BTCUSDT", "ETHUSDT"])
    hysteresis_margin: float = 0.06
    min_tenure_s: float = 900.0
    min_atr_pct_15m: float = 0.12
    max_atr_pct_15m: float = 3.5
    weights: dict[str, float] = Field(
        default_factory=lambda: {
            "liquidity": 0.24,
            "rvol": 0.16,
            "volatility": 0.12,
            "momentum": 0.14,
            "anomaly": 0.10,
            "expansion": 0.08,
            "preparation": 0.08,
            "depth": 0.04,
            "spread": 0.04,
        }
    )


# ---------------------------------------------------------------------------
# Analysis
# ---------------------------------------------------------------------------


@dataclass
class AnalysisConfig(_Base):
    buffer_capacity: dict[str, int] = Field(
        default_factory=lambda: {"1m": 1500, "5m": 1200, "15m": 700, "1h": 600, "4h": 400}
    )
    min_bars: dict[str, int] = Field(default_factory=lambda: {"1m": 120, "5m": 300, "15m": 150, "1h": 120, "4h": 60})
    analysis_window_5m: int = 300
    eval_delay_s: float = 1.5  # wait after a 5m close for the 1m/HTF closes of the same timestamp
    # swings
    internal_swing_len: int = 2
    external_swing_len: int = 5
    external_min_prominence_atr: float = 1.0
    # structure
    break_min_close_atr: float = 0.03
    displacement_body_atr: float = 1.0
    displacement_range_atr: float = 1.5
    follow_through_bars: int = 3
    range_max_width_atr: float = 7.0
    range_min_touches: int = 2
    # liquidity
    eq_tolerance_atr: float = 0.12
    sweep_lookback_bars: int = 4
    sweep_max_depth_atr: float = 1.6
    fvg_min_atr: float = 0.15
    fvg_lookback_bars: int = 150
    liq_leverages: list[float] = Field(default_factory=lambda: [10.0, 25.0, 50.0, 100.0])
    liq_leverage_weights: list[float] = Field(default_factory=lambda: [0.35, 0.30, 0.20, 0.15])
    # order flow
    large_trade_percentile: float = 99.0
    large_trade_min_usd: float = 25_000.0
    absorption_delta_z: float = 1.5
    wall_multiple: float = 6.0
    wall_min_usd: float = 40_000.0
    wall_band_pct: float = 1.2
    wall_scan_interval_s: float = 2.0
    footprint_step_bps: float = 2.0
    # volume profile
    profile_window_1m: int = 1440
    profile_bins: int = 120
    value_area_fraction: float = 0.70
    # levels
    level_cluster_tol_atr: float = 0.25
    # regime
    adx_trend: float = 22.0
    adx_strong: float = 30.0
    compression_bbw_pct: float = 15.0
    high_vol_atr_pct: float = 85.0
    low_vol_atr_pct: float = 15.0


# ---------------------------------------------------------------------------
# Strategies
# ---------------------------------------------------------------------------


ALL_STRATEGIES = (
    "liquidity_sweep_reclaim",
    "structure_shift_retrace",
    "breakout_retest",
    "trend_pullback",
    "fvg_continuation",
    "orderflow_absorption",
    "range_reversal",
    "compression_breakout",
    "flag_continuation",
    "vwap_reclaim",
    "demand_supply_reaction",
    "pattern_breakout",
    "harmonic_bat",
    "harmonic_abcd",
    "harmonic_gartley",
    "harmonic_butterfly_crab",
    "hikkake",
)


@dataclass
class StrategySideConfig(_Base):
    enabled: list[str] = Field(default_factory=lambda: list(ALL_STRATEGIES))
    score_offset: float = 0.0  # added to the tradable threshold for this side


@dataclass
class StrategyConfig(_Base):
    long: StrategySideConfig = Field(default_factory=StrategySideConfig)
    short: StrategySideConfig = Field(default_factory=StrategySideConfig)
    expiry_bars: dict[str, int] = Field(default_factory=dict)  # per-strategy override (5m bars)
    confirmation_override: dict[str, Literal["REQUIRED", "PREFERRED", "NONE"]] = Field(default_factory=dict)
    regime_fit_override: dict[str, dict[str, float]] = Field(default_factory=dict)
    max_confirmation_wait_1m: int = 12
    conflict_margin: float = 10.0  # LONG vs SHORT on same symbol: needs this score margin


# ---------------------------------------------------------------------------
# Planning (entry / stop / target / risk)
# ---------------------------------------------------------------------------


@dataclass
class EntryConfig(_Base):
    max_zone_width_atr: float = 0.6
    min_zone_width_atr: float = 0.08
    arm_distance_atr: float = 0.9
    min_arm_gap_atr: float = 0.2  # a fresh LIMIT is only published while price is this far from it (no instant toxic fills)
    chase_max_frac_tp1: float = 0.35
    chase_max_r: float = 0.45
    market_max_slippage_bps: float = 8.0
    # MARKET entries (momentum chase / instant entry) are off by default: on 5m crypto the taker fee +
    # slippage + short-horizon mean reversion made them the worst-performing execution in backtests.
    allow_market_entries: bool = False
    market_max_beyond_zone_atr: float = 0.15
    front_run_ticks: int = 2
    # 0 = entry at the strategy's preferred price; 1 = at the zone's near (proximal) edge, i.e. the first
    # price the market touches when it returns to the zone; values in between blend the two
    proximal_bias: float = 0.0


@dataclass
class StopConfig(_Base):
    noise_buffer_atr: float = 0.30
    min_stop_atr5: float = 1.1
    min_stop_atr1: float = 2.0
    max_stop_atr5: float = 3.0
    max_zone_push_atr: float = 0.6
    max_stop_pct: float = 3.5
    min_buffer_spread_mult: float = 2.0
    round_number_avoid_atr: float = 0.05


@dataclass
class TargetConfig(_Base):
    min_rr_tp1_net: float = 0.65
    front_run_atr: float = 0.08
    max_targets: int = 3
    min_spacing_atr: float = 0.6
    min_spacing_frac: float = 0.5
    min_reach_tp1: float = 0.30
    min_reach_tp3: float = 0.12
    obstacle_strength: float = 0.68
    extreme_strength: float = 0.6  # strength of the running 4h / day extreme as a target obstacle
    holding_horizon_bars: int = 36
    fractions: dict[int, list[float]] = Field(
        default_factory=lambda: {1: [1.0], 2: [0.6, 0.4], 3: [0.5, 0.3, 0.2]}
    )


@dataclass
class RiskConfig(_Base):
    maker_fee: float = 0.0002
    taker_fee: float = 0.0005
    base_slippage_bps: float = 1.0
    stop_slippage_atr1: float = 0.15
    account_risk_pct: float = 1.0
    account_equity: float = 0.0  # optional: absolute sizing in Telegram when > 0
    min_ev_r: float = 0.0  # calibrated net EV must be positive (only enforced with a validated model)
    min_tp1_net_pct: float = 0.12
    min_tp1_cost_multiple: float = 3.0
    # round-trip cost (fees + entry slippage) as a fraction of the net risk; above this the stop is too tight
    # for 5m noise + costs (4-month backtest: expectancy fell monotonically with this ratio in both halves)
    max_cost_to_risk: float = 0.08
    move_stop_to_be_after_tp1: bool = True
    # profit protection before TP1 (0 = off). The protective stop sits at break-even (fees covered) + be_lock_r R.
    be_trigger_r: float = 0.0  # move the stop once the open profit reaches this many R ...
    be_trigger_tp1_frac: float = 0.0  # ... or once price has covered this fraction of the way to TP1 (earlier one wins)
    be_lock_r: float = 0.0
    scale_out_r: float = 0.0  # take scale_out_frac off at this many R (resting limit) before TP1, then protect the rest
    scale_out_frac: float = 0.5
    # after the fill and before TP1: exit at market on a 5m close beyond the structural invalidation
    exit_on_invalidation_close: bool = False
    max_hold_bars_5m: int = 48
    # "Max leverage" line in Telegram messages: the highest isolated-margin leverage whose liquidation price stays
    # at least liquidation_buffer x the stop distance away (liquidation distance ~ 1/leverage - maintenance margin),
    # measured from the far edge of the entry zone and capped at max_leverage_display
    max_leverage_display: float = 20.0
    maintenance_margin_rate: float = 0.01
    liquidation_buffer: float = 1.5


@dataclass
class PlanningConfig(_Base):
    entry: EntryConfig = Field(default_factory=EntryConfig)
    stop: StopConfig = Field(default_factory=StopConfig)
    targets: TargetConfig = Field(default_factory=TargetConfig)
    risk: RiskConfig = Field(default_factory=RiskConfig)


# ---------------------------------------------------------------------------
# Scoring
# ---------------------------------------------------------------------------


@dataclass
class ScoringConfig(_Base):
    weights: dict[str, float] = Field(
        default_factory=lambda: {
            "structure": 20.0,
            "liquidity": 15.0,
            "order_flow": 20.0,
            "volume": 10.0,
            "mtf": 10.0,
            "entry": 10.0,
            "momentum": 5.0,
            "rr": 10.0,
        }
    )
    saturation: float = 0.6  # group raw sum 0.6 -> 76% of the group's weight (B~top 10-15% of candidates)
    grade_thresholds: dict[str, float] = Field(
        default_factory=lambda: {"A+": 82.0, "A": 72.0, "B": 60.0, "C": 50.0}
    )
    bar_level_flow_cap: float = 0.8
    feature_reuse_discount: float = 0.5
    correlated_groups: list[tuple[str, str, float]] = Field(
        default_factory=lambda: [("structure", "momentum", 0.35), ("order_flow", "volume", 0.30)]
    )
    min_negative_floor: float = -0.5  # a group can subtract at most 50% of its weight
    # adaptive threshold
    regime_threshold_adjust: dict[str, float] = Field(
        default_factory=lambda: {
            "STRONG_BULLISH_TREND": -1.0,
            "STRONG_BEARISH_TREND": -1.0,
            "WEAK_BULLISH_TREND": 0.0,
            "WEAK_BEARISH_TREND": 0.0,
            "SIDEWAYS": 1.0,
            "ACCUMULATION": 0.0,
            "DISTRIBUTION": 0.0,
            "TRANSITIONAL": 3.0,
        }
    )
    vol_threshold_adjust: dict[str, float] = Field(
        default_factory=lambda: {
            "HIGH_VOLATILITY": 3.0,
            "LOW_VOLATILITY": 1.0,
            "VOLATILITY_COMPRESSION": 0.0,
            "VOLATILITY_EXPANSION": 1.0,
            "NORMAL_VOLATILITY": 0.0,
        }
    )
    target_signals_per_day: tuple[float, float] = (25.0, 40.0)
    frequency_adjust_max: float = 3.0


# ---------------------------------------------------------------------------
# Portfolio / market risk
# ---------------------------------------------------------------------------


@dataclass
class PortfolioConfig(_Base):
    max_active_signals: int = 10
    max_per_direction: int = 6
    corr_threshold: float = 0.70
    max_correlated_risk_r: float = 3.0
    daily_loss_limit_r: float = 6.0
    consecutive_loss_threshold: int = 3
    consecutive_loss_threshold_bump: float = 4.0
    consecutive_loss_risk_mult: float = 0.5
    cooldown_after_stop_min: float = 30.0
    cooldown_after_close_min: float = 10.0
    cooldown_after_cancel_min: float = 10.0
    replace_margin: float = 8.0
    opposite_replace_margin: float = 6.0
    close_on_opposite_filled: bool = True
    corr_window_bars: int = 288


@dataclass
class MarketRiskConfig(_Base):
    btc_symbol: str = "BTCUSDT"
    eth_symbol: str = "ETHUSDT"
    shock_z: float = 3.0
    shock_ret15_pct: float = 1.2
    fatal_shock_z: float = 4.5
    alt_corr_threshold: float = 0.55
    funding_extreme: float = 0.0008
    funding_elevated: float = 0.0003
    ls_ratio_extreme: float = 2.8
    liquidation_cascade_usd: float = 2_000_000.0
    events_file: str = "config/events.yaml"
    stale_data_s: float = 90.0


# ---------------------------------------------------------------------------
# Delivery / persistence / ops
# ---------------------------------------------------------------------------


@dataclass
class TelegramConfig(_Base):
    enabled: bool = True
    bot_token: str = ""
    chat_id: str = ""
    admin_chat_id: str = ""  # optional ops alerts (never signal candidates)
    api_base: str = "https://api.telegram.org"
    edit_on_update: bool = True
    reply_on_events: list[str] = Field(
        default_factory=lambda: ["ENTRY_FILLED", "PARTIAL_EXIT", "STOP_MOVED", "TP1_HIT", "TP2_HIT", "TP3_HIT", "STOPPED", "CLOSED"]
    )
    min_interval_s: float = 1.1  # per chat
    timeout_s: float = 15.0
    max_attempts: int = 6
    dry_run: bool = False  # log messages instead of sending
    # calibrated_only: publish only when a validated calibration model is active (EV gate on);
    #                  otherwise run in shadow mode (signals tracked + stored, not sent)
    # always:          publish every tradable signal (EV gate only if a model is active)
    # shadow:          never publish, only track/store (paper mode)
    publish_mode: Literal["calibrated_only", "always", "shadow"] = "calibrated_only"
    # A 5m signal is a trade candidate only when its strategy passed the pre-registered backtest
    # (qse/notify/strategy_record.py) and, with a calibrated model, its expected value is not negative.
    # Anything else is an observation ("observation only, not a trade candidate"): tracked and stored, NOT sent.
    # True also sends observations, with their warning banners (not recommended: measured expectancy is negative).
    send_observations: bool = False
    # only used with send_observations=True: "mark" sends unproven strategies with an UNPROVEN banner,
    # "suppress" still keeps them out of Telegram
    unproven_policy: Literal["mark", "suppress"] = "mark"


@dataclass
class DatabaseConfig(_Base):
    path: str = "data/qse.sqlite3"


@dataclass
class HealthConfig(_Base):
    http_enabled: bool = True
    host: str = "127.0.0.1"
    port: int = 8787
    log_interval_s: float = 60.0
    max_event_loop_lag_s: float = 2.0
    degraded_symbol_fraction: float = 0.5


@dataclass
class LoggingConfig(_Base):
    level: str = "INFO"
    json_format: bool = False  # console format; the log file is always JSON lines
    file: str = "logs/qse.log"
    max_bytes: int = 20_000_000
    backup_count: int = 5


@dataclass
class WalkForwardConfig(_Base):
    train_days: int = 10
    test_days: int = 5
    score_thresholds: list[float] = Field(default_factory=lambda: [54.0, 58.0, 62.0, 66.0, 70.0])
    min_rr_values: list[float] = Field(default_factory=lambda: [0.65, 0.9, 1.2])
    min_trades_train: int = 20


@dataclass
class BacktestConfig(_Base):
    cache_dir: str = "data_cache"
    archive_base_url: str = "https://data.binance.vision"
    archive_list_url: str = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
    start: str = ""
    end: str = ""
    symbols: list[str] = Field(default_factory=list)
    universe_mode: Literal["archive_top", "fixed"] = "archive_top"
    pool_size: int = 40
    top_n: int = 20
    warmup_days: int = 4
    workers: int = 0  # 0 = cpu count
    score_floor: float = 48.0
    limit_trade_through_ticks: int = 1
    limit_trade_through_bps: float = 0.5
    market_slippage_bps: float = 2.0
    use_book_depth: bool = False
    # research mode: every strategy keeps its own pending slot per direction instead of competing with the
    # others for one slot (the best-scoring plan wins in live trading); used to test strategies separately
    independent_strategies: bool = False
    output_dir: str = "reports"
    walk_forward: WalkForwardConfig = Field(default_factory=WalkForwardConfig)


@dataclass
class LearningConfig(_Base):
    models_dir: str = "models"
    min_samples: int = 30
    l2: float = 25.0
    prior_strength: float = 20.0
    max_weight_adjust: float = 0.2
    drift_delta: float = 0.12  # CUSUM k (tolerated optimism)
    drift_lambda: float = 10.0  # CUSUM h (alarm threshold; ~5% false alarms per 2000 trades)
    min_brier_improvement: float = 0.0


@dataclass
class SwingConfig(_Base):
    """4h swing signals: fade rallies inside a 4h downtrend (see reports/swing_study/swing_study.md).

    Measured on Binance archive data (monthly top-60 USDT perpetuals, fees + slippage + funding approx.), per
    signal: 2024 -0.01R, 2025 +0.17R, 2026 (Jan-Nov) +0.19R. Taking at most 10 at once (``max_open``) the
    average was +0.01 / +0.07 / +0.07R with drawdowns up to ~48R -- hence the small default risk per signal.
    Long dip-buying in 4h uptrends was negative in all three years, so ``direction`` defaults to "short".
    """
    enabled: bool = True
    direction: str = "short"  # short | long | both
    universe_top_n: int = 60  # by 24h quote volume
    min_quote_volume_24h: float = 20_000_000.0
    min_history_bars: int = 210  # EMA200 needs ~200 closed 4h bars (~35 days of listing)
    history_bars: int = 1000  # 4h bars fetched per scan; a long warm-up keeps EMA200 equal to the study's values
    ema_fast: int = 50
    ema_slow: int = 200
    rsi_period: int = 14
    rsi_short_level: float = 60.0  # short: RSI was above and closes back at/below this level
    rsi_long_level: float = 40.0
    atr_period: int = 14
    stop_lookback_bars: int = 3
    stop_buffer_atr: float = 0.5
    min_stop_atr: float = 0.8
    max_stop_atr: float = 3.0
    tp1_r: float = 1.0
    tp1_frac: float = 0.5
    tp2_r: float = 2.5
    max_hold_hours: float = 240.0
    max_open: int = 10
    risk_pct: float = 0.25  # suggested account risk per signal shown in the message (10 open -> 2.5% total)
    check_interval_s: float = 60.0
    scan_delay_s: float = 20.0  # wait after the 4h close before fetching the closed bar
    taker_fee: float = 0.0008  # market fills: 0.05% fee + slippage allowance, as in the study
    maker_fee: float = 0.0002  # TP limit fills
    tp_through_frac: float = 0.0002  # a TP counts as filled only once price trades 0.02% through it (study rule)


@dataclass
class AppConfig(_Base):
    binance: BinanceConfig = Field(default_factory=BinanceConfig)
    scanner: ScannerConfig = Field(default_factory=ScannerConfig)
    analysis: AnalysisConfig = Field(default_factory=AnalysisConfig)
    strategies: StrategyConfig = Field(default_factory=StrategyConfig)
    planning: PlanningConfig = Field(default_factory=PlanningConfig)
    scoring: ScoringConfig = Field(default_factory=ScoringConfig)
    portfolio: PortfolioConfig = Field(default_factory=PortfolioConfig)
    market_risk: MarketRiskConfig = Field(default_factory=MarketRiskConfig)
    telegram: TelegramConfig = Field(default_factory=TelegramConfig)
    database: DatabaseConfig = Field(default_factory=DatabaseConfig)
    health: HealthConfig = Field(default_factory=HealthConfig)
    logging: LoggingConfig = Field(default_factory=LoggingConfig)
    backtest: BacktestConfig = Field(default_factory=BacktestConfig)
    learning: LearningConfig = Field(default_factory=LearningConfig)
    swing: SwingConfig = Field(default_factory=SwingConfig)

    def __post_init__(self) -> None:
        from qse.models import FACTOR_GROUPS

        missing = set(FACTOR_GROUPS) - set(self.scoring.weights)
        if missing:
            raise ValueError(f"scoring.weights missing groups: {sorted(missing)}")

    def safe_dump(self) -> dict[str, Any]:
        d = self.model_dump()
        for path in (("telegram", "bot_token"), ("binance", "api_key")):
            sect = d.get(path[0], {})
            if sect.get(path[1]):
                sect[path[1]] = "***"
        return d


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


def _expand_env(value: Any) -> Any:
    if isinstance(value, str):
        def repl(m: re.Match[str]) -> str:
            return os.environ.get(m.group(1), m.group(2) if m.group(2) is not None else "")

        return _ENV_PATTERN.sub(repl, value)
    if isinstance(value, dict):
        return {k: _expand_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand_env(v) for v in value]
    return value


_SECRET_ENV = {
    ("telegram", "bot_token"): ("QSE_TELEGRAM_BOT_TOKEN", "TELEGRAM_BOT_TOKEN"),
    ("telegram", "chat_id"): ("QSE_TELEGRAM_CHAT_ID", "TELEGRAM_CHAT_ID"),
    ("telegram", "admin_chat_id"): ("QSE_TELEGRAM_ADMIN_CHAT_ID", "TELEGRAM_ADMIN_CHAT_ID"),
    ("binance", "api_key"): ("QSE_BINANCE_API_KEY", "BINANCE_API_KEY"),
}
SECRET_NAMES = frozenset(n for names in _SECRET_ENV.values() for n in names)
SECRETS_FILE = "secrets.json"
# env name -> (kind, file name, value) for values loaded from a file. A name that is not here, or whose value
# was changed since, came from the real environment. Never printed or logged.
_CRED_SOURCE: dict[str, tuple[str, str, str]] = {}
_SOURCE_RANK = {"environment": 0, "secrets": 1, "dotenv": 2}


def load_dotenv(path: str | Path = ".env") -> None:
    """Minimal .env loader (KEY=VALUE lines). Existing environment variables win."""
    p = Path(path)
    if not p.is_file():
        return
    for raw in p.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = val
            _CRED_SOURCE[key] = ("dotenv", p.name, val)


def read_secrets_json(path: str | Path = SECRETS_FILE) -> dict[str, Any]:
    """The JSON object in a secrets file ({} when the file does not exist)."""
    p = Path(path)
    if not p.is_file():
        return {}
    try:
        data = json.loads(p.read_text(encoding="utf-8-sig"))
    except ValueError as e:
        raise ValueError(f"{p.name} is not valid JSON ({e.msg}, line {e.lineno})") from None
    if not isinstance(data, dict):
        raise ValueError(f"{p.name} must contain a JSON object like {{\"TELEGRAM_BOT_TOKEN\": \"...\"}}")
    return data


def load_secrets_json(path: str | Path = SECRETS_FILE) -> list[str]:
    """Load the known credential names (SECRET_NAMES) from a JSON secrets file into the environment.
    Existing environment variables win. Every other key (e.g. BINANCE_API_SECRET) is NOT loaded; their names
    are returned."""
    p = Path(path)
    ignored: list[str] = []
    for k, v in read_secrets_json(p).items():
        k = str(k).strip()
        if k not in SECRET_NAMES:
            ignored.append(k)
            continue
        if v is None or isinstance(v, (dict, list, bool)):
            continue
        val = str(v).strip()
        if val and k not in os.environ:
            os.environ[k] = val
            _CRED_SOURCE[k] = ("secrets", p.name, val)
    return ignored


def update_secrets_json(values: dict[str, str], path: str | Path = SECRETS_FILE) -> None:
    """Set keys in a JSON secrets file, keeping every other key (and every other secret) untouched."""
    p = Path(path)
    data = read_secrets_json(p)
    data.update(values)
    tmp = p.with_name(p.name + ".tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    os.replace(tmp, p)
    for k, v in values.items():
        os.environ[k] = v
        _CRED_SOURCE[k] = ("secrets", p.name, v)


def _origin(name: str) -> tuple[str, str]:
    src = _CRED_SOURCE.get(name)
    if src and os.environ.get(name) == src[2]:
        return src[0], src[1]
    return "environment", "environment"


def resolve_secret(section: str, key: str) -> tuple[str, str]:
    """(value, source label) of a credential from the environment. Source order: environment > secrets.json >
    .env; within one source the QSE_ name is preferred. ('', '') when not set."""
    best: tuple[int, int, str, str] | None = None
    for i, n in enumerate(_SECRET_ENV[(section, key)]):
        v = os.environ.get(n, "")
        if not v:
            continue
        kind, label = _origin(n)
        cand = (_SOURCE_RANK[kind], i, v, f"{label} ({n})")
        if best is None or cand[:2] < best[:2]:
            best = cand
    return (best[2], best[3]) if best else ("", "")


def credential_source(section: str, key: str) -> str:
    """Where a credential came from, e.g. 'secrets.json (TELEGRAM_BOT_TOKEN)'. Never the value."""
    return resolve_secret(section, key)[1]


def load_config(path: str | Path | None = None, dotenv: str | Path | None = ".env",
                secrets: str | Path | None = SECRETS_FILE) -> AppConfig:
    """Config file values win; empty credentials are filled from environment > secrets.json > .env."""
    if secrets:
        load_secrets_json(secrets)
    if dotenv:
        load_dotenv(dotenv)
    data: dict[str, Any] = {}
    if path is not None:
        p = Path(path)
        if not p.is_file():
            raise FileNotFoundError(f"config file not found: {p}")
        text = p.read_text(encoding="utf-8")
        if p.suffix.lower() == ".json":
            loaded = json.loads(text) or {}
        else:
            try:
                import yaml
            except ImportError as e:
                raise RuntimeError(f"PyYAML is needed to read {p} (pip install PyYAML) - or use a .json config file") from e
            loaded = yaml.safe_load(text) or {}
        if not isinstance(loaded, dict):
            raise ValueError("config root must be a mapping")
        data = _expand_env(loaded)
    # secrets from environment / secrets.json / .env only fill values the YAML left empty
    for (section, key) in _SECRET_ENV:
        current = (data.get(section) or {}).get(key)
        if current:
            continue
        val, _ = resolve_secret(section, key)
        if val:
            data.setdefault(section, {})[key] = val
    return AppConfig.model_validate(data)
