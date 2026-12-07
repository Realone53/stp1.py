#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""stp1.py — QSE: Binance USDT-M Futures 5m Quant Signal Engine (single-file build).

GENERATED FILE — do not edit by hand. Source of truth: the ``qse/`` package.
Rebuild with:  python tools/build_single_file.py
Source digest: ce873275ecb15927

Usage:
  python stp1.py                       (interactive menu: Telegram setup, live engine, scan, backtest)
  python stp1.py live      [--config config/config.yaml]
  python stp1.py backtest  --start 2026-10-01 --end 2026-11-25 [--symbols BTCUSDT,ETHUSDT] [--out reports/run1]
  python stp1.py report    --records reports/run1/records.jsonl.gz --start ... --end ... --out reports/run1b
  python stp1.py model     list | rollback | activate <version> | prior
  python stp1.py scan

Requirements: Python 3.11+ and numpy. Optional: websockets, PyYAML, certifi, orjson.
Runs on Android (Pydroid 3): press Run without arguments to get the interactive menu.
The validated calibration model is embedded (used when no models/registry.json exists).
The engine only produces signals; it never sends orders to the exchange.
"""

from __future__ import annotations

import importlib.util as _ilu
import sys as _sys

if _sys.version_info < (3, 11):
    _sys.stderr.write("Python 3.11 or newer is required\n")
    raise SystemExit(1)
if _ilu.find_spec("numpy") is None:
    _sys.stderr.write("The only required package is missing: numpy\nInstall with:\n    " + _sys.executable
                      + " -m pip install numpy\n(Pydroid 3: menu -> Pip -> numpy)\n"
                      "Optional: websockets (faster WebSocket), PyYAML (YAML config), certifi (TLS certificates), orjson\n")
    raise SystemExit(1)

from abc import ABC, abstractmethod
from collections import defaultdict, deque
from collections.abc import Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field, field as Field, replace
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable, Iterator, Literal, Protocol, Sequence, get_args, get_origin
import argparse
import asyncio
import base64
import bisect
import concurrent.futures as cf
import copy
import csv
import dataclasses
import datetime as dt
import enum
import gzip
import hashlib
import html
import http.client
import io
import json
import logging
import logging.handlers
import math
import os
import random
import re
import signal
import sqlite3
import ssl
import struct
import sys
import threading
import time
import types
import typing
import urllib.error
import urllib.parse
import urllib.request
import zipfile

from numpy.lib.stride_tricks import sliding_window_view
import numpy as np

# ==================================================================================================
# qse.config
# Configuration Manager.
# ==================================================================================================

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
        pass  # (bundled) from qse.models import FACTOR_GROUPS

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


# ==================================================================================================
# qse.exchange.http
# Standard-library HTTP client with connection pooling (no compiled dependencies).
# ==================================================================================================

_SSL_CTX: ssl.SSLContext | None = None


def ssl_context() -> ssl.SSLContext:
    global _SSL_CTX
    if _SSL_CTX is None:
        if os.environ.get("SSL_CERT_FILE"):
            _SSL_CTX = ssl.create_default_context(cafile=os.environ["SSL_CERT_FILE"])
        else:
            try:
                import certifi

                _SSL_CTX = ssl.create_default_context(cafile=certifi.where())
            except ImportError:
                _SSL_CTX = ssl.create_default_context()
    return _SSL_CTX


class HttpError(OSError):
    """Network-level failure (connection, TLS, timeout). HTTP status codes are returned, not raised."""


@dataclass
class HttpResponse:
    status: int
    headers: dict[str, str]
    body: bytes

    def json(self) -> Any:
        return json.loads(self.body.decode("utf-8")) if self.body else None

    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")


def _proxy_for(scheme: str, host: str) -> bool:
    proxies = urllib.request.getproxies()
    if scheme not in proxies:
        return False
    return not urllib.request.proxy_bypass(host)


class HttpClient:
    def __init__(self, timeout: float = 10.0, max_workers: int = 8, headers: dict[str, str] | None = None) -> None:
        self.timeout = timeout
        self.headers = {"User-Agent": "qse-signal-engine/1.0", "Accept-Encoding": "identity"} | dict(headers or {})
        self._ex = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="http")
        self._local = threading.local()
        self._all: list[http.client.HTTPConnection] = []
        self._lock = threading.Lock()
        self.closed = False

    async def request(self, method: str, url: str, params: dict[str, Any] | None = None, json_body: Any = None,
                      headers: dict[str, str] | None = None) -> HttpResponse:
        if self.closed:
            raise HttpError("client closed")
        if params:
            url = url + ("&" if "?" in url else "?") + urllib.parse.urlencode(params)
        body = None
        hdrs = dict(self.headers)
        if headers:
            hdrs.update(headers)
        if json_body is not None:
            body = json.dumps(json_body).encode("utf-8")
            hdrs["Content-Type"] = "application/json"
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._ex, self._blocking, method, url, body, hdrs)

    async def get(self, url: str, params: dict[str, Any] | None = None) -> HttpResponse:
        return await self.request("GET", url, params)

    async def close(self) -> None:
        self.closed = True
        with self._lock:
            for c in self._all:
                try:
                    c.close()
                except OSError:
                    pass
            self._all.clear()
        self._ex.shutdown(wait=False)

    # ------------------------------------------------------------------ blocking side (worker threads)
    def _conn(self, scheme: str, host: str, port: int | None) -> http.client.HTTPConnection:
        pool = getattr(self._local, "pool", None)
        if pool is None:
            pool = self._local.pool = {}
        key = (scheme, host, port)
        c = pool.get(key)
        if c is None:
            if scheme == "https":
                c = http.client.HTTPSConnection(host, port, timeout=self.timeout, context=ssl_context())
            else:
                c = http.client.HTTPConnection(host, port, timeout=self.timeout)
            pool[key] = c
            with self._lock:
                self._all.append(c)
        return c

    def _drop(self, scheme: str, host: str, port: int | None) -> None:
        pool = getattr(self._local, "pool", {})
        c = pool.pop((scheme, host, port), None)
        if c is not None:
            try:
                c.close()
            except OSError:
                pass

    def _blocking(self, method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HttpResponse:
        u = urllib.parse.urlsplit(url)
        if _proxy_for(u.scheme, u.hostname or ""):
            return self._via_urllib(method, url, body, headers)
        path = (u.path or "/") + (f"?{u.query}" if u.query else "")
        last: Exception | None = None
        for attempt in range(2):  # a pooled keep-alive connection may have been closed by the server
            c = self._conn(u.scheme, u.hostname or "", u.port)
            try:
                c.request(method, path, body=body, headers=headers)
                r = c.getresponse()
                data = r.read()
                hdrs = {k.lower(): v for k, v in r.getheaders()}
                if hdrs.get("connection", "").lower() == "close":
                    self._drop(u.scheme, u.hostname or "", u.port)
                return HttpResponse(r.status, hdrs, data)
            except (http.client.RemoteDisconnected, BrokenPipeError, ConnectionResetError, http.client.CannotSendRequest,
                    http.client.ResponseNotReady) as e:
                last = e
                self._drop(u.scheme, u.hostname or "", u.port)
                continue
            except (OSError, http.client.HTTPException) as e:
                self._drop(u.scheme, u.hostname or "", u.port)
                raise HttpError(f"{method} {u.hostname}: {e!r}") from e
        raise HttpError(f"{method} {u.hostname}: {last!r}")

    def _via_urllib(self, method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HttpResponse:
        req = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout, context=ssl_context()) as r:
                return HttpResponse(r.status, {k.lower(): v for k, v in r.headers.items()}, r.read())
        except urllib.error.HTTPError as e:
            return HttpResponse(e.code, {k.lower(): v for k, v in (e.headers or {}).items()}, e.read() or b"")
        except (urllib.error.URLError, OSError, http.client.HTTPException) as e:
            raise HttpError(f"{method} {urllib.parse.urlsplit(url).hostname}: {e!r}") from e


def blocking_request(method: str, url: str, json_body: Any = None, timeout: float = 15.0) -> HttpResponse:
    """One-off synchronous request (setup wizard / diagnostics)."""
    body = json.dumps(json_body).encode("utf-8") if json_body is not None else None
    headers = {"User-Agent": "qse-signal-engine/1.0"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=ssl_context()) as r:
            return HttpResponse(r.status, {k.lower(): v for k, v in r.headers.items()}, r.read())
    except urllib.error.HTTPError as e:
        return HttpResponse(e.code, {}, e.read() or b"")
    except (urllib.error.URLError, OSError) as e:
        raise HttpError(repr(e)) from e


# ==================================================================================================
# qse.utils.platform
# Platform detection.
# ==================================================================================================

def is_android() -> bool:
    """True on Android (e.g. Pydroid 3): no multiprocessing semaphores, limited CPU / battery / data."""
    return hasattr(sys, "getandroidapilevel") or "ANDROID_ROOT" in os.environ


# ==================================================================================================
# qse.interactive
# Interactive (menu-driven) front end — for phones (Pydroid 3) and anyone who prefers not to type
# ==================================================================================================

ENV_FILE = ".env"


def ask(prompt: str, default: str = "") -> str:
    try:
        v = input(f"{prompt}{f' [{default}]' if default else ''}: ").strip()
    except EOFError:
        return default
    return v or default


def yes(prompt: str, default: bool = True) -> bool:
    v = ask(prompt + (" (E/h)" if default else " (e/H)")).lower()
    if not v:
        return default
    return v[0] in ("e", "y")


def update_env_file(values: dict[str, str], path: str = ENV_FILE) -> None:
    """Set KEY=VALUE pairs in .env, keeping every other line untouched."""
    p = Path(path)
    lines = p.read_text(encoding="utf-8").splitlines() if p.is_file() else []
    seen = set()
    out = []
    for ln in lines:
        key = ln.split("=", 1)[0].strip() if "=" in ln and not ln.lstrip().startswith("#") else None
        if key in values:
            out.append(f"{key}={values[key]}")
            seen.add(key)
        else:
            out.append(ln)
    out += [f"{k}={v}" for k, v in values.items() if k not in seen]
    p.write_text("\n".join(out) + "\n", encoding="utf-8")
    try:
        os.chmod(p, 0o600)
    except OSError:
        pass
    for k, v in values.items():
        os.environ[k] = v
        _CRED_SOURCE[k] = ("dotenv", p.name, v)


def _existing_name(keys: tuple[str, ...], present: set[str]) -> str:
    """Keep the user's existing variable name (QSE_... or plain) when the file already has one."""
    for k in keys:
        if k in present:
            return k
    return keys[-1]


def save_telegram_credentials(token: str, chat: str, secrets_path: str = SECRETS_FILE, env_path: str = ENV_FILE) -> Path:
    """Write the token / chat id into the file that holds the credentials: secrets.json when it exists, otherwise
    .env. Existing key names and every other key / line are kept. Returns the file written."""
    sp = Path(secrets_path)
    if sp.is_file():
        present = set(read_secrets_json(sp))
        update_secrets_json({_existing_name(_SECRET_ENV[("telegram", "bot_token")], present): token,
                             _existing_name(_SECRET_ENV[("telegram", "chat_id")], present): chat}, sp)
        return sp
    ep = Path(env_path)
    lines = ep.read_text(encoding="utf-8").splitlines() if ep.is_file() else []
    present = {ln.split("=", 1)[0].strip() for ln in lines if "=" in ln and not ln.lstrip().startswith("#")}
    update_env_file({_existing_name(_SECRET_ENV[("telegram", "bot_token")], present): token,
                     _existing_name(_SECRET_ENV[("telegram", "chat_id")], present): chat}, str(ep))
    return ep


def telegram_status(cfg: AppConfig) -> str:
    """'ayarlı (secrets.json)' style status; never shows a value."""
    if not telegram_configured(cfg):
        return "AYARLI DEĞİL"
    src = credential_source("telegram", "bot_token").split(" (")[0] or "config"
    return f"ayarlı ({src})"


def telegram_configured(cfg: AppConfig) -> bool:
    return bool(cfg.telegram.bot_token and cfg.telegram.chat_id)


def send_test_message(cfg: AppConfig) -> bool:
    if not telegram_configured(cfg):
        print("Telegram ayarlı değil (önce menüden 'Telegram ayarları').")
        return False
    url = f"{cfg.telegram.api_base}/bot{cfg.telegram.bot_token}/sendMessage"
    try:
        r = blocking_request("POST", url, {"chat_id": cfg.telegram.chat_id,
                                           "text": "✅ QSE bağlantı testi: Telegram çalışıyor. Bu kanala yalnızca işlem yapılabilir sinyaller gönderilecek."})
        data = r.json() or {}
    except (HttpError, ValueError) as e:
        print(f"Bağlantı hatası: {e}")
        return False
    if data.get("ok"):
        print("Test mesajı gönderildi ✔")
        return True
    print(f"Telegram hatası: {data.get('description', r.status)}")
    return False


def setup_telegram(cfg: AppConfig) -> AppConfig:
    print("\n--- Telegram ayarları ---")
    print("1) Telegram'da @BotFather'a /newbot yazıp bir bot oluşturun ve verdiği TOKEN'ı kopyalayın.")
    print("2) Botu sinyallerin gideceği kanala/gruba ekleyin (kanalda yönetici yapın) ya da bota özelden /start yazın.")
    print("3) O sohbete herhangi bir mesaj yazın; aşağıda Chat ID'yi otomatik bulmayı deneyeceğim.\n")
    token = ask("Bot token", cfg.telegram.bot_token)
    if not token:
        print("Token girilmedi, değişiklik yapılmadı.")
        return cfg
    try:
        me = blocking_request("GET", f"{cfg.telegram.api_base}/bot{token}/getMe").json() or {}
    except (HttpError, ValueError) as e:
        print(f"Telegram'a bağlanılamadı: {e}")
        me = {}
    if me.get("ok"):
        print(f"Bot doğrulandı: @{me['result'].get('username')}")
    elif me:
        print(f"Token geçersiz görünüyor: {me.get('description')}")
        if not yes("Yine de kaydedilsin mi?", False):
            return cfg
    chat = cfg.telegram.chat_id
    found = ""
    try:
        upd = blocking_request("GET", f"{cfg.telegram.api_base}/bot{token}/getUpdates").json() or {}
        for u in reversed(upd.get("result", [])):
            m = u.get("message") or u.get("channel_post") or u.get("my_chat_member") or {}
            c = m.get("chat") or {}
            if c.get("id") is not None:
                found = str(c["id"])
                print(f"Son mesajın geldiği sohbet: {c.get('title') or c.get('username') or c.get('first_name')} (ID {found})")
                break
    except (HttpError, ValueError):
        pass
    chat = ask("Chat ID", found or chat)
    if not chat:
        print("Chat ID girilmedi, değişiklik yapılmadı.")
        return cfg
    written = save_telegram_credentials(token, chat)
    print(f"Kaydedildi: {written.resolve()}")
    cfg.telegram.bot_token = token
    cfg.telegram.chat_id = chat
    if yes("Test mesajı gönderilsin mi?"):
        send_test_message(cfg)
    return cfg


def model_status(cfg: AppConfig) -> str:
    pass  # (bundled) from qse.learning.registry import ModelRegistry

    reg = ModelRegistry(cfg.learning.models_dir)
    v = reg.active_version()
    return v or "yok (kalibre edilmemiş: Telegram yayını gölge modda kalır)"


def run_menu(config_path: str | None, run_command) -> int:
    """``run_command(cfg, argv_list)`` executes a CLI sub-command (shared with the argument parser)."""
    cfg = load_config(config_path)
    while True:
        print("\n" + "=" * 56)
        print(" QSE — Binance Futures 5m Quant Signal Engine")
        print("=" * 56)
        print(f" Klasör   : {Path.cwd()}")
        print(f" Telegram : {telegram_status(cfg)}  (yayın modu: {cfg.telegram.publish_mode})")
        print(" 5m sinyal: " + ("gözlem sinyalleri de gönderiliyor (send_observations açık)" if cfg.telegram.send_observations
                               else "yalnızca işlem adayları (kanıtlı strateji + EV ≥ 0); gözlem sinyalleri gönderilmez"))
        print(f" Model    : {model_status(cfg)}")
        print("-" * 56)
        print(" 1) Canlı sinyal motorunu başlat")
        print(f" 2) Binance bağlantı testi + TOP-{cfg.scanner.top_n} tarama")
        print(" 3) Telegram ayarları (token / chat id)")
        print(" 4) Telegram test mesajı gönder")
        print(" 5) Backtest (geçmiş veriyle test)")
        print(" 6) Model durumu")
        print(f" 7) 4 saatlik swing taraması (swing modu: {'AÇIK' if cfg.swing.enabled else 'KAPALI'})")
        print(" 0) Çıkış")
        choice = ask("Seçiminiz", "1")
        if choice == "0":
            return 0
        try:
            if choice == "1":
                if not telegram_configured(cfg) and yes("Telegram ayarlı değil. Şimdi ayarlansın mı?"):
                    cfg = setup_telegram(cfg)
                print("Canlı motor başlıyor. Durdurmak için Ctrl+C (Pydroid: durdur düğmesi).")
                if is_android():
                    print("İpucu: Android'de pil optimizasyonunu Pydroid için kapatın ve ekranı açık tutun; aksi halde sistem uygulamayı durdurabilir.")
                run_command(["live"])
                cfg = load_config(config_path)
            elif choice == "2":
                run_command(["scan"])
            elif choice == "3":
                cfg = setup_telegram(cfg)
            elif choice == "4":
                send_test_message(cfg)
            elif choice == "5":
                days = int(ask("Kaç günlük test (önerilen 3-14)", "7"))
                syms = ask("Semboller (virgülle)", "BTCUSDT,ETHUSDT,SOLUSDT").replace(" ", "").upper()
                end = time.strftime("%Y-%m-%d", time.gmtime(time.time() - 86400))
                start = time.strftime("%Y-%m-%d", time.gmtime(time.time() - 86400 * (days + 1)))
                print(f"Veri Binance arşivinden indirilecek (sembol başına ~5-10 MB). Dönem: {start} .. {end}")
                run_command(["backtest", "--start", start, "--end", end, "--symbols", syms, "--out", "reports/menu"])
            elif choice == "6":
                run_command(["model", "list"])
            elif choice == "7":
                run_command(["swing-scan"])
            else:
                print("Geçersiz seçim.")
        except KeyboardInterrupt:
            print("\nDurduruldu.")
        except (ValueError, RuntimeError, OSError) as e:
            print(f"Hata: {e}")


# ==================================================================================================
# qse.logging_setup
# Structured logging (JSON lines) with rotation and secret masking.
# ==================================================================================================

_SECRET_RE = re.compile(r"(bot\d{6,}:[A-Za-z0-9_-]{20,})")


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)) + f".{int(record.msecs):03d}Z",
            "level": record.levelname,
            "logger": record.name,
            "msg": _mask(record.getMessage()),
        }
        extra = getattr(record, "data", None)
        if isinstance(extra, dict):
            payload.update({k: _mask_obj(v) for k, v in extra.items()})
        if record.exc_info:
            payload["exc"] = _mask(self.formatException(record.exc_info))
        return json.dumps(payload, default=str, ensure_ascii=False)


class TextFormatter(logging.Formatter):
    def __init__(self) -> None:
        super().__init__("%(asctime)s %(levelname)-7s %(name)s: %(message)s", "%Y-%m-%d %H:%M:%S")

    def format(self, record: logging.LogRecord) -> str:
        s = super().format(record)
        extra = getattr(record, "data", None)
        if isinstance(extra, dict) and extra:
            s += " " + json.dumps({k: _mask_obj(v) for k, v in extra.items()}, default=str, ensure_ascii=False)
        return _mask(s)


def _mask(s: str) -> str:
    return _SECRET_RE.sub("bot***", s)


def _mask_obj(v: Any) -> Any:
    if isinstance(v, str):
        return _mask(v)
    return v


def setup_logging(level: str = "INFO", json_format: bool = True, file: str | None = None,
                  max_bytes: int = 20_000_000, backup_count: int = 5) -> None:
    root = logging.getLogger()
    for h in list(root.handlers):
        root.removeHandler(h)
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    fmt: logging.Formatter = JsonFormatter() if json_format else TextFormatter()
    try:  # Windows consoles (cp1254 etc.) cannot encode every symbol used in messages
        sys.stdout.reconfigure(errors="backslashreplace")  # type: ignore[attr-defined]
    except (AttributeError, ValueError):
        pass
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    root.addHandler(sh)
    if file:
        Path(file).parent.mkdir(parents=True, exist_ok=True)
        fh = logging.handlers.RotatingFileHandler(file, maxBytes=max_bytes, backupCount=backup_count, encoding="utf-8")
        fh.setFormatter(JsonFormatter())
        root.addHandler(fh)
    for noisy in ("websockets", "asyncio"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def log_event(logger: logging.Logger, level: int, msg: str, **data: Any) -> None:
    logger.log(level, msg, extra={"data": data})


# ==================================================================================================
# qse
# QSE — Institutional-grade Binance USDT-M Futures 5m Quant Signal Engine.
# ==================================================================================================

__version__ = "1.0.0"


# ==================================================================================================
# qse.utils.timeutil
# Time helpers. Everything is UTC milliseconds.
# ==================================================================================================

DAY_MS = 86_400_000
HOUR_MS = 3_600_000
MIN_MS = 60_000

# Trading sessions (UTC hours, [start, end)).
SESSIONS: dict[str, tuple[int, int]] = {
    "ASIA": (0, 8),
    "LONDON": (7, 13),
    "NEWYORK": (13, 21),
}


def now_ms() -> int:
    return int(time.time() * 1000)


def floor_ms(ts: int, step_ms: int) -> int:
    return ts - (ts % step_ms)


def day_start(ts: int) -> int:
    return floor_ms(ts, DAY_MS)


def week_start(ts: int) -> int:
    # Binance weeks start Monday 00:00 UTC; epoch (1970-01-01) was a Thursday.
    days = ts // DAY_MS
    monday = days - ((days + 3) % 7)
    return monday * DAY_MS


def fmt_ts(ts: int, with_seconds: bool = False) -> str:
    d = dt.datetime.fromtimestamp(ts / 1000, tz=dt.timezone.utc)
    return d.strftime("%Y-%m-%d %H:%M:%S UTC" if with_seconds else "%Y-%m-%d %H:%M UTC")


def fmt_hm(ts: int) -> str:
    return dt.datetime.fromtimestamp(ts / 1000, tz=dt.timezone.utc).strftime("%H:%M UTC")


def parse_date(s: str) -> int:
    """Parse 'YYYY-MM-DD' or ISO datetime to UTC ms."""
    s = s.strip()
    if len(s) == 10:
        d = dt.datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=dt.timezone.utc)
    else:
        d = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
        if d.tzinfo is None:
            d = d.replace(tzinfo=dt.timezone.utc)
    return int(d.timestamp() * 1000)


def date_str(ts: int) -> str:
    return dt.datetime.fromtimestamp(ts / 1000, tz=dt.timezone.utc).strftime("%Y-%m-%d")


def session_of(ts: int) -> list[str]:
    h = (ts % DAY_MS) // HOUR_MS
    return [name for name, (a, b) in SESSIONS.items() if a <= h < b]


def last_completed_session(ts: int) -> tuple[str, int, int] | None:
    """Return (name, start_ms, end_ms) of the most recently *completed* session before ts."""
    best: tuple[str, int, int] | None = None
    d0 = day_start(ts)
    for day_offset in (0, -1):
        base = d0 + day_offset * DAY_MS
        for name, (a, b) in SESSIONS.items():
            start, end = base + a * HOUR_MS, base + b * HOUR_MS
            if end <= ts and (best is None or end > best[2]):
                best = (name, start, end)
    return best


# ==================================================================================================
# qse.analysis.indicators
# Technical Analysis Engine — incremental (O(1) per bar) indicator computation.
# ==================================================================================================

NAN = float("nan")

OUTPUTS: tuple[str, ...] = (
    "ema9", "ema20", "ema50", "ema100", "ema200",
    "rsi", "macd", "macd_signal", "macd_hist",
    "tr", "atr", "atr_pct", "adx", "pdi", "mdi",
    "bb_mid", "bb_up", "bb_lo", "bbw", "kc_up", "kc_lo", "squeeze",
    "stoch_k", "stoch_d", "obv", "mfi",
    "vwap", "vwap_sd",
    "delta", "cvd", "vol_sma20", "vol_z",
    "ret", "rv20", "er10", "roc10", "zscore20",
)


class _EMA:
    __slots__ = ("n", "alpha", "value", "_count", "_sum")

    def __init__(self, n: int) -> None:
        self.n = n
        self.alpha = 2.0 / (n + 1.0)
        self.value = NAN
        self._count = 0
        self._sum = 0.0

    def update(self, x: float) -> float:
        if not math.isfinite(x):
            return self.value
        if self._count < self.n:
            self._count += 1
            self._sum += x
            if self._count == self.n:
                self.value = self._sum / self.n
            return self.value
        self.value += self.alpha * (x - self.value)
        return self.value


class _Wilder:
    """Wilder smoothing (RMA) seeded with an SMA."""

    __slots__ = ("n", "value", "_count", "_sum")

    def __init__(self, n: int) -> None:
        self.n = n
        self.value = NAN
        self._count = 0
        self._sum = 0.0

    def update(self, x: float) -> float:
        if self._count < self.n:
            self._count += 1
            self._sum += x
            if self._count == self.n:
                self.value = self._sum / self.n
            return self.value
        self.value = (self.value * (self.n - 1) + x) / self.n
        return self.value


class _Rolling:
    """Rolling window with O(1) mean / std via running sums (re-synced periodically)."""

    __slots__ = ("n", "buf", "s", "ss", "_k")

    def __init__(self, n: int) -> None:
        self.n = n
        self.buf: deque[float] = deque(maxlen=n)
        self.s = 0.0
        self.ss = 0.0
        self._k = 0

    def push(self, x: float) -> None:
        if len(self.buf) == self.n:
            old = self.buf[0]
            self.s -= old
            self.ss -= old * old
        self.buf.append(x)
        self.s += x
        self.ss += x * x
        self._k += 1
        if self._k % 500 == 0:  # avoid floating drift
            self.s = sum(self.buf)
            self.ss = sum(v * v for v in self.buf)

    @property
    def full(self) -> bool:
        return len(self.buf) == self.n

    def mean(self) -> float:
        return self.s / len(self.buf) if self.buf else NAN

    def std(self) -> float:
        k = len(self.buf)
        if k < 2:
            return NAN
        m = self.s / k
        var = max(0.0, self.ss / k - m * m)
        return math.sqrt(var)


class IndicatorEngine:
    """Incremental indicator state for one (symbol, timeframe) series."""

    def __init__(self, session_vwap: bool = True) -> None:
        self.session_vwap = session_vwap
        self.emas = {n: _EMA(n) for n in (9, 20, 50, 100, 200)}
        self.ema12 = _EMA(12)
        self.ema26 = _EMA(26)
        self.macd_sig = _EMA(9)
        self.rsi_gain = _Wilder(14)
        self.rsi_loss = _Wilder(14)
        self.atr = _Wilder(14)
        self.pdm = _Wilder(14)
        self.mdm = _Wilder(14)
        self.adx = _Wilder(14)
        self.bb = _Rolling(20)
        self.rsi_hist: deque[float] = deque(maxlen=14)
        self.stoch_raw: deque[float] = deque(maxlen=3)
        self.stoch_k: deque[float] = deque(maxlen=3)
        self.mfi_buf: deque[tuple[float, float]] = deque(maxlen=14)  # (pos_flow, neg_flow)
        self.vol = _Rolling(20)
        self.rets = _Rolling(20)
        self.closes: deque[float] = deque(maxlen=11)
        self.absdiff: deque[float] = deque(maxlen=10)
        self.prev_close = NAN
        self.prev_high = NAN
        self.prev_low = NAN
        self.prev_tp = NAN
        self.obv = 0.0
        self.cvd = 0.0
        self.vwap_day = -1
        self.vwap_pv = 0.0
        self.vwap_v = 0.0
        self.vwap_p2v = 0.0
        self.count = 0

    def update(self, open_time: int, o: float, h: float, l: float, c: float, v: float, tbv: float) -> tuple[float, ...]:
        self.count += 1
        pc = self.prev_close
        # --- EMAs
        e = {n: ema.update(c) for n, ema in self.emas.items()}
        e12 = self.ema12.update(c)
        e26 = self.ema26.update(c)
        macd = e12 - e26 if math.isfinite(e12) and math.isfinite(e26) else NAN
        macd_signal = self.macd_sig.update(macd) if math.isfinite(macd) else NAN
        macd_hist = macd - macd_signal if math.isfinite(macd_signal) else NAN

        # --- RSI (Wilder 14)
        rsi = NAN
        if math.isfinite(pc):
            ch = c - pc
            g = self.rsi_gain.update(max(ch, 0.0))
            lo = self.rsi_loss.update(max(-ch, 0.0))
            if math.isfinite(g) and math.isfinite(lo):
                rsi = 100.0 if lo == 0 and g > 0 else (50.0 if lo == 0 else 100.0 - 100.0 / (1.0 + g / lo))

        # --- TR / ATR / ADX
        tr = h - l if not math.isfinite(pc) else max(h - l, abs(h - pc), abs(l - pc))
        atr = self.atr.update(tr)
        adx = pdi = mdi = NAN
        if math.isfinite(self.prev_high):
            up = h - self.prev_high
            dn = self.prev_low - l
            pdm = up if (up > dn and up > 0) else 0.0
            mdm = dn if (dn > up and dn > 0) else 0.0
            sp = self.pdm.update(pdm)
            sm = self.mdm.update(mdm)
            if math.isfinite(sp) and math.isfinite(atr) and atr > 0:
                pdi = 100.0 * sp / atr
                mdi = 100.0 * sm / atr
                den = pdi + mdi
                dx = 100.0 * abs(pdi - mdi) / den if den > 0 else 0.0
                adx = self.adx.update(dx)

        # --- Bollinger / Keltner / squeeze
        self.bb.push(c)
        bb_mid = bb_up = bb_lo = bbw = zscore = NAN
        kc_up = kc_lo = NAN
        squeeze = NAN
        if self.bb.full:
            bb_mid = self.bb.mean()
            sd = self.bb.std()
            bb_up = bb_mid + 2.0 * sd
            bb_lo = bb_mid - 2.0 * sd
            bbw = (bb_up - bb_lo) / bb_mid if bb_mid > 0 else NAN
            zscore = (c - bb_mid) / sd if sd > 0 else 0.0
            if math.isfinite(e[20]) and math.isfinite(atr):
                kc_up = e[20] + 1.5 * atr
                kc_lo = e[20] - 1.5 * atr
                squeeze = 1.0 if (bb_up < kc_up and bb_lo > kc_lo) else 0.0

        # --- Stochastic RSI (14,14,3,3)
        stoch_k = stoch_d = NAN
        if math.isfinite(rsi):
            self.rsi_hist.append(rsi)
            if len(self.rsi_hist) == self.rsi_hist.maxlen:
                mn, mx = min(self.rsi_hist), max(self.rsi_hist)
                raw = (rsi - mn) / (mx - mn) * 100.0 if mx > mn else 50.0
                self.stoch_raw.append(raw)
                if len(self.stoch_raw) == 3:
                    k = sum(self.stoch_raw) / 3.0
                    self.stoch_k.append(k)
                    stoch_k = k
                    if len(self.stoch_k) == 3:
                        stoch_d = sum(self.stoch_k) / 3.0

        # --- OBV / MFI
        if math.isfinite(pc):
            self.obv += v if c > pc else (-v if c < pc else 0.0)
        tp = (h + l + c) / 3.0
        mfi = NAN
        if math.isfinite(self.prev_tp):
            mf = tp * v
            self.mfi_buf.append((mf, 0.0) if tp > self.prev_tp else ((0.0, mf) if tp < self.prev_tp else (0.0, 0.0)))
            if len(self.mfi_buf) == 14:
                pos = sum(p for p, _ in self.mfi_buf)
                neg = sum(n for _, n in self.mfi_buf)
                mfi = 100.0 if neg == 0 and pos > 0 else (50.0 if neg == 0 else 100.0 - 100.0 / (1.0 + pos / neg))

        # --- session VWAP (UTC day anchored) with volume-weighted std
        day = open_time // DAY_MS
        if day != self.vwap_day:
            self.vwap_day = day
            self.vwap_pv = self.vwap_v = self.vwap_p2v = 0.0
        self.vwap_pv += tp * v
        self.vwap_p2v += tp * tp * v
        self.vwap_v += v
        vwap = self.vwap_pv / self.vwap_v if self.vwap_v > 0 else tp
        vwap_sd = math.sqrt(max(0.0, self.vwap_p2v / self.vwap_v - vwap * vwap)) if self.vwap_v > 0 else 0.0

        # --- real taker delta (kline taker-buy volume) and CVD
        delta = 2.0 * tbv - v
        self.cvd += delta

        # --- volume stats (z-score vs the *previous* 20 bars)
        vol_sma = self.vol.mean() if self.vol.full else NAN
        vsd = self.vol.std() if self.vol.full else NAN
        vol_z = (v - vol_sma) / vsd if (math.isfinite(vsd) and vsd > 0) else NAN
        self.vol.push(v)

        # --- returns / realized vol / efficiency ratio / ROC
        ret = math.log(c / pc) if (math.isfinite(pc) and pc > 0 and c > 0) else NAN
        if math.isfinite(ret):
            self.rets.push(ret)
        rv20 = self.rets.std() if self.rets.full else NAN
        if math.isfinite(pc):
            self.absdiff.append(abs(c - pc))
        self.closes.append(c)
        er10 = roc10 = NAN
        if len(self.closes) == 11:
            c10 = self.closes[0]
            s = sum(self.absdiff)
            er10 = abs(c - c10) / s if s > 0 else 0.0
            roc10 = (c / c10 - 1.0) * 100.0 if c10 > 0 else NAN

        atr_pct = atr / c * 100.0 if (math.isfinite(atr) and c > 0) else NAN

        self.prev_close, self.prev_high, self.prev_low, self.prev_tp = c, h, l, tp
        return (
            e[9], e[20], e[50], e[100], e[200],
            rsi, macd, macd_signal, macd_hist,
            tr, atr, atr_pct, adx, pdi, mdi,
            bb_mid, bb_up, bb_lo, bbw, kc_up, kc_lo, squeeze,
            stoch_k, stoch_d, self.obv, mfi,
            vwap, vwap_sd,
            delta, self.cvd, vol_sma, vol_z,
            ret, rv20, er10, roc10, zscore,
        )


# ---------------------------------------------------------------------------
# Vectorised helpers operating on BarView arrays (used on demand)
# ---------------------------------------------------------------------------



def anchored_vwap(h: np.ndarray, l: np.ndarray, c: np.ndarray, v: np.ndarray, anchor: int) -> float:
    """Anchored VWAP from relative index ``anchor`` to the last bar (inclusive)."""
    if anchor < 0 or anchor >= c.size:
        return NAN
    tp = (h[anchor:] + l[anchor:] + c[anchor:]) / 3.0
    vv = v[anchor:]
    s = vv.sum()
    return float((tp * vv).sum() / s) if s > 0 else float(tp[-1])


def rsi_divergence(price_ext: list[tuple[int, float]], rsi: np.ndarray, kind: str) -> float:
    """Regular divergence strength between the last two swing extremes.

    ``price_ext`` is a list of (relative_index, price) for the last swings of one kind.
    kind='H' -> bearish divergence (HH in price, LH in RSI); kind='L' -> bullish.
    Returns 0 if none, else a positive magnitude (RSI points difference / 10, capped 1.5).
    """
    if len(price_ext) < 2:
        return 0.0
    (i1, p1), (i2, p2) = price_ext[-2], price_ext[-1]
    if not (0 <= i1 < rsi.size and 0 <= i2 < rsi.size):
        return 0.0
    r1, r2 = rsi[i1], rsi[i2]
    if not (math.isfinite(r1) and math.isfinite(r2)):
        return 0.0
    if kind == "H" and p2 > p1 and r2 < r1:
        return min(1.5, (r1 - r2) / 10.0)
    if kind == "L" and p2 < p1 and r2 > r1:
        return min(1.5, (r2 - r1) / 10.0)
    return 0.0


def percentile_of_last(x: np.ndarray, window: int = 200) -> float:
    w = x[-window:]
    w = w[np.isfinite(w)]
    if w.size < 20:
        return 50.0
    last = w[-1]
    return float(100.0 * (np.count_nonzero(w < last) + 0.5 * np.count_nonzero(w == last)) / w.size)


# ==================================================================================================
# qse.models
# Core domain models shared by every layer of the engine.
# ==================================================================================================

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


# ==================================================================================================
# qse.data.bars
# Bar storage: contiguous numpy ring buffers with attached incremental indicators.
# ==================================================================================================

BASE_FIELDS: tuple[str, ...] = (
    "open_time", "open", "high", "low", "close", "volume",
    "quote_volume", "trades", "taker_buy_volume", "taker_buy_quote",
)
ALL_FIELDS: tuple[str, ...] = BASE_FIELDS + OUTPUTS
_FIDX = {name: i for i, name in enumerate(ALL_FIELDS)}
_N_BASE = len(BASE_FIELDS)


class AppendResult:
    OK = "ok"
    DUPLICATE = "duplicate"
    GAP = "gap"
    INVALID = "invalid"
    OUT_OF_ORDER = "out_of_order"


@dataclass(slots=True)
class BarView:
    """Zero-copy view over the last N closed bars of a series (plus aligned indicators)."""

    tf: Timeframe
    base: int  # absolute index of element 0
    data: np.ndarray  # shape (len(ALL_FIELDS), n)

    def __len__(self) -> int:
        return self.data.shape[1]

    def col(self, name: str) -> np.ndarray:
        return self.data[_FIDX[name]]

    @property
    def t(self) -> np.ndarray:
        return self.data[0]

    @property
    def o(self) -> np.ndarray:
        return self.data[1]

    @property
    def h(self) -> np.ndarray:
        return self.data[2]

    @property
    def l(self) -> np.ndarray:  # noqa: E743
        return self.data[3]

    @property
    def c(self) -> np.ndarray:
        return self.data[4]

    @property
    def v(self) -> np.ndarray:
        return self.data[5]

    @property
    def qv(self) -> np.ndarray:
        return self.data[6]

    @property
    def tb(self) -> np.ndarray:
        return self.data[8]

    @property
    def atr(self) -> np.ndarray:
        return self.data[_FIDX["atr"]]

    @property
    def close_time_last(self) -> int:
        return int(self.data[0, -1]) + self.tf.ms - 1 if len(self) else 0

    def last(self, name: str) -> float:
        if len(self) == 0:
            return float("nan")
        return float(self.data[_FIDX[name], -1])

    def rel(self, abs_idx: int) -> int:
        return abs_idx - self.base

    def abs(self, rel_idx: int) -> int:
        return self.base + (rel_idx if rel_idx >= 0 else len(self) + rel_idx)

    def tail(self, n: int) -> "BarView":
        n = min(n, len(self))
        return BarView(self.tf, self.base + len(self) - n, self.data[:, len(self) - n :])

    def until_time(self, ts_close: int) -> "BarView":
        """Bars whose close time <= ts_close (used for lookahead-free HTF access)."""
        if len(self) == 0:
            return self
        last_open = ts_close - self.tf.ms + 1
        k = int(np.searchsorted(self.t, last_open, side="right"))
        return BarView(self.tf, self.base, self.data[:, :k])

    def atr_last(self) -> float:
        a = self.last("atr")
        if math.isfinite(a) and a > 0:
            return a
        if len(self) >= 2:
            return float(np.mean(self.h[-14:] - self.l[-14:]))
        return float("nan")


class BarSeries:
    def __init__(self, symbol: str, tf: Timeframe, capacity: int = 1000) -> None:
        self.symbol = symbol
        self.tf = tf
        self.capacity = max(50, capacity)
        self._buf = np.full((len(ALL_FIELDS), 2 * self.capacity), np.nan, dtype=np.float64)
        self._start = 0
        self._end = 0
        self.total = 0  # absolute index of the next bar to be appended
        self.ind = IndicatorEngine()
        self.forming: Bar | None = None
        self.last_update_ms = 0

    def __len__(self) -> int:
        return self._end - self._start

    @property
    def last_open_time(self) -> int:
        return int(self._buf[0, self._end - 1]) if len(self) else -1

    @property
    def last_close(self) -> float:
        return float(self._buf[4, self._end - 1]) if len(self) else float("nan")

    def append(self, bar: Bar) -> str:
        if not bar.is_valid():
            return AppendResult.INVALID
        if len(self):
            last = self.last_open_time
            if bar.open_time == last:
                return AppendResult.DUPLICATE
            if bar.open_time < last:
                return AppendResult.OUT_OF_ORDER
            if bar.open_time != last + self.tf.ms:
                return AppendResult.GAP
        if self._end == self._buf.shape[1]:
            keep = self.capacity - 1
            self._buf[:, :keep] = self._buf[:, self._end - keep : self._end]
            self._buf[:, keep:] = np.nan
            self._start = 0
            self._end = keep
        elif len(self) >= self.capacity:
            self._start += 1
        col = self._end
        b = self._buf
        b[0, col] = bar.open_time
        b[1, col] = bar.open
        b[2, col] = bar.high
        b[3, col] = bar.low
        b[4, col] = bar.close
        b[5, col] = bar.volume
        b[6, col] = bar.quote_volume
        b[7, col] = bar.trades
        b[8, col] = bar.taker_buy_volume
        b[9, col] = bar.taker_buy_quote
        outs = self.ind.update(bar.open_time, bar.open, bar.high, bar.low, bar.close, bar.volume, bar.taker_buy_volume)
        b[_N_BASE:, col] = outs
        self._end += 1
        self.total += 1
        return AppendResult.OK

    def view(self, n: int | None = None) -> BarView:
        k = len(self) if n is None else min(n, len(self))
        start = self._end - k
        base = self.total - k
        return BarView(self.tf, base, self._buf[:, start : self._end])

    def reset(self) -> None:
        self._buf[:] = np.nan
        self._start = self._end = 0
        self.ind = IndicatorEngine()
        self.forming = None
        # keep ``total`` monotonic so absolute indices are never reused

    def bar_at(self, rel: int) -> Bar:
        v = self.view()
        i = rel if rel >= 0 else len(v) + rel
        d = v.data[:, i]
        return Bar(
            open_time=int(d[0]), open=d[1], high=d[2], low=d[3], close=d[4], volume=d[5],
            close_time=int(d[0]) + self.tf.ms - 1, quote_volume=d[6], trades=int(d[7]),
            taker_buy_volume=d[8], taker_buy_quote=d[9], closed=True,
        )


def bars_from_array(arr: np.ndarray, tf: Timeframe) -> list[Bar]:
    """Build Bars from an (n, 10) array in BASE_FIELDS order."""
    out = []
    ms = tf.ms
    for r in arr:
        out.append(Bar(int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5]),
                       int(r[0]) + ms - 1, float(r[6]), int(r[7]), float(r[8]), float(r[9]), True))
    return out


# ==================================================================================================
# qse.analysis.swings
# Swing high / swing low detection (fractal pivots + ATR significance zig-zag).
# ==================================================================================================

@dataclass(slots=True)
class Swing:
    idx: int  # absolute bar index of the pivot
    price: float
    kind: str  # 'H' or 'L'
    confirmed_at: int  # absolute index of the bar at which the pivot became known
    t: int  # open time (ms)
    prominence_atr: float
    volume: float = 0.0
    label: str = ""  # HH / LH / HL / LL / '' (first)
    swept: bool = False
    swept_idx: int = -1

    @property
    def is_high(self) -> bool:
        return self.kind == "H"


def _pivots(h: np.ndarray, l: np.ndarray, length: int) -> tuple[np.ndarray, np.ndarray]:
    """Return relative indices of pivot highs and pivot lows (confirmed only)."""
    n = h.size
    w = 2 * length + 1
    if n < w:
        return np.empty(0, dtype=np.int64), np.empty(0, dtype=np.int64)
    hw = sliding_window_view(h, w)  # rows correspond to centers length .. n-length-1
    lw = sliding_window_view(l, w)
    center_h = hw[:, length]
    center_l = lw[:, length]
    left_max = hw[:, :length].max(axis=1)
    right_max = hw[:, length + 1 :].max(axis=1)
    left_min = lw[:, :length].min(axis=1)
    right_min = lw[:, length + 1 :].min(axis=1)
    is_ph = (center_h > left_max) & (center_h >= right_max)
    is_pl = (center_l < left_min) & (center_l <= right_min)
    offs = np.arange(length, n - length)
    return offs[is_ph], offs[is_pl]


def find_swings(view: BarView, length: int, min_prominence_atr: float = 0.0, alternate: bool = True) -> list[Swing]:
    """Detect swings on a BarView.

    With ``alternate=True`` the result strictly alternates H/L (zig-zag): consecutive
    pivots of the same kind keep the more extreme one, and opposite pivots closer than
    ``min_prominence_atr`` x ATR to the previous kept swing are ignored as noise.
    """
    n = len(view)
    if n < 2 * length + 2:
        return []
    h, l, t, v = view.h, view.l, view.t, view.v
    atr = view.atr
    ph, pl = _pivots(h, l, length)
    if ph.size == 0 and pl.size == 0:
        return []
    kinds = np.concatenate([np.zeros(ph.size, dtype=np.int8), np.ones(pl.size, dtype=np.int8)])
    idxs = np.concatenate([ph, pl])
    order = np.lexsort((kinds, idxs))
    fallback_atr = float(np.nanmean(h[-50:] - l[-50:])) if n else 0.0
    base = view.base
    raw: list[Swing] = []
    for k in order:
        i = int(idxs[k])
        kind = "H" if kinds[k] == 0 else "L"
        a = atr[i]
        if not (math.isfinite(a) and a > 0):
            a = fallback_atr
        lo = max(0, i - length)
        hi = min(n, i + length + 1)
        if kind == "H":
            price = float(h[i])
            prom = (price - float(l[lo:hi].min())) / a if a > 0 else 0.0
        else:
            price = float(l[i])
            prom = (float(h[lo:hi].max()) - price) / a if a > 0 else 0.0
        raw.append(Swing(base + i, price, kind, base + i + length, int(t[i]), prom, float(v[i])))
    if not alternate:
        return raw
    kept: list[Swing] = []
    for s in raw:
        if not kept:
            kept.append(s)
            continue
        last = kept[-1]
        if s.kind == last.kind:
            if (s.kind == "H" and s.price >= last.price) or (s.kind == "L" and s.price <= last.price):
                kept[-1] = s
            continue
        a = atr[s.idx - base]
        if not (math.isfinite(a) and a > 0):
            a = fallback_atr
        if abs(s.price - last.price) >= min_prominence_atr * a:
            kept.append(s)
    _label(kept)
    return kept


def _label(swings: list[Swing]) -> None:
    last_h: Swing | None = None
    last_l: Swing | None = None
    for s in swings:
        if s.kind == "H":
            s.label = "" if last_h is None else ("HH" if s.price > last_h.price else "LH")
            last_h = s
        else:
            s.label = "" if last_l is None else ("HL" if s.price > last_l.price else "LL")
            last_l = s


def mark_swept(swings: list[Swing], view: BarView) -> None:
    """Mark swings whose price was traded through by a *later* bar (wick or close)."""
    h, l = view.h, view.l
    base = view.base
    n = len(view)
    for s in swings:
        start = s.idx - base + 1
        if start >= n or start < 0:
            continue
        if s.kind == "H":
            hit = np.nonzero(h[start:] > s.price)[0]
        else:
            hit = np.nonzero(l[start:] < s.price)[0]
        if hit.size:
            s.swept = True
            s.swept_idx = base + start + int(hit[0])


def last_of(swings: list[Swing], kind: str, before_abs: int | None = None) -> Swing | None:
    for s in reversed(swings):
        if s.kind == kind and (before_abs is None or s.confirmed_at <= before_abs):
            return s
    return None


# ==================================================================================================
# qse.analysis.harmonics
# Harmonic pattern engine: XABCD (Gartley, Bat, Alternate Bat, Butterfly, Crab, Deep Crab) and AB=CD.
# ==================================================================================================

# name: (B as XA retracement range, C as AB retracement range, D as XA ratio (PRZ core), D tolerance (XA units),
#        BC projection range (|CD| / |BC|))
TEMPLATES: dict[str, tuple[tuple[float, float], tuple[float, float], float, float, tuple[float, float]]] = {
    "gartley": ((0.58, 0.66), (0.382, 0.886), 0.786, 0.035, (1.13, 1.618)),
    "bat": ((0.382, 0.50), (0.382, 0.886), 0.886, 0.035, (1.618, 2.618)),
    "alt_bat": ((0.30, 0.382), (0.382, 0.886), 1.13, 0.045, (2.0, 3.618)),
    "butterfly": ((0.75, 0.82), (0.382, 0.886), 1.27, 0.05, (1.618, 2.618)),
    "crab": ((0.382, 0.618), (0.382, 0.886), 1.618, 0.06, (2.24, 3.618)),
    "deep_crab": ((0.85, 0.92), (0.382, 0.886), 1.618, 0.06, (2.0, 3.618)),
}
ABCD_C = (0.382, 0.886)  # C as AB retracement
ABCD_TOL = 0.10  # |CD| / |AB| within 1 +- 0.10
ABCD_BC = (1.13, 2.618)

HARMONIC_NAMES = tuple(TEMPLATES) + ("abcd",)


@dataclass(slots=True)
class HarmonicPattern:
    name: str  # gartley | bat | alt_bat | butterfly | crab | deep_crab | abcd
    direction: int  # +1 bullish (buy at D), -1 bearish (sell at D)
    tf: str
    points: dict[str, float]  # X (absent for abcd), A, B, C, D prices
    idx: dict[str, int]  # absolute bar indices of the points (D = the extreme bar)
    prz_low: float
    prz_high: float
    invalidation: float  # a close beyond this voids the pattern
    targets: list[tuple[float, str]]  # (price, label): 0.382 AD, 0.618 AD, C
    ratios: dict[str, float]
    quality: float  # 0..1, closeness of the ratios to the template
    confirm_idx: int  # absolute index of the bar that confirmed the reversal
    notes: list[str] = field(default_factory=list)

    @property
    def d(self) -> float:
        return self.points["D"]

    def bars_since_confirm(self, now_idx: int) -> int:
        return now_idx - self.confirm_idx


def _closeness(v: float, lo: float, hi: float) -> float:
    """1 in the middle of [lo, hi], 0.5 at the edges, falls to 0 one range-width outside."""
    mid, half = (lo + hi) / 2, max((hi - lo) / 2, 1e-9)
    return max(0.0, 1.0 - 0.5 * abs(v - mid) / half)


class HarmonicEngine:
    def __init__(self, swing_length: int = 3, min_prominence_atr: float = 1.5, min_xa_atr: float = 4.0,
                 min_leg_atr: float = 1.0, max_span_bars: int = 180, confirm_atr: float = 0.35,
                 max_confirm_wait: int = 6, fresh_bars: int = 3, overshoot: float = 0.05) -> None:
        self.swing_length = swing_length
        self.min_prominence_atr = min_prominence_atr
        self.min_xa_atr = min_xa_atr
        self.min_leg_atr = min_leg_atr
        self.max_span_bars = max_span_bars
        self.confirm_atr = confirm_atr
        self.max_confirm_wait = max_confirm_wait
        self.fresh_bars = fresh_bars
        self.overshoot = overshoot  # how far (XA units) D may pierce the PRZ before the pattern is void

    def analyze(self, view: BarView, tf: str = "5m", swings: list[Swing] | None = None) -> list[HarmonicPattern]:
        n = len(view)
        if n < 60:
            return []
        a = view.atr_last()
        if not (math.isfinite(a) and a > 0):
            return []
        sw = swings if swings is not None else find_swings(view, self.swing_length, self.min_prominence_atr)
        if len(sw) < 3:
            return []
        out: list[HarmonicPattern] = []
        for d in (1, -1):
            out.extend(self._scan(view, sw, d, a, tf))
        return out

    # ------------------------------------------------------------------ core
    def _scan(self, view: BarView, sw: list[Swing], d: int, a: float, tf: str) -> list[HarmonicPattern]:
        """Bullish (d=+1): C is a swing high, D the lowest low after C. Bearish mirrored."""
        n, base = len(view), view.base
        now = base + n - 1
        h, l, c = view.h, view.l, view.c
        c_kind = "H" if d > 0 else "L"
        out: list[HarmonicPattern] = []
        cands = [k for k in range(len(sw) - 1, max(-1, len(sw) - 4), -1) if sw[k].kind == c_kind][:2]
        for k in cands:
            C = sw[k]
            if C.confirmed_at > now:
                continue
            j0 = C.idx - base + 1
            if j0 >= n - 1 or j0 < 1:
                continue
            # C must still be the leg's extreme: no trade beyond C since (else the leg is not C -> D)
            if (d > 0 and h[j0:].max() > C.price) or (d < 0 and l[j0:].min() < C.price):
                continue
            seg = l[j0:] if d > 0 else h[j0:]
            dj = int(np.argmin(seg)) if d > 0 else int(np.argmax(seg))
            dj += j0
            D = float(l[dj] if d > 0 else h[dj])
            # reversal confirmation after D: first close beyond the D bar's opposite extreme, >= confirm_atr from D
            conf = -1
            trig = h[dj] if d > 0 else l[dj]
            for j in range(dj + 1, min(n, dj + 1 + self.max_confirm_wait)):
                if (c[j] - trig) * d > 0 and (c[j] - D) * d >= self.confirm_atr * a:
                    conf = j
                    break
            if conf < 0 or (n - 1 - conf) > self.fresh_bars:
                continue
            if k >= 2:
                A, B = sw[k - 2], sw[k - 1]
                out.extend(self._abcd(A, B, C, D, dj, conf, d, a, tf, base))
            if k >= 3:
                X, A, B = sw[k - 3], sw[k - 2], sw[k - 1]
                if (C.idx - X.idx) + (dj + base - C.idx) <= self.max_span_bars:
                    out.extend(self._xabcd(X, A, B, C, D, dj, conf, d, a, tf, base))
        return out

    def _xabcd(self, X: Swing, A: Swing, B: Swing, C: Swing, D: float, dj: int, conf: int, d: int, a: float, tf: str,
               base: int) -> list[HarmonicPattern]:
        xa = (A.price - X.price) * d
        ab = (A.price - B.price) * d
        bc = (C.price - B.price) * d
        cd = (C.price - D) * d
        if xa < self.min_xa_atr * a or min(ab, bc, cd) < self.min_leg_atr * a:
            return []
        rb, rc = ab / xa, bc / ab
        rd = (A.price - D) * d / xa  # D as XA retracement / extension
        proj = cd / bc
        out = []
        for name, (b_rng, c_rng, d_core, d_tol, p_rng) in TEMPLATES.items():
            if not (b_rng[0] - 0.02 <= rb <= b_rng[1] + 0.02 and c_rng[0] - 0.02 <= rc <= c_rng[1] + 0.02):
                continue
            # D must have reached the PRZ (at least d_core - d_tol) and not pierced it by more than the overshoot
            if not (d_core - d_tol <= rd <= d_core + d_tol + self.overshoot):
                continue
            if not (p_rng[0] - 0.1 <= proj <= p_rng[1] + 0.25):
                continue
            # X must hold for the retracement patterns (D beyond X = a different pattern)
            if d_core < 1.0 and (D - X.price) * d <= 0:
                continue
            core = A.price - d * d_core * xa
            p1, p2 = core - d * d_tol * xa, core + d * d_tol * xa
            prz_low, prz_high = min(p1, p2), max(p1, p2)
            # PRZ confluence: the AB=CD completion if it lies within 1 ATR of the XA level
            abcd_lvl = C.price - d * ab
            if abs(abcd_lvl - core) <= a:
                prz_low, prz_high = min(prz_low, abcd_lvl), max(prz_high, abcd_lvl)
            inval = A.price - d * (d_core + d_tol + self.overshoot) * xa
            if d_core < 1.0:
                inval = X.price if (X.price - inval) * d > 0 else inval
            q = 0.3 * _closeness(rb, *b_rng) + 0.2 * _closeness(rc, *c_rng) + 0.3 * _closeness(rd, d_core - d_tol, d_core + d_tol) \
                + 0.2 * _closeness(proj, *p_rng)
            ad = (A.price - D) * d
            out.append(HarmonicPattern(
                name, d, tf, {"X": X.price, "A": A.price, "B": B.price, "C": C.price, "D": D},
                {"X": X.idx, "A": A.idx, "B": B.idx, "C": C.idx, "D": base + dj}, prz_low, prz_high, float(inval),
                [(D + d * 0.382 * ad, "0.382 AD"), (D + d * 0.618 * ad, "0.618 AD"), (C.price, "point C")],
                {"B_XA": rb, "C_AB": rc, "D_XA": rd, "BC_proj": proj}, float(min(1.0, q)), base + conf,
                [f"B {rb:.3f} XA, C {rc:.3f} AB, D {rd:.3f} XA, BC proj {proj:.2f}"]))
        return out

    def _abcd(self, A: Swing, B: Swing, C: Swing, D: float, dj: int, conf: int, d: int, a: float, tf: str,
              base: int) -> list[HarmonicPattern]:
        ab = (A.price - B.price) * d
        bc = (C.price - B.price) * d
        cd = (C.price - D) * d
        if ab < 2.0 * self.min_leg_atr * a or min(bc, cd) < self.min_leg_atr * a:
            return []
        rc, rcd, proj = bc / ab, cd / ab, cd / bc
        if not (ABCD_C[0] - 0.02 <= rc <= ABCD_C[1] + 0.02):
            return []
        if not (1.0 - ABCD_TOL <= rcd <= 1.0 + ABCD_TOL + self.overshoot):
            return []
        if not (ABCD_BC[0] - 0.1 <= proj <= ABCD_BC[1] + 0.25):
            return []
        # time symmetry: CD leg lasts 0.5 .. 2x the AB leg
        t_ab = max(1, B.idx - A.idx)
        t_cd = max(1, base + dj - C.idx)
        if not (0.5 <= t_cd / t_ab <= 2.0):
            return []
        core = C.price - d * ab
        p1, p2 = core - d * ABCD_TOL * ab, core + d * ABCD_TOL * ab
        inval = C.price - d * (1.0 + ABCD_TOL + self.overshoot) * ab
        q = 0.4 * _closeness(rcd, 1.0 - ABCD_TOL, 1.0 + ABCD_TOL) + 0.3 * _closeness(rc, *ABCD_C) + 0.3 * _closeness(t_cd / t_ab, 0.5, 1.5)
        ad = (A.price - D) * d
        return [HarmonicPattern(
            "abcd", d, tf, {"A": A.price, "B": B.price, "C": C.price, "D": D},
            {"A": A.idx, "B": B.idx, "C": C.idx, "D": base + dj}, min(p1, p2), max(p1, p2), float(inval),
            [(D + d * 0.382 * ad, "0.382 AD"), (D + d * 0.618 * ad, "0.618 AD"), (C.price, "point C")],
            {"C_AB": rc, "CD_AB": rcd, "BC_proj": proj, "time_CD_AB": t_cd / t_ab}, float(min(1.0, q)), base + conf,
            [f"C {rc:.3f} AB, CD {rcd:.2f} AB, BC proj {proj:.2f}, time {t_cd / t_ab:.2f}"])]


# ==================================================================================================
# qse.utils.mathx
# Small numeric helpers used across analysis modules (numpy based, no lookahead).
# ==================================================================================================

def clamp(x: float, lo: float, hi: float) -> float:
    return lo if x < lo else hi if x > hi else x


def safe_div(a: float, b: float, default: float = 0.0) -> float:
    if b == 0 or not math.isfinite(b):
        return default
    r = a / b
    return r if math.isfinite(r) else default


def squash(x: float, scale: float = 1.0) -> float:
    """Map (-inf, inf) -> (-1, 1) smoothly (tanh)."""
    return math.tanh(x / scale) if scale > 0 else 0.0


def sigmoid(x: float) -> float:
    if x >= 0:
        z = math.exp(-x)
        return 1.0 / (1.0 + z)
    z = math.exp(x)
    return z / (1.0 + z)


def pct_rank(values: np.ndarray, x: float) -> float:
    """Percentile rank (0..100) of x within values (ignores NaN)."""
    v = values[np.isfinite(values)]
    if v.size == 0 or not math.isfinite(x):
        return 50.0
    return 100.0 * (np.count_nonzero(v < x) + 0.5 * np.count_nonzero(v == x)) / v.size


def cross_rank(values: Sequence[float]) -> np.ndarray:
    """Cross-sectional percentile rank in [0, 1] (NaN -> 0)."""
    a = np.asarray(values, dtype=float)
    out = np.zeros_like(a)
    ok = np.isfinite(a)
    if ok.sum() == 0:
        return out
    order = a[ok].argsort().argsort().astype(float)
    n = ok.sum()
    out[ok] = (order + 0.5) / n
    return out


def linreg(y: np.ndarray, x: np.ndarray | None = None) -> tuple[float, float, float]:
    """Least squares line: returns (slope, intercept, r2)."""
    y = np.asarray(y, dtype=float)
    n = y.size
    if n < 2:
        return 0.0, float(y[0]) if n else 0.0, 0.0
    if x is None:
        x = np.arange(n, dtype=float)
    x = np.asarray(x, dtype=float)
    xm, ym = x.mean(), y.mean()
    dx, dy = x - xm, y - ym
    sxx = float((dx * dx).sum())
    if sxx == 0:
        return 0.0, ym, 0.0
    slope = float((dx * dy).sum() / sxx)
    intercept = ym - slope * xm
    ss_tot = float((dy * dy).sum())
    resid = y - (slope * x + intercept)
    ss_res = float((resid * resid).sum())
    r2 = 1.0 - ss_res / ss_tot if ss_tot > 0 else 0.0
    return slope, float(intercept), r2


def rolling_corr(a: np.ndarray, b: np.ndarray) -> float:
    n = min(a.size, b.size)
    if n < 10:
        return 0.0
    a = a[-n:]
    b = b[-n:]
    ok = np.isfinite(a) & np.isfinite(b)
    if ok.sum() < 10:
        return 0.0
    a, b = a[ok], b[ok]
    sa, sb = a.std(), b.std()
    if sa == 0 or sb == 0:
        return 0.0
    return float(((a - a.mean()) * (b - b.mean())).mean() / (sa * sb))


def zscore_last(x: np.ndarray, window: int) -> float:
    if x.size < max(5, window // 2):
        return 0.0
    w = x[-window - 1 : -1] if x.size > window else x[:-1]
    if w.size < 3:
        return 0.0
    sd = w.std()
    if sd == 0 or not math.isfinite(sd):
        return 0.0
    return float((x[-1] - w.mean()) / sd)


def round_step(value: float, step: float) -> float:
    if step <= 0:
        return value
    return round(round(value / step) * step, 12)


def nice_step(raw: float) -> float:
    """Round a raw bin width to a 'nice' number (1, 2, 2.5, 5 x 10^k)."""
    if raw <= 0 or not math.isfinite(raw):
        return 1.0
    exp = math.floor(math.log10(raw))
    base = raw / 10 ** exp
    for nice in (1.0, 2.0, 2.5, 5.0, 10.0):
        if base <= nice:
            return nice * 10 ** exp
    return 10.0 ** (exp + 1)


def psych_step(price: float) -> float:
    """Major psychological level spacing for a price (e.g. 61234 -> 1000, 0.4523 -> 0.01)."""
    if price <= 0:
        return 1.0
    return 10.0 ** (math.floor(math.log10(price)) - 1)


# ==================================================================================================
# qse.analysis.liquidity
# Liquidity Engine.
# ==================================================================================================

POOL_BASE_STRENGTH = {
    "swing_int": 0.30,
    "swing_ext": 0.55,
    "eq": 0.62,
    "pd": 0.78,
    "session": 0.58,
    "day": 0.50,
    "htf_swing": 0.70,
    "range": 0.65,
}


@dataclass(slots=True)
class LiquidityPool:
    price: float
    side: str  # 'BSL' (buy stops above highs) | 'SSL' (sell stops below lows)
    kind: str
    tf: str
    members: int
    idx: int
    strength: float
    swept: bool = False
    swept_idx: int = -1
    run: bool = False  # accepted beyond (broken) rather than swept
    label: str = ""

    @property
    def direction_if_swept(self) -> int:
        return -1 if self.side == "BSL" else 1


@dataclass(slots=True)
class SweepEvent:
    pool: LiquidityPool
    direction: int  # implication: +1 bullish (SSL swept), -1 bearish (BSL swept)
    idx: int
    extreme: float
    depth_atr: float
    reclaimed: bool
    reclaim_idx: int
    wick_ratio: float
    rvol: float
    delta_ratio: float
    quality: float
    failed: bool = False
    bars_since: int = 0


@dataclass(slots=True)
class FVG:
    direction: int
    low: float
    high: float
    idx: int
    size_atr: float
    tf: str = "5m"
    fill: float = 0.0
    state: str = "open"  # open | partial | filled | inverted
    inverted_idx: int = -1
    displacement: bool = False

    @property
    def ce(self) -> float:
        return 0.5 * (self.low + self.high)

    def as_zone(self) -> Zone:
        kind = "fvg_bull" if self.direction > 0 else "fvg_bear"
        if self.state == "inverted":
            kind = "ifvg_bear" if self.direction > 0 else "ifvg_bull"
        return Zone(self.low, self.high, kind, self.tf, 0.0, [kind], self.idx)


@dataclass(slots=True)
class LiquidationCluster:
    price: float
    side: str  # 'long_liq' (below price) | 'short_liq' (above price)
    weight_usd: float
    quality: DataQuality = DataQuality.ESTIMATED


@dataclass(slots=True)
class LiquidityMap:
    pools: list[LiquidityPool]
    sweeps: list[SweepEvent]
    fvgs: list[FVG]
    voids: list[Zone]
    liq_clusters: list[LiquidationCluster]
    pdh: float
    pdl: float
    day_high: float
    day_low: float
    prev_session: tuple[str, float, float] | None
    atr: float
    now_idx: int
    notes: list[str] = field(default_factory=list)

    def unswept(self, side: str, min_strength: float = 0.0) -> list[LiquidityPool]:
        return [p for p in self.pools if p.side == side and not p.swept and p.strength >= min_strength]

    def nearest_pool(self, side: str, price: float, min_strength: float = 0.0) -> LiquidityPool | None:
        cands = [p for p in self.unswept(side, min_strength) if (p.price > price if side == "BSL" else p.price < price)]
        if not cands:
            return None
        return min(cands, key=lambda p: abs(p.price - price))

    def magnets(self, direction: int, price: float, k: int = 3) -> list[tuple[LiquidityPool, float]]:
        side = "BSL" if direction > 0 else "SSL"
        out = []
        a = self.atr if self.atr > 0 else 1e-9
        for p in self.unswept(side):
            d = (p.price - price) * direction
            if d <= 0:
                continue
            out.append((p, p.strength / (1.0 + d / (3.0 * a))))
        out.sort(key=lambda x: -x[1])
        return out[:k]

    def recent_sweep(self, direction: int, within: int = 4, min_quality: float = 0.0) -> SweepEvent | None:
        best = None
        for s in self.sweeps:
            if s.direction == direction and s.bars_since <= within and s.quality >= min_quality and s.reclaimed and not s.failed:
                if best is None or s.quality * s.pool.strength > best.quality * best.pool.strength:
                    best = s
        return best

    def open_fvgs(self, direction: int, max_fill: float = 0.85) -> list[FVG]:
        return [f for f in self.fvgs if f.direction == direction and f.state in ("open", "partial") and f.fill <= max_fill]

    def inverse_fvgs(self, acts_as: int) -> list[FVG]:
        """Inverted FVGs acting as support (acts_as=+1) or resistance (-1)."""
        return [f for f in self.fvgs if f.state == "inverted" and -f.direction == acts_as]


class LiquidityEngine:
    def __init__(self, cfg: AnalysisConfig) -> None:
        self.cfg = cfg

    def analyze(self, view: BarView, ext_swings: list[Swing], int_swings: list[Swing],
                day_view: BarView | None = None, htf_swings: list[tuple[str, Swing]] | None = None,
                derivatives: list[DerivativesSnapshot] | None = None, mmr: float = 0.004) -> LiquidityMap:
        n = len(view)
        a = view.atr_last()
        base = view.base
        now_idx = base + n - 1
        pools: list[LiquidityPool] = []
        h, l, c = view.h, view.l, view.c
        # suffix extremes for O(1) "was it traded through after idx" queries
        suf_max = np.maximum.accumulate(h[::-1])[::-1]
        suf_min = np.minimum.accumulate(l[::-1])[::-1]
        suf_cmax = np.maximum.accumulate(c[::-1])[::-1]
        suf_cmin = np.minimum.accumulate(c[::-1])[::-1]

        def status(price: float, side: str, from_rel: int) -> tuple[bool, int, bool]:
            if from_rel >= n:
                return False, -1, False
            from_rel = max(0, from_rel)
            if side == "BSL":
                if suf_max[from_rel] <= price:
                    return False, -1, False
                k = int(np.argmax(h[from_rel:] > price)) + from_rel
                run = bool(suf_cmax[from_rel] > price + 0.1 * a)
                return True, base + k, run
            if suf_min[from_rel] >= price:
                return False, -1, False
            k = int(np.argmax(l[from_rel:] < price)) + from_rel
            run = bool(suf_cmin[from_rel] < price - 0.1 * a)
            return True, base + k, run

        def add(price: float, side: str, kind: str, tf: str, members: int, idx: int, label: str,
                check_from_rel: int | None = None) -> None:
            if not math.isfinite(price):
                return
            strength = POOL_BASE_STRENGTH.get(kind, 0.4)
            if kind == "eq":
                strength = min(0.88, strength + 0.08 * (members - 2))
            age = max(0, now_idx - idx)
            strength *= 0.75 + 0.25 * math.exp(-age / 200.0)
            frm = (idx - base + 1) if check_from_rel is None else check_from_rel
            swept, sidx, run = status(price, side, frm)
            pools.append(LiquidityPool(price, side, kind, tf, members, idx, strength, swept, sidx, run, label))

        # --- swing pools
        recent_cut = now_idx - self.cfg.fvg_lookback_bars
        for s in ext_swings:
            if s.idx < recent_cut:
                continue
            add(s.price, "BSL" if s.kind == "H" else "SSL", "swing_ext", view.tf.value, 1, s.idx, f"{view.tf.value} swing {'high' if s.kind == 'H' else 'low'}")
        ext_ids = {s.idx for s in ext_swings}
        for s in int_swings:
            if s.idx < recent_cut or s.idx in ext_ids:
                continue
            add(s.price, "BSL" if s.kind == "H" else "SSL", "swing_int", view.tf.value, 1, s.idx, f"{view.tf.value} internal {'high' if s.kind == 'H' else 'low'}")

        # --- equal highs / lows (clusters of swing extremes within tolerance)
        tol = self.cfg.eq_tolerance_atr * a if a > 0 else 0.0
        all_sw = [s for s in (ext_swings + [x for x in int_swings if x.idx not in ext_ids]) if s.idx >= recent_cut]
        for kind, side in (("H", "BSL"), ("L", "SSL")):
            pts = sorted((s for s in all_sw if s.kind == kind), key=lambda s: s.price)
            i = 0
            while i < len(pts):
                j = i + 1
                while j < len(pts) and pts[j].price - pts[i].price <= tol:
                    j += 1
                grp = pts[i:j]
                if len(grp) >= 2:
                    idxs = sorted(g.idx for g in grp)
                    if idxs[-1] - idxs[0] >= 3:
                        price = max(g.price for g in grp) if kind == "H" else min(g.price for g in grp)
                        add(price, side, "eq", view.tf.value, len(grp), idxs[-1], f"equal {'highs' if kind == 'H' else 'lows'} x{len(grp)}")
                i = j

        # --- previous day / current day extremes (from 1h bars when available)
        pdh = pdl = dh = dl = float("nan")
        now_t = int(view.t[-1]) if n else 0
        today = now_t - now_t % DAY_MS
        src = day_view if day_view is not None and len(day_view) else view
        st, sh, sl = src.t, src.h, src.l
        mask_prev = (st >= today - DAY_MS) & (st < today)
        if mask_prev.any():
            pdh, pdl = float(sh[mask_prev].max()), float(sl[mask_prev].min())
            t0 = int(np.searchsorted(view.t, today))
            add(pdh, "BSL", "pd", "1d", 1, base + max(0, t0 - 1), "previous day high", check_from_rel=t0)
            add(pdl, "SSL", "pd", "1d", 1, base + max(0, t0 - 1), "previous day low", check_from_rel=t0)
        t0 = int(np.searchsorted(view.t, today))
        if t0 < n:
            dh, dl = float(h[t0:].max()), float(l[t0:].min())

        # --- previous completed session extremes (5m bars)
        prev_sess = None
        sess = last_completed_session(now_t + view.tf.ms)
        if sess is not None:
            name, s0, s1 = sess
            m = (view.t >= s0) & (view.t < s1)
            if m.sum() >= 6:
                shi, slo = float(h[m].max()), float(l[m].min())
                prev_sess = (name, shi, slo)
                end_rel = int(np.searchsorted(view.t, s1))
                add(shi, "BSL", "session", view.tf.value, 1, base + max(0, end_rel - 1), f"{name} session high", check_from_rel=end_rel)
                add(slo, "SSL", "session", view.tf.value, 1, base + max(0, end_rel - 1), f"{name} session low", check_from_rel=end_rel)

        # --- HTF swing pools (15m / 1h / 4h)
        if htf_swings:
            t_first = float(view.t[0]) if n else 0.0
            for tf_name, s in htf_swings:
                if s.t < t_first:
                    # formed before our 5m window: status from the whole window
                    add(s.price, "BSL" if s.kind == "H" else "SSL", "htf_swing", tf_name, 1, base, f"{tf_name} swing {'high' if s.kind == 'H' else 'low'}", check_from_rel=0)
                else:
                    rel = int(np.searchsorted(view.t, s.t))
                    add(s.price, "BSL" if s.kind == "H" else "SSL", "htf_swing", tf_name, 1, base + rel, f"{tf_name} swing {'high' if s.kind == 'H' else 'low'}")

        pools = self._dedupe_pools(pools, tol)
        sweeps = self._sweeps(view, pools, a)
        fvgs = self._fvgs(view, a)
        voids = self._voids(fvgs, a)
        clusters = self._liq_clusters(view, derivatives, mmr) if derivatives else []
        return LiquidityMap(pools, sweeps, fvgs, voids, clusters, pdh, pdl, dh, dl, prev_sess, a, now_idx)

    @staticmethod
    def _dedupe_pools(pools: list[LiquidityPool], tol: float) -> list[LiquidityPool]:
        """Merge pools at (nearly) the same price; keep the strongest description."""
        out: list[LiquidityPool] = []
        for side in ("BSL", "SSL"):
            ps = sorted((p for p in pools if p.side == side), key=lambda p: p.price)
            i = 0
            while i < len(ps):
                j = i + 1
                while j < len(ps) and ps[j].price - ps[i].price <= max(tol * 0.5, 1e-12):
                    j += 1
                grp = ps[i:j]
                best = max(grp, key=lambda p: p.strength)
                if len(grp) > 1:
                    best.strength = min(0.95, best.strength + 0.05 * (len(grp) - 1))
                    best.members = max(best.members, sum(p.members for p in grp))
                    best.swept = all(p.swept for p in grp) if grp else best.swept
                out.append(best)
                i = j
        return out

    def _sweeps(self, view: BarView, pools: list[LiquidityPool], a: float) -> list[SweepEvent]:
        cfg = self.cfg
        n = len(view)
        if n < 5 or not (a > 0):
            return []
        base = view.base
        o, h, l, c, v, tb = view.o, view.h, view.l, view.c, view.v, view.tb
        vs = view.col("vol_sma20")
        out: list[SweepEvent] = []
        look = cfg.sweep_lookback_bars + 2
        for p in pools:
            if not p.swept or p.swept_idx < 0:
                continue
            j = p.swept_idx - base
            if j < n - look or j < 0:
                continue
            if p.side == "BSL":
                extreme = float(h[j : min(n, j + 3)].max())
                depth = (extreme - p.price) / a
                reclaim_rel = -1
                for k in range(j, min(n, j + 3)):
                    if c[k] < p.price:
                        reclaim_rel = k
                        break
                rng = max(h[j] - l[j], 1e-12)
                wick = (h[j] - max(o[j], c[j])) / rng
                direction = -1
            else:
                extreme = float(l[j : min(n, j + 3)].min())
                depth = (p.price - extreme) / a
                reclaim_rel = -1
                for k in range(j, min(n, j + 3)):
                    if c[k] > p.price:
                        reclaim_rel = k
                        break
                rng = max(h[j] - l[j], 1e-12)
                wick = (min(o[j], c[j]) - l[j]) / rng
                direction = 1
            if depth > cfg.sweep_max_depth_atr:
                continue
            reclaimed = reclaim_rel >= 0
            rvol = v[j] / vs[j] if math.isfinite(vs[j]) and vs[j] > 0 else 1.0
            dr = (2 * tb[j] - v[j]) / v[j] if v[j] > 0 else 0.0
            # failed sweep: after reclaim, price closes beyond the sweep extreme
            failed = False
            if reclaimed and reclaim_rel + 1 < n:
                later = c[reclaim_rel + 1 :]
                failed = bool((later > extreme).any()) if direction < 0 else bool((later < extreme).any())
            depth_score = 1.0 - abs(clamp(depth, 0.0, 1.6) - 0.45) / 1.15
            post_delta = 0.0
            if reclaim_rel >= 0:
                seg = slice(reclaim_rel, n)
                vv = v[seg].sum()
                post_delta = ((2 * tb[seg] - v[seg]).sum() / vv) if vv > 0 else 0.0
            q = (
                0.30 * clamp(depth_score, 0.0, 1.0)
                + 0.20 * clamp(wick / 0.6, 0.0, 1.0)
                + 0.15 * clamp((rvol - 0.8) / 1.5, 0.0, 1.0)
                + 0.20 * clamp(post_delta * direction / 0.25 + 0.4, 0.0, 1.0)
                + 0.15 * (1.0 if reclaim_rel == j else (0.6 if reclaimed else 0.0))
            )
            out.append(SweepEvent(p, direction, base + j, extreme, depth, reclaimed,
                                  base + reclaim_rel if reclaimed else -1, wick, rvol, dr, q, failed,
                                  bars_since=n - 1 - j))
        out.sort(key=lambda s: s.idx)
        return out

    def _fvgs(self, view: BarView, a: float) -> list[FVG]:
        cfg = self.cfg
        n = len(view)
        if n < 5 or not (a > 0):
            return []
        base = view.base
        start = max(2, n - cfg.fvg_lookback_bars)
        h, l, c, o = view.h, view.l, view.c, view.o
        i = np.arange(start, n)
        bull = l[i] > h[i - 2]
        bear = h[i] < l[i - 2]
        out: list[FVG] = []
        suf_min = np.minimum.accumulate(l[::-1])[::-1]
        suf_max = np.maximum.accumulate(h[::-1])[::-1]
        for k in i[bull]:
            lo, hi = float(h[k - 2]), float(l[k])
            size = (hi - lo) / a
            if size < cfg.fvg_min_atr:
                continue
            f = FVG(1, lo, hi, base + k - 1, size, view.tf.value)
            f.displacement = abs(c[k - 1] - o[k - 1]) >= 0.9 * a
            if k + 1 < n:
                mn = float(suf_min[k + 1])
                f.fill = clamp((hi - mn) / (hi - lo), 0.0, 1.0)
                inv = np.nonzero(c[k + 1 :] < lo)[0]
                if inv.size:
                    f.state = "inverted"
                    f.inverted_idx = base + k + 1 + int(inv[0])
                elif f.fill >= 1.0:
                    f.state = "filled"
                elif f.fill > 0:
                    f.state = "partial"
            out.append(f)
        for k in i[bear]:
            lo, hi = float(h[k]), float(l[k - 2])
            size = (hi - lo) / a
            if size < cfg.fvg_min_atr:
                continue
            f = FVG(-1, lo, hi, base + k - 1, size, view.tf.value)
            f.displacement = abs(c[k - 1] - o[k - 1]) >= 0.9 * a
            if k + 1 < n:
                mx = float(suf_max[k + 1])
                f.fill = clamp((mx - lo) / (hi - lo), 0.0, 1.0)
                inv = np.nonzero(c[k + 1 :] > hi)[0]
                if inv.size:
                    f.state = "inverted"
                    f.inverted_idx = base + k + 1 + int(inv[0])
                elif f.fill >= 1.0:
                    f.state = "filled"
                elif f.fill > 0:
                    f.state = "partial"
            out.append(f)
        out.sort(key=lambda f: f.idx)
        return out

    @staticmethod
    def _voids(fvgs: list[FVG], a: float) -> list[Zone]:
        out: list[Zone] = []
        for d in (1, -1):
            seq = [f for f in fvgs if f.direction == d and f.state in ("open", "partial")]
            i = 0
            while i < len(seq):
                j = i + 1
                while j < len(seq) and seq[j].idx - seq[j - 1].idx <= 3:
                    j += 1
                grp = seq[i:j]
                lo = min(f.low for f in grp)
                hi = max(f.high for f in grp)
                if len(grp) >= 2 and a > 0 and (hi - lo) >= 1.0 * a:
                    out.append(Zone(lo, hi, "liquidity_void", grp[0].tf, 0.0, ["void"], grp[-1].idx, {"direction": d}))
                i = j
        return out

    def _liq_clusters(self, view: BarView, der: list[DerivativesSnapshot], mmr: float) -> list[LiquidationCluster]:
        """ESTIMATED liquidation levels from OI increases x assumed leverage distribution.

        For each 5m interval where open interest grew, the new notional is split into
        longs/shorts by that interval's taker-buy share, entered at the bar's typical price,
        and projected to liquidation prices for the configured leverage mix. Clusters already
        traded through are dropped; OI decreases shrink all clusters proportionally.
        """
        cfg = self.cfg
        n = len(view)
        if len(der) < 3 or n < 10:
            return []
        a = view.atr_last()
        if not (a > 0):
            return []
        t = view.t
        tp = (view.h + view.l + view.c) / 3.0
        tb, v, h, l = view.tb, view.v, view.h, view.l
        ts = np.fromiter((d.ts for d in der), dtype=np.float64, count=len(der))
        oi = np.fromiter((d.open_interest for d in der), dtype=np.float64, count=len(der))
        ok = np.isfinite(oi) & (oi > 0)
        ts, oi = ts[ok], oi[ok]
        if oi.size < 3:
            return []
        d_oi = np.diff(oi)
        rel = np.searchsorted(t, ts[1:]) - 1
        valid = (rel >= 0) & (rel < n)
        # cumulative shrink factor from OI decreases (positions closed reduce every cluster)
        f = np.where(d_oi < 0, oi[1:] / oi[:-1], 1.0)
        F = np.cumprod(f)
        inc = valid & (d_oi > 0)
        if not inc.any():
            return []
        r = rel[inc]
        entry = tp[r]
        with np.errstate(divide="ignore", invalid="ignore"):
            long_share = np.where(v[r] > 0, tb[r] / v[r], 0.5)
        notional = d_oi[inc] * entry * (F[-1] / F[inc])
        suf_min = np.minimum.accumulate(l[::-1])[::-1]
        suf_max = np.maximum.accumulate(h[::-1])[::-1]
        nxt = np.minimum(r + 1, n - 1)
        has_after = (r + 1) < n
        after_min = np.where(has_after, suf_min[nxt], np.inf)
        after_max = np.where(has_after, suf_max[nxt], -np.inf)
        step = 0.25 * a
        agg: dict[tuple[int, str], float] = {}
        for lev, w in zip(cfg.liq_leverages, cfg.liq_leverage_weights):
            lp = entry * (1 - 1 / lev + mmr)
            sp = entry * (1 + 1 / lev - mmr)
            lw = notional * long_share * w
            sw = notional * (1 - long_share) * w
            alive_l = after_min > lp
            alive_s = after_max < sp
            for price, wt in zip(lp[alive_l], lw[alive_l]):
                key = (int(price // step), "long_liq")
                agg[key] = agg.get(key, 0.0) + float(wt)
            for price, wt in zip(sp[alive_s], sw[alive_s]):
                key = (int(price // step), "short_liq")
                agg[key] = agg.get(key, 0.0) + float(wt)
        res = [LiquidationCluster((k[0] + 0.5) * step, k[1], w) for k, w in agg.items()]
        res.sort(key=lambda x: -x.weight_usd)
        return res[:12]


def inducement_between(int_swings: list[Swing], poi: Zone, price: float, direction: int, now_idx: int,
                       lookback: int = 30) -> Swing | None:
    """Find an internal swing between current price and the POI that would act as inducement.

    For a LONG into a demand POI below price, inducement is a minor internal swing *low*
    above the POI (traders' stops) that gets swept on the way into the POI.
    """
    best = None
    for s in reversed(int_swings):
        if now_idx - s.idx > lookback:
            break
        if direction > 0 and s.kind == "L" and poi.high < s.price < price:
            best = s
            break
        if direction < 0 and s.kind == "H" and price < s.price < poi.low:
            best = s
            break
    return best


# ==================================================================================================
# qse.data.flow
# Tick-level trade flow aggregation (REAL_TICK data).
# ==================================================================================================

@dataclass(slots=True)
class FlowBar:
    open_time: int
    step: float
    buy_qty: float = 0.0
    sell_qty: float = 0.0
    buy_quote: float = 0.0
    sell_quote: float = 0.0
    n_trades: int = 0
    n_buy: int = 0
    n_sell: int = 0
    large_buy_qty: float = 0.0
    large_sell_qty: float = 0.0
    n_large_buy: int = 0
    n_large_sell: int = 0
    max_trade_quote: float = 0.0
    first_price: float = float("nan")
    last_price: float = float("nan")
    high: float = float("-inf")
    low: float = float("inf")
    first_agg_id: int = -1
    last_agg_id: int = -1
    complete: bool = True
    large_threshold_quote: float = 0.0
    fp: dict[int, list[float]] = field(default_factory=dict)  # bin -> [buy_qty, sell_qty]

    @property
    def delta(self) -> float:
        return self.buy_qty - self.sell_qty

    @property
    def volume(self) -> float:
        return self.buy_qty + self.sell_qty

    @property
    def vwap(self) -> float:
        q = self.buy_qty + self.sell_qty
        return (self.buy_quote + self.sell_quote) / q if q > 0 else self.last_price

    @property
    def large_delta(self) -> float:
        return self.large_buy_qty - self.large_sell_qty

    def add(self, t: Trade, large_threshold: float) -> None:
        q = t.qty
        quote = t.price * q
        if self.n_trades == 0:
            self.first_price = t.price
            self.first_agg_id = t.agg_id
        self.last_price = t.price
        if t.price > self.high:
            self.high = t.price
        if t.price < self.low:
            self.low = t.price
        self.n_trades += 1
        is_large = quote >= large_threshold > 0
        b = int(math.floor(t.price / self.step)) if self.step > 0 else 0
        cell = self.fp.get(b)
        if cell is None:
            cell = [0.0, 0.0]
            self.fp[b] = cell
        if t.is_buyer_maker:  # aggressive sell
            self.sell_qty += q
            self.sell_quote += quote
            self.n_sell += 1
            cell[1] += q
            if is_large:
                self.large_sell_qty += q
                self.n_large_sell += 1
        else:
            self.buy_qty += q
            self.buy_quote += quote
            self.n_buy += 1
            cell[0] += q
            if is_large:
                self.large_buy_qty += q
                self.n_large_buy += 1
        if quote > self.max_trade_quote:
            self.max_trade_quote = quote
        self.large_threshold_quote = large_threshold

    def footprint_arrays(self) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """Return (prices, buy_qty, sell_qty) arrays sorted by price."""
        if not self.fp:
            return np.empty(0), np.empty(0), np.empty(0)
        keys = np.fromiter(self.fp.keys(), dtype=np.int64)
        order = np.argsort(keys)
        keys = keys[order]
        vals = np.array([self.fp[int(k)] for k in keys])
        return keys * self.step, vals[:, 0], vals[:, 1]


class LargeTradeThreshold:
    """Dynamic large-trade threshold: percentile of recent trade notionals with a floor."""

    def __init__(self, percentile: float = 99.0, floor_usd: float = 25_000.0, window: int = 20_000,
                 recompute_every: int = 1000) -> None:
        self.percentile = percentile
        self.floor = floor_usd
        self.buf: deque[float] = deque(maxlen=window)
        self.recompute_every = recompute_every
        self._n = 0
        self.value = floor_usd

    def observe(self, notional: float) -> None:
        self.buf.append(notional)
        self._n += 1
        if self._n % self.recompute_every == 0 and len(self.buf) >= 200:
            self.value = max(self.floor, float(np.percentile(np.fromiter(self.buf, float), self.percentile)))


class FlowAggregator:
    """Aggregates a symbol's trade stream into 1-minute FlowBars."""

    def __init__(self, symbol: str, step: float, maxlen: int = 1440, percentile: float = 99.0,
                 floor_usd: float = 25_000.0, on_bar: Callable[[str, FlowBar], None] | None = None) -> None:
        self.symbol = symbol
        self.step = step
        self.bars: deque[FlowBar] = deque(maxlen=maxlen)
        self.current: FlowBar | None = None
        self.threshold = LargeTradeThreshold(percentile, floor_usd)
        self.on_bar = on_bar
        self.last_agg_id = -1
        self.gaps = 0
        self.last_trade_ts = 0
        self.last_price = float("nan")
        # price extremes since the last poll (used by the wall tracker to tell pulled vs consumed)
        self.poll_high = float("-inf")
        self.poll_low = float("inf")

    def on_trade(self, t: Trade) -> None:
        if t.ts < self.last_trade_ts - 5_000:
            return  # stale/out-of-order replay; ignore
        minute = t.ts - (t.ts % MIN_MS)
        if self.current is None or minute > self.current.open_time:
            self._roll(minute)
        cur = self.current
        assert cur is not None
        if self.last_agg_id >= 0 and t.agg_id and t.agg_id != self.last_agg_id + 1 and t.agg_id > self.last_agg_id:
            cur.complete = False
            self.gaps += 1
        if t.agg_id:
            self.last_agg_id = max(self.last_agg_id, t.agg_id)
        cur.add(t, self.threshold.value)
        self.threshold.observe(t.price * t.qty)
        self.last_trade_ts = max(self.last_trade_ts, t.ts)
        self.last_price = t.price
        if t.price > self.poll_high:
            self.poll_high = t.price
        if t.price < self.poll_low:
            self.poll_low = t.price

    def _roll(self, minute: int) -> None:
        if self.current is not None and self.current.n_trades > 0:
            self.bars.append(self.current)
            if self.on_bar is not None:
                self.on_bar(self.symbol, self.current)
        self.current = FlowBar(open_time=minute, step=self.step)

    def flush_until(self, ts: int) -> None:
        """Close the current bar if its minute has ended (called on 1m kline close)."""
        if self.current is not None and self.current.open_time + MIN_MS <= ts:
            self._roll(ts - (ts % MIN_MS))

    def mark_gap(self) -> None:
        """Called by the WS layer after a reconnect: the current minute is incomplete."""
        if self.current is not None:
            self.current.complete = False
        self.last_agg_id = -1

    def take_poll_range(self) -> tuple[float, float]:
        hi, lo = self.poll_high, self.poll_low
        self.poll_high, self.poll_low = float("-inf"), float("inf")
        return hi, lo

    def recent(self, n: int, until_ts: int | None = None) -> list[FlowBar]:
        if until_ts is None:
            return list(self.bars)[-n:]
        out = [b for b in self.bars if b.open_time + MIN_MS <= until_ts + 1]
        return out[-n:]


def footprint_step(price: float, bps: float, tick: float) -> float:
    raw = price * bps / 1e4
    if tick > 0:
        k = max(1, int(round(raw / tick)))
        return k * tick
    return raw


def flow_bars_from_trades(prices: np.ndarray, qtys: np.ndarray, times: np.ndarray, is_buyer_maker: np.ndarray,
                          agg_ids: np.ndarray, step: float, percentile: float = 99.0,
                          floor_usd: float = 25_000.0) -> list[FlowBar]:
    """Vectorised FlowBar construction from historical aggTrades (backtest).

    The large-trade threshold of each minute uses only trades *before* that minute
    (expanding percentile, recomputed hourly) to avoid lookahead.
    """
    if prices.size == 0:
        return []
    minutes = times - (times % MIN_MS)
    notional = prices * qtys
    order = np.argsort(times, kind="stable")
    prices, qtys, times, ibm, agg_ids, minutes, notional = (
        prices[order], qtys[order], times[order], is_buyer_maker[order], agg_ids[order], minutes[order], notional[order]
    )
    uniq, starts = np.unique(minutes, return_index=True)
    ends = np.append(starts[1:], prices.size)
    out: list[FlowBar] = []
    thr = floor_usd
    hour_marker = -1
    for m, s, e in zip(uniq, starts, ends):
        hour = int(m) // 3_600_000
        if hour != hour_marker and s > 500:
            hour_marker = hour
            lo = max(0, s - 50_000)
            thr = max(floor_usd, float(np.percentile(notional[lo:s], percentile)))
        p, q, ib, n = prices[s:e], qtys[s:e], ibm[s:e], notional[s:e]
        fb = FlowBar(open_time=int(m), step=step)
        buy = ~ib
        fb.buy_qty = float(q[buy].sum())
        fb.sell_qty = float(q[ib].sum())
        fb.buy_quote = float(n[buy].sum())
        fb.sell_quote = float(n[ib].sum())
        fb.n_trades = int(e - s)
        fb.n_buy = int(buy.sum())
        fb.n_sell = fb.n_trades - fb.n_buy
        large = n >= thr
        fb.large_buy_qty = float(q[large & buy].sum())
        fb.large_sell_qty = float(q[large & ib].sum())
        fb.n_large_buy = int((large & buy).sum())
        fb.n_large_sell = int((large & ib).sum())
        fb.max_trade_quote = float(n.max())
        fb.first_price, fb.last_price = float(p[0]), float(p[-1])
        fb.high, fb.low = float(p.max()), float(p.min())
        ids = agg_ids[s:e]
        fb.first_agg_id, fb.last_agg_id = int(ids[0]), int(ids[-1])
        fb.complete = bool(ids[-1] - ids[0] + 1 == ids.size)
        fb.large_threshold_quote = thr
        bins = np.floor(p / step).astype(np.int64)
        ub, inv = np.unique(bins, return_inverse=True)
        bq = np.bincount(inv, weights=np.where(buy, q, 0.0), minlength=ub.size)
        sq = np.bincount(inv, weights=np.where(ib, q, 0.0), minlength=ub.size)
        fb.fp = {int(k): [float(a), float(b)] for k, a, b in zip(ub, bq, sq)}
        out.append(fb)
    return out


# ==================================================================================================
# qse.analysis.order_flow
# Order Flow Engine.
# ==================================================================================================

@dataclass(slots=True)
class Wall:
    price: float
    side: str  # 'bid' | 'ask'
    size_usd: float
    multiple: float
    first_seen: int
    last_seen: int
    peak_usd: float
    status: str = "active"  # active | pulled | consumed | pulled_near
    distance_bps: float = 0.0

    @property
    def age_s(self) -> float:
        return (self.last_seen - self.first_seen) / 1000.0


@dataclass(slots=True)
class BookFeatures:
    ts: int
    quality: DataQuality
    mid: float
    spread_bps: float
    imbalance: dict[str, float]  # band -> (bid-ask)/(bid+ask) notional within band
    bid_depth_usd: dict[str, float]
    ask_depth_usd: dict[str, float]
    walls: list[Wall] = field(default_factory=list)
    recent_wall_events: list[Wall] = field(default_factory=list)  # pulled / consumed recently
    spoof_suspect_bid: int = 0
    spoof_suspect_ask: int = 0
    stacking_bid: int = 0
    stacking_ask: int = 0
    synced: bool = True

    def nearest_wall(self, side: str, max_bps: float = 60.0) -> Wall | None:
        ws = [w for w in self.walls if w.side == side and w.status == "active" and w.distance_bps <= max_bps]
        return min(ws, key=lambda w: w.distance_bps) if ws else None


@dataclass(slots=True)
class FlowEvent:
    kind: str  # 'absorption' | 'exhaustion'
    direction: int  # implied direction (+1 bullish)
    idx: int
    price_low: float
    price_high: float
    strength: float
    quality: DataQuality
    text: str


@dataclass(slots=True)
class OrderFlowState:
    quality: DataQuality
    book_quality: DataQuality
    delta_ratio_last: float
    delta_ratio_3: float
    cvd_slope: float
    price_delta_corr: float
    aggressive: int
    aggressive_strength: float
    unsupported_move: int  # +1: price up without buy aggression (bearish warning); -1 mirror
    events: list[FlowEvent]
    cvd_divergence: int
    cvd_divergence_strength: float
    large_trade_bias: float
    large_trade_count: int
    tick_complete: bool
    book: BookFeatures | None
    oi_change_pct: float
    oi_signal: str
    oi_strength: float
    funding_rate: float
    long_liq_usd: float
    short_liq_usd: float
    delta_shift: int  # most recent 1-2 bar delta flip direction
    bias: float
    notes: list[str] = field(default_factory=list)

    def recent_events(self, kind: str, direction: int, within: int, now_idx: int) -> list[FlowEvent]:
        return [e for e in self.events if e.kind == kind and e.direction == direction and now_idx - e.idx <= within]


class OrderFlowEngine:
    def __init__(self, cfg: AnalysisConfig) -> None:
        self.cfg = cfg

    def analyze(self, view: BarView, int_swings: list[Swing], flow: list[FlowBar] | None = None,
                book: BookFeatures | None = None, derivatives: list[DerivativesSnapshot] | None = None,
                liquidations: list[LiquidationEvent] | None = None, funding_rate: float = float("nan")) -> OrderFlowState:
        n = len(view)
        base = view.base
        now_idx = base + n - 1
        v, tb, c = view.v, view.tb, view.c
        a = view.atr_last()
        delta = 2.0 * tb - v
        with np.errstate(divide="ignore", invalid="ignore"):
            dr = np.where(v > 0, delta / v, 0.0)
        quality = DataQuality.REAL_TICK if flow else DataQuality.REAL_BAR
        dr_last = float(dr[-1]) if n else 0.0
        k3 = min(3, n)
        v3 = float(v[-k3:].sum()) if n else 0.0
        dr3 = float(delta[-k3:].sum() / v3) if v3 > 0 else 0.0
        # CVD slope normalised by average volume (units: delta per bar / mean volume)
        cvd_slope = 0.0
        if n >= 12:
            seg = delta[-12:]
            mv = float(v[-48:].mean()) if n >= 48 else float(v.mean())
            cvd_slope = float(seg.mean() / mv) if mv > 0 else 0.0
        dc = np.diff(c[-21:]) if n >= 21 else np.diff(c)
        corr = rolling_corr(dc, delta[-dc.size:]) if dc.size >= 10 else 0.0
        # aggressor carrying price?
        aggressive, ag_str, unsupported = 0, 0.0, 0
        if n >= 6 and a > 0:
            move = (c[-1] - c[-6]) / a
            v6 = float(v[-6:].sum())
            d6 = float(delta[-6:].sum() / v6) if v6 > 0 else 0.0
            if move > 0.6 and d6 > 0.06:
                aggressive, ag_str = 1, clamp(d6 / 0.2, 0.0, 1.0) * clamp(move / 2.0, 0.3, 1.0)
            elif move < -0.6 and d6 < -0.06:
                aggressive, ag_str = -1, clamp(-d6 / 0.2, 0.0, 1.0) * clamp(-move / 2.0, 0.3, 1.0)
            if move > 1.0 and d6 < -0.03:
                unsupported = 1
            elif move < -1.0 and d6 > 0.03:
                unsupported = -1
        events = self._absorption_exhaustion(view, delta, dr, a, flow, quality)
        div, div_s = self._cvd_divergence(view, int_swings, delta)
        lt_bias, lt_count, complete = 0.0, 0, True
        if flow:
            recent = flow[-15:]
            lb = sum(f.large_buy_qty for f in recent)
            ls = sum(f.large_sell_qty for f in recent)
            lt_count = sum(f.n_large_buy + f.n_large_sell for f in recent)
            lt_bias = (lb - ls) / (lb + ls) if (lb + ls) > 0 else 0.0
            complete = all(f.complete for f in recent[-5:])
        # delta shift: last bar delta sign opposite to the previous 3 bars' net delta
        shift = 0
        if n >= 5:
            prev = float(delta[-4:-1].sum())
            if dr_last > 0.08 and prev < 0:
                shift = 1
            elif dr_last < -0.08 and prev > 0:
                shift = -1
        oi_pct, oi_sig, oi_str = self._oi_signal(view, derivatives)
        ll_usd = ls_usd = 0.0
        if liquidations and n:
            t_end = int(view.t[-1]) + view.tf.ms
            t0 = t_end - 15 * 60_000
            for e in liquidations:
                if t0 <= e.ts <= t_end:
                    if e.is_long_liquidation:
                        ll_usd += e.notional
                    else:
                        ls_usd += e.notional
        book_q = book.quality if book is not None else DataQuality.UNAVAILABLE
        bi = 0.0
        if book is not None and book.synced:
            bi = book.imbalance.get("0.25%", book.imbalance.get("1%", 0.0))
        absorb = sum(e.direction * e.strength for e in events if now_idx - e.idx <= 3)
        bias = clamp(
            0.30 * clamp(dr3 / 0.25, -1, 1)
            + 0.20 * clamp(cvd_slope / 0.15, -1, 1)
            + 0.15 * lt_bias
            + 0.10 * bi
            + 0.15 * clamp(absorb, -1, 1)
            + 0.10 * div * div_s,
            -1.0, 1.0,
        )
        notes = []
        if not complete:
            notes.append("tick stream had gaps (aggTrade ids) in the last 5 minutes")
        return OrderFlowState(
            quality=quality, book_quality=book_q, delta_ratio_last=dr_last, delta_ratio_3=dr3,
            cvd_slope=cvd_slope, price_delta_corr=corr, aggressive=aggressive, aggressive_strength=ag_str,
            unsupported_move=unsupported, events=events, cvd_divergence=div, cvd_divergence_strength=div_s,
            large_trade_bias=lt_bias, large_trade_count=lt_count, tick_complete=complete, book=book,
            oi_change_pct=oi_pct, oi_signal=oi_sig, oi_strength=oi_str, funding_rate=funding_rate,
            long_liq_usd=ll_usd, short_liq_usd=ls_usd, delta_shift=shift, bias=bias, notes=notes,
        )

    # ------------------------------------------------------------------
    def _absorption_exhaustion(self, view: BarView, delta: np.ndarray, dr: np.ndarray, a: float,
                               flow: list[FlowBar] | None, quality: DataQuality) -> list[FlowEvent]:
        cfg = self.cfg
        n = len(view)
        if n < 30 or not (a > 0):
            return []
        base = view.base
        o, h, l, c = view.o, view.h, view.l, view.c
        vz = view.col("vol_z")
        sd = float(np.std(delta[-60:-1])) if n > 61 else float(np.std(delta[:-1]))
        if sd <= 0:
            return []
        out: list[FlowEvent] = []
        flow_by_min = {f.open_time: f for f in flow} if flow else {}
        for j in range(max(1, n - 8), n):
            dz = delta[j] / sd
            rng = h[j] - l[j]
            if rng <= 0:
                continue
            pos = (c[j] - l[j]) / rng  # close location in bar range
            body = (c[j] - o[j]) / a
            # ---- absorption: heavy aggression, little progress
            if dz <= -cfg.absorption_delta_z and pos >= 0.45 and body > -0.35:
                s = clamp((-dz - cfg.absorption_delta_z) / 2.0 + 0.4, 0.0, 1.0) * clamp(pos + 0.2, 0.0, 1.0)
                q = quality
                txt = f"Bullish absorption: aggressive selling (delta z={dz:.1f}) absorbed, close in upper {100 * (1 - pos):.0f}%"
                fp_s = self._footprint_absorption(flow_by_min, int(view.t[j]), view.tf.ms, l[j], rng, +1)
                if fp_s is not None:
                    s = clamp(0.5 * s + 0.5 * fp_s, 0.0, 1.0)
                    txt += " (footprint confirms)" if fp_s > 0.5 else ""
                out.append(FlowEvent("absorption", 1, base + j, float(l[j]), float(min(o[j], c[j])), s, q, txt))
            elif dz >= cfg.absorption_delta_z and pos <= 0.55 and body < 0.35:
                s = clamp((dz - cfg.absorption_delta_z) / 2.0 + 0.4, 0.0, 1.0) * clamp(1.2 - pos, 0.0, 1.0)
                txt = f"Bearish absorption: aggressive buying (delta z={dz:.1f}) absorbed, close in lower {100 * pos:.0f}%"
                fp_s = self._footprint_absorption(flow_by_min, int(view.t[j]), view.tf.ms, h[j], rng, -1)
                if fp_s is not None:
                    s = clamp(0.5 * s + 0.5 * fp_s, 0.0, 1.0)
                    txt += " (footprint confirms)" if fp_s > 0.5 else ""
                out.append(FlowEvent("absorption", -1, base + j, float(max(o[j], c[j])), float(h[j]), s, quality, txt))
            # ---- exhaustion: climax volume at a local extreme followed by no continuation
            if j + 1 < n and math.isfinite(vz[j]) and vz[j] >= 2.0:
                lo10 = l[max(0, j - 10) : j].min() if j > 0 else l[j]
                hi10 = h[max(0, j - 10) : j].max() if j > 0 else h[j]
                nxt = slice(j + 1, min(n, j + 3))
                if l[j] <= lo10 and dr[j] < -0.1 and l[nxt].min() >= l[j] and dr[nxt].mean() > dr[j] + 0.1:
                    s = clamp((vz[j] - 2.0) / 2.0 + 0.5, 0.0, 1.0)
                    out.append(FlowEvent("exhaustion", 1, base + j, float(l[j]), float(c[j]), s, quality,
                                         f"Seller exhaustion: climax volume (z={vz[j]:.1f}) at low, no follow-through"))
                if h[j] >= hi10 and dr[j] > 0.1 and h[nxt].max() <= h[j] and dr[nxt].mean() < dr[j] - 0.1:
                    s = clamp((vz[j] - 2.0) / 2.0 + 0.5, 0.0, 1.0)
                    out.append(FlowEvent("exhaustion", -1, base + j, float(c[j]), float(h[j]), s, quality,
                                         f"Buyer exhaustion: climax volume (z={vz[j]:.1f}) at high, no follow-through"))
        return out

    @staticmethod
    def _footprint_absorption(flow_by_min: dict[int, FlowBar], t0: int, tf_ms: int, extreme: float, rng: float,
                              direction: int) -> float | None:
        """Use tick footprints: share of aggressive volume against the move traded in the
        extreme 30% of the bar's range while price closed away from it."""
        if not flow_by_min:
            return None
        sell_ext = buy_ext = tot = 0.0
        found = False
        for m in range(t0, t0 + tf_ms, 60_000):
            fb = flow_by_min.get(m)
            if fb is None:
                continue
            found = True
            for b, (bq, sq) in fb.fp.items():
                p = b * fb.step
                tot += bq + sq
                if direction > 0 and p <= extreme + 0.3 * rng:
                    sell_ext += sq
                    buy_ext += bq
                if direction < 0 and p >= extreme - 0.3 * rng:
                    sell_ext += sq
                    buy_ext += bq
        if not found or tot <= 0:
            return None
        against = sell_ext if direction > 0 else buy_ext
        return clamp(against / tot / 0.35, 0.0, 1.0)

    @staticmethod
    def _cvd_divergence(view: BarView, swings: list[Swing], delta: np.ndarray) -> tuple[int, float]:
        base = view.base
        cvd = np.cumsum(delta)
        n = len(view)
        lows = [s for s in swings if s.kind == "L" and 0 <= s.idx - base < n][-2:]
        highs = [s for s in swings if s.kind == "H" and 0 <= s.idx - base < n][-2:]
        vol_scale = float(np.mean(view.v[-50:])) if n else 1.0
        bull = bear = 0.0
        if len(lows) == 2:
            a, b = lows
            ca, cb = cvd[a.idx - base], cvd[b.idx - base]
            if b.price < a.price and cb > ca:
                bull = clamp((cb - ca) / (3 * vol_scale), 0.2, 1.0)
        if len(highs) == 2:
            a, b = highs
            ca, cb = cvd[a.idx - base], cvd[b.idx - base]
            if b.price > a.price and cb < ca:
                bear = clamp((ca - cb) / (3 * vol_scale), 0.2, 1.0)
        # the most recent divergence wins
        if bull and bear:
            if lows[-1].idx > highs[-1].idx:
                return 1, bull
            return -1, bear
        if bull:
            return 1, bull
        if bear:
            return -1, bear
        return 0, 0.0

    @staticmethod
    def _oi_signal(view: BarView, der: list[DerivativesSnapshot] | None) -> tuple[float, str, float]:
        if not der or len(der) < 4 or len(view) < 13:
            return 0.0, "unavailable", 0.0
        t_end = int(view.t[-1]) + view.tf.ms
        usable = [d for d in der if d.ts <= t_end and d.open_interest > 0]
        if len(usable) < 4:
            return 0.0, "unavailable", 0.0
        cur = usable[-1]
        ref = None
        for d in reversed(usable):
            if cur.ts - d.ts >= 55 * 60_000:
                ref = d
                break
        if ref is None:
            ref = usable[0]
        oi_pct = (cur.open_interest / ref.open_interest - 1.0) * 100.0
        c = view.c
        k = int(np.searchsorted(view.t, ref.ts))
        k = min(max(0, k), len(view) - 1)
        px_pct = (c[-1] / c[k] - 1.0) * 100.0 if c[k] > 0 else 0.0
        strength = clamp(abs(oi_pct) / 2.0, 0.0, 1.0)
        if abs(oi_pct) < 0.3 or abs(px_pct) < 0.15:
            return oi_pct, "neutral", strength * 0.3
        if px_pct > 0 and oi_pct > 0:
            return oi_pct, "new_longs", strength
        if px_pct > 0 and oi_pct < 0:
            return oi_pct, "short_covering", strength
        if px_pct < 0 and oi_pct > 0:
            return oi_pct, "new_shorts", strength
        return oi_pct, "long_liquidation", strength


def coarse_book_features(ts: int, mid: float, depth_by_pct: dict[float, float]) -> BookFeatures:
    """Build BookFeatures from data.binance.vision bookDepth rows (percentage -> notional).

    Percentages are signed (-1 = 1% below mid on the bid side). This is COARSE_BOOK data:
    only band imbalance is available; walls and pulling cannot be derived.
    """
    imb: dict[str, float] = {}
    bid_d: dict[str, float] = {}
    ask_d: dict[str, float] = {}
    for pct in (1.0, 2.0, 5.0):
        b = depth_by_pct.get(-pct, 0.0)
        s = depth_by_pct.get(pct, 0.0)
        label = f"{pct:g}%"
        bid_d[label] = b
        ask_d[label] = s
        imb[label] = (b - s) / (b + s) if (b + s) > 0 else 0.0
    return BookFeatures(ts, DataQuality.COARSE_BOOK, mid, float("nan"), imb, bid_d, ask_d)


# ==================================================================================================
# qse.analysis.structure
# Market Structure Engine.
# ==================================================================================================

@dataclass(slots=True)
class StructureEvent:
    kind: str  # 'BOS' or 'CHOCH'
    direction: int  # +1 bullish, -1 bearish
    level: float
    swing_idx: int
    idx: int  # absolute index of the breaking bar
    t: int
    quality: float
    displacement: bool
    mss: bool
    close_beyond_atr: float
    rvol: float
    delta_ratio: float
    origin_idx: int
    origin_price: float
    follow_through: bool | None = None
    failed: bool = False
    failed_idx: int = -1
    retested: bool = False
    retest_held: bool = False
    retest_idx: int = -1
    max_excursion_atr: float = 0.0
    scope: str = "external"

    def age(self, now_abs: int) -> int:
        return now_abs - self.idx


@dataclass(slots=True)
class RangeInfo:
    high: float
    low: float
    touches_high: int
    touches_low: int
    start_idx: int
    width_atr: float

    @property
    def mid(self) -> float:
        return 0.5 * (self.high + self.low)

    def position(self, price: float) -> float:
        w = self.high - self.low
        return (price - self.low) / w if w > 0 else 0.5


@dataclass(slots=True)
class StructureState:
    tf: str
    trend: int
    swings: list[Swing]
    internal_swings: list[Swing]
    events: list[StructureEvent]
    internal_events: list[StructureEvent]
    internal_trend: int
    protected_high: float
    protected_low: float
    protected_high_idx: int
    protected_low_idx: int
    dealing_high: float
    dealing_low: float
    premium_discount: float
    range: RangeInfo | None
    compression: bool
    expansion: bool
    exhaustion_up: bool
    exhaustion_down: bool
    trend_age: int
    last_close: float
    atr: float
    now_idx: int
    reclaims: list[tuple[int, float, int]] = field(default_factory=list)  # (direction, level, abs idx)
    notes: list[str] = field(default_factory=list)

    def last_event(self, direction: int | None = None, scope: str = "external", kinds: tuple[str, ...] = ("BOS", "CHOCH")) -> StructureEvent | None:
        evs = self.events if scope == "external" else self.internal_events
        for e in reversed(evs):
            if e.kind in kinds and (direction is None or e.direction == direction):
                return e
        return None

    def recent_events(self, within: int, direction: int | None = None, scope: str = "external") -> list[StructureEvent]:
        evs = self.events if scope == "external" else self.internal_events
        return [e for e in evs if self.now_idx - e.idx <= within and (direction is None or e.direction == direction)]

    def last_swing(self, kind: str, scope: str = "external") -> Swing | None:
        sw = self.swings if scope == "external" else self.internal_swings
        for s in reversed(sw):
            if s.kind == kind:
                return s
        return None


class StructureEngine:
    def __init__(self, cfg: AnalysisConfig) -> None:
        self.cfg = cfg

    def analyze(self, view: BarView, internal: bool = True, ext_len: int | None = None,
                int_len: int | None = None) -> StructureState:
        cfg = self.cfg
        n = len(view)
        ext_len = ext_len or cfg.external_swing_len
        int_len = int_len or cfg.internal_swing_len
        atr_now = view.atr_last()
        ext = find_swings(view, ext_len, cfg.external_min_prominence_atr, alternate=True)
        ints = find_swings(view, int_len, 0.35, alternate=True) if internal else []
        events, trend, ph, pl, reclaims = self._events(view, ext, "external")
        if internal:
            ievents, itrend, _, _, ireclaims = self._events(view, ints, "internal")
            reclaims.extend(ireclaims)
        else:
            ievents, itrend = [], 0
        c = view.c
        last_close = float(c[-1]) if n else float("nan")
        lh = next((s for s in reversed(ext) if s.kind == "H"), None)
        ll = next((s for s in reversed(ext) if s.kind == "L"), None)
        dh = lh.price if lh else (float(view.h[-100:].max()) if n else float("nan"))
        dl = ll.price if ll else (float(view.l[-100:].min()) if n else float("nan"))
        # the dealing range must contain price: extend with the unconfirmed leg extremes
        if n:
            dh = max(dh, float(view.h[-ext_len - 1 :].max()))
            dl = min(dl, float(view.l[-ext_len - 1 :].min()))
        pd = clamp((last_close - dl) / (dh - dl), 0.0, 1.0) if dh > dl else 0.5
        rng = self._range(view, ext, atr_now)
        comp, expn = self._volatility_state(view, ext, atr_now)
        ex_up, ex_dn = self._exhaustion(view, ext)
        last_ev = events[-1] if events else None
        trend_age = (view.base + n - 1 - last_ev.idx) if last_ev else 0
        st = StructureState(
            tf=view.tf.value, trend=trend, swings=ext, internal_swings=ints, events=events,
            internal_events=ievents, internal_trend=itrend,
            protected_high=ph[0], protected_low=pl[0], protected_high_idx=ph[1], protected_low_idx=pl[1],
            dealing_high=dh, dealing_low=dl, premium_discount=pd, range=rng,
            compression=comp, expansion=expn, exhaustion_up=ex_up, exhaustion_down=ex_dn,
            trend_age=trend_age, last_close=last_close, atr=atr_now, now_idx=view.base + n - 1,
            reclaims=reclaims,
        )
        return st

    # ------------------------------------------------------------------
    def _events(self, view: BarView, swings: list[Swing], scope: str):
        cfg = self.cfg
        n = len(view)
        base = view.base
        h, l, c = view.h, view.l, view.c
        atr = view.atr
        vol_sma = view.col("vol_sma20")
        events: list[StructureEvent] = []
        reclaims: list[tuple[int, float, int]] = []
        trend = 0
        active_h: Swing | None = None
        active_l: Swing | None = None
        prot_h = (float("nan"), -1)
        prot_l = (float("nan"), -1)
        by_conf = sorted(swings, key=lambda s: s.confirmed_at)
        p = 0
        fallback_atr = float(np.nanmean(h - l)) if n else 0.0
        start = by_conf[0].confirmed_at - base if by_conf else n
        for j in range(max(0, start), n):
            abs_j = base + j
            while p < len(by_conf) and by_conf[p].confirmed_at <= abs_j:
                s = by_conf[p]
                if s.kind == "H":
                    active_h = s
                else:
                    active_l = s
                p += 1
            a = atr[j]
            if not (math.isfinite(a) and a > 0):
                a = fallback_atr
            cj = c[j]
            if active_h is not None and cj > active_h.price + cfg.break_min_close_atr * a:
                kind = "CHOCH" if trend == -1 else "BOS"
                lo_rel = max(0, active_h.idx - base)
                seg = l[lo_rel : j + 1]
                k = int(np.argmin(seg)) + lo_rel
                ev = self._make_event(kind, +1, active_h, j, view, a, vol_sma, k, scope)
                events.append(ev)
                trend = 1
                prot_l = (float(l[k]), base + k)
                active_h = None
            elif active_l is not None and cj < active_l.price - cfg.break_min_close_atr * a:
                kind = "CHOCH" if trend == 1 else "BOS"
                lo_rel = max(0, active_l.idx - base)
                seg = h[lo_rel : j + 1]
                k = int(np.argmax(seg)) + lo_rel
                ev = self._make_event(kind, -1, active_l, j, view, a, vol_sma, k, scope)
                events.append(ev)
                trend = -1
                prot_h = (float(h[k]), base + k)
                active_l = None
        # post-event behaviour: follow-through, failure (=> reclaim), retest
        ft_n = cfg.follow_through_bars
        for ev in events:
            j = ev.idx - base
            a = atr[j] if math.isfinite(atr[j]) and atr[j] > 0 else fallback_atr
            after = slice(j + 1, n)
            if j + 1 >= n:
                continue
            ca = c[after]
            if ev.direction > 0:
                exc = (float(h[after].max()) - ev.level) / a if a > 0 else 0.0
                back = np.nonzero(ca < ev.level - 0.05 * a)[0]
                near = np.nonzero(l[after] <= ev.level + 0.3 * a)[0]
            else:
                exc = (ev.level - float(l[after].min())) / a if a > 0 else 0.0
                back = np.nonzero(ca > ev.level + 0.05 * a)[0]
                near = np.nonzero(h[after] >= ev.level - 0.3 * a)[0]
            ev.max_excursion_atr = exc
            if back.size and back[0] < ft_n:
                ev.failed = True
                ev.failed_idx = ev.idx + 1 + int(back[0])
                reclaims.append((-ev.direction, ev.level, ev.failed_idx))
            if n - (j + 1) >= ft_n:
                ev.follow_through = (not ev.failed) and exc >= 0.5
            # retest: came back near the level after first moving away (>= 0.6 ATR)
            if near.size and a > 0:
                if ev.direction > 0:
                    run = np.maximum.accumulate(h[after]) - ev.level
                    touch = l[after] <= ev.level + 0.3 * a
                else:
                    run = ev.level - np.minimum.accumulate(l[after])
                    touch = h[after] >= ev.level - 0.3 * a
                run_prev = np.concatenate(([-np.inf], run[:-1]))
                cand = np.nonzero((run_prev >= 0.6 * a) & touch)[0]
                if cand.size:
                    rr = j + 1 + int(cand[0])
                    ev.retested = True
                    ev.retest_idx = base + rr
                    later = c[rr:]
                    if ev.direction > 0:
                        held = c[rr] > ev.level and not bool((later < ev.level - 0.15 * a).any())
                    else:
                        held = c[rr] < ev.level and not bool((later > ev.level + 0.15 * a).any())
                    ev.retest_held = bool(held)
        if prot_h[1] < 0 and n:
            k = int(np.argmax(h[-100:])) + max(0, n - 100)
            prot_h = (float(h[k]), base + k)
        if prot_l[1] < 0 and n:
            k = int(np.argmin(l[-100:])) + max(0, n - 100)
            prot_l = (float(l[k]), base + k)
        return events, trend, prot_h, prot_l, reclaims

    def _make_event(self, kind: str, direction: int, sw: Swing, j: int, view: BarView, a: float,
                    vol_sma: np.ndarray, origin_rel: int, scope: str) -> StructureEvent:
        cfg = self.cfg
        o, h, l, c, v, tb = view.o[j], view.h[j], view.l[j], view.c[j], view.v[j], view.tb[j]
        rng = max(h - l, 1e-12)
        body = abs(c - o)
        body_ratio = body / rng
        beyond = (c - sw.price) / a * direction if a > 0 else 0.0
        vs = vol_sma[j]
        rvol = v / vs if (math.isfinite(vs) and vs > 0) else 1.0
        dr = (2 * tb - v) / v if v > 0 else 0.0
        # displacement: large directional body, or the leg of the last 3 bars expanded strongly
        j0 = max(0, j - 2)
        leg = (view.c[j] - view.o[j0]) * direction
        disp = (body >= cfg.displacement_body_atr * a and (c - o) * direction > 0) or (
            leg >= cfg.displacement_range_atr * a and body_ratio >= 0.55 and (c - o) * direction > 0
        )
        q = (
            0.28 * clamp(beyond / 0.5, 0.0, 1.0)
            + 0.18 * clamp(body_ratio if (c - o) * direction > 0 else 0.0, 0.0, 1.0)
            + 0.24 * clamp((rvol - 0.8) / 1.2, 0.0, 1.0)
            + 0.20 * clamp(dr * direction / 0.3 + 0.3, 0.0, 1.0)
            + 0.10 * (1.0 if disp else 0.0)
        )
        mss = kind == "CHOCH" and disp and q >= 0.5
        return StructureEvent(
            kind=kind, direction=direction, level=sw.price, swing_idx=sw.idx, idx=view.base + j,
            t=int(view.t[j]), quality=q, displacement=disp, mss=mss, close_beyond_atr=beyond,
            rvol=rvol, delta_ratio=dr, origin_idx=view.base + origin_rel,
            origin_price=float(view.l[origin_rel] if direction > 0 else view.h[origin_rel]), scope=scope,
        )

    def _range(self, view: BarView, swings: list[Swing], atr_now: float) -> RangeInfo | None:
        cfg = self.cfg
        if len(swings) < 4 or not (atr_now > 0):
            return None
        best: RangeInfo | None = None
        last_close = float(view.c[-1])
        for k in range(4, min(len(swings), 9) + 1):
            sub = swings[-k:]
            hi = max(s.price for s in sub if s.kind == "H") if any(s.kind == "H" for s in sub) else None
            lo = min(s.price for s in sub if s.kind == "L") if any(s.kind == "L" for s in sub) else None
            if hi is None or lo is None or hi <= lo:
                break
            width = hi - lo
            if width > cfg.range_max_width_atr * atr_now or width < 1.5 * atr_now:
                break
            tol = 0.25 * width
            th = sum(1 for s in sub if s.kind == "H" and s.price >= hi - tol)
            tl = sum(1 for s in sub if s.kind == "L" and s.price <= lo + tol)
            if th >= cfg.range_min_touches and tl >= cfg.range_min_touches and lo - 0.5 * atr_now <= last_close <= hi + 0.5 * atr_now:
                best = RangeInfo(hi, lo, th, tl, sub[0].idx, width / atr_now)
        return best

    def _volatility_state(self, view: BarView, swings: list[Swing], atr_now: float) -> tuple[bool, bool]:
        n = len(view)
        if n < 60 or not (atr_now > 0):
            return False, False
        atr = view.atr
        long_atr = float(np.nanmean(atr[-100:]))
        tr = view.col("tr")
        sq = view.col("squeeze")
        squeeze_run = 0
        for x in sq[::-1]:
            if x == 1.0:
                squeeze_run += 1
            else:
                break
        legs = [abs(swings[i].price - swings[i - 1].price) for i in range(max(1, len(swings) - 4), len(swings))]
        contracting = len(legs) >= 3 and legs[-1] < legs[-2] < legs[-3]
        compression = (atr_now < 0.75 * long_atr and contracting) or squeeze_run >= 6
        expansion = bool(tr[-1] > 2.0 * atr_now) or (n > 12 and atr_now > 1.3 * float(atr[-11]))
        return bool(compression), bool(expansion)

    def _exhaustion(self, view: BarView, swings: list[Swing]) -> tuple[bool, bool]:
        """Trend exhaustion: momentum/CVD divergence at the last extreme or shrinking impulse legs."""
        base = view.base
        rsi = view.col("rsi")
        cvd = view.col("cvd")
        highs = [(s.idx - base, s.price) for s in swings if s.kind == "H" and s.idx - base >= 0]
        lows = [(s.idx - base, s.price) for s in swings if s.kind == "L" and s.idx - base >= 0]
        up = dn = False
        if len(highs) >= 2:
            div = rsi_divergence(highs, rsi, "H")
            (i1, p1), (i2, p2) = highs[-2], highs[-1]
            cvd_div = p2 > p1 and cvd[i2] < cvd[i1]
            up = div > 0.2 or bool(cvd_div and div > 0)
        if len(lows) >= 2:
            div = rsi_divergence(lows, rsi, "L")
            (i1, p1), (i2, p2) = lows[-2], lows[-1]
            cvd_div = p2 < p1 and cvd[i2] > cvd[i1]
            dn = div > 0.2 or bool(cvd_div and div > 0)
        # shrinking impulse legs
        if len(swings) >= 5:
            s = swings[-5:]
            ups = [s[i].price - s[i - 1].price for i in range(1, 5) if s[i].kind == "H"]
            dns = [s[i - 1].price - s[i].price for i in range(1, 5) if s[i].kind == "L"]
            if len(ups) == 2 and ups[0] > 0 and ups[1] > 0 and ups[1] < 0.6 * ups[0] and s[-1].kind == "H" and s[-1].label == "HH":
                up = True
            if len(dns) == 2 and dns[0] > 0 and dns[1] > 0 and dns[1] < 0.6 * dns[0] and s[-1].kind == "L" and s[-1].label == "LL":
                dn = True
        return up, dn


# ---------------------------------------------------------------------------
# Acceptance / rejection helpers for arbitrary levels
# ---------------------------------------------------------------------------


def acceptance(view: BarView, level: float, direction: int, bars: int = 3, min_dist_atr: float = 0.05) -> bool:
    """Price accepted beyond ``level`` in ``direction``: the last ``bars`` closes are all beyond it."""
    if len(view) < bars:
        return False
    a = view.atr_last()
    c = view.c[-bars:]
    if direction > 0:
        return bool((c > level + min_dist_atr * a).all())
    return bool((c < level - min_dist_atr * a).all())


def rejection(view: BarView, level: float, probe_dir: int, lookback: int = 3, min_wick_ratio: float = 0.4) -> int:
    """Return the relative index of the most recent bar that probed through ``level`` in
    ``probe_dir`` and closed back on the other side with a meaningful wick, else -1."""
    n = len(view)
    o, h, l, c = view.o, view.h, view.l, view.c
    for j in range(n - 1, max(-1, n - 1 - lookback), -1):
        rng = h[j] - l[j]
        if rng <= 0:
            continue
        if probe_dir > 0 and h[j] > level and c[j] < level:
            wick = h[j] - max(o[j], c[j])
            if wick / rng >= min_wick_ratio:
                return j
        if probe_dir < 0 and l[j] < level and c[j] > level:
            wick = min(o[j], c[j]) - l[j]
            if wick / rng >= min_wick_ratio:
                return j
    return -1


def trend_slope(view: BarView, bars: int = 20) -> float:
    """ATR-normalised slope of closes per bar over ``bars`` bars."""
    if len(view) < bars:
        return 0.0
    s, _, _ = linreg(view.c[-bars:])
    a = view.atr_last()
    return s / a if a > 0 else 0.0


# ==================================================================================================
# qse.analysis.volume_profile
# Volume Profile Engine.
# ==================================================================================================

@dataclass(slots=True)
class Profile:
    lo: float
    step: float
    vol: np.ndarray
    buy: np.ndarray
    sell: np.ndarray
    poc: float
    vah: float
    val: float
    hvn: list[float]
    lvn: list[float]
    quality: DataQuality

    @property
    def total(self) -> float:
        return float(self.vol.sum())

    def bin_of(self, price: float) -> int:
        return int(math.floor((price - self.lo) / self.step))

    def rel_volume_at(self, price: float) -> float:
        """Volume at price relative to the mean bin volume (1.0 = average)."""
        b = self.bin_of(price)
        if b < 0 or b >= self.vol.size:
            return 0.0
        m = float(self.vol.mean())
        return float(self.vol[b]) / m if m > 0 else 0.0

    def delta_at(self, price: float) -> float:
        b = self.bin_of(price)
        if b < 0 or b >= self.vol.size:
            return 0.0
        t = self.buy[b] + self.sell[b]
        return float((self.buy[b] - self.sell[b]) / t) if t > 0 else 0.0

    def lvn_between(self, a: float, b: float) -> list[float]:
        lo, hi = min(a, b), max(a, b)
        return [x for x in self.lvn if lo < x < hi]

    def hvn_between(self, a: float, b: float) -> list[float]:
        lo, hi = min(a, b), max(a, b)
        return [x for x in self.hvn if lo < x < hi]


@dataclass(slots=True)
class VolumeState:
    rolling: Profile | None
    session: Profile | None
    prev_day: Profile | None
    rvol: float
    vol_z: float
    expansion: bool
    climax: int  # +1 buying climax, -1 selling climax, 0
    value_position: str  # inside | above | below
    rejected_vah: bool
    rejected_val: bool
    accepted_above_vah: bool
    accepted_below_val: bool
    session_pace: float  # today's cumulative volume vs yesterday at the same time
    volume_trend: float  # ATR-free slope of volume (normalised)
    notes: list[str] = field(default_factory=list)


def build_profile(h: np.ndarray, l: np.ndarray, v: np.ndarray, tb: np.ndarray, bins: int,
                  va_fraction: float = 0.7, step: float | None = None) -> Profile | None:
    if h.size == 0:
        return None
    pmin, pmax = float(np.min(l)), float(np.max(h))
    if not (pmax > pmin):
        return None
    step = step or nice_step((pmax - pmin) / bins)
    lo = math.floor(pmin / step) * step
    nb = int(math.floor((pmax - lo) / step)) + 1
    lo_i = np.floor((l - lo) / step).astype(np.int64).clip(0, nb - 1)
    hi_i = np.floor((h - lo) / step).astype(np.int64).clip(0, nb - 1)
    cnt = (hi_i - lo_i + 1).astype(float)
    out = []
    for w in (v / cnt, tb / cnt, (v - tb) / cnt):
        d = np.zeros(nb + 1)
        np.add.at(d, lo_i, w)
        np.add.at(d, hi_i + 1, -w)
        out.append(np.cumsum(d)[:nb])
    return _finish(lo, step, out[0], out[1], out[2], va_fraction, DataQuality.APPROX)


def build_profile_from_footprints(flow: list[FlowBar], bins: int, va_fraction: float = 0.7) -> Profile | None:
    if not flow:
        return None
    prices, bq, sq = [], [], []
    for f in flow:
        if not f.fp:
            continue
        p, b, s = f.footprint_arrays()
        prices.append(p)
        bq.append(b)
        sq.append(s)
    if not prices:
        return None
    p = np.concatenate(prices)
    b = np.concatenate(bq)
    s = np.concatenate(sq)
    pmin, pmax = float(p.min()), float(p.max())
    if not (pmax > pmin):
        return None
    step = nice_step((pmax - pmin) / bins)
    lo = math.floor(pmin / step) * step
    nb = int(math.floor((pmax - lo) / step)) + 1
    idx = np.floor((p - lo) / step).astype(np.int64).clip(0, nb - 1)
    buy = np.bincount(idx, weights=b, minlength=nb)
    sell = np.bincount(idx, weights=s, minlength=nb)
    return _finish(lo, step, buy + sell, buy, sell, va_fraction, DataQuality.REAL_TICK)


def _finish(lo: float, step: float, vol: np.ndarray, buy: np.ndarray, sell: np.ndarray, va_fraction: float,
            quality: DataQuality) -> Profile:
    nb = vol.size
    poc_i = int(np.argmax(vol))
    total = float(vol.sum())
    lo_i = hi_i = poc_i
    acc = float(vol[poc_i])
    while acc < va_fraction * total and (lo_i > 0 or hi_i < nb - 1):
        up = vol[hi_i + 1] if hi_i < nb - 1 else -1.0
        dn = vol[lo_i - 1] if lo_i > 0 else -1.0
        if up >= dn:
            hi_i += 1
            acc += up
        else:
            lo_i -= 1
            acc += dn
    kern = np.array([1, 2, 3, 2, 1], dtype=float) / 9.0
    sm = np.convolve(vol, kern, mode="same") if nb >= 5 else vol.copy()
    mean = float(sm.mean()) if nb else 0.0
    hvn, lvn = [], []
    for i in range(1, nb - 1):
        if sm[i] >= sm[i - 1] and sm[i] > sm[i + 1] and sm[i] >= 1.25 * mean:
            hvn.append((float(sm[i]), lo + (i + 0.5) * step))
        if sm[i] <= sm[i - 1] and sm[i] < sm[i + 1] and sm[i] <= 0.5 * mean and lo_i - 3 <= i <= hi_i + 3:
            lvn.append(lo + (i + 0.5) * step)
    hvn.sort(key=lambda x: -x[0])
    return Profile(
        lo=lo, step=step, vol=vol, buy=buy, sell=sell,
        poc=lo + (poc_i + 0.5) * step, vah=lo + (hi_i + 1) * step, val=lo + lo_i * step,
        hvn=[p for _, p in hvn[:6]], lvn=lvn, quality=quality,
    )


class VolumeEngine:
    def __init__(self, cfg: AnalysisConfig) -> None:
        self.cfg = cfg

    def analyze(self, view5: BarView, view1: BarView | None, flow: list[FlowBar] | None = None) -> VolumeState:
        cfg = self.cfg
        n5 = len(view5)
        rolling = session = prev_day = None
        src = view1 if view1 is not None and len(view1) >= 120 else view5
        now_t = int(view5.t[-1]) + view5.tf.ms if n5 else 0
        if len(src):
            tail = src.tail(cfg.profile_window_1m if src is view1 else cfg.profile_window_1m // 5)
            if flow and len(flow) >= 60:
                rolling = build_profile_from_footprints(flow[-cfg.profile_window_1m:], cfg.profile_bins, cfg.value_area_fraction)
            if rolling is None:
                rolling = build_profile(tail.h, tail.l, tail.v, tail.tb, cfg.profile_bins, cfg.value_area_fraction)
            today = now_t - now_t % DAY_MS
            # session (today) and previous-day profiles from 5m bars (covers > 24h)
            t5 = view5.t
            m_today = t5 >= today
            if m_today.sum() >= 6:
                session = build_profile(view5.h[m_today], view5.l[m_today], view5.v[m_today], view5.tb[m_today],
                                        max(30, cfg.profile_bins // 2), cfg.value_area_fraction)
            m_prev = (t5 >= today - DAY_MS) & (t5 < today)
            if m_prev.sum() >= 144:
                prev_day = build_profile(view5.h[m_prev], view5.l[m_prev], view5.v[m_prev], view5.tb[m_prev],
                                         cfg.profile_bins, cfg.value_area_fraction)
        v = view5.v
        vs = view5.last("vol_sma20")
        rvol = float(v[-1] / vs) if (n5 and math.isfinite(vs) and vs > 0) else 1.0
        vz = view5.last("vol_z")
        vz = vz if math.isfinite(vz) else 0.0
        expansion = bool(n5 >= 55 and v[-5:].mean() > 1.5 * v[-55:-5].mean())
        climax = 0
        if n5 and vz >= 3.0:
            a = view5.atr_last()
            rng = view5.h[-1] - view5.l[-1]
            if a > 0 and rng >= 1.5 * a:
                climax = 1 if view5.c[-1] > view5.o[-1] else -1
        pos, rej_vah, rej_val, acc_above, acc_below = "inside", False, False, False, False
        ref = rolling
        if ref is not None and n5 >= 3:
            c, h, l = view5.c, view5.h, view5.l
            last = float(c[-1])
            pos = "above" if last > ref.vah else ("below" if last < ref.val else "inside")
            rej_vah = bool(((h[-3:] > ref.vah) & (c[-3:] < ref.vah)).any()) and last < ref.vah
            rej_val = bool(((l[-3:] < ref.val) & (c[-3:] > ref.val)).any()) and last > ref.val
            acc_above = bool((c[-3:] > ref.vah).all())
            acc_below = bool((c[-3:] < ref.val).all())
        pace = 1.0
        if n5:
            today = now_t - now_t % DAY_MS
            t5 = view5.t
            elapsed = now_t - today
            m_today = t5 >= today
            m_prev = (t5 >= today - DAY_MS) & (t5 < today - DAY_MS + elapsed)
            if m_prev.sum() >= 6 and m_today.sum() >= 6:
                pv = float(v[m_prev].sum())
                pace = float(v[m_today].sum()) / pv if pv > 0 else 1.0
        trend = 0.0
        if n5 >= 20:
            s, _, _ = linreg(v[-20:])
            mv = float(v[-20:].mean())
            trend = clamp(s * 20 / mv, -2.0, 2.0) if mv > 0 else 0.0
        return VolumeState(rolling, session, prev_day, rvol, vz, expansion, climax, pos, rej_vah, rej_val,
                           acc_above, acc_below, pace, trend)


# ==================================================================================================
# qse.analysis.levels
# Support & Resistance Engine.
# ==================================================================================================

# categories that represent "hard" obstacles (dynamic averages, pivots, round numbers and FVGs alone are not)
HARD_CATEGORIES = {"structure", "volume", "orderblock", "liquidity"}

TF_WEIGHT = {"1m": 0.5, "5m": 1.0, "15m": 1.25, "1h": 1.5, "4h": 1.8, "1d": 1.8}

# Category of each source kind (diversity is counted per category, not per raw item)
CATEGORY = {
    "swing": "structure", "pd": "structure", "session": "structure", "range": "structure",
    "poc": "volume", "vah": "volume", "val": "volume", "hvn": "volume",
    "vwap": "vwap", "avwap": "vwap", "vwap_band": "vwap",
    "ema": "ema",
    "fvg": "imbalance", "ifvg": "imbalance",
    "ob": "orderblock", "breaker": "orderblock", "mitigation": "orderblock",
    "liquidity": "liquidity",
    "wall": "book",
    "pivot": "pivot", "psych": "psych",
}


@dataclass(slots=True)
class OrderBlock:
    direction: int  # +1 bullish (demand), -1 bearish (supply)
    low: float
    high: float
    idx: int
    tf: str
    event_idx: int
    mitigated: bool = False
    mitigation_count: int = 0
    invalidated: bool = False
    invalidated_idx: int = -1
    swept_liquidity: bool = False
    displacement: bool = False

    @property
    def kind(self) -> str:
        if self.invalidated:
            return "breaker" if self.swept_liquidity else "mitigation"
        return "ob"

    @property
    def acts_as(self) -> int:
        """+1 support, -1 resistance (flips once invalidated)."""
        return -self.direction if self.invalidated else self.direction

    @property
    def proximal(self) -> float:
        return self.high if self.acts_as > 0 else self.low

    @property
    def distal(self) -> float:
        return self.low if self.acts_as > 0 else self.high

    @property
    def mean_threshold(self) -> float:
        return 0.5 * (self.low + self.high)


@dataclass(slots=True)
class LevelMap:
    zones: list[Zone]
    order_blocks: list[OrderBlock]
    price: float
    atr: float
    anchors: dict[str, float] = field(default_factory=dict)

    def supports(self, price: float | None = None, min_strength: float = 0.0) -> list[Zone]:
        p = self.price if price is None else price
        zs = [z for z in self.zones if z.low < p and z.strength >= min_strength]
        return sorted(zs, key=lambda z: -z.high)

    def resistances(self, price: float | None = None, min_strength: float = 0.0) -> list[Zone]:
        p = self.price if price is None else price
        zs = [z for z in self.zones if z.high > p and z.strength >= min_strength]
        return sorted(zs, key=lambda z: z.low)

    def zone_at(self, price: float, pad: float = 0.0) -> Zone | None:
        cands = [z for z in self.zones if z.contains(price, pad)]
        return max(cands, key=lambda z: z.strength) if cands else None

    def obstacles(self, direction: int, start: float, end: float, min_strength: float) -> list[Zone]:
        """Zones strictly between start and end in trade direction with strength >= min_strength."""
        lo, hi = (start, end) if direction > 0 else (end, start)
        out = []
        for z in self.zones:
            if z.strength < min_strength:
                continue
            if direction > 0 and z.low > lo and z.low < hi:
                out.append(z)
            elif direction < 0 and z.high < hi and z.high > lo:
                out.append(z)
        out.sort(key=lambda z: z.low if direction > 0 else -z.high)
        return out

    def confluence(self, low: float, high: float) -> tuple[float, list[str]]:
        """Combined strength and sources of zones overlapping [low, high]."""
        s = 0.0
        srcs: list[str] = []
        for z in self.zones:
            if z.low <= high and z.high >= low:
                s = 1.0 - (1.0 - s) * (1.0 - z.strength)
                srcs.extend(z.sources)
        return s, srcs


class LevelEngine:
    def __init__(self, cfg: AnalysisConfig) -> None:
        self.cfg = cfg

    # ------------------------------------------------------------------
    def order_blocks(self, view: BarView, events: list[StructureEvent], tf: str) -> list[OrderBlock]:
        n = len(view)
        if n < 10:
            return []
        base = view.base
        o, h, l, c = view.o, view.h, view.l, view.c
        a_arr = view.atr
        out: list[OrderBlock] = []
        for ev in events:
            j = ev.idx - base
            k = ev.origin_idx - base
            if j <= 0 or k < 0 or k >= n or j >= n:
                continue
            a = a_arr[j] if math.isfinite(a_arr[j]) and a_arr[j] > 0 else float(np.nanmean(h - l))
            d = ev.direction
            # first displacement candle after the origin
            first_disp = j
            for i in range(k, j + 1):
                if (c[i] - o[i]) * d >= 0.6 * a:
                    first_disp = i
                    break
            ob_i = -1
            for i in range(first_disp, max(-1, k - 4), -1):
                if (c[i] - o[i]) * d < 0:  # opposite-colour candle
                    ob_i = i
                    break
            if ob_i < 0:
                ob_i = k
            ob = OrderBlock(d, float(l[ob_i]), float(h[ob_i]), base + ob_i, tf, ev.idx, displacement=ev.displacement)
            # did the origin leg sweep liquidity (take out a prior extreme in the last 20 bars)?
            lo20 = max(0, ob_i - 20)
            if ob_i > lo20:
                if d > 0:
                    ob.swept_liquidity = bool(l[k] < l[lo20:max(lo20 + 1, k - 1)].min())
                else:
                    ob.swept_liquidity = bool(h[k] > h[lo20:max(lo20 + 1, k - 1)].max())
            if j + 1 < n:
                after_l, after_h, after_c = l[j + 1 :], h[j + 1 :], c[j + 1 :]
                if d > 0:
                    touch = after_l <= ob.high
                    inv = np.nonzero(after_c < ob.low)[0]
                else:
                    touch = after_h >= ob.low
                    inv = np.nonzero(after_c > ob.high)[0]
                if touch.any():
                    ob.mitigated = True
                    # count separate touch episodes
                    edges = np.diff(np.concatenate(([0], touch.astype(np.int8))))
                    ob.mitigation_count = int((edges == 1).sum())
                if inv.size:
                    ob.invalidated = True
                    ob.invalidated_idx = base + j + 1 + int(inv[0])
            out.append(ob)
        return out

    # ------------------------------------------------------------------
    def build(self, view5: BarView, s5: StructureState, htf: dict[str, tuple[BarView, StructureState]],
              liq: LiquidityMap, vol: VolumeState, book: BookFeatures | None, day_view: BarView | None) -> LevelMap:
        n = len(view5)
        price = float(view5.c[-1])
        a = view5.atr_last()
        items: list[tuple[float, float, float, str, str, str]] = []  # (low, high, weight, kind, tf, label)
        pad = 0.05 * a

        def add(lo: float, hi: float, w: float, kind: str, tf: str, label: str) -> None:
            if not (math.isfinite(lo) and math.isfinite(hi)):
                return
            if abs(lo - price) > 12 * a and abs(hi - price) > 12 * a:
                return
            items.append((min(lo, hi), max(lo, hi), w * TF_WEIGHT.get(tf, 1.0), kind, tf, label))

        # --- swings 5m (+ HTF)
        for s in s5.swings[-14:]:
            add(s.price - pad, s.price + pad, 0.45, "swing", "5m", f"5m swing {'high' if s.kind == 'H' else 'low'}")
        for s in s5.internal_swings[-6:]:
            add(s.price - pad, s.price + pad, 0.08, "swing", "5m", "5m internal swing")
        obs: list[OrderBlock] = self.order_blocks(view5, s5.events + s5.internal_events[-8:], "5m")
        for tf, (hv, hs) in htf.items():
            for s in hs.swings[-10:]:
                add(s.price - pad, s.price + pad, 0.45, "swing", tf, f"{tf} swing {'high' if s.kind == 'H' else 'low'}")
            if tf in ("15m", "1h"):
                hobs = self.order_blocks(hv, hs.events[-6:], tf)
                obs.extend(hobs)
        # --- previous day / session
        if math.isfinite(liq.pdh):
            add(liq.pdh - pad, liq.pdh + pad, 0.6, "pd", "1d", "previous day high")
            add(liq.pdl - pad, liq.pdl + pad, 0.6, "pd", "1d", "previous day low")
        if liq.prev_session:
            name, sh, sl = liq.prev_session
            add(sh - pad, sh + pad, 0.4, "session", "5m", f"{name} session high")
            add(sl - pad, sl + pad, 0.4, "session", "5m", f"{name} session low")
        if s5.range is not None:
            r = s5.range
            add(r.high - 0.15 * a, r.high + pad, 0.5, "range", "5m", "range high")
            add(r.low - pad, r.low + 0.15 * a, 0.5, "range", "5m", "range low")
        # --- volume profile
        for prof, tag, w in ((vol.rolling, "24h", 1.0), (vol.prev_day, "prev-day", 0.9), (vol.session, "session", 0.7)):
            if prof is None:
                continue
            st = prof.step
            add(prof.poc - st / 2, prof.poc + st / 2, 0.55 * w, "poc", "5m", f"{tag} POC")
            add(prof.vah - st / 2, prof.vah + st / 2, 0.42 * w, "vah", "5m", f"{tag} VAH")
            add(prof.val - st / 2, prof.val + st / 2, 0.42 * w, "val", "5m", f"{tag} VAL")
            if tag == "24h":
                for hv in prof.hvn[:4]:
                    add(hv - st / 2, hv + st / 2, 0.35, "hvn", "5m", "HVN")
        # --- VWAPs and anchored VWAPs
        vwap = view5.last("vwap")
        vsd = view5.last("vwap_sd")
        anchors: dict[str, float] = {}
        if math.isfinite(vwap):
            anchors["vwap"] = vwap
            add(vwap - pad, vwap + pad, 0.42, "vwap", "5m", "session VWAP")
            if math.isfinite(vsd) and vsd > 0:
                for k, w in ((2.0, 0.3),):
                    add(vwap + k * vsd - pad, vwap + k * vsd + pad, w, "vwap_band", "5m", f"VWAP +{k:g}σ")
                    add(vwap - k * vsd - pad, vwap - k * vsd + pad, w, "vwap_band", "5m", f"VWAP -{k:g}σ")
        if n > 20:
            h, l, c, v = view5.h, view5.l, view5.c, view5.v
            lh = s5.last_swing("H")
            ll = s5.last_swing("L")
            for sw, name in ((lh, "AVWAP(swing high)"), (ll, "AVWAP(swing low)")):
                if sw is not None and 0 <= sw.idx - view5.base < n - 3:
                    av = anchored_vwap(h, l, c, v, sw.idx - view5.base)
                    anchors[name] = av
                    add(av - pad, av + pad, 0.35, "avwap", "5m", name)
            ws = week_start(int(view5.t[-1]))
            k = int(np.searchsorted(view5.t, ws))
            if 0 < k < n - 3:
                av = anchored_vwap(h, l, c, v, k)
                anchors["AVWAP(week)"] = av
                add(av - pad, av + pad, 0.35, "avwap", "5m", "weekly AVWAP")
        # --- EMAs (dynamic)
        for name, w in (("ema50", 0.22), ("ema100", 0.25), ("ema200", 0.32)):
            e = view5.last(name)
            if math.isfinite(e):
                add(e - pad, e + pad, w, "ema", "5m", f"5m {name.upper()}")
        for tf, (hv, _) in htf.items():
            if tf in ("1h", "4h"):
                for name in ("ema50", "ema200"):
                    e = hv.last(name)
                    if math.isfinite(e):
                        add(e - pad, e + pad, 0.28, "ema", tf, f"{tf} {name.upper()}")
        # --- FVGs
        for f in liq.fvgs:
            if f.state in ("open", "partial"):
                add(f.low, f.high, 0.32 + 0.1 * (1.0 if f.displacement else 0.0), "fvg", f.tf, f"{f.tf} {'bullish' if f.direction > 0 else 'bearish'} FVG")
            elif f.state == "inverted":
                add(f.low, f.high, 0.3, "ifvg", f.tf, f"{f.tf} inverse FVG")
        # --- order blocks / breakers / mitigation blocks
        for ob in obs:
            if ob.invalidated:
                w = 0.38 if ob.kind == "breaker" else 0.32
            else:
                w = 0.48 if not ob.mitigated else max(0.2, 0.42 - 0.08 * ob.mitigation_count)
            if ob.displacement:
                w += 0.05
            add(ob.low, ob.high, w, ob.kind, ob.tf, f"{ob.tf} {('bullish' if ob.acts_as > 0 else 'bearish')} {ob.kind.replace('ob', 'order block')}")
        # --- liquidity pools as reaction areas
        for p in liq.pools:
            if not p.swept and p.kind in ("eq", "htf_swing"):
                add(p.price - pad, p.price + pad, 0.25, "liquidity", p.tf, p.label)
        # --- order book walls (resting intent, lower weight; L2 only)
        if book is not None and book.synced and book.walls:
            for w_ in book.walls:
                if w_.status == "active" and w_.distance_bps <= 80:
                    add(w_.price - pad, w_.price + pad, 0.25 * clamp(w_.multiple / 10.0, 0.3, 1.0), "wall", "5m",
                        f"{'bid' if w_.side == 'bid' else 'ask'} wall {w_.size_usd / 1e3:.0f}k")
        # --- classic pivots from the previous UTC day
        dv = day_view if day_view is not None else view5
        if len(dv):
            today = int(view5.t[-1]) - int(view5.t[-1]) % DAY_MS
            m = (dv.t >= today - DAY_MS) & (dv.t < today)
            if m.any():
                ph, pl = float(dv.h[m].max()), float(dv.l[m].min())
                pc = float(dv.c[m][-1])
                P = (ph + pl + pc) / 3.0
                for val, lab, w in ((P, "pivot P", 0.3), (2 * P - pl, "pivot R1", 0.25), (2 * P - ph, "pivot S1", 0.25),
                                    (P + (ph - pl), "pivot R2", 0.2), (P - (ph - pl), "pivot S2", 0.2)):
                    add(val - pad, val + pad, w, "pivot", "1d", lab)
        # --- psychological levels
        st = psych_step(price)
        if st > 0:
            base_lvl = math.floor(price / st) * st
            for k in range(-3, 5):
                lvl = base_lvl + k * st
                add(lvl - pad, lvl + pad, 0.2, "psych", "5m", f"round {lvl:g}")
        zones = self._cluster(items, a)
        self._reactions(view5, zones, a)
        return LevelMap(zones, obs, price, a, anchors)

    def _cluster(self, items: list[tuple[float, float, float, str, str, str]], a: float) -> list[Zone]:
        if not items:
            return []
        tol = self.cfg.level_cluster_tol_atr * a
        items = sorted(items, key=lambda x: 0.5 * (x[0] + x[1]))
        zones: list[Zone] = []
        cur: list[tuple[float, float, float, str, str, str]] = [items[0]]
        cur_hi = items[0][1]
        for it in items[1:]:
            if it[0] <= cur_hi + tol and (max(cur_hi, it[1]) - min(x[0] for x in cur)) <= 1.2 * a:
                cur.append(it)
                cur_hi = max(cur_hi, it[1])
            else:
                zones.append(self._make_zone(cur))
                cur = [it]
                cur_hi = it[1]
        zones.append(self._make_zone(cur))
        return zones

    @staticmethod
    def _make_zone(grp: list[tuple[float, float, float, str, str, str]]) -> Zone:
        lo = min(x[0] for x in grp)
        hi = max(x[1] for x in grp)
        cats = {CATEGORY.get(x[3], x[3]) for x in grp}
        # diminishing returns within a category so 5 EMAs don't outweigh one strong swing
        by_cat: dict[str, list[float]] = {}
        for x in grp:
            by_cat.setdefault(CATEGORY.get(x[3], x[3]), []).append(x[2])
        raw = 0.0
        for ws in by_cat.values():
            ws.sort(reverse=True)
            raw += sum(w * (0.5 ** i) for i, w in enumerate(ws))
        raw *= 1.0 + 0.12 * (len(cats) - 1)
        strength = 1.0 - math.exp(-raw / 2.2)
        best_tf = max((x[4] for x in grp), key=lambda t: TF_WEIGHT.get(t, 1.0))
        kinds = sorted({x[3] for x in grp})
        z = Zone(lo, hi, "+".join(kinds), best_tf, strength, [x[5] for x in grp])
        z.meta["categories"] = sorted(cats)
        z.meta["raw"] = raw
        hard = any(CATEGORY.get(x[3]) in HARD_CATEGORIES and (x[4] != "5m" or x[3] in ("pd", "session", "range", "poc", "vah", "val", "hvn") or x[2] >= 0.5)
                   for x in grp)
        z.meta["hard"] = hard
        return z

    @staticmethod
    def _reactions(view: BarView, zones: list[Zone], a: float) -> None:
        """Add reaction-based strength: count touch episodes with >= 0.8 ATR rejection, recency, polarity flips."""
        n = len(view)
        if n < 30 or not (a > 0):
            return
        h, l, c = view.h, view.l, view.c
        price = float(c[-1])
        for z in zones:
            if abs(z.mid - price) > 8 * a:
                continue
            touch = (h >= z.low) & (l <= z.high)
            if not touch.any():
                continue
            idx = np.nonzero(touch)[0]
            # episodes: groups of consecutive touching bars
            starts = idx[np.concatenate(([True], np.diff(idx) > 1))]
            ends = idx[np.concatenate((np.diff(idx) > 1, [True]))]
            reactions = 0
            best = 0.0
            last_touch = int(ends[-1])
            flips = 0
            for s, e in zip(starts, ends):
                if e + 1 >= n:
                    continue
                seg = slice(e + 1, min(n, e + 7))
                came_from_above = c[s - 1] > z.high if s > 0 else c[s] > z.mid
                if came_from_above:
                    r = (h[seg].max() - z.high) / a
                else:
                    r = (z.low - l[seg].min()) / a
                if r >= 1.0:
                    reactions += 1
                    best = max(best, r)
                # polarity flip: entered from one side and closed through to the other
                if s > 0 and ((c[s - 1] > z.high and c[e] < z.low) or (c[s - 1] < z.low and c[e] > z.high)):
                    flips += 1
            bonus = min(0.15, 0.04 * reactions) + min(0.06, 0.02 * best) + (0.04 if flips and reactions else 0.0)
            recency = math.exp(-(n - 1 - last_touch) / 150.0)
            z.strength = clamp(z.strength + bonus * (0.6 + 0.4 * recency), 0.0, 1.0)
            z.meta["touches"] = int(len(starts))
            z.meta["reactions"] = reactions
            z.meta["best_reaction_atr"] = round(best, 2)
            z.meta["flips"] = flips


# ==================================================================================================
# qse.analysis.market_risk
# News & market risk: BTC/ETH shocks, correlation, funding, OI, long/short crowding,
# ==================================================================================================

log = logging.getLogger(__name__)


@dataclass(slots=True)
class EconomicEvent:
    name: str
    ts: int
    impact: str
    before_min: float
    after_min: float


class EventCalendar:
    """User-maintained calendar (YAML). Binance does not provide macro events; nothing is invented."""

    def __init__(self, path: str) -> None:
        self.path = Path(path)
        self._mtime = 0.0
        self.events: list[EconomicEvent] = []
        self.reload()

    def reload(self) -> None:
        try:
            st = os.stat(self.path)
        except FileNotFoundError:
            self.events = []
            return
        if st.st_mtime == self._mtime:
            return
        self._mtime = st.st_mtime
        try:
            text = self.path.read_text(encoding="utf-8")
            if self.path.suffix.lower() == ".json":
                data = json.loads(text) or {}
            else:
                try:
                    import yaml
                except ImportError:
                    log.warning("PyYAML not installed: cannot read %s (use a .json calendar or pip install PyYAML)", self.path)
                    self.events = []
                    return
                data = yaml.safe_load(text) or {}
            evs = []
            for e in data.get("events", []) or []:
                evs.append(EconomicEvent(str(e["name"]), parse_date(str(e["time"])), str(e.get("impact", "high")).lower(),
                                         float(e.get("before_min", 15)), float(e.get("after_min", 30))))
            self.events = sorted(evs, key=lambda x: x.ts)
            log.info("event calendar loaded", extra={"data": {"events": len(self.events)}})
        except Exception:
            log.exception("failed to parse event calendar %s", self.path)

    def blackout(self, ts: int, min_impact: str = "high") -> EconomicEvent | None:
        order = {"low": 0, "medium": 1, "high": 2}
        for e in self.events:
            if order.get(e.impact, 2) < order.get(min_impact, 2):
                continue
            if e.ts - e.before_min * 60_000 <= ts <= e.ts + e.after_min * 60_000:
                return e
        return None


@dataclass(slots=True)
class MarketRiskState:
    btc_ret5_z: float = 0.0
    btc_ret15_pct: float = 0.0
    btc_shock: int = 0
    btc_shock_extreme: bool = False
    eth_shock: int = 0
    alt_corr: float = 0.0
    is_btc: bool = False
    funding_rate: float = float("nan")
    next_funding_ts: int = 0
    ls_global: float = float("nan")
    ls_top: float = float("nan")
    event: EconomicEvent | None = None
    exchange_degraded: bool = False
    degraded_reason: str = ""
    symbol_status_ok: bool = True
    liq_cascade: int = 0  # +1 short squeeze cascade, -1 long liquidation cascade
    notes: list[str] = field(default_factory=list)

    def evidence(self, direction: Direction, cfg: MarketRiskConfig) -> list[Evidence]:
        d = direction.sign
        ev: list[Evidence] = []
        if self.btc_shock and not self.is_btc:
            w = clamp(self.alt_corr / max(cfg.alt_corr_threshold, 1e-6), 0.0, 1.5)
            if self.btc_shock == d:
                ev.append(Evidence("mtf", "risk:btc_shock", 0.25 * w, f"BTC impulse in trade direction (corr {self.alt_corr:.2f})", features=("btc_ret",)))
            else:
                ev.append(Evidence("mtf", "risk:btc_shock", -0.9 * w, f"BTC shock against trade (z={self.btc_ret5_z:.1f}, corr {self.alt_corr:.2f})", features=("btc_ret",)))
        fr = self.funding_rate
        if math.isfinite(fr):
            if fr * d >= cfg.funding_extreme:
                ev.append(Evidence("mtf", "risk:funding", -0.45, f"Crowded {'longs' if d > 0 else 'shorts'}: funding {fr * 100:.3f}%", features=("funding",)))
            elif fr * d >= cfg.funding_elevated:
                ev.append(Evidence("mtf", "risk:funding", -0.15, f"Elevated funding {fr * 100:.3f}% against position", features=("funding",)))
            elif -fr * d >= cfg.funding_extreme:
                ev.append(Evidence("mtf", "risk:funding", 0.2, f"Opposite side crowded (funding {fr * 100:.3f}%): squeeze fuel", features=("funding",)))
        if math.isfinite(self.ls_global):
            if d > 0 and self.ls_global >= cfg.ls_ratio_extreme:
                ev.append(Evidence("mtf", "risk:ls", -0.2, f"Retail long-heavy (L/S {self.ls_global:.2f})", features=("ls_ratio",)))
            elif d < 0 and self.ls_global <= 1.0 / cfg.ls_ratio_extreme:
                ev.append(Evidence("mtf", "risk:ls", -0.2, f"Retail short-heavy (L/S {self.ls_global:.2f})", features=("ls_ratio",)))
        if self.liq_cascade and self.liq_cascade != d:
            ev.append(Evidence("mtf", "risk:liq_cascade", -0.35, "Active liquidation cascade against entry (sampled forceOrder data)", features=("liquidations",)))
        return ev

    def fatal(self, direction: Direction, cfg: MarketRiskConfig) -> list[str]:
        out = []
        if self.event is not None:
            out.append(f"economic event blackout: {self.event.name}")
        if self.exchange_degraded:
            out.append(f"exchange/data degraded: {self.degraded_reason}")
        if not self.symbol_status_ok:
            out.append("symbol not in TRADING status")
        if self.btc_shock_extreme and not self.is_btc and self.btc_shock == -direction.sign and self.alt_corr >= cfg.alt_corr_threshold:
            out.append(f"extreme BTC shock against direction (z={self.btc_ret5_z:.1f})")
        return out


class MarketRiskEngine:
    def __init__(self, cfg: MarketRiskConfig, calendar: EventCalendar | None = None) -> None:
        self.cfg = cfg
        self.calendar = calendar

    def analyze(self, symbol: str, view5: BarView, btc5: BarView | None, eth5: BarView | None,
                funding_rate: float = float("nan"), next_funding_ts: int = 0,
                derivatives: list[DerivativesSnapshot] | None = None, long_liq_usd: float = 0.0,
                short_liq_usd: float = 0.0, exchange_degraded: bool = False, degraded_reason: str = "",
                symbol_status_ok: bool = True) -> MarketRiskState:
        cfg = self.cfg
        rs = MarketRiskState()
        rs.is_btc = symbol == cfg.btc_symbol
        now_ts = int(view5.t[-1]) + view5.tf.ms if len(view5) else 0
        if btc5 is not None and len(btc5) >= 60:
            b = btc5.until_time(now_ts - 1)
            if len(b) >= 60:
                r = np.diff(np.log(b.c[-101:]))
                sd = float(r[:-1].std()) if r.size > 10 else 0.0
                rs.btc_ret5_z = float(r[-1] / sd) if sd > 0 else 0.0
                rs.btc_ret15_pct = float((b.c[-1] / b.c[-4] - 1.0) * 100.0)
                if abs(rs.btc_ret5_z) >= cfg.shock_z or abs(rs.btc_ret15_pct) >= cfg.shock_ret15_pct:
                    rs.btc_shock = 1 if (rs.btc_ret5_z + rs.btc_ret15_pct) > 0 else -1
                rs.btc_shock_extreme = abs(rs.btc_ret5_z) >= cfg.fatal_shock_z
                if not rs.is_btc and len(view5) >= 60:
                    ra = np.diff(np.log(view5.c[-101:]))
                    # align on time
                    k = min(ra.size, r.size)
                    rs.alt_corr = rolling_corr(ra[-k:], r[-k:])
        if eth5 is not None and len(eth5) >= 60:
            e = eth5.until_time(now_ts - 1)
            if len(e) >= 60:
                r = np.diff(np.log(e.c[-101:]))
                sd = float(r[:-1].std()) if r.size > 10 else 0.0
                z = float(r[-1] / sd) if sd > 0 else 0.0
                if abs(z) >= cfg.shock_z:
                    rs.eth_shock = 1 if z > 0 else -1
        rs.funding_rate = funding_rate
        rs.next_funding_ts = next_funding_ts
        if derivatives:
            last = derivatives[-1]
            rs.ls_global = last.global_ls_ratio
            rs.ls_top = last.top_trader_ls_ratio
        if long_liq_usd >= cfg.liquidation_cascade_usd and long_liq_usd > 2 * short_liq_usd:
            rs.liq_cascade = -1
        elif short_liq_usd >= cfg.liquidation_cascade_usd and short_liq_usd > 2 * long_liq_usd:
            rs.liq_cascade = 1
        if self.calendar is not None:
            rs.event = self.calendar.blackout(now_ts)
        rs.exchange_degraded = exchange_degraded
        rs.degraded_reason = degraded_reason
        rs.symbol_status_ok = symbol_status_ok
        return rs


# ==================================================================================================
# qse.analysis.microstructure
# 1-minute micro-structure confirmation.
# ==================================================================================================

WEIGHTS = {
    "micro_choch": 0.25, "micro_bos": 0.15, "micro_sweep": 0.15, "delta_shift": 0.15, "absorption": 0.10,
    "reclaim": 0.12, "micro_fvg": 0.05, "book_imbalance": 0.05, "momentum": 0.10, "rejection": 0.10,
    "micro_retest": 0.08,
}


@dataclass(slots=True)
class MicroConfirmation:
    direction: int
    score: float
    confirmed: bool
    triggers: list[str] = field(default_factory=list)
    opposing: list[str] = field(default_factory=list)
    flags: dict[str, bool] = field(default_factory=dict)

    def describe(self) -> str:
        return ", ".join(self.triggers) if self.triggers else "none"


class MicroEngine:
    def __init__(self, cfg: AnalysisConfig) -> None:
        self.cfg = cfg
        self.structure = StructureEngine(cfg)

    def confirm(self, view1: BarView, direction: int, zone: Zone | None = None, flow: list[FlowBar] | None = None,
                book: BookFeatures | None = None, threshold: float = 0.42) -> MicroConfirmation:
        v = view1.tail(90)
        n = len(v)
        if n < 30:
            return MicroConfirmation(direction, 0.0, False, opposing=["insufficient 1m data"])
        d = direction
        a = v.atr_last()
        o, h, l, c, vol, tb = v.o, v.h, v.l, v.c, v.v, v.tb
        st = self.structure.analyze(v, internal=True, ext_len=3, int_len=2)
        now = st.now_idx
        flags = {k: False for k in WEIGHTS}
        trig: list[str] = []
        opp: list[str] = []
        for ev in st.internal_events + st.events:
            age = now - ev.idx
            if ev.direction == d and age <= 6:
                if ev.kind == "CHOCH":
                    flags["micro_choch"] = True
                else:
                    flags["micro_bos"] = True
                if ev.retested and ev.retest_held and now - ev.retest_idx <= 4:
                    flags["micro_retest"] = True
            if ev.direction == -d and age <= 3 and ev.kind == "CHOCH":
                opp.append("opposite micro CHoCH")
        # micro sweep of a 1m swing in the last 5 bars, closed back
        sw = find_swings(v, 2, 0.0, alternate=False)
        for s in sw:
            j0 = s.idx - v.base
            for j in range(max(j0 + 1, n - 5), n):
                if d > 0 and s.kind == "L" and l[j] < s.price and c[j] > s.price:
                    flags["micro_sweep"] = True
                if d < 0 and s.kind == "H" and h[j] > s.price and c[j] < s.price:
                    flags["micro_sweep"] = True
        delta = 2 * tb - vol
        if flow and len(flow) >= 6:
            fd = np.array([f.delta for f in flow[-6:]])
            last2, prev4 = fd[-2:].sum(), fd[:-2].sum()
        else:
            last2, prev4 = float(delta[-2:].sum()), float(delta[-6:-2].sum())
        if (last2 * d > 0) and (prev4 * d < 0):
            flags["delta_shift"] = True
        elif last2 * d < 0 and abs(last2) > 0.3 * float(vol[-2:].sum()):
            opp.append("aggressive flow against entry")
        sd = float(np.std(delta[-60:-1])) or 1.0
        for j in range(n - 5, n):
            rng = h[j] - l[j]
            if rng <= 0:
                continue
            pos = (c[j] - l[j]) / rng
            if d > 0 and delta[j] / sd <= -1.5 and pos >= 0.5:
                flags["absorption"] = True
            if d < 0 and delta[j] / sd >= 1.5 and pos <= 0.5:
                flags["absorption"] = True
        if zone is not None:
            level = zone.low if d > 0 else zone.high
            ref = zone.mid
            if d > 0 and l[-5:].min() <= ref and c[-1] > max(level, ref) and c[-1] > o[-1]:
                flags["reclaim"] = True
            if d < 0 and h[-5:].max() >= ref and c[-1] < min(level, ref) and c[-1] < o[-1]:
                flags["reclaim"] = True
        for j in range(max(2, n - 6), n):
            if d > 0 and l[j] > h[j - 2] and (l[j] - h[j - 2]) >= 0.1 * a:
                flags["micro_fvg"] = True
            if d < 0 and h[j] < l[j - 2] and (l[j - 2] - h[j]) >= 0.1 * a:
                flags["micro_fvg"] = True
        if book is not None and book.synced:
            bi = book.imbalance.get("0.1%", book.imbalance.get("0.25%", 0.0))
            if bi * d >= 0.2:
                flags["book_imbalance"] = True
            elif bi * d <= -0.35:
                opp.append("book imbalance against entry")
        e9 = v.last("ema9")
        if math.isfinite(e9) and (c[-1] - e9) * d > 0 and (c[-1] - c[-4]) * d > 0:
            flags["momentum"] = True
        for j in range(n - 3, n):
            rng = h[j] - l[j]
            if rng <= 0:
                continue
            if d > 0 and (min(o[j], c[j]) - l[j]) / rng >= 0.5 and (c[j] - l[j]) / rng >= 0.6:
                flags["rejection"] = True
            if d < 0 and (h[j] - max(o[j], c[j])) / rng >= 0.5 and (h[j] - c[j]) / rng >= 0.6:
                flags["rejection"] = True
        score = sum(WEIGHTS[k] for k, f in flags.items() if f)
        score -= 0.2 * len(opp)
        score = clamp(score, 0.0, 1.0)
        names = {
            "micro_choch": "1m CHoCH", "micro_bos": "1m BOS", "micro_sweep": "1m liquidity sweep", "delta_shift": "delta shift",
            "absorption": "1m absorption", "reclaim": "1m reclaim", "micro_fvg": "1m FVG", "book_imbalance": "bid/ask imbalance",
            "momentum": "1m momentum", "rejection": "1m rejection candle", "micro_retest": "1m retest held",
        }
        trig = [names[k] for k, f in flags.items() if f]
        key_trigger = flags["micro_choch"] or flags["micro_bos"] or (flags["reclaim"] and flags["momentum"]) or (
            flags["micro_sweep"] and flags["delta_shift"]) or (flags["rejection"] and flags["delta_shift"])
        confirmed = score >= threshold and key_trigger and not any("CHoCH" in x for x in opp)
        return MicroConfirmation(d, score, confirmed, trig, opp, flags)


# ==================================================================================================
# qse.analysis.mtf
# Multi-Timeframe Engine: 15m short-term trend, 1h market structure, 4h big picture.
# ==================================================================================================

TF_W = {"15m": 0.35, "1h": 0.40, "4h": 0.25}


@dataclass(slots=True)
class TFSummary:
    tf: str
    trend: int
    ema_trend: int
    rsi: float
    premium_discount: float
    last_event: str
    bias: float
    atr: float
    price_vs_ema200: int


@dataclass(slots=True)
class MTFContext:
    summaries: dict[str, TFSummary] = field(default_factory=dict)

    def alignment(self, direction: int) -> float:
        """Weighted agreement of HTF biases with ``direction`` in [-1, 1]."""
        tot = 0.0
        wsum = 0.0
        for tf, s in self.summaries.items():
            w = TF_W.get(tf, 0.2)
            tot += w * s.bias * direction
            wsum += w
        return tot / wsum if wsum > 0 else 0.0

    def location(self, direction: int) -> float:
        """+ when buying in 1h discount / selling in 1h premium, - when the opposite."""
        s = self.summaries.get("1h") or self.summaries.get("15m")
        if s is None:
            return 0.0
        pd = s.premium_discount
        return clamp((0.5 - pd) * 2.0 * direction, -1.0, 1.0)

    def htf_trend(self) -> int:
        s = self.summaries.get("1h")
        return s.trend if s else 0

    def describe(self, direction: int) -> list[str]:
        out = []
        for tf in ("15m", "1h", "4h"):
            s = self.summaries.get(tf)
            if s is None:
                continue
            word = "bullish" if s.bias > 0.25 else ("bearish" if s.bias < -0.25 else "neutral")
            out.append(f"{tf} {word}")
        return out


class MTFEngine:
    def summarize(self, tf: str, view: BarView, st: StructureState) -> TFSummary:
        e20, e50, e200 = view.last("ema20"), view.last("ema50"), view.last("ema200")
        px = float(view.c[-1]) if len(view) else float("nan")
        ema_trend = 0
        if math.isfinite(e20) and math.isfinite(e50):
            ema_trend = 1 if (e20 > e50 and px > e20) else (-1 if (e20 < e50 and px < e20) else 0)
        rsi = view.last("rsi")
        ev = st.last_event()
        ev_s = f"{ev.kind}{'+' if ev.direction > 0 else '-'}" if ev else ""
        mom = 0.0
        if math.isfinite(rsi):
            mom = clamp((rsi - 50.0) / 25.0, -1.0, 1.0)
        bias = clamp(0.5 * st.trend + 0.3 * ema_trend + 0.2 * mom, -1.0, 1.0)
        p200 = (1 if px > e200 else -1) if math.isfinite(e200) else 0
        return TFSummary(tf, st.trend, ema_trend, rsi, st.premium_discount, ev_s, bias, view.atr_last(), p200)

    def build(self, items: dict[str, tuple[BarView, StructureState]]) -> MTFContext:
        ctx = MTFContext()
        for tf, (v, st) in items.items():
            if len(v) >= 30:
                ctx.summaries[tf] = self.summarize(tf, v, st)
        return ctx


# ==================================================================================================
# qse.analysis.patterns
# Pattern Recognition Engine.
# ==================================================================================================

@dataclass(slots=True)
class Pattern:
    name: str
    direction: int
    status: str  # forming | confirmed | failed
    start_idx: int
    end_idx: int
    breakout_level: float
    invalidation: float
    target: float | None
    quality: float
    confirm_idx: int = -1
    notes: list[str] = field(default_factory=list)

    def bars_since_confirm(self, now_idx: int) -> int:
        return now_idx - self.confirm_idx if self.confirm_idx >= 0 else 10**9


def _break_quality(view: BarView, j: int, direction: int) -> float:
    v, tb, o, c, h, l = view.v, view.tb, view.o, view.c, view.h, view.l
    vs = view.col("vol_sma20")[j]
    rvol = v[j] / vs if math.isfinite(vs) and vs > 0 else 1.0
    dr = (2 * tb[j] - v[j]) / v[j] if v[j] > 0 else 0.0
    rng = max(h[j] - l[j], 1e-12)
    body = (c[j] - o[j]) * direction / rng
    return clamp(0.4 * clamp((rvol - 0.8) / 1.2, 0, 1) + 0.35 * clamp(dr * direction / 0.25 + 0.3, 0, 1) + 0.25 * clamp(body, 0, 1), 0, 1)


class PatternEngine:
    def analyze(self, view: BarView, st: StructureState) -> list[Pattern]:
        n = len(view)
        if n < 60:
            return []
        a = view.atr_last()
        if not (a > 0):
            return []
        out: list[Pattern] = []
        for d in (1, -1):
            p = self._flag(view, a, d)
            if p:
                out.append(p)
        out.extend(self._converging(view, st, a))
        out.extend(self._double(view, st, a))
        out.extend(self._head_shoulders(view, st, a))
        out.extend(self._rounded(view, a))
        out.extend(self._range_break(view, st, a))
        out.extend(self._squeeze(view, a))
        out.extend(self._structure_derived(st))
        out.extend(self._trendline(view, st, a))
        out.extend(self._hikkake(view, a))
        return out

    # ------------------------------------------------------------------ hikkake (inside bar false breakout)
    def _hikkake(self, view: BarView, a: float, max_wait: int = 3, fresh: int = 2) -> list[Pattern]:
        """Inside bar (k) of a mother bar (k-1), a false breakout bar (k+1) that breaks the inside bar on one
        side only, then a close back beyond the inside bar's *opposite* extreme within ``max_wait`` bars.

        Bullish: the false break goes down (lower high and lower low than the inside bar) and a later close
        rises above the inside bar's high. Only fully closed bars are used; the pattern is reported while the
        confirming close is at most ``fresh`` bars old.
        """
        n = len(view)
        base = view.base
        h, l, c = view.h, view.l, view.c
        out: list[Pattern] = []
        for k in range(max(1, n - 2 - max_wait - fresh), n - 2):
            if not (h[k] < h[k - 1] and l[k] > l[k - 1]):
                continue  # k is not an inside bar
            mother = h[k - 1] - l[k - 1]
            if mother < 0.6 * a or (h[k] - l[k]) < 0.15 * a:
                continue
            f = k + 1
            for d in (1, -1):
                false_break = (h[f] < h[k] and l[f] < l[k]) if d > 0 else (l[f] > l[k] and h[f] > h[k])
                if not false_break:
                    continue
                trig = h[k] if d > 0 else l[k]
                for j in range(f + 1, min(n, f + 1 + max_wait)):
                    if (c[j] - trig) * d > 0:
                        if n - 1 - j > fresh:
                            break
                        ext = float(l[f:j + 1].min()) if d > 0 else float(h[f:j + 1].max())
                        depth = (l[k] - ext) / a if d > 0 else (ext - h[k]) / a
                        q = 0.45 * _break_quality(view, j, d) + 0.3 * clamp(depth / 0.8, 0, 1) + 0.25 * clamp(mother / (2 * a), 0, 1)
                        name = ("bull_" if d > 0 else "bear_") + "hikkake"
                        out.append(Pattern(name, d, "confirmed", base + k - 1, base + j, float(trig), ext, float(trig + d * mother), q,
                                           base + j, [f"inside bar {base + k}, false break {depth:.2f} ATR, confirmed after {j - f} bar(s)"]))
                        break
        return out

    # ------------------------------------------------------------------ flags / pennants
    def _flag(self, view: BarView, a: float, d: int) -> Pattern | None:
        n = len(view)
        base = view.base
        h, l, c, v, tb = view.h, view.l, view.c, view.v, view.tb
        look = 40
        seg_start = n - look
        ext = h if d > 0 else l
        sl = slice(seg_start, n - 3)
        if d > 0:
            top_rel = int(np.argmax(ext[sl])) + seg_start
        else:
            top_rel = int(np.argmin(ext[sl])) + seg_start
        k_cons = n - 1 - top_rel
        if k_cons < 4 or k_cons > 25:
            return None
        pole_lo = max(0, top_rel - 12)
        if d > 0:
            st_rel = int(np.argmin(l[pole_lo : top_rel + 1])) + pole_lo
            height = h[top_rel] - l[st_rel]
        else:
            st_rel = int(np.argmax(h[pole_lo : top_rel + 1])) + pole_lo
            height = h[st_rel] - l[top_rel]
        if height < 3.0 * a or top_rel - st_rel < 2:
            return None
        pv = float(v[st_rel : top_rel + 1].sum())
        pole_delta = float((2 * tb[st_rel : top_rel + 1] - v[st_rel : top_rel + 1]).sum() / pv) if pv > 0 else 0.0
        if pole_delta * d < 0:
            return None
        best: Pattern | None = None
        # evaluate breakout on each of the last 3 bars, consolidation = bars before it
        for j in range(n - 3, n):
            cs, ce = top_rel + 1, j  # consolidation [cs, ce)
            if ce - cs < 4:
                continue
            ch, cl = h[cs:ce], l[cs:ce]
            if d > 0:
                retr = (h[top_rel] - cl.min()) / height
            else:
                retr = (ch.max() - l[top_rel]) / height
            if retr > 0.5 or (ch.max() - cl.min()) > 0.65 * height:
                continue
            x = np.arange(ce - cs, dtype=float)
            su, iu, r2u = linreg(ch, x)
            sl_, il, r2l = linreg(cl, x)
            su_n, sl_n = su / a, sl_ / a
            parallel = abs(su_n - sl_n) <= 0.09
            if d > 0:
                is_flag = parallel and su_n <= 0.04 and sl_n <= 0.04
                is_pennant = su_n < -0.01 and sl_n > 0.01
            else:
                is_flag = parallel and su_n >= -0.04 and sl_n >= -0.04
                is_pennant = su_n < -0.01 and sl_n > 0.01
            if not (is_flag or is_pennant):
                continue
            cons_vol = float(v[cs:ce].mean())
            pole_vol = float(v[st_rel : top_rel + 1].mean())
            vol_ok = cons_vol <= 0.85 * pole_vol
            xb = float(ce - cs)
            upper = iu + su * xb
            lower = il + sl_ * xb
            name = ("bull_" if d > 0 else "bear_") + ("flag" if is_flag else "pennant")
            level = upper if d > 0 else lower
            broke = (c[j] > upper + 0.1 * a) if d > 0 else (c[j] < lower - 0.1 * a)
            inval = float(cl.min()) if d > 0 else float(ch.max())
            q = 0.35 * (1.0 if vol_ok else 0.3) + 0.25 * clamp(1.0 - retr / 0.5, 0, 1) + 0.2 * clamp(height / (6 * a), 0, 1) + 0.2 * clamp(pole_delta * d / 0.2, 0, 1)
            status = "forming"
            confirm = -1
            if broke:
                bq = _break_quality(view, j, d)
                q = 0.6 * q + 0.4 * bq
                status = "confirmed"
                confirm = base + j
            # failure: close beyond invalidation after the breakout / during formation
            if (d > 0 and c[-1] < inval) or (d < 0 and c[-1] > inval):
                status = "failed"
            p = Pattern(name, d, status, base + st_rel, base + j, float(level), inval, float(level + d * height), q, confirm,
                        [f"pole {height / a:.1f} ATR, retrace {retr * 100:.0f}%, vol ratio {cons_vol / max(pole_vol, 1e-12):.2f}"])
            if best is None or (p.status == "confirmed" and best.status != "confirmed") or p.quality > best.quality:
                best = p
        return best

    # ------------------------------------------------------------------ triangles / wedges / channels
    def _converging(self, view: BarView, st: StructureState, a: float) -> list[Pattern]:
        n = len(view)
        base = view.base
        now = base + n - 1
        sw = [s for s in (st.swings + st.internal_swings) if now - s.idx <= 90]
        highs = sorted({s.idx: s for s in sw if s.kind == "H"}.values(), key=lambda s: s.idx)[-4:]
        lows = sorted({s.idx: s for s in sw if s.kind == "L"}.values(), key=lambda s: s.idx)[-4:]
        if len(highs) < 2 or len(lows) < 2:
            return []
        xh = np.array([s.idx for s in highs], float)
        yh = np.array([s.price for s in highs])
        xl = np.array([s.idx for s in lows], float)
        yl = np.array([s.price for s in lows])
        su, iu, _ = linreg(yh, xh)
        sl, il, _ = linreg(yl, xl)
        if np.abs(yh - (su * xh + iu)).max() > 0.4 * a or np.abs(yl - (sl * xl + il)).max() > 0.4 * a:
            return []
        su_n, sl_n = su / a, sl / a
        start = int(min(xh[0], xl[0]))
        w_start = (su * start + iu) - (sl * start + il)
        w_end = (su * now + iu) - (sl * now + il)
        if w_start <= 0 or w_end <= 0:
            return []
        flat = 0.012
        name, bias = None, 0
        converging = w_end < 0.8 * w_start
        if abs(su_n) < flat and sl_n > 0.02 and converging:
            name, bias = "ascending_triangle", 1
        elif abs(sl_n) < flat and su_n < -0.02 and converging:
            name, bias = "descending_triangle", -1
        elif su_n < -flat and sl_n > flat and converging:
            name, bias = "symmetrical_triangle", 0
        elif su_n > 0 and sl_n > 0 and sl_n > su_n and converging:
            name, bias = "rising_wedge", -1
        elif su_n < 0 and sl_n < 0 and su_n < sl_n and converging:
            name, bias = "falling_wedge", 1
        elif su_n > flat and sl_n > flat and abs(su_n - sl_n) < 0.015:
            name, bias = "channel_up", 0
        elif su_n < -flat and sl_n < -flat and abs(su_n - sl_n) < 0.015:
            name, bias = "channel_down", 0
        if name is None:
            return []
        touches = len(highs) + len(lows)
        geom_q = clamp((touches - 3) / 4.0, 0.2, 1.0)
        out: list[Pattern] = []
        c = view.c
        for j in range(n - 3, n):
            x = base + j
            up, lo = su * x + iu, sl * x + il
            for d in (1, -1):
                broke = c[j] > up + 0.1 * a if d > 0 else c[j] < lo - 0.1 * a
                if not broke:
                    continue
                bq = _break_quality(view, j, d)
                align = 1.0 if bias == d else (0.6 if bias == 0 else 0.35)
                height = w_start
                inval = lo if d > 0 else up
                status = "confirmed"
                later = c[j + 1 :]
                if later.size and ((d > 0 and (later < up - 0.05 * a).any()) or (d < 0 and (later > lo + 0.05 * a).any())):
                    status = "failed"
                out.append(Pattern(f"{name}_break{'out' if d > 0 else 'down'}", d, status, base + start, x,
                                   float(up if d > 0 else lo), float(inval), float((up if d > 0 else lo) + d * height),
                                   0.4 * geom_q + 0.35 * bq + 0.25 * align, x,
                                   [f"{name}: {touches} touches, slopes {su_n:+.3f}/{sl_n:+.3f} ATR/bar"]))
                return out
        # forming: report bias with current boundaries
        if bias != 0:
            up, lo = su * now + iu, sl * now + il
            out.append(Pattern(name, bias, "forming", base + start, now, float(up if bias > 0 else lo),
                               float(lo if bias > 0 else up), float((up if bias > 0 else lo) + bias * w_start), 0.4 * geom_q, -1,
                               [f"{name} forming ({touches} touches)"]))
        return out

    # ------------------------------------------------------------------ double top / bottom
    def _double(self, view: BarView, st: StructureState, a: float) -> list[Pattern]:
        out: list[Pattern] = []
        n = len(view)
        base = view.base
        c, h, l, v = view.c, view.h, view.l, view.v
        rsi = view.col("rsi")
        for kind, d in (("H", -1), ("L", 1)):
            sw = [s for s in st.swings if s.kind == kind and 0 <= s.idx - base < n]
            if len(sw) < 2:
                continue
            s1, s2 = sw[-2], sw[-1]
            if abs(s1.price - s2.price) > 0.35 * a or s2.idx - s1.idx < 6:
                continue
            i1, i2 = s1.idx - base, s2.idx - base
            if d < 0:
                neck = float(l[i1:i2 + 1].min())
                depth = min(s1.price, s2.price) - neck
                peak = max(s1.price, s2.price)
            else:
                neck = float(h[i1:i2 + 1].max())
                depth = neck - max(s1.price, s2.price)
                peak = min(s1.price, s2.price)
            if depth < 1.5 * a:
                continue
            q = 0.3
            if v[i2] < v[i1]:
                q += 0.15
            if math.isfinite(rsi[i1]) and math.isfinite(rsi[i2]) and (rsi[i2] - rsi[i1]) * d > 0:
                q += 0.2
            status, confirm = "forming", -1
            for j in range(max(i2 + 1, n - 3), n):
                if (d < 0 and c[j] < neck - 0.05 * a) or (d > 0 and c[j] > neck + 0.05 * a):
                    status, confirm = "confirmed", base + j
                    q += 0.35 * _break_quality(view, j, d)
                    break
            if (d < 0 and c[-1] > peak + 0.1 * a) or (d > 0 and c[-1] < peak - 0.1 * a):
                status = "failed"
            name = "double_top" if d < 0 else "double_bottom"
            out.append(Pattern(name, d, status, s1.idx, base + n - 1, neck, peak - d * 0.1 * a,
                               neck + d * depth, clamp(q, 0, 1), confirm, [f"{name}: depth {depth / a:.1f} ATR"]))
        return out

    # ------------------------------------------------------------------ head & shoulders
    def _head_shoulders(self, view: BarView, st: StructureState, a: float) -> list[Pattern]:
        out: list[Pattern] = []
        sw = st.swings
        n = len(view)
        base = view.base
        c = view.c
        if len(sw) < 5:
            return out
        for d in (-1, 1):
            kind = "H" if d < 0 else "L"
            seq = sw[-6:]
            ext = [s for s in seq if s.kind == kind]
            opp = [s for s in seq if s.kind != kind]
            if len(ext) < 3 or len(opp) < 2:
                continue
            ls, hd, rs = ext[-3], ext[-2], ext[-1]
            if d < 0:
                ok = hd.price > ls.price + 0.5 * a and hd.price > rs.price + 0.5 * a
            else:
                ok = hd.price < ls.price - 0.5 * a and hd.price < rs.price - 0.5 * a
            if not ok or abs(ls.price - rs.price) > 1.2 * a:
                continue
            troughs = [s for s in opp if ls.idx < s.idx < rs.idx]
            if len(troughs) < 2:
                continue
            t1, t2 = troughs[0], troughs[-1]
            slope = (t2.price - t1.price) / max(1, t2.idx - t1.idx)
            neck_now = t2.price + slope * (base + n - 1 - t2.idx)
            neck_head = t1.price + slope * (hd.idx - t1.idx)
            height = abs(hd.price - neck_head)
            status, confirm, q = "forming", -1, 0.4
            for j in range(max(rs.idx - base + 1, n - 3), n):
                nk = t2.price + slope * (base + j - t2.idx)
                if (d < 0 and c[j] < nk - 0.05 * a) or (d > 0 and c[j] > nk + 0.05 * a):
                    status, confirm = "confirmed", base + j
                    q += 0.4 * _break_quality(view, j, d)
                    break
            if (d < 0 and c[-1] > rs.price) or (d > 0 and c[-1] < rs.price):
                status = "failed"
            name = "head_and_shoulders" if d < 0 else "inverse_head_and_shoulders"
            out.append(Pattern(name, d, status, ls.idx, base + n - 1, float(neck_now), float(rs.price - d * 0.15 * a),
                               float(neck_now + d * height), clamp(q, 0, 1), confirm, [f"{name}: height {height / a:.1f} ATR"]))
        return out

    # ------------------------------------------------------------------ rounded bottom / top
    def _rounded(self, view: BarView, a: float) -> list[Pattern]:
        n = len(view)
        W = 60
        if n < W + 5:
            return []
        base = view.base
        y = view.c[-W:]
        x = np.arange(W, dtype=float)
        coef = np.polyfit(x, y, 2)
        fit = np.polyval(coef, x)
        ss_res = float(((y - fit) ** 2).sum())
        ss_tot = float(((y - y.mean()) ** 2).sum())
        r2 = 1 - ss_res / ss_tot if ss_tot > 0 else 0.0
        if r2 < 0.75 or coef[0] == 0:
            return []
        vx = -coef[1] / (2 * coef[0])
        if not (0.25 * W <= vx <= 0.75 * W):
            return []
        d = 1 if coef[0] > 0 else -1
        rim = float(y[:10].max()) if d > 0 else float(y[:10].min())
        depth = abs(rim - float(np.polyval(coef, vx)))
        if depth < 2.0 * a:
            return []
        last = float(y[-1])
        status = "confirmed" if (last - rim) * d > 0.05 * a else "forming"
        name = "rounded_bottom" if d > 0 else "rounded_top"
        return [Pattern(name, d, status, base + n - W, base + n - 1, rim, float(np.polyval(coef, vx)),
                        rim + d * depth * 0.6, clamp(0.3 + 0.5 * (r2 - 0.75) / 0.25, 0, 0.8),
                        base + n - 1 if status == "confirmed" else -1, [f"{name}: R²={r2:.2f}, depth {depth / a:.1f} ATR"])]

    # ------------------------------------------------------------------ range breakout / breakdown
    def _range_break(self, view: BarView, st: StructureState, a: float) -> list[Pattern]:
        r = st.range
        if r is None:
            # a range that just broke is no longer "current": look at the previous window
            return []
        n = len(view)
        base = view.base
        c = view.c
        out = []
        for j in range(n - 3, n):
            for d in (1, -1):
                lvl = r.high if d > 0 else r.low
                if (c[j] - lvl) * d > 0.15 * a:
                    bq = _break_quality(view, j, d)
                    later = c[j + 1 :]
                    failed = bool(later.size and ((later - lvl) * d < -0.05 * a).any())
                    out.append(Pattern("range_breakout" if d > 0 else "range_breakdown", d, "failed" if failed else "confirmed",
                                       r.start_idx, base + j, lvl, r.mid, lvl + d * (r.high - r.low), 0.45 + 0.45 * bq,
                                       base + j, [f"range {r.width_atr:.1f} ATR wide"]))
                    return out
        return out

    # ------------------------------------------------------------------ squeeze / compression breakout
    def _squeeze(self, view: BarView, a: float) -> list[Pattern]:
        n = len(view)
        base = view.base
        sq = view.col("squeeze")
        c, h, l = view.c, view.h, view.l
        out: list[Pattern] = []
        for j in range(n - 3, n):
            run = 0
            k = j - 1
            while k >= 0 and sq[k] == 1.0:
                run += 1
                k -= 1
            if run < 6:
                continue
            box_hi = float(h[k + 1 : j].max())
            box_lo = float(l[k + 1 : j].min())
            for d in (1, -1):
                lvl = box_hi if d > 0 else box_lo
                if (c[j] - lvl) * d > 0.05 * a:
                    bq = _break_quality(view, j, d)
                    later = c[j + 1 :]
                    failed = bool(later.size and ((later - lvl) * d < -0.1 * a).any())
                    out.append(Pattern("volatility_squeeze_release", d, "failed" if failed else "confirmed", base + k + 1, base + j,
                                       lvl, 0.5 * (box_hi + box_lo), lvl + d * max(box_hi - box_lo, 1.5 * a), 0.4 + 0.5 * bq,
                                       base + j, [f"squeeze {run} bars, box {(box_hi - box_lo) / a:.1f} ATR"]))
                    return out
        # structure-based compression box (last 12 bars tight relative to long ATR)
        if n >= 112:
            long_atr = float(np.nanmean(view.atr[-100:]))
            for j in range(n - 2, n):
                bh, bl = float(h[j - 12 : j].max()), float(l[j - 12 : j].min())
                if bh - bl <= 2.0 * long_atr:
                    for d in (1, -1):
                        lvl = bh if d > 0 else bl
                        if (c[j] - lvl) * d > 0.1 * a:
                            bq = _break_quality(view, j, d)
                            out.append(Pattern("compression_breakout", d, "confirmed", base + j - 12, base + j, lvl,
                                               0.5 * (bh + bl), lvl + d * max(bh - bl, 1.5 * a), 0.35 + 0.5 * bq, base + j,
                                               [f"12-bar box {(bh - bl) / long_atr:.1f}x long ATR"]))
                            return out
        return out

    # ------------------------------------------------------------------ failed breakout / breakout retest
    @staticmethod
    def _structure_derived(st: StructureState) -> list[Pattern]:
        out = []
        now = st.now_idx
        for ev in st.events[-6:]:
            if ev.failed and now - ev.failed_idx <= 4:
                out.append(Pattern("failed_breakout" if ev.direction > 0 else "failed_breakdown", -ev.direction, "confirmed",
                                   ev.idx, ev.failed_idx, ev.level, ev.level + ev.direction * (ev.max_excursion_atr + 0.2) * st.atr,
                                   None, 0.5 + 0.3 * (1 - ev.quality), ev.failed_idx,
                                   [f"{ev.kind} {('up' if ev.direction > 0 else 'down')} failed back through {ev.level:.6g}"]))
            if ev.retested and ev.retest_held and now - ev.retest_idx <= 4 and not ev.failed:
                out.append(Pattern("breakout_retest", ev.direction, "confirmed", ev.idx, ev.retest_idx, ev.level,
                                   ev.level - ev.direction * 0.4 * st.atr, None, 0.45 + 0.4 * ev.quality, ev.retest_idx,
                                   [f"{ev.kind} level {ev.level:.6g} retested and held"]))
        return out

    # ------------------------------------------------------------------ trendline break
    def _trendline(self, view: BarView, st: StructureState, a: float) -> list[Pattern]:
        out: list[Pattern] = []
        n = len(view)
        base = view.base
        c = view.c
        now = base + n - 1
        for kind, d in (("L", -1), ("H", 1)):
            pts: list[Swing] = [s for s in st.swings if s.kind == kind and now - s.idx <= 120][-3:]
            if len(pts) < 2:
                continue
            # rising lows (kind L) or falling highs (kind H)
            mono = all((pts[i].price > pts[i - 1].price) if kind == "L" else (pts[i].price < pts[i - 1].price) for i in range(1, len(pts)))
            if not mono:
                continue
            x = np.array([p.idx for p in pts], float)
            y = np.array([p.price for p in pts])
            s, i0, _ = linreg(y, x)
            if len(pts) == 3 and np.abs(y - (s * x + i0)).max() > 0.5 * a:
                continue
            for j in range(n - 3, n):
                line = s * (base + j) + i0
                prev_line = s * (base + j - 1) + i0
                if d < 0 and c[j] < line - 0.1 * a and c[j - 1] >= prev_line - 0.05 * a:
                    out.append(Pattern("trendline_break", -1, "confirmed", pts[0].idx, base + j, float(line), float(max(view.h[j - 3 : j + 1])),
                                       None, 0.35 + 0.4 * _break_quality(view, j, -1) + 0.1 * (len(pts) - 2), base + j,
                                       [f"rising trendline ({len(pts)} touches) broken"]))
                    break
                if d > 0 and c[j] > line + 0.1 * a and c[j - 1] <= prev_line + 0.05 * a:
                    out.append(Pattern("trendline_break", 1, "confirmed", pts[0].idx, base + j, float(line), float(min(view.l[j - 3 : j + 1])),
                                       None, 0.35 + 0.4 * _break_quality(view, j, 1) + 0.1 * (len(pts) - 2), base + j,
                                       [f"falling trendline ({len(pts)} touches) broken"]))
                    break
        return out


# ==================================================================================================
# qse.analysis.regime
# Market Regime Engine.
# ==================================================================================================

@dataclass(slots=True)
class RegimeState:
    regime: Regime
    vol_regime: VolRegime
    trend_score: float
    confidence: float
    adx: float
    er: float
    bbw_pct: float
    atr_pct_pct: float
    changed: bool = False
    previous: Regime | None = None
    features: dict[str, float] = field(default_factory=dict)

    @property
    def label(self) -> str:
        names = {
            Regime.STRONG_BULL: "STRONG BULLISH TREND", Regime.WEAK_BULL: "BULLISH TREND",
            Regime.STRONG_BEAR: "STRONG BEARISH TREND", Regime.WEAK_BEAR: "BEARISH TREND",
            Regime.SIDEWAYS: "SIDEWAYS", Regime.ACCUMULATION: "ACCUMULATION",
            Regime.DISTRIBUTION: "DISTRIBUTION", Regime.TRANSITIONAL: "TRANSITIONAL",
        }
        s = names[self.regime]
        if self.vol_regime in (VolRegime.COMPRESSION, VolRegime.EXPANSION, VolRegime.HIGH):
            s += " / " + self.vol_regime.value.replace("_", " ")
        return s


class RegimeEngine:
    def __init__(self, cfg: AnalysisConfig) -> None:
        self.cfg = cfg
        self._last: dict[str, Regime] = {}

    def analyze(self, symbol: str, view: BarView, st: StructureState, htf_trend: int = 0, flow_bias_slope: float = 0.0,
                remember: bool = True) -> RegimeState:
        cfg = self.cfg
        n = len(view)
        last = view.last
        adx, pdi, mdi = last("adx"), last("pdi"), last("mdi")
        adx = adx if math.isfinite(adx) else 15.0
        di_sum = (pdi + mdi) if math.isfinite(pdi) and math.isfinite(mdi) else 0.0
        adx_dir = ((pdi - mdi) / di_sum if di_sum > 0 else 0.0) * clamp((adx - 15.0) / 20.0, 0.0, 1.0)
        emas = [last(k) for k in ("ema9", "ema20", "ema50", "ema100")]
        align = 0.0
        if all(math.isfinite(e) for e in emas):
            pairs = [(emas[i], emas[i + 1]) for i in range(3)]
            align = sum(1.0 if x > y else -1.0 for x, y in pairs) / 3.0
        a = view.atr_last()
        e20 = view.col("ema20")
        slope = 0.0
        if n > 11 and math.isfinite(e20[-11]) and a > 0:
            slope = clamp((e20[-1] - e20[-11]) / 10.0 / a / 0.12, -1.0, 1.0)
        er = last("er10")
        er = er if math.isfinite(er) else 0.3
        roc = last("roc10")
        er_dir = er * (1.0 if (math.isfinite(roc) and roc > 0) else -1.0)
        e200 = last("ema200")
        px = float(view.c[-1]) if n else float("nan")
        above200 = (1.0 if px > e200 else -1.0) if math.isfinite(e200) else 0.0
        ev = st.last_event()
        struct = float(st.trend) * (0.6 + 0.4 * (ev.quality if ev else 0.0))
        score = clamp(0.25 * adx_dir + 0.18 * align + 0.20 * slope + 0.22 * struct + 0.10 * er_dir + 0.05 * above200, -1.0, 1.0)

        bbw_pct = percentile_of_last(view.col("bbw"), 200)
        atrp_pct = percentile_of_last(view.col("atr_pct"), 200)
        # --- trend regime
        recent_choch = any(e.kind == "CHOCH" and st.now_idx - e.idx <= 8 for e in st.events)
        conflict = (np.sign(score) != st.trend and st.trend != 0 and abs(score) > 0.3) or (
            htf_trend != 0 and st.trend != 0 and htf_trend != st.trend and abs(score) > 0.45
        )
        if recent_choch or conflict:
            regime = Regime.TRANSITIONAL
        elif abs(score) >= 0.55 and adx >= cfg.adx_strong:
            regime = Regime.STRONG_BULL if score > 0 else Regime.STRONG_BEAR
        elif abs(score) >= 0.28 and adx >= 0.8 * cfg.adx_trend:
            regime = Regime.WEAK_BULL if score > 0 else Regime.WEAK_BEAR
        else:
            obv = view.col("obv")
            obv_slope = 0.0
            if n > 48:
                rng = float(np.nanmax(np.abs(np.diff(obv[-48:])))) or 1.0
                obv_slope = (obv[-1] - obv[-48]) / (48 * rng)
            flow_slope = flow_bias_slope + obv_slope
            pos = st.range.position(px) if st.range else st.premium_discount
            if flow_slope > 0.12 and pos <= 0.6:
                regime = Regime.ACCUMULATION
            elif flow_slope < -0.12 and pos >= 0.4:
                regime = Regime.DISTRIBUTION
            else:
                regime = Regime.SIDEWAYS
        # --- volatility regime
        bbw = view.col("bbw")
        sq = view.col("squeeze")
        sq_run = 0
        for x in sq[::-1]:
            if x == 1.0:
                sq_run += 1
            else:
                break
        bbw_rising = n > 11 and math.isfinite(bbw[-11]) and bbw[-1] > 1.5 * bbw[-11]
        if (bbw_rising and bbw_pct >= 60) or (st.expansion and bbw_pct >= 50):
            vreg = VolRegime.EXPANSION
        elif bbw_pct <= cfg.compression_bbw_pct or sq_run >= 6 or st.compression:
            vreg = VolRegime.COMPRESSION
        elif atrp_pct >= cfg.high_vol_atr_pct:
            vreg = VolRegime.HIGH
        elif atrp_pct <= cfg.low_vol_atr_pct:
            vreg = VolRegime.LOW
        else:
            vreg = VolRegime.NORMAL
        conf = clamp(0.4 + 0.6 * abs(score), 0.0, 1.0) if regime.trend_sign else clamp(0.8 - abs(score), 0.2, 1.0)
        if regime is Regime.TRANSITIONAL:
            conf = 0.4
        prev = self._last.get(symbol)
        changed = prev is not None and prev != regime
        if remember:
            self._last[symbol] = regime
        return RegimeState(regime, vreg, score, conf, adx, er, bbw_pct, atrp_pct, changed, prev,
                           {"adx_dir": adx_dir, "ema_align": align, "slope": slope, "struct": struct, "er_dir": er_dir,
                            "squeeze_run": float(sq_run)})


# Strategy x regime fit. Values multiply a setup's attractiveness; 0 disables.
# Keys: "with_strong", "with_weak", "counter_strong", "counter_weak", "sideways", "accumulation_long",
# "distribution_short", "transitional", and vol modifiers "compression", "expansion", "high_vol".
DEFAULT_REGIME_FIT: dict[str, dict[str, float]] = {
    "liquidity_sweep_reclaim": {"with_strong": 1.1, "with_weak": 1.1, "counter_strong": 0.35, "counter_weak": 0.85, "sideways": 1.15, "transitional": 1.0},
    "structure_shift_retrace": {"with_strong": 0.9, "with_weak": 1.0, "counter_strong": 0.3, "counter_weak": 0.9, "sideways": 1.0, "transitional": 1.15},
    "breakout_retest": {"with_strong": 1.15, "with_weak": 1.1, "counter_strong": 0.2, "counter_weak": 0.6, "sideways": 0.8, "transitional": 0.8},
    "trend_pullback": {"with_strong": 1.2, "with_weak": 1.05, "counter_strong": 0.0, "counter_weak": 0.0, "sideways": 0.35, "transitional": 0.5},
    "fvg_continuation": {"with_strong": 1.15, "with_weak": 1.05, "counter_strong": 0.0, "counter_weak": 0.3, "sideways": 0.6, "transitional": 0.7},
    "orderflow_absorption": {"with_strong": 1.0, "with_weak": 1.0, "counter_strong": 0.45, "counter_weak": 0.9, "sideways": 1.1, "transitional": 1.0},
    "range_reversal": {"with_strong": 0.3, "with_weak": 0.6, "counter_strong": 0.05, "counter_weak": 0.4, "sideways": 1.25, "transitional": 0.7},
    "compression_breakout": {"with_strong": 1.0, "with_weak": 1.0, "counter_strong": 0.3, "counter_weak": 0.7, "sideways": 1.0, "transitional": 0.9, "compression": 1.25},
    "flag_continuation": {"with_strong": 1.2, "with_weak": 1.05, "counter_strong": 0.0, "counter_weak": 0.2, "sideways": 0.5, "transitional": 0.6},
    "vwap_reclaim": {"with_strong": 1.0, "with_weak": 1.05, "counter_strong": 0.25, "counter_weak": 0.8, "sideways": 1.05, "transitional": 1.0},
    "demand_supply_reaction": {"with_strong": 1.1, "with_weak": 1.05, "counter_strong": 0.25, "counter_weak": 0.75, "sideways": 1.0, "transitional": 0.85},
    "pattern_breakout": {"with_strong": 1.1, "with_weak": 1.05, "counter_strong": 0.3, "counter_weak": 0.8, "sideways": 0.95, "transitional": 1.0},
    # reversal patterns: neutral fit, only strong opposing trends are discounted
    "harmonic_bat": {"with_strong": 1.0, "with_weak": 1.0, "counter_strong": 0.5, "counter_weak": 0.9, "sideways": 1.1, "transitional": 1.0},
    "harmonic_abcd": {"with_strong": 1.0, "with_weak": 1.0, "counter_strong": 0.5, "counter_weak": 0.9, "sideways": 1.1, "transitional": 1.0},
    "harmonic_gartley": {"with_strong": 1.0, "with_weak": 1.0, "counter_strong": 0.5, "counter_weak": 0.9, "sideways": 1.1, "transitional": 1.0},
    "harmonic_butterfly_crab": {"with_strong": 1.0, "with_weak": 1.0, "counter_strong": 0.5, "counter_weak": 0.9, "sideways": 1.1, "transitional": 1.0},
    "hikkake": {"with_strong": 1.05, "with_weak": 1.0, "counter_strong": 0.5, "counter_weak": 0.9, "sideways": 1.05, "transitional": 1.0},
}


def regime_fit(strategy: str, direction: int, rs: RegimeState, overrides: dict[str, dict[str, float]] | None = None) -> float:
    table = dict(DEFAULT_REGIME_FIT.get(strategy, {}))
    if overrides and strategy in overrides:
        table.update(overrides[strategy])
    r = rs.regime
    ts = r.trend_sign
    if ts != 0:
        rel = "with" if ts == direction else "counter"
        key = f"{rel}_{'strong' if r.is_strong_trend else 'weak'}"
    elif r is Regime.TRANSITIONAL:
        key = "transitional"
    else:
        key = "sideways"
        if r is Regime.ACCUMULATION:
            key = "sideways"
            base = table.get(key, 1.0)
            return clamp(base * (1.1 if direction > 0 else 0.85), 0.0, 1.5)
        if r is Regime.DISTRIBUTION:
            base = table.get(key, 1.0)
            return clamp(base * (1.1 if direction < 0 else 0.85), 0.0, 1.5)
    fit = table.get(key, 1.0)
    if rs.vol_regime is VolRegime.COMPRESSION:
        fit *= table.get("compression", 1.0)
    elif rs.vol_regime is VolRegime.HIGH:
        fit *= table.get("high_vol", 0.95)
    return clamp(fit, 0.0, 1.5)


# ==================================================================================================
# qse.analytics.performance
# Performance Analytics: everything is computed from realised outcomes (never assumed).
# ==================================================================================================

@dataclass
class TradeOutcome:
    """Minimal outcome view used by the metrics (works for backtest results and live DB rows)."""

    id: str
    symbol: str
    direction: str
    strategy: str
    regime: str
    published_ts: int
    fill_ts: int | None
    close_ts: int | None
    state: str
    tp_hit: int
    n_targets: int
    r: float  # realised R (already scaled by risk multiplier); 0 if never filled
    mae_r: float = 0.0
    mfe_r: float = 0.0
    exits: list[tuple[int, float, float, str]] = field(default_factory=list)

    @property
    def filled(self) -> bool:
        return self.fill_ts is not None


def max_drawdown(curve: np.ndarray) -> float:
    if curve.size == 0:
        return 0.0
    peak = np.maximum.accumulate(np.concatenate([[0.0], curve]))
    dd = peak - np.concatenate([[0.0], curve])
    return float(dd.max())


def max_consecutive_losses(rs: Iterable[float]) -> int:
    best = cur = 0
    for r in rs:
        if r < 0:
            cur += 1
            best = max(best, cur)
        elif r > 0:
            cur = 0
    return best


def summarize(trades: list[TradeOutcome], account_risk_pct: float = 1.0) -> dict[str, Any]:
    published = len(trades)
    filled = [t for t in trades if t.filled and t.close_ts is not None]
    filled.sort(key=lambda t: t.close_ts or 0)
    rs = np.array([t.r for t in filled], dtype=float)
    n = rs.size
    out: dict[str, Any] = {"signals": published, "filled": n, "fill_rate": n / published if published else 0.0}
    states: dict[str, int] = defaultdict(int)
    for t in trades:
        states[t.state] += 1
    out["states"] = dict(states)
    if n == 0:
        return out
    wins, losses = rs[rs > 0], rs[rs < 0]
    gp, gl = float(wins.sum()), float(-losses.sum())
    curve = np.cumsum(rs)
    out.update(
        win_rate=float((rs > 0).mean()),
        loss_rate=float((rs < 0).mean()),
        breakeven_rate=float((rs == 0).mean()),
        profit_factor=gp / gl if gl > 0 else float("inf"),
        expectancy_r=float(rs.mean()),
        avg_win_r=float(wins.mean()) if wins.size else 0.0,
        avg_loss_r=float(losses.mean()) if losses.size else 0.0,
        net_r=float(rs.sum()),
        net_pnl_pct=float(rs.sum() * account_risk_pct),
        max_drawdown_r=max_drawdown(curve),
        max_drawdown_pct=max_drawdown(curve) * account_risk_pct,
        max_consecutive_losses=max_consecutive_losses(rs),
        tp1_hit_rate=float(np.mean([t.tp_hit >= 1 for t in filled])),
        tp2_hit_rate=float(np.mean([t.tp_hit >= 2 for t in filled if t.n_targets >= 2])) if any(t.n_targets >= 2 for t in filled) else 0.0,
        tp3_hit_rate=float(np.mean([t.tp_hit >= 3 for t in filled if t.n_targets >= 3])) if any(t.n_targets >= 3 for t in filled) else 0.0,
        stop_hit_rate=float(np.mean([t.state == "STOPPED" for t in filled])),
        avg_mae_r=float(np.mean([t.mae_r for t in filled])),
        avg_mfe_r=float(np.mean([t.mfe_r for t in filled])),
        sharpe_per_trade=float(rs.mean() / rs.std()) if rs.std() > 0 else 0.0,
    )
    t_tp, t_sl = [], []
    for t in filled:
        if t.fill_ts is None:
            continue
        for ts, _px, _fr, why in t.exits:
            if why == "TP1":
                t_tp.append((ts - t.fill_ts) / 60000)
                break
        if t.state == "STOPPED" and t.close_ts:
            t_sl.append((t.close_ts - t.fill_ts) / 60000)
    out["avg_minutes_to_tp1"] = float(np.mean(t_tp)) if t_tp else None
    out["avg_minutes_to_sl"] = float(np.mean(t_sl)) if t_sl else None
    return out


def breakdown(trades: list[TradeOutcome], key: str, account_risk_pct: float = 1.0) -> dict[str, dict[str, Any]]:
    groups: dict[str, list[TradeOutcome]] = defaultdict(list)
    for t in trades:
        groups[str(getattr(t, key))].append(t)
    return {k: summarize(v, account_risk_pct) for k, v in sorted(groups.items())}


def bootstrap_expectancy_ci(rs: np.ndarray, n_boot: int = 2000, alpha: float = 0.05, seed: int = 7) -> tuple[float, float]:
    if rs.size < 5:
        return float("nan"), float("nan")
    rng = np.random.default_rng(seed)
    means = rng.choice(rs, size=(n_boot, rs.size), replace=True).mean(axis=1)
    return float(np.quantile(means, alpha / 2)), float(np.quantile(means, 1 - alpha / 2))


def fmt(x: Any, nd: int = 3) -> str:
    if x is None:
        return "-"
    if isinstance(x, float):
        if math.isinf(x):
            return "inf"
        if math.isnan(x):
            return "nan"
        return f"{x:.{nd}f}"
    return str(x)


# ==================================================================================================
# qse.analytics.report
# Backtest / walk-forward report writer (Markdown + JSON + CSV).
# ==================================================================================================

KEYS = ("signals", "filled", "fill_rate", "win_rate", "loss_rate", "profit_factor", "expectancy_r", "net_r", "net_pnl_pct",
        "max_drawdown_r", "max_consecutive_losses", "tp1_hit_rate", "tp2_hit_rate", "tp3_hit_rate", "stop_hit_rate",
        "avg_mae_r", "avg_mfe_r", "avg_minutes_to_tp1", "avg_minutes_to_sl")


def _table(rows: dict[str, dict[str, Any]], cols: tuple[str, ...]) -> str:
    head = "| key | " + " | ".join(cols) + " |\n|---|" + "---|" * len(cols) + "\n"
    body = ""
    for k, m in rows.items():
        body += f"| {k} | " + " | ".join(fmt(m.get(c)) for c in cols) + " |\n"
    return head + body


def write_report(out_dir: str, title: str, meta: dict[str, Any], full_trades: list[TradeOutcome], folds: list, records: list,
                 account_risk_pct: float, model_info: dict[str, Any] | None = None) -> Path:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    full = summarize(full_trades, account_risk_pct)
    oos_trades = [t for f in folds for t in f.oos_trades]
    oos = summarize(oos_trades, account_risk_pct)
    rs = np.array([t.r for t in oos_trades if t.filled])
    ci = bootstrap_expectancy_ci(rs)
    cols = ("signals", "filled", "win_rate", "profit_factor", "expectancy_r", "net_r", "max_drawdown_r", "tp1_hit_rate")
    md = [f"# {title}\n"]
    md.append("> All numbers are measured on historical Binance USDT-M data (data.binance.vision) with fees, slippage, "
              "funding, trade-through limit fills and conservative intra-bar ordering. Past performance does not "
              "guarantee future results.\n")
    md.append("## Setup\n")
    for k, v in meta.items():
        md.append(f"- **{k}**: {v}")
    md.append("\n## Out-of-sample (walk-forward) — the honest estimate\n")
    md.append(_table({"OOS (all folds)": oos}, KEYS[:10]))
    md.append(f"\nBootstrap 95% CI of OOS expectancy: [{fmt(ci[0])}, {fmt(ci[1])}] R per filled trade (n={rs.size}).\n")
    pol_trades = [t for f in folds for t in f.policy_trades]
    pol = summarize(pol_trades, account_risk_pct)
    prs = np.array([t.r for t in pol_trades if t.filled])
    pci = bootstrap_expectancy_ci(prs)
    md.append("\n### Deployed live policy, out-of-sample\n")
    md.append("Configured tradable threshold + calibrated EV gate (only in folds whose model passed the "
              "leakage-free inner validation), no parameter search:\n")
    md.append(_table({"policy OOS": pol}, KEYS[:10]))
    md.append(f"\nBootstrap 95% CI: [{fmt(pci[0])}, {fmt(pci[1])}] R per filled trade (n={prs.size}).\n")
    md.append("\n### Folds\n")
    md.append("| train | test | params | IS n | IS exp R | OOS n | OOS exp R | OOS PF | policy n | policy exp R | model used | model OOS brier (model/prior) | model OOS AUC |\n|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    for f in folds:
        mq = f.model_metrics.get("test", {}) if isinstance(f.model_metrics, dict) else {}
        md.append(f"| {f.train[0]}..{f.train[1]} | {f.test[0]}..{f.test[1]} | {f.params} | {f.is_metrics.get('filled', 0)} | "
                  f"{fmt(f.is_metrics.get('expectancy_r'))} | {f.oos_metrics.get('filled', 0)} | {fmt(f.oos_metrics.get('expectancy_r'))} | "
                  f"{fmt(f.oos_metrics.get('profit_factor'))} | {f.policy_metrics.get('filled', 0)} | {fmt(f.policy_metrics.get('expectancy_r'))} | "
                  f"{f.model_metrics.get('used')} | "
                  f"{fmt(mq.get('brier_model'))}/{fmt(mq.get('brier_prior'))} | {fmt(mq.get('auc_model'))} |")
    md.append("\n## Full period with the configured defaults (in-sample for any tuned parameter)\n")
    md.append(_table({"full period": full}, KEYS))
    for key, name in (("strategy", "Strategy"), ("regime", "Regime"), ("direction", "Long / Short"), ("symbol", "Symbol")):
        md.append(f"\n### {name} performance (full period)\n")
        md.append(_table(breakdown(full_trades, key, account_risk_pct), cols))
    md.append("\n### OOS by strategy\n")
    md.append(_table(breakdown(oos_trades, "strategy", account_risk_pct), cols))
    # raw candidate diagnostics (all candidates above the floor, before any threshold)
    fil = [r for r in records if r.fill_ts is not None and r.realized_r is not None]
    if fil:
        md.append("\n## Raw candidate diagnostics (every recorded candidate, no threshold)\n")
        md.append("| score bucket | n filled | mean R | TP1 rate |\n|---|---|---|---|")
        for lo, hi in ((0, 30), (30, 40), (40, 50), (50, 60), (60, 70), (70, 101)):
            sub = [r for r in fil if lo <= r.score < hi]
            if sub:
                md.append(f"| {lo}-{hi} | {len(sub)} | {fmt(float(np.mean([r.realized_r for r in sub])))} | "
                          f"{fmt(float(np.mean([r.tp_hit >= 1 for r in sub])))} |")
    if model_info:
        md.append("\n## Calibration model\n")
        md.append("```json\n" + json.dumps(model_info, indent=1, default=str) + "\n```")
    path = out / "report.md"
    path.write_text("\n".join(md) + "\n", encoding="utf-8")
    (out / "summary.json").write_text(json.dumps({"meta": meta, "full": full, "oos": oos, "oos_ci": ci, "policy_oos": pol, "policy_ci": pci,
                                                  "folds": [{"train": f.train, "test": f.test, "params": f.params,
                                                             "is": f.is_metrics, "oos": f.oos_metrics, "policy": f.policy_metrics,
                                                             "model": f.model_metrics}
                                                            for f in folds], "model": model_info}, indent=1, default=str),
                                      encoding="utf-8")
    with open(out / "trades_full.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["id", "symbol", "direction", "strategy", "regime", "published_ts", "fill_ts", "close_ts", "state", "tp_hit", "r", "mae_r", "mfe_r"])
        for t in full_trades:
            w.writerow([t.id, t.symbol, t.direction, t.strategy, t.regime, t.published_ts, t.fill_ts, t.close_ts, t.state, t.tp_hit,
                        round(t.r, 4), round(t.mae_r, 3), round(t.mfe_r, 3)])
    save_records(out_dir, records)
    return path


def save_records(out_dir: str, records: list) -> Path:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    p = out / "records.jsonl.gz"
    tmp = out / "records.jsonl.gz.part"
    with gzip.open(tmp, "wt", encoding="utf-8") as fh:
        for r in records:
            fh.write(json.dumps(asdict(r)) + "\n")
    tmp.replace(p)
    return p


def load_records(path: str) -> list:
    pass  # (bundled) from qse.backtest.engine import CandidateRecord

    out = []
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        for line in fh:
            d = json.loads(line)
            d["exits"] = [tuple(x) for x in d.get("exits", [])]
            out.append(CandidateRecord(**d))
    return out


# ==================================================================================================
# qse.backtest.data_loader
# Historical data from Binance's public archive (data.binance.vision), with a disk cache.
# ==================================================================================================

KLINE_COLS = 10  # open_time, o, h, l, c, v, quote_v, trades, taker_buy_v, taker_buy_quote


class ArchiveClient:
    def __init__(self, cache_dir: str = "data_cache", base_url: str = "https://data.binance.vision",
                 list_url: str = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision", timeout: float = 60.0) -> None:
        self.cache = Path(cache_dir)
        self.cache.mkdir(parents=True, exist_ok=True)
        self.base = base_url.rstrip("/")
        self.list_url = list_url.rstrip("/")
        self.timeout = timeout

    # ------------------------------------------------------------------ transport
    def _fetch(self, rel: str) -> bytes | None:
        """Return file bytes (cached). ``None`` if the archive has no such file (404)."""
        path = self.cache / rel
        miss = path.with_suffix(path.suffix + ".404")
        if path.is_file():
            return path.read_bytes()
        if miss.is_file() and time.time() - miss.stat().st_mtime < 6 * 3600:
            return None
        url = f"{self.base}/{rel}"
        for attempt in range(4):
            try:
                with urllib.request.urlopen(url, timeout=self.timeout, context=ssl_context()) as r:
                    data = r.read()
                path.parent.mkdir(parents=True, exist_ok=True)
                tmp = path.with_suffix(".part")
                tmp.write_bytes(data)
                tmp.replace(path)
                return data
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    miss.parent.mkdir(parents=True, exist_ok=True)
                    miss.write_text("404")
                    return None
                if attempt == 3:
                    raise
            except (urllib.error.URLError, TimeoutError, ConnectionError):
                if attempt == 3:
                    raise
            time.sleep(1.5 * 2 ** attempt)
        return None

    @staticmethod
    def _csv_rows(zbytes: bytes) -> list[list[str]]:
        with zipfile.ZipFile(io.BytesIO(zbytes)) as z:
            name = z.namelist()[0]
            text = z.read(name).decode("utf-8")
        rows = list(csv.reader(io.StringIO(text)))
        if rows and rows[0] and not re.match(r"^-?\d", rows[0][0].strip()):
            rows = rows[1:]  # header
        return [r for r in rows if r]

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def _days(start_ms: int, end_ms: int) -> list[str]:
        out = []
        t = start_ms - start_ms % DAY_MS
        while t < end_ms:
            out.append(date_str(t))
            t += DAY_MS
        return out

    @staticmethod
    def _month_groups(days: list[str]) -> dict[str, list[str]]:
        groups: dict[str, list[str]] = {}
        for d in days:
            groups.setdefault(d[:7], []).append(d)
        return groups

    @staticmethod
    def _month_complete(month: str, days: list[str]) -> bool:
        y, m = int(month[:4]), int(month[5:7])
        first = dt.date(y, m, 1)
        nxt = dt.date(y + (m // 12), m % 12 + 1, 1)
        n_days = (nxt - first).days
        return len(days) == n_days and nxt <= dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=2)

    # ------------------------------------------------------------------ klines
    def klines(self, symbol: str, tf: Timeframe | str, start_ms: int, end_ms: int) -> np.ndarray:
        tfv = tf.value if isinstance(tf, Timeframe) else tf
        days = self._days(start_ms, end_ms)
        chunks: list[np.ndarray] = []
        for month, mdays in self._month_groups(days).items():
            data = None
            if self._month_complete(month, mdays):
                data = self._fetch(f"data/futures/um/monthly/klines/{symbol}/{tfv}/{symbol}-{tfv}-{month}.zip")
            if data is not None:
                chunks.append(self._parse_klines(data))
                continue
            for d in mdays:
                b = self._fetch(f"data/futures/um/daily/klines/{symbol}/{tfv}/{symbol}-{tfv}-{d}.zip")
                if b is not None:
                    chunks.append(self._parse_klines(b))
        if not chunks:
            return np.empty((0, KLINE_COLS))
        arr = np.concatenate(chunks)
        arr = arr[(arr[:, 0] >= start_ms) & (arr[:, 0] < end_ms)]
        arr = arr[np.argsort(arr[:, 0], kind="stable")]
        if arr.size:
            keep = np.concatenate(([True], np.diff(arr[:, 0]) > 0))
            arr = arr[keep]
        return arr

    @classmethod
    def _parse_klines(cls, zbytes: bytes) -> np.ndarray:
        rows = cls._csv_rows(zbytes)
        out = np.empty((len(rows), KLINE_COLS))
        for i, r in enumerate(rows):
            out[i] = (float(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5]),
                      float(r[7]), float(r[8]), float(r[9]), float(r[10]))
        # some archive files use microsecond timestamps (2025+ spot); normalise to ms
        if out.size and out[0, 0] > 1e14:
            out[:, 0] = np.floor(out[:, 0] / 1000.0)
        return out

    # ------------------------------------------------------------------ metrics (OI, ratios)
    def metrics(self, symbol: str, start_ms: int, end_ms: int) -> list[DerivativesSnapshot]:
        out: list[DerivativesSnapshot] = []
        for d in self._days(start_ms, end_ms):
            b = self._fetch(f"data/futures/um/daily/metrics/{symbol}/{symbol}-metrics-{d}.zip")
            if b is None:
                continue
            for r in self._csv_rows(b):
                try:
                    ts = int(dt.datetime.strptime(r[0], "%Y-%m-%d %H:%M:%S").replace(tzinfo=dt.timezone.utc).timestamp() * 1000)
                    out.append(DerivativesSnapshot(
                        ts=ts, open_interest=float(r[2] or "nan"), open_interest_value=float(r[3] or "nan"),
                        top_trader_ls_ratio=float(r[5] or "nan") if len(r) > 5 else float("nan"),
                        global_ls_ratio=float(r[6] or "nan") if len(r) > 6 else float("nan"),
                        taker_ls_vol_ratio=float(r[7] or "nan") if len(r) > 7 else float("nan"),
                    ))
                except (ValueError, IndexError):
                    continue
        out.sort(key=lambda x: x.ts)
        return [x for x in out if start_ms <= x.ts < end_ms]

    # ------------------------------------------------------------------ funding
    def funding(self, symbol: str, start_ms: int, end_ms: int) -> list[tuple[int, float]]:
        days = self._days(start_ms, end_ms)
        out: list[tuple[int, float]] = []
        for month in sorted(self._month_groups(days)):
            b = self._fetch(f"data/futures/um/monthly/fundingRate/{symbol}/{symbol}-fundingRate-{month}.zip")
            if b is None:
                continue
            for r in self._csv_rows(b):
                try:
                    out.append((int(r[0]), float(r[2])))
                except (ValueError, IndexError):
                    continue
        out.sort()
        return [x for x in out if start_ms - 9 * 3_600_000 <= x[0] < end_ms]

    # ------------------------------------------------------------------ coarse book depth
    def book_depth(self, symbol: str, start_ms: int, end_ms: int) -> list[tuple[int, dict[float, float]]]:
        snaps: dict[int, dict[float, float]] = {}
        for d in self._days(start_ms, end_ms):
            b = self._fetch(f"data/futures/um/daily/bookDepth/{symbol}/{symbol}-bookDepth-{d}.zip")
            if b is None:
                continue
            for r in self._csv_rows(b):
                try:
                    ts = int(dt.datetime.strptime(r[0], "%Y-%m-%d %H:%M:%S").replace(tzinfo=dt.timezone.utc).timestamp() * 1000)
                    snaps.setdefault(ts, {})[float(r[1])] = float(r[3])
                except (ValueError, IndexError):
                    continue
        return sorted(snaps.items())

    # ------------------------------------------------------------------ aggTrades
    def agg_trades(self, symbol: str, day: str) -> np.ndarray:
        """Return array (n, 5): agg_id, price, qty, ts, is_buyer_maker."""
        b = self._fetch(f"data/futures/um/daily/aggTrades/{symbol}/{symbol}-aggTrades-{day}.zip")
        if b is None:
            return np.empty((0, 5))
        with zipfile.ZipFile(io.BytesIO(b)) as z:
            raw = z.read(z.namelist()[0])
        lines = raw.split(b"\n")
        if lines and not lines[0][:1].isdigit():
            lines = lines[1:]
        out = np.empty((len(lines), 5))
        k = 0
        for ln in lines:
            if not ln:
                continue
            p = ln.split(b",")
            out[k] = (float(p[0]), float(p[1]), float(p[2]), float(p[5]), 1.0 if p[6].strip().lower() in (b"true", b"1") else 0.0)
            k += 1
        return out[:k]

    # ------------------------------------------------------------------ universe
    def list_symbols(self, dataset: str = "daily/klines") -> list[str]:
        prefix = f"data/futures/um/{dataset}/"
        cache = self.cache / "listing" / (dataset.replace("/", "_") + ".txt")
        if cache.is_file() and time.time() - cache.stat().st_mtime < 24 * 3600:
            return cache.read_text().split()
        syms: list[str] = []
        marker = ""
        for _ in range(50):
            url = f"{self.list_url}?prefix={prefix}&delimiter=/" + (f"&marker={marker}" if marker else "")
            with urllib.request.urlopen(url, timeout=self.timeout, context=ssl_context()) as r:
                xml = r.read().decode()
            found = re.findall(r"<Prefix>" + re.escape(prefix) + r"([^/<]+)/</Prefix>", xml)
            syms.extend(found)
            nxt = re.search(r"<NextMarker>([^<]+)</NextMarker>", xml)
            if "<IsTruncated>true</IsTruncated>" in xml and nxt:
                marker = nxt.group(1)
            else:
                break
        syms = sorted(set(s for s in syms if s.endswith("USDT")))
        cache.parent.mkdir(parents=True, exist_ok=True)
        cache.write_text("\n".join(syms))
        return syms


# ==================================================================================================
# qse.data.symbol_data
# Per-symbol market data container shared by the live engine and the backtester.
# ==================================================================================================

@dataclass
class SymbolData:
    info: SymbolInfo
    series: dict[Timeframe, BarSeries]
    flow: FlowAggregator | None = None
    book: BookFeatures | None = None
    book_ticker: BookTicker | None = None
    derivatives: deque[DerivativesSnapshot] = field(default_factory=lambda: deque(maxlen=600))
    liquidations: deque[LiquidationEvent] = field(default_factory=lambda: deque(maxlen=2000))
    funding_rate: float = float("nan")
    next_funding_ts: int = 0
    mark_price: float = float("nan")
    last_price: float = float("nan")
    last_price_ts: int = 0
    gaps: dict[Timeframe, int] = field(default_factory=dict)
    needs_resync: set[Timeframe] = field(default_factory=set)
    last_event_ms: int = 0

    @property
    def symbol(self) -> str:
        return self.info.symbol

    @classmethod
    def create(cls, info: SymbolInfo, cfg: AnalysisConfig, with_flow: bool = False, flow_step: float = 0.0,
               flow_floor_usd: float = 25_000.0) -> "SymbolData":
        series = {tf: BarSeries(info.symbol, tf, cfg.buffer_capacity.get(tf.value, 1000)) for tf in ANALYSIS_TFS}
        flow = FlowAggregator(info.symbol, flow_step or info.tick_size, 1500, cfg.large_trade_percentile, flow_floor_usd) if with_flow else None
        return cls(info=info, series=series, flow=flow)

    def add_bar(self, tf: Timeframe, bar: Bar) -> str:
        res = self.series[tf].append(bar)
        if res == AppendResult.GAP:
            self.gaps[tf] = self.gaps.get(tf, 0) + 1
            self.needs_resync.add(tf)
        if res == AppendResult.OK:
            self.series[tf].last_update_ms = bar.close_time
            if tf is Timeframe.M1:
                self.last_price = bar.close
                self.last_price_ts = max(self.last_price_ts, bar.close_time)
        return res

    def has_min_history(self, min_bars: dict[str, int]) -> list[str]:
        issues = []
        for tf in ANALYSIS_TFS:
            need = min_bars.get(tf.value, 0)
            if len(self.series[tf]) < need:
                issues.append(f"{tf.value}: {len(self.series[tf])}/{need} bars")
        return issues


# ==================================================================================================
# qse.backtest.feed
# Lookahead-free historical replay feed.
# ==================================================================================================

@dataclass
class SymbolHistory:
    symbol: str
    klines: dict[Timeframe, np.ndarray]
    metrics: list[DerivativesSnapshot] = field(default_factory=list)
    funding: list[tuple[int, float]] = field(default_factory=list)
    book_depth: list[tuple[int, dict[float, float]]] = field(default_factory=list)

    def time_range(self) -> tuple[int, int]:
        k = self.klines[Timeframe.M1]
        return int(k[0, 0]), int(k[-1, 0]) + 60_000

    def funding_between(self, t0: int, t1: int) -> list[tuple[int, float]]:
        ts = [f[0] for f in self.funding]
        i = bisect.bisect_right(ts, t0)
        j = bisect.bisect_right(ts, t1)
        return self.funding[i:j]


class ReplayFeed:
    """Drives a SymbolData forward one 1m bar at a time."""

    def __init__(self, hist: SymbolHistory, sd: SymbolData, metrics_delay_ms: int = 300_000) -> None:
        self.hist = hist
        self.sd = sd
        self.bars = {tf: bars_from_array(hist.klines[tf], tf) for tf in ANALYSIS_TFS if tf in hist.klines}
        self.ptr = {tf: 0 for tf in self.bars}
        self.metrics_delay = metrics_delay_ms
        self._m_ptr = 0
        self._f_ptr = 0
        self._b_ptr = 0

    def warm_until(self, ts: int) -> None:
        """Append every bar that closed before ``ts`` (bulk warm-up)."""
        for tf, bars in self.bars.items():
            p = self.ptr[tf]
            while p < len(bars) and bars[p].close_time < ts:
                self.sd.add_bar(tf, bars[p])
                p += 1
            self.ptr[tf] = p
        self._release(ts)

    def step(self) -> tuple[int, list[Timeframe]] | None:
        """Advance by one 1m bar. Returns (close_time+1, list of TFs that closed) or None at the end."""
        m1 = self.bars[Timeframe.M1]
        p = self.ptr[Timeframe.M1]
        if p >= len(m1):
            return None
        b = m1[p]
        self.sd.add_bar(Timeframe.M1, b)
        self.ptr[Timeframe.M1] = p + 1
        t_close = b.close_time + 1
        closed = [Timeframe.M1]
        for tf in ANALYSIS_TFS[1:]:
            bars = self.bars.get(tf)
            if not bars:
                continue
            q = self.ptr[tf]
            while q < len(bars) and bars[q].close_time + 1 <= t_close:
                self.sd.add_bar(tf, bars[q])
                q += 1
                closed.append(tf)
            self.ptr[tf] = q
        self._release(t_close)
        return t_close, closed

    def _release(self, ts: int) -> None:
        m = self.hist.metrics
        while self._m_ptr < len(m) and m[self._m_ptr].ts + self.metrics_delay <= ts:
            self.sd.derivatives.append(m[self._m_ptr])
            self._m_ptr += 1
        f = self.hist.funding
        while self._f_ptr < len(f) and f[self._f_ptr][0] <= ts:
            self.sd.funding_rate = f[self._f_ptr][1]
            self._f_ptr += 1
        bd = self.hist.book_depth
        while self._b_ptr < len(bd) and bd[self._b_ptr][0] <= ts:
            snap_ts, depth = bd[self._b_ptr]
            mid = self.sd.last_price
            self.sd.book = coarse_book_features(snap_ts, mid, depth)
            self._b_ptr += 1

    def iter_steps(self) -> Iterator[tuple[int, list[Timeframe]]]:
        while True:
            r = self.step()
            if r is None:
                return
            yield r


# ==================================================================================================
# qse.core.context
# Analysis context: runs every analysis engine for one symbol at a 5m close.
# ==================================================================================================

M1, M5, M15, H1, H4 = Timeframe.M1, Timeframe.M5, Timeframe.M15, Timeframe.H1, Timeframe.H4


@dataclass
class AnalysisContext:
    symbol: str
    info: SymbolInfo
    ts: int  # evaluation time (close time of the 5m bar + 1ms)
    now_idx: int
    v1: BarView
    v5: BarView
    v15: BarView
    v1h: BarView
    v4h: BarView
    s5: StructureState
    s15: StructureState
    s1h: StructureState
    s4h: StructureState
    liq: LiquidityMap
    flow: OrderFlowState
    vol: VolumeState
    levels: LevelMap
    patterns: list[Pattern]
    regime: RegimeState
    mtf: MTFContext
    risk: MarketRiskState
    book: BookFeatures | None
    flow_bars: list[FlowBar] | None
    price: float
    spread_bps: float
    atr5: float
    atr1: float
    live: bool = False
    data_issues: list[str] = field(default_factory=list)
    tags: set[str] = field(default_factory=set)  # e.g. {"mover"} for the 24h gainers / losers group
    harmonics: list[HarmonicPattern] = field(default_factory=list)  # completed + confirmed XABCD / ABCD (5m and 15m)

    def pattern(self, name_prefix: str, direction: int, status: str = "confirmed", within: int = 3) -> Pattern | None:
        best = None
        for p in self.patterns:
            if p.name.startswith(name_prefix) and p.direction == direction and p.status == status:
                if status != "confirmed" or p.bars_since_confirm(self.now_idx) <= within:
                    if best is None or p.quality > best.quality:
                        best = p
        return best


class ContextBuilder:
    def __init__(self, cfg: AppConfig, calendar: EventCalendar | None = None) -> None:
        self.cfg = cfg
        a = cfg.analysis
        self.structure = StructureEngine(a)
        self.liquidity = LiquidityEngine(a)
        self.order_flow = OrderFlowEngine(a)
        self.volume = VolumeEngine(a)
        self.levels = LevelEngine(a)
        self.patterns = PatternEngine()
        self.harmonics = HarmonicEngine()
        self.regime = RegimeEngine(a)
        self.mtf = MTFEngine()
        self.micro = MicroEngine(a)
        self.market_risk = MarketRiskEngine(cfg.market_risk, calendar)
        self._htf_cache: dict[tuple[str, str], tuple[int, StructureState]] = {}
        self._harm_cache: dict[str, tuple[int, list[HarmonicPattern]]] = {}

    def _htf_structure(self, symbol: str, tf: Timeframe, view: BarView) -> StructureState:
        key = (symbol, tf.value)
        stamp = view.base + len(view)
        hit = self._htf_cache.get(key)
        if hit is not None and hit[0] == stamp:
            return hit[1]
        st = self.structure.analyze(view, internal=False, ext_len=3 if tf is H4 else 4)
        self._htf_cache[key] = (stamp, st)
        return st

    def _harmonics(self, symbol: str, v5: BarView, v15: BarView) -> list[HarmonicPattern]:
        out = self.harmonics.analyze(v5, "5m")
        stamp = v15.base + len(v15)  # 15m patterns only change when a new 15m bar closes
        hit = self._harm_cache.get(symbol)
        if hit is None or hit[0] != stamp:
            hit = (stamp, self.harmonics.analyze(v15, "15m"))
            self._harm_cache[symbol] = hit
        return out + hit[1]

    def build(self, sd: SymbolData, btc: SymbolData | None = None, eth: SymbolData | None = None,
              live_price: float | None = None, spread_bps: float | None = None, live: bool = False,
              exchange_degraded: bool = False, degraded_reason: str = "") -> AnalysisContext | None:
        cfg = self.cfg.analysis
        issues = sd.has_min_history(cfg.min_bars)
        if issues:
            return None
        sym = sd.symbol
        v1 = sd.series[M1].view(max(cfg.profile_window_1m, 240))
        v5 = sd.series[M5].view(cfg.analysis_window_5m)
        v15 = sd.series[M15].view(250)
        v1h = sd.series[H1].view(250)
        v4h = sd.series[H4].view(200)
        ts = int(v5.t[-1]) + M5.ms
        s5 = self.structure.analyze(v5, internal=True)
        s15 = self._htf_structure(sym, M15, v15)
        s1h = self._htf_structure(sym, H1, v1h)
        s4h = self._htf_structure(sym, H4, v4h)
        flow_bars = sd.flow.recent(cfg.profile_window_1m, ts) if sd.flow is not None else None
        if flow_bars is not None and len(flow_bars) < 15:
            flow_bars = None
        der = [d for d in sd.derivatives if d.ts <= ts]
        htf_sw = [("15m", s) for s in s15.swings[-8:]] + [("1h", s) for s in s1h.swings[-6:]] + [("4h", s) for s in s4h.swings[-4:]]
        liq = self.liquidity.analyze(v5, s5.swings, s5.internal_swings, v1h, htf_sw, der[-300:] if der else None,
                                     sd.info.maint_margin_pct)
        liqs = [e for e in sd.liquidations if e.ts <= ts]
        book = sd.book if (sd.book is not None and sd.book.ts <= ts + 60_000) else None
        flow = self.order_flow.analyze(v5, s5.internal_swings, flow_bars, book, der[-48:] if der else None, liqs[-500:],
                                       sd.funding_rate)
        vol = self.volume.analyze(v5, v1, flow_bars)
        htf_items = {"15m": (v15, s15), "1h": (v1h, s1h), "4h": (v4h, s4h)}
        levels = self.levels.build(v5, s5, htf_items, liq, vol, book, v1h)
        patterns = self.patterns.analyze(v5, s5)
        mtf = self.mtf.build(htf_items)
        regime = self.regime.analyze(sym, v5, s5, mtf.htf_trend(), flow.cvd_slope)
        btc5 = btc.series[M5].view(300) if btc is not None and btc.symbol != sym else None
        eth5 = eth.series[M5].view(300) if eth is not None and eth.symbol != sym else None
        risk = self.market_risk.analyze(sym, v5, btc5, eth5, sd.funding_rate, sd.next_funding_ts, der[-12:] if der else None,
                                        flow.long_liq_usd, flow.short_liq_usd, exchange_degraded, degraded_reason,
                                        sd.info.status == "TRADING")
        price = float(live_price) if live_price is not None and math.isfinite(live_price) else float(v5.c[-1])
        if spread_bps is None:
            spread_bps = sd.book_ticker.spread_bps if sd.book_ticker is not None else float("nan")
        a1 = v1.atr_last()
        return AnalysisContext(
            symbol=sym, info=sd.info, ts=ts, now_idx=v5.base + len(v5) - 1, v1=v1, v5=v5, v15=v15, v1h=v1h, v4h=v4h,
            s5=s5, s15=s15, s1h=s1h, s4h=s4h, liq=liq, flow=flow, vol=vol, levels=levels, patterns=patterns,
            regime=regime, mtf=mtf, risk=risk, book=book, flow_bars=flow_bars, price=price,
            spread_bps=float(spread_bps), atr5=v5.atr_last(), atr1=a1 if math.isfinite(a1) else v5.atr_last() / 2.2,
            live=live, harmonics=self._harmonics(sym, v5, v15),
        )


def returns_series(view: BarView, n: int = 288) -> np.ndarray:
    c = view.c[-(n + 1):]
    return np.diff(np.log(c)) if c.size > 1 else np.empty(0)


# ==================================================================================================
# qse.learning.features
# Feature vectors for the meta-model.
# ==================================================================================================

GROUPS_NO_RR = tuple(g for g in FACTOR_GROUPS if g != "rr")
REGIMES = tuple(r.value for r in Regime)
VOLS = tuple(v.value for v in VolRegime)


def make_features(*, strategy: str, direction: str, regime: str, vol_regime: str, group_points: dict[str, float],
                  stop_atr: float, rr1: float, n_targets: int, micro_score: float, execution: str, confirmation: str,
                  regime_fit: float) -> dict[str, float]:
    f: dict[str, float] = {}
    for g in GROUPS_NO_RR:
        f[f"g_{g}"] = float(group_points.get(g, 0.0)) / 10.0
    f["dir"] = 1.0 if direction == "LONG" else -1.0
    f["dir_x_mtf"] = f["dir"] * f["g_mtf"]
    f["stop_atr"] = min(float(stop_atr), 4.0)
    f["rr1"] = min(float(rr1), 4.0)
    f["log_rr1"] = math.log(max(float(rr1), 0.05))
    f["n_targets"] = float(n_targets)
    f["micro"] = float(micro_score)
    f["market"] = 1.0 if execution == "MARKET" else 0.0
    f["required_conf"] = 1.0 if confirmation == "REQUIRED" else 0.0
    f["regime_fit"] = float(regime_fit)
    for s in ALL_STRATEGIES:
        f[f"s_{s}"] = 1.0 if strategy == s else 0.0
    for r in REGIMES:
        f[f"r_{r}"] = 1.0 if regime == r else 0.0
    for v in VOLS:
        f[f"v_{v}"] = 1.0 if vol_regime == v else 0.0
    return f


FEATURE_NAMES: tuple[str, ...] = tuple(make_features(
    strategy=ALL_STRATEGIES[0], direction="LONG", regime=REGIMES[0], vol_regime=VOLS[0], group_points={}, stop_atr=1.0,
    rr1=1.0, n_targets=1, micro_score=0.0, execution="LIMIT", confirmation="PREFERRED", regime_fit=1.0).keys())


def features_from_record(rec) -> dict[str, float]:
    return make_features(strategy=rec.strategy, direction=rec.direction, regime=rec.regime, vol_regime=rec.vol_regime,
                         group_points=rec.group_points, stop_atr=rec.stop_atr, rr1=rec.rr_net[0] if rec.rr_net else 0.0,
                         n_targets=len(rec.targets), micro_score=rec.micro_score, execution=rec.execution,
                         confirmation=rec.confirmation, regime_fit=rec.regime_fit)


def to_matrix(feats: list[dict[str, float]]) -> np.ndarray:
    return np.array([[f.get(k, 0.0) for k in FEATURE_NAMES] for f in feats], dtype=float)


# ==================================================================================================
# qse.planning.costs
# Transaction cost model: fees, spread, slippage, funding.
# ==================================================================================================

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


# ==================================================================================================
# qse.planning.entry
# Entry Optimisation Engine — the most critical module.
# ==================================================================================================

@dataclass(slots=True)
class Rejection:
    reason: str
    code: str = "reject"

    def __bool__(self) -> bool:  # a Rejection is falsy so ``if plan:`` reads naturally
        return False


class EntryEngine:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.ec = cfg.planning.entry

    def plan(self, ctx: AnalysisContext, setup: Setup, micro: MicroConfirmation | None) -> EntryPlan | Rejection:
        ec = self.ec
        d = setup.direction.sign
        a = ctx.atr5
        tick = ctx.info.tick_size
        price = ctx.price
        if not (a > 0 and math.isfinite(price)):
            return Rejection("invalid ATR/price", "data")
        z = Zone(setup.poi.low, setup.poi.high, setup.poi.kind)
        rationale: list[str] = []
        # ---- refine zone width
        maxw, minw = ec.max_zone_width_atr * a, ec.min_zone_width_atr * a
        if z.width > maxw:
            anchor = self._anchor(ctx, setup, z)
            z = Zone(max(z.low, anchor - maxw / 2), min(z.high, anchor + maxw / 2), z.kind)
            if z.width < maxw * 0.98:  # anchor near an edge: keep width
                if anchor - maxw / 2 < setup.poi.low:
                    z = Zone(setup.poi.low, setup.poi.low + maxw, z.kind)
                else:
                    z = Zone(setup.poi.high - maxw, setup.poi.high, z.kind)
            rationale.append("zone narrowed to strongest confluence")
        if z.width < minw:
            m = z.mid
            z = Zone(m - minw / 2, m + minw / 2, z.kind)
        # price already through the zone the wrong way => setup is broken
        distal = z.low if d > 0 else z.high
        proximal = z.high if d > 0 else z.low
        if (distal - price) * d > 0.25 * a:
            return Rejection("price already beyond the entry zone (wrong side)", "invalid")
        # ---- preferred entry by entry style
        style = setup.entry_style
        if style == "momentum" and not ec.allow_market_entries:
            style = "level"
        if style == "ce":
            pref = z.mid
        elif style == "proximal":
            pref = proximal - d * 0.3 * z.width
        elif style == "confluence":
            pref = self._best_confluence_price(ctx, z)
        elif style == "momentum":
            pref = price
        else:  # level: front-run the level slightly on the trade side
            lvl = setup.meta.get("level", z.mid)
            pref = lvl + d * (ec.front_run_ticks * tick + 0.04 * a)
        pref = min(max(pref, z.low), z.high)
        if ec.proximal_bias > 0 and style != "momentum":
            pref += (proximal - pref) * min(ec.proximal_bias, 1.0)
        # ---- order book refinement (live L2 only): sit just in front of a resting wall inside the zone
        b = ctx.book
        if b is not None and b.synced and b.quality is DataQuality.REAL_BOOK and style != "momentum":
            w = b.nearest_wall("bid" if d > 0 else "ask", 80)
            if w is not None and z.contains(w.price):
                front = w.price + d * 2 * tick
                if z.contains(front) and (front - pref) * d > 0:
                    pref = front
                    rationale.append(f"front-running {'bid' if d > 0 else 'ask'} wall at {w.price:.8g}")
        # ---- alternative (deeper) entry
        alt = distal + d * 0.2 * z.width
        if abs(pref - alt) < 0.15 * a:
            alt = None
        # ---- execution type
        slip = market_slippage(ctx, self.cfg.planning.risk, setup.direction)
        slip_bps = slip / price * 1e4
        beyond_prox = (price - proximal) * d  # >0: price sits beyond the zone in trade direction
        in_zone = z.contains(price, 0.03 * a)
        execution = ExecutionType.LIMIT
        if ec.allow_market_entries and slip_bps <= ec.market_max_slippage_bps:
            momentum = setup.execution_hint is ExecutionType.MARKET or setup.confirmation is ConfirmationPolicy.NONE
            if momentum and (in_zone or 0 <= beyond_prox <= ec.market_max_beyond_zone_atr * a):
                execution = ExecutionType.MARKET
            elif not momentum and in_zone and micro is not None and micro.confirmed and abs(price - pref) <= 0.15 * a:
                execution = ExecutionType.MARKET
                rationale.append("price in zone with 1m confirmation: immediate execution")
        if execution is ExecutionType.MARKET:
            pref = price + d * slip
            expected_slip = slip
        else:
            expected_slip = 0.0
        pref = ctx.info.round_price(pref)
        # ---- trigger text
        if execution is ExecutionType.MARKET:
            trigger = setup.trigger if setup.confirmation is ConfirmationPolicy.NONE else (micro.describe() if micro else setup.trigger)
        elif setup.confirmation is ConfirmationPolicy.REQUIRED:
            trigger = f"{setup.trigger} (required before entry)"
        else:
            trigger = setup.trigger
        rationale.append(f"POI {setup.poi.kind}; style {style}")
        return EntryPlan(
            preferred=pref, zone_low=ctx.info.round_price(z.low, "down"), zone_high=ctx.info.round_price(z.high, "up"),
            alternative=ctx.info.round_price(alt) if alt is not None else None, trigger=trigger,
            invalidation=setup.structural_invalidation, execution=execution, expected_slippage=expected_slip,
            arm_distance=ec.arm_distance_atr * a, rationale=rationale,
        )

    # ------------------------------------------------------------------
    def _anchor(self, ctx: AnalysisContext, setup: Setup, z: Zone) -> float:
        lvl = setup.meta.get("level")
        if lvl is not None and z.contains(lvl):
            return float(lvl)
        if setup.entry_style == "ce":
            return z.mid
        return self._best_confluence_price(ctx, z)

    @staticmethod
    def _best_confluence_price(ctx: AnalysisContext, z: Zone) -> float:
        a = ctx.atr5
        pts = np.linspace(z.low, z.high, 9)
        best_p, best_s = z.mid, -1.0
        for p in pts:
            s, _ = ctx.levels.confluence(p - 0.12 * a, p + 0.12 * a)
            if s > best_s + 1e-9:
                best_p, best_s = float(p), s
        return best_p


# ==================================================================================================
# qse.planning.risk
# Risk Engine: fee/slippage/funding-adjusted R:R, hit probabilities, expected value,
# ==================================================================================================

class ProbabilityModel(Protocol):
    """Maps trade features to hit probabilities. ``n_train == 0`` means "uncalibrated prior"."""

    def predict(self, feats: dict, prior_p1: float, prior_next: list[float]) -> tuple[float, list[float], int]: ...


class PriorModel:
    """No-data model: returns the structural priors unchanged (no assumed edge)."""

    def predict(self, feats: dict, prior_p1: float, prior_next: list[float]) -> tuple[float, list[float], int]:
        return prior_p1, list(prior_next), 0


class RiskEngine:
    def __init__(self, cfg: AppConfig, model: ProbabilityModel | None = None) -> None:
        self.cfg = cfg
        self.rc = cfg.planning.risk
        self.model: ProbabilityModel = model or PriorModel()

    def cost_fn(self, ctx: AnalysisContext, setup: Setup, entry: EntryPlan, stop: StopPlan):
        """Return f(target_price, k) -> net R:R for a target, using this trade's cost model."""
        rc = self.rc
        e = entry.preferred
        fee_in = e * entry_fee_rate(rc, entry.execution)
        slip_in = entry.expected_slippage
        hold_ms = rc.max_hold_bars_5m * 300_000 // 2
        fund = funding_cost(ctx, setup.direction, e, hold_ms)
        sl_fee = stop.price * rc.taker_fee
        sl_slip = stop_slippage(ctx, rc)
        risk_net = stop.distance + fee_in + slip_in + sl_fee + sl_slip + fund

        def f(tp: float, k: int) -> float:
            reward = abs(tp - e) - fee_in - slip_in - tp * rc.maker_fee - fund
            return reward / risk_net if risk_net > 0 else 0.0

        return f

    def evaluate(self, ctx: AnalysisContext, setup: Setup, entry: EntryPlan, stop: StopPlan, targets: list[TargetLevel],
                 score: float, risk_multiplier: float = 1.0, feats: dict | None = None) -> RiskMetrics:
        rc = self.rc
        e = entry.preferred
        fee_in = e * entry_fee_rate(rc, entry.execution)
        slip_in = entry.expected_slippage
        hold_ms = rc.max_hold_bars_5m * 300_000 // 2
        fund = funding_cost(ctx, setup.direction, e, hold_ms)
        sl_fee = stop.price * rc.taker_fee
        sl_slip = stop_slippage(ctx, rc)
        risk_net = stop.distance + fee_in + slip_in + sl_fee + sl_slip + fund
        rr_g = [t.rr_gross for t in targets]
        rr_n = [t.rr_net for t in targets]
        n = len(targets)
        fr = list(self.cfg.planning.targets.fractions.get(n, [1.0 / n] * n)) if n else []
        # ---- probabilities
        D = [abs(t.price - e) for t in targets]
        R = stop.distance
        # driftless first-passage odds: no edge is assumed until a calibrated model exists
        prior1 = clamp(R / (R + D[0]), 0.05, 0.90) if D else 0.0
        reach = targets[0].reach_prob if targets else 1.0
        prior1 = min(prior1, 0.5 * prior1 + 0.5 * reach) if reach < prior1 else prior1
        p_next_prior: list[float] = []
        for k in range(1, n):
            if k == 1:
                pr = D[0] / D[1]  # from TP1 to TP2 with stop at break-even
            else:
                pr = (D[k - 1] - D[k - 2]) / (D[k] - D[k - 2])  # from TP2 to TP3 with stop at TP1
            pr = clamp(pr * 0.5 + 0.5 * min(1.0, targets[k].reach_prob / max(targets[k - 1].reach_prob, 1e-6)), 0.05, 0.95)
            p_next_prior.append(pr)
        f = dict(feats or {})
        f.setdefault("rr1", rr_n[0] if rr_n else 0.0)
        f.setdefault("n_targets", n)
        p1, p_next, n_cal = self.model.predict(f, prior1, p_next_prior)
        p1 = clamp(p1, 0.02, 0.98)
        # ---- expected value in R (net), with partial exits and stop management
        be_r = -(fee_in + slip_in + e * rc.maker_fee) / risk_net if (risk_net > 0 and rc.move_stop_to_be_after_tp1) else -1.0
        prot = protection_from_config(rc, rr_g[0] if rr_g else 0.0, R / risk_net if risk_net > 0 else 1.0, be_r,
                                      -(fee_in + slip_in + e * rc.maker_fee + sl_slip) / risk_net if risk_net > 0 else -1.0)
        ev, win = expected_value(rr_n, fr, p1, p_next, be_r, prot)
        gross_win = p1 * max(win, 0.0)
        gross_loss = (1.0 - p1) * 1.0
        pf = gross_win / gross_loss if gross_loss > 0 else float("inf")
        tp1_net_pct = (rr_n[0] * risk_net) / e * 100.0 if rr_n else 0.0
        stop_pct_net = risk_net / e * 100.0
        notional_pct = rc.account_risk_pct * risk_multiplier / stop_pct_net * 100.0 if stop_pct_net > 0 else 0.0
        src = f"calibrated(n={n_cal})" if n_cal > 0 else "prior"
        return RiskMetrics(
            entry_fee=fee_in, exit_fee_tp=(targets[0].price * rc.maker_fee if targets else 0.0), exit_fee_sl=sl_fee,
            slippage_entry=slip_in, slippage_stop=sl_slip, funding_cost=fund, risk_net=risk_net, rr_gross=rr_g, rr_net=rr_n,
            tp_fractions=fr, p_tp1=p1, p_next=p_next, prob_source=src, expected_value_r=ev, profit_factor_est=pf,
            tp1_net_return_pct=tp1_net_pct, position_notional_pct=notional_pct, leverage_needed=notional_pct / 100.0,
            risk_multiplier=risk_multiplier, calibration_n=n_cal, p_tp1_prior=prior1, p_next_prior=p_next_prior,
        )

    def round_trip_cost(self, entry: EntryPlan, stop: StopPlan, tp1: float) -> float:
        rc = self.rc
        return entry.preferred * entry_fee_rate(rc, entry.execution) + entry.expected_slippage + tp1 * rc.maker_fee


def max_safe_leverage(stop_frac: float, maintenance_margin: float = 0.01, buffer: float = 1.5,
                      cap: float = 20.0) -> int:
    """Highest isolated-margin leverage whose liquidation price stays at least ``buffer`` x the stop distance
    away from the entry (liquidation distance ~ 1/leverage - maintenance margin rate; fees ignored), at most
    ``cap`` and at least 1. With position size taken from the risk (risk / stop distance) the loss at the stop
    does not depend on the leverage; too much leverage only adds the risk of liquidation before the stop."""
    if stop_frac <= 0:
        return 1
    return int(max(1.0, min(cap, 1.0 / (buffer * stop_frac + maintenance_margin))))


@dataclass(frozen=True, slots=True)
class Protection:
    """Pre-TP1 profit protection in R units: price reaching ``trigger_r`` (gross) moves the stop to
    break-even (net result ``prot_r``) and, with a scale-out, banks ``scale_frac`` at ``scale_r_net``."""

    trigger_r: float
    tp1_r: float  # gross distance to TP1 in R
    prot_r: float
    scale_frac: float = 0.0
    scale_r_net: float = 0.0


def protection_from_config(rc, tp1_rr_gross: float, net_per_gross: float, be_r: float, prot_r: float) -> Protection | None:
    """Protection implied by the RiskConfig for a trade whose TP1 is ``tp1_rr_gross`` R away (same rules as the tracker).

    ``net_per_gross`` converts a gross move in R into net R (stop distance / net risk), ``be_r`` is the net
    result of a maker exit at the entry price (round-trip fees) and ``prot_r`` the net result of the
    protective stop (fees + stop slippage)."""
    if tp1_rr_gross <= 0:
        return None
    trig = [x for x in (rc.be_trigger_r, rc.be_trigger_tp1_frac * tp1_rr_gross) if x > 0]
    trigger = min(trig) if trig and min(trig) < tp1_rr_gross else 0.0
    scale_frac = scale_net = 0.0
    if rc.scale_out_r > 0 and rc.scale_out_r < 0.9 * tp1_rr_gross:
        scale_frac = rc.scale_out_frac
        scale_net = rc.scale_out_r * net_per_gross + be_r
        trigger = min(trigger, rc.scale_out_r) if trigger > 0 else rc.scale_out_r
    if trigger <= 0:
        return None
    return Protection(trigger, tp1_rr_gross, prot_r, scale_frac, scale_net)


def expected_value(rr_net: list[float], fractions: list[float], p1: float, p_next: list[float], be_r: float,
                   protect: Protection | None = None) -> tuple[float, float]:
    """EV in R with partial exits: TP1 (stop -> break-even), TP2 (stop -> TP1), TP3, and optional
    pre-TP1 profit protection.

    ``p1`` is always P(price reaches TP1 before the original stop) — a property of the price path that
    does not depend on how the position is managed, so the calibrated model stays valid whatever exit
    rule is configured. With protection the outcomes are mapped with driftless first-passage ratios
    (an approximation): P(trigger first) = p1 * (1 + D) / (1 + T) (bounded to [p1, 1]); from the trigger,
    TP1 comes before a return to break-even with probability T / D; the rest ends at ~break-even.
    Returns (ev, win) where ``win`` is the expected R conditional on reaching TP1.
    """
    n = len(rr_net)
    if n == 0:
        return -1.0, 0.0
    f1 = fractions[0]
    if n == 1:
        win = rr_net[0]
    elif n == 2:
        q2 = p_next[0]
        win = f1 * rr_net[0] + (1 - f1) * (q2 * rr_net[1] + (1 - q2) * be_r)
    else:
        q2, q3 = p_next[0], p_next[1]
        f2, f3 = fractions[1], fractions[2]
        after2 = q3 * rr_net[2] + (1 - q3) * rr_net[0]
        win = f1 * rr_net[0] + q2 * (f2 * rr_net[1] + f3 * after2) + (1 - q2) * (f2 + f3) * be_r
    if protect is None:
        return -(1.0 - p1) + p1 * win, win
    s = protect.scale_frac
    win = s * protect.scale_r_net + (1 - s) * win
    D, T = protect.tp1_r, protect.trigger_r
    p_reach = min(1.0, max(p1, p1 * (1.0 + D) / (1.0 + T)))
    p_tp1 = p_reach * min(1.0, T / D)
    protected = s * protect.scale_r_net + (1 - s) * protect.prot_r
    return p_tp1 * win + (p_reach - p_tp1) * protected - (1.0 - p_reach), win


# ==================================================================================================
# qse.planning.stop
# Stop Loss Engine.
# ==================================================================================================

class StopEngine:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.sc = cfg.planning.stop

    def plan(self, ctx: AnalysisContext, setup: Setup, entry: EntryPlan) -> StopPlan | Rejection:
        sc = self.sc
        d = setup.direction.sign
        a5, a1 = ctx.atr5, ctx.atr1
        e = entry.preferred
        tick = ctx.info.tick_size
        v = ctx.v5
        # ---- noise buffer
        vol_f = 1.2 if ctx.regime.vol_regime in (VolRegime.HIGH, VolRegime.EXPANSION) else 1.0
        o, h, l, c = v.o[-20:], v.h[-20:], v.l[-20:], v.c[-20:]
        wick = (np.minimum(o, c) - l) if d > 0 else (h - np.maximum(o, c))
        wick_med = float(np.median(wick)) if wick.size else 0.0
        nb = max(sc.noise_buffer_atr * a5 * vol_f, 0.5 * wick_med, sc.min_buffer_spread_mult * 2 * half_spread(ctx), 2 * tick)
        # ---- structural anchor (must be beyond the primary invalidation)
        inv = setup.structural_invalidation
        if not (math.isfinite(inv) and (e - inv) * d > 0):
            return Rejection("no structural invalidation level on the losing side of entry", "stop")
        level, reason = inv, setup.invalidation_reason
        # extend to nearby anchors slightly beyond the invalidation (e.g. a sweep wick); far anchors are ignored
        for p, r in setup.stop_anchors:
            if math.isfinite(p) and (level - p) * d > 0 and abs(p - inv) <= 0.6 * a5:
                level, reason = p, r
        raw = level - d * nb
        notes = [f"{reason} {level:.8g}", f"+ noise buffer {nb / a5:.2f} ATR"]
        # ---- push beyond a support/resistance zone that would otherwise contain the stop
        base_raw = raw
        for z in sorted(ctx.levels.zones, key=lambda z: -z.high if d > 0 else z.low):
            if z.strength < 0.5 or z.width > 0.8 * a5:
                continue
            if z.contains(raw) or (d > 0 and raw < z.low < raw + 0.15 * a5) or (d < 0 and raw > z.high > raw - 0.15 * a5):
                if (d > 0 and z.high < e) or (d < 0 and z.low > e):
                    new = (z.low if d > 0 else z.high) - d * 0.5 * nb
                    if abs(new - base_raw) <= sc.max_zone_push_atr * a5 and abs(e - new) <= sc.max_stop_atr5 * a5:
                        raw = new
                        notes.append("beyond adjacent S/R zone")
        # ---- avoid resting liquidity right behind the stop (stop-hunt magnet)
        side = "SSL" if d > 0 else "BSL"
        for p in ctx.liq.unswept(side, 0.4):
            if 0 <= (raw - p.price) * d <= 0.25 * a5:
                raw = p.price - d * 0.5 * nb
                notes.append(f"beyond {p.label}")
        # ---- avoid round numbers
        st = psych_step(e) / 2
        if st > 0:
            rn = round(raw / st) * st
            if abs(raw - rn) <= sc.round_number_avoid_atr * a5 and (raw - rn) * d >= 0:
                raw = rn - d * sc.round_number_avoid_atr * a5
                notes.append("beyond round number")
        dist = (e - raw) * d
        min_stop = max(sc.min_stop_atr5 * a5, sc.min_stop_atr1 * (a1 if math.isfinite(a1) else a5 / 2.2))
        max_stop = min(sc.max_stop_atr5 * a5 * vol_f, sc.max_stop_pct / 100.0 * e)
        if dist < min_stop:
            raw = e - d * min_stop
            dist = min_stop
            notes.append("widened to market-noise floor")
        if dist > max_stop:
            return Rejection(f"structural stop {dist / a5:.1f} ATR ({dist / e * 100:.2f}%) exceeds risk limit", "stop")
        price = ctx.info.round_price(raw, "down" if d > 0 else "up")
        dist = (e - price) * d
        return StopPlan(price=price, distance=dist, pct=dist / e * 100.0, structural_level=float(level), reason=", ".join(notes),
                        buffer=nb, atr_multiple=dist / a5)


# ==================================================================================================
# qse.planning.targets
# Take Profit Engine.
# ==================================================================================================

def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


@dataclass(slots=True)
class _Cand:
    price: float  # front-run target price
    raw: float  # underlying level
    strength: float
    kind: str
    reasons: list[str] = field(default_factory=list)
    obstacle: bool = False


class TargetEngine:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.tc = cfg.planning.targets

    def reach_probability(self, ctx: AnalysisContext, setup: Setup, entry: float, price: float, obstacles: list[float],
                          magnet: float = 0.0) -> float:
        """P(price reaches target within the holding horizon) — reflection principle on a
        driftless walk with ATR-based sigma, adjusted for regime drift, obstacles and magnets."""
        tc = self.tc
        d = setup.direction.sign
        a = ctx.atr5
        dist = (price - entry) * d
        if dist <= 0:
            return 1.0
        sigma = a * math.sqrt(tc.holding_horizon_bars) * 0.75
        ts = ctx.regime.regime.trend_sign
        drift = 0.85 if ts == d else (1.15 if ts == -d else 1.0)
        p = 2.0 * (1.0 - _norm_cdf(dist * drift / sigma))
        for s in obstacles:
            p *= 1.0 - 0.35 * s
        p *= 1.0 + 0.15 * magnet
        return clamp(p, 0.0, 0.98)

    def plan(self, ctx: AnalysisContext, setup: Setup, entry: EntryPlan, stop: StopPlan, cost_fn) -> list[TargetLevel] | Rejection:
        tc = self.tc
        d = setup.direction.sign
        a = ctx.atr5
        e = entry.preferred
        R = stop.distance
        fr = tc.front_run_atr * a
        min_d = max(0.3 * R, 0.25 * a)
        cands: list[_Cand] = []
        # ---- liquidity pools ahead (magnets)
        side = "BSL" if d > 0 else "SSL"
        for p in ctx.liq.unswept(side, 0.25):
            dist = (p.price - e) * d
            if dist <= min_d:
                continue
            cands.append(_Cand(p.price - d * fr * 0.5, p.price, p.strength, "liquidity", [p.label + " liquidity"],
                               obstacle=p.strength >= 0.55))
        # ---- S/R zones ahead (obstacles): target sits in front of the zone's near edge
        for z in (ctx.levels.resistances(e) if d > 0 else ctx.levels.supports(e)):
            near = z.low if d > 0 else z.high
            dist = (near - e) * d
            if dist <= min_d or dist > 15 * a:
                continue
            if z.strength < 0.3:
                continue
            srcs = sorted(set(z.sources), key=lambda s: s)[:3]
            hard = bool(z.meta.get("hard", True))
            cands.append(_Cand(near - d * fr, near, z.strength, "zone", [", ".join(srcs)],
                               obstacle=hard and z.strength >= tc.obstacle_strength))
        # ---- running extremes: the last 4h high/low and today's high/low. A fresh extreme is the first
        # obstacle a target meets, but swing logic only confirms it several bars later -> hard obstacle now.
        v5 = ctx.v5
        ext = []
        if len(v5) >= 12:
            ext.append((float(v5.h[-48:].max()) if d > 0 else float(v5.l[-48:].min()), f"recent 4h {'high' if d > 0 else 'low'}"))
        dx = ctx.liq.day_high if d > 0 else ctx.liq.day_low
        if math.isfinite(dx):
            ext.append((float(dx), f"today's {'high' if d > 0 else 'low'}"))
        for px_, label in ext:
            if (px_ - e) * d > min_d:
                cands.append(_Cand(px_ - d * fr, px_, tc.extreme_strength, "extreme", [label], obstacle=True))
        # ---- strategy target hints (measured moves, range edges)
        for hnt in setup.target_hints:
            dist = (hnt.price - e) * d
            if dist > min_d:
                cands.append(_Cand(hnt.price - d * fr * 0.5, hnt.price, hnt.strength, hnt.kind, [hnt.reason]))
        # ---- estimated liquidation clusters (labelled estimates, low weight)
        liq_side = "short_liq" if d > 0 else "long_liq"
        top = [c for c in ctx.liq.liq_clusters if c.side == liq_side]
        if top:
            mx = max(c.weight_usd for c in top)
            for c in top[:3]:
                dist = (c.price - e) * d
                if min_d < dist <= 12 * a and c.weight_usd >= 0.5 * mx:
                    cands.append(_Cand(c.price - d * fr, c.price, 0.3, "liq_cluster", ["estimated liquidation cluster"]))
        if not cands:
            return Rejection("no structural target ahead", "targets")
        cands.sort(key=lambda c: (c.price - e) * d)
        # ---- merge candidates within 0.25 ATR (keep nearest price, combine strength)
        merged: list[_Cand] = []
        for c in cands:
            if merged and abs(c.price - merged[-1].price) <= 0.25 * a:
                m = merged[-1]
                m.strength = 1.0 - (1.0 - m.strength) * (1.0 - c.strength * 0.7)
                m.reasons.extend(r for r in c.reasons if r not in m.reasons)
                m.obstacle = m.obstacle or c.obstacle
                if (c.price - e) * d < (m.price - e) * d:
                    m.price = c.price
            else:
                merged.append(c)
        # ---- TP1: first significant level (an obstacle caps how far TP1 can be)
        targets: list[TargetLevel] = []
        obstacles_passed: list[float] = []
        tp1 = None
        for i, c in enumerate(merged):
            if c.obstacle:
                tp1 = (i, c)  # a strong obstacle caps TP1 (never place TP1 beyond it)
                break
            meaningful = c.strength >= 0.5 or (c.kind == "liquidity" and c.strength >= 0.45) or c.kind in ("range_edge", "range_mid")
            if meaningful and cost_fn(c.price, 1) >= tc.min_rr_tp1_net:
                tp1 = (i, c)
                break
        if tp1 is None:
            # no significant obstacle at all: use the strongest candidate within reach
            tp1 = max(enumerate(merged), key=lambda ic: ic[1].strength)
        i1, c1 = tp1
        obstacles_passed = [m.strength for m in merged[:i1] if m.obstacle]
        p1 = self.reach_probability(ctx, setup, e, c1.price, obstacles_passed, c1.strength if c1.kind == "liquidity" else 0.0)
        t1 = self._mk(ctx, e, R, c1, p1, cost_fn, 1)
        if t1.rr_net < tc.min_rr_tp1_net:
            return Rejection(f"insufficient room to first obstacle ({'; '.join(c1.reasons)[:60]}): TP1 net {t1.rr_net:.2f}R", "targets")
        if p1 < tc.min_reach_tp1:
            return Rejection(f"TP1 too far for current volatility (reach p={p1:.2f})", "targets")
        targets.append(t1)
        # ---- TP2 / TP3
        last_d = (c1.price - e) * d
        obst = list(obstacles_passed) + ([c1.strength] if c1.obstacle else [])
        cont = ctx.regime.regime.trend_sign == d or setup.strategy in ("breakout_retest", "compression_breakout", "flag_continuation",
                                                                         "fvg_continuation", "pattern_breakout", "trend_pullback")
        for c in merged[i1 + 1 :]:
            if len(targets) >= tc.max_targets:
                break
            dist = (c.price - e) * d
            spacing = max(tc.min_spacing_atr * a, tc.min_spacing_frac * last_d)
            if dist - last_d < spacing:
                if c.obstacle:
                    obst.append(c.strength)
                continue
            if c.strength < 0.4 and c.kind not in ("measured_move", "range_edge", "liquidity"):
                continue
            pr = self.reach_probability(ctx, setup, e, c.price, obst, c.strength if c.kind == "liquidity" else 0.0)
            need = 0.2 if len(targets) == 1 else tc.min_reach_tp3
            if pr < need:
                break
            if len(targets) == 2 and not cont:
                break
            targets.append(self._mk(ctx, e, R, c, pr, cost_fn, len(targets) + 1))
            last_d = dist
            if c.obstacle:
                obst.append(c.strength)
        return targets

    @staticmethod
    def _mk(ctx: AnalysisContext, e: float, R: float, c: _Cand, prob: float, cost_fn, k: int) -> TargetLevel:
        price = ctx.info.round_toward(c.price, e)
        dist = abs(price - e)
        net = cost_fn(price, k)
        return TargetLevel(price=price, pct=dist / e * 100.0, rr_gross=dist / R if R > 0 else 0.0, rr_net=net,
                           reason=c.reasons[0] if c.reasons else c.kind, evidence=c.reasons[1:4], reach_prob=prob, kind=c.kind)


# ==================================================================================================
# qse.scoring.evidence
# Context evidence shared by all strategies (order flow, volume, MTF, momentum, entry, R:R).
# ==================================================================================================

REVERSAL_STRATS = {"liquidity_sweep_reclaim", "structure_shift_retrace", "orderflow_absorption", "range_reversal"}
# entries taken on a pullback / retest *into* a zone: flow against the trade during the
# retracement is expected, what matters is that it weakens and turns at the zone
RETRACE_STRATS = {"trend_pullback", "fvg_continuation", "structure_shift_retrace", "breakout_retest",
                  "demand_supply_reaction", "vwap_reclaim", "range_reversal", "liquidity_sweep_reclaim", "pattern_breakout"}


class ContextEvidenceBuilder:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg

    def market(self, ctx: AnalysisContext, setup: Setup) -> list[Evidence]:
        d = setup.direction.sign
        ev: list[Evidence] = []
        f = ctx.flow
        q = f.quality
        # ---------------- order flow
        retrace = setup.strategy in RETRACE_STRATS
        d3 = clamp(f.delta_ratio_3 * d / 0.2, -1, 1) * 0.55
        if retrace and d3 < 0:
            d3 *= 0.3
        ev.append(Evidence("order_flow", "of:delta3", d3,
                           f"Last 15m taker delta {f.delta_ratio_3 * 100:+.0f}% ({'aggressive buyers' if f.delta_ratio_3 > 0 else 'aggressive sellers'})",
                           q, ("kline_delta",)))
        cs = clamp(f.cvd_slope * d / 0.12, -1, 1) * 0.35
        if retrace and cs < 0:
            cs *= 0.3
        ev.append(Evidence("order_flow", "of:cvd_slope", cs,
                           f"CVD slope {'rising' if f.cvd_slope > 0 else 'falling'}", q, ("kline_delta",)))
        if f.aggressive == d:
            ev.append(Evidence("order_flow", "of:aggressive", 0.45 * f.aggressive_strength + 0.1,
                               f"Aggressive {'buyers' if d > 0 else 'sellers'} carrying price", q, ("kline_delta",)))
        elif f.aggressive == -d and not retrace and setup.strategy not in REVERSAL_STRATS:
            ev.append(Evidence("order_flow", "of:aggressive", -0.5 * f.aggressive_strength - 0.1,
                               f"Aggressive {'sellers' if d > 0 else 'buyers'} in control", q, ("kline_delta",)))
        if f.unsupported_move == d:
            ev.append(Evidence("order_flow", "of:unsupported", -0.3, "Move in trade direction not backed by aggressors (passive / covering)", q, ("kline_delta",)))
        elif f.unsupported_move == -d:
            ev.append(Evidence("order_flow", "of:unsupported", 0.2, "Opposite move lacks aggressor support", q, ("kline_delta",)))
        if f.cvd_divergence == d:
            ev.append(Evidence("order_flow", "of:cvd_div", 0.45 * f.cvd_divergence_strength + 0.1,
                               f"{'Bullish' if d > 0 else 'Bearish'} CVD divergence at the last swing", q, ("kline_delta",)))
        elif f.cvd_divergence == -d:
            ev.append(Evidence("order_flow", "of:cvd_div", -0.4 * f.cvd_divergence_strength,
                               f"{'Bearish' if d > 0 else 'Bullish'} CVD divergence against entry", q, ("kline_delta",)))
        for e in f.events:
            if ctx.now_idx - e.idx > 3:
                continue
            key = f"of:{e.kind}"
            if e.direction == d:
                ev.append(Evidence("order_flow", key, 0.25 + 0.35 * e.strength, e.text, e.quality, ("kline_delta",)))
            else:
                ev.append(Evidence("order_flow", key, -0.25 - 0.3 * e.strength, e.text + " (against entry)", e.quality, ("kline_delta",)))
        if f.quality is DataQuality.REAL_TICK and f.large_trade_count >= 3:
            ev.append(Evidence("order_flow", "of:large_trades", clamp(f.large_trade_bias * d, -1, 1) * 0.4,
                               f"Large trades {f.large_trade_count} (bias {f.large_trade_bias * 100:+.0f}%)", DataQuality.REAL_TICK, ("ticks",)))
        if f.delta_shift == d:
            ev.append(Evidence("order_flow", "of:delta_shift", 0.4 if retrace else 0.25, "Delta flipped in trade direction at the zone", q, ("kline_delta",)))
        b = f.book
        if b is not None and b.synced:
            imb = b.imbalance.get("0.25%", b.imbalance.get("1%", 0.0))
            w = 0.3 if b.quality is DataQuality.REAL_BOOK else 0.12
            if abs(imb) >= 0.1:
                ev.append(Evidence("order_flow", "book:imbalance", clamp(imb * d / 0.4, -1, 1) * w,
                                   f"Order book imbalance {imb * 100:+.0f}% ({'resting bids' if imb > 0 else 'resting asks'}; intentions, not trades)",
                                   b.quality, ("book",)))
            if b.quality is DataQuality.REAL_BOOK:
                own = b.nearest_wall("bid" if d > 0 else "ask", 50)
                opp = b.nearest_wall("ask" if d > 0 else "bid", 35)
                if own is not None and own.age_s >= 15:
                    ev.append(Evidence("order_flow", "book:support_wall", 0.15, f"{'Bid' if d > 0 else 'Ask'} wall {own.size_usd / 1e3:.0f}k at {own.price:.8g} ({own.age_s:.0f}s)", b.quality, ("book",)))
                if opp is not None and opp.age_s >= 15:
                    ev.append(Evidence("order_flow", "book:opp_wall", -0.15, f"{'Ask' if d > 0 else 'Bid'} wall {opp.size_usd / 1e3:.0f}k just ahead", b.quality, ("book",)))
                sp = b.spoof_suspect_bid if d > 0 else b.spoof_suspect_ask
                if sp >= 2:
                    ev.append(Evidence("order_flow", "book:spoof", -0.1, f"Spoofing suspicion on {'bid' if d > 0 else 'ask'} side ({sp} pulled walls near price) — suspicion only", b.quality, ("book",)))
        sig = f.oi_signal
        if sig != "unavailable":
            table = {"new_longs": (0.3, -0.15), "short_covering": (0.05, 0.1), "new_shorts": (-0.15, 0.3), "long_liquidation": (0.1, 0.05), "neutral": (0.0, 0.0)}
            lo, sh = table.get(sig, (0.0, 0.0))
            s = (lo if d > 0 else sh) * (0.5 + f.oi_strength)
            if abs(s) >= 0.03:
                ev.append(Evidence("order_flow", "of:oi", s, f"Open interest {f.oi_change_pct:+.2f}%/1h with price: {sig.replace('_', ' ')}", DataQuality.REAL_BAR, ("oi",)))
        # ---------------- volume
        vol = ctx.vol
        v5 = ctx.v5
        bar_dir = 1 if v5.c[-1] > v5.o[-1] else -1
        if vol.rvol >= 1.3:
            ev.append(Evidence("volume", "vol:rvol", 0.3 if bar_dir == d else -0.15, f"Relative volume {vol.rvol:.1f}x ({'with' if bar_dir == d else 'against'} trade)", features=("rvol",)))
        elif vol.rvol < 0.45:
            ev.append(Evidence("volume", "vol:rvol", -0.15, f"Very thin volume ({vol.rvol:.2f}x)", features=("rvol",)))
        if vol.expansion:
            ev.append(Evidence("volume", "vol:expansion", 0.2 if bar_dir == d else -0.05, "Volume expansion", features=("rvol",)))
        if vol.climax == d:
            ev.append(Evidence("volume", "vol:climax", -0.2, "Climax volume in trade direction (late entry risk)", features=("rvol",)))
        elif vol.climax == -d:
            ev.append(Evidence("volume", "vol:climax", 0.15, "Opposite-side climax volume (capitulation)", features=("rvol",)))
        if d > 0:
            if vol.rejected_val:
                ev.append(Evidence("volume", "vol:va", 0.3, "Rejected below VAL, back into value", features=("profile",)))
            if vol.accepted_above_vah:
                ev.append(Evidence("volume", "vol:va", 0.2, "Accepted above value area high", features=("profile",)))
            if vol.rejected_vah:
                ev.append(Evidence("volume", "vol:va", -0.3, "Rejected at value area high", features=("profile",)))
        else:
            if vol.rejected_vah:
                ev.append(Evidence("volume", "vol:va", 0.3, "Rejected above VAH, back into value", features=("profile",)))
            if vol.accepted_below_val:
                ev.append(Evidence("volume", "vol:va", 0.2, "Accepted below value area low", features=("profile",)))
            if vol.rejected_val:
                ev.append(Evidence("volume", "vol:va", -0.3, "Rejected at value area low", features=("profile",)))
        if vol.session_pace >= 1.25:
            ev.append(Evidence("volume", "vol:pace", 0.1, f"Session volume pace {vol.session_pace:.2f}x yesterday", features=("session_volume",)))
        # ---------------- MTF & market context
        al = ctx.mtf.alignment(d)
        ev.append(Evidence("mtf", "mtf:alignment", 0.8 * al, "HTF " + ", ".join(ctx.mtf.describe(d)), features=("htf",)))
        loc = ctx.mtf.location(d)
        if abs(loc) >= 0.2:
            ev.append(Evidence("mtf", "mtf:location", 0.3 * loc, f"{'Buying in 1h discount' if (loc > 0 and d > 0) else ('Selling in 1h premium' if loc > 0 else 'Poor 1h location (premium/discount)')}", features=("htf",)))
        s4 = ctx.mtf.summaries.get("4h")
        if s4 is not None and s4.bias * d < -0.6:
            ev.append(Evidence("mtf", "mtf:4h_opp", -0.3, "4h trend strongly against", features=("htf",)))
        ev.extend(ctx.risk.evidence(setup.direction, self.cfg.market_risk))
        # ---------------- momentum (supporting only)
        rsi = v5.last("rsi")
        if math.isfinite(rsi):
            if (d > 0 and rsi >= 76) or (d < 0 and rsi <= 24):
                ev.append(Evidence("momentum", "mom:rsi", -0.35, f"RSI {rsi:.0f}: extended in trade direction", features=("rsi",)))
            elif (d > 0 and 45 <= rsi <= 68) or (d < 0 and 32 <= rsi <= 55):
                ev.append(Evidence("momentum", "mom:rsi", 0.15, f"RSI {rsi:.0f} supportive, not extended", features=("rsi",)))
        hist = v5.col("macd_hist")
        if len(v5) > 3 and math.isfinite(hist[-1]) and math.isfinite(hist[-2]):
            if hist[-1] * d > 0 and (hist[-1] - hist[-2]) * d > 0:
                ev.append(Evidence("momentum", "mom:macd", 0.2, "MACD histogram expanding in trade direction", features=("macd",)))
            elif hist[-1] * d < 0 and (hist[-1] - hist[-2]) * d < 0 and setup.strategy not in REVERSAL_STRATS:
                ev.append(Evidence("momentum", "mom:macd", -0.2, "Momentum still expanding against trade", features=("macd",)))
        e20 = v5.last("ema20")
        a = ctx.atr5
        if math.isfinite(e20) and a > 0:
            ext = (ctx.price - e20) / a * d
            if ext > 2.5:
                ev.append(Evidence("momentum", "mom:extension", -0.4, f"Price {ext:.1f} ATR extended from EMA20", features=("extension",)))
        vw, vsd = v5.last("vwap"), v5.last("vwap_sd")
        if math.isfinite(vw) and math.isfinite(vsd) and vsd > 0:
            zv = (ctx.price - vw) / vsd * d
            if zv > 2.2:
                ev.append(Evidence("momentum", "mom:vwap_ext", -0.3, f"Price {zv:.1f}σ beyond VWAP in trade direction", features=("vwap",)))
        k = v5.last("stoch_k")
        dd = v5.last("stoch_d")
        if math.isfinite(k) and math.isfinite(dd):
            if (d > 0 and k < 25 and k > dd) or (d < 0 and k > 75 and k < dd):
                ev.append(Evidence("momentum", "mom:stochrsi", 0.15, "StochRSI turning from extreme", features=("rsi",)))
        div_rsi = None
        if setup.strategy in REVERSAL_STRATS:
            pass  # (bundled) from qse.analysis.indicators import rsi_divergence

            base = v5.base
            kind = "L" if d > 0 else "H"
            pts = [(s.idx - base, s.price) for s in ctx.s5.internal_swings if s.kind == kind and 0 <= s.idx - base < len(v5)]
            div_rsi = rsi_divergence(pts, v5.col("rsi"), kind)
            if div_rsi > 0:
                ev.append(Evidence("momentum", "mom:rsi_div", 0.2 + 0.2 * min(div_rsi, 1.0), f"{'Bullish' if d > 0 else 'Bearish'} RSI divergence", features=("rsi",)))
        adx = v5.last("adx")
        if math.isfinite(adx) and adx >= 25 and ctx.regime.regime.trend_sign == d:
            ev.append(Evidence("momentum", "mom:adx", 0.15, f"ADX {adx:.0f}: trend strength supports continuation", features=("adx",)))
        return ev

    def execution(self, ctx: AnalysisContext, setup: Setup, entry: EntryPlan, micro: MicroConfirmation | None) -> list[Evidence]:
        a = ctx.atr5
        ev: list[Evidence] = []
        conf, srcs = ctx.levels.confluence(entry.zone_low, entry.zone_high)
        cats = sorted({s for s in srcs})
        ev.append(Evidence("entry", "entry:confluence", 0.15 + 0.6 * conf,
                           f"Entry zone confluence {conf:.2f} ({', '.join(cats[:3])})" if cats else "Entry zone has little confluence"))
        width = (entry.zone_high - entry.zone_low) / a
        if width <= 0.35:
            ev.append(Evidence("entry", "entry:tight", 0.15, f"Tight entry zone ({width:.2f} ATR)"))
        dist = abs(ctx.price - entry.preferred) / a
        if entry.execution is ExecutionType.LIMIT:
            ev.append(Evidence("entry", "entry:distance", 0.2 if dist <= 0.35 else (0.0 if dist <= 0.7 else -0.2),
                               f"Price {dist:.2f} ATR from preferred entry"))
        if micro is not None:
            if micro.confirmed:
                ev.append(Evidence("entry", "entry:micro", 0.25 + 0.35 * micro.score, f"1m confirmation: {micro.describe()}", features=("micro",)))
            elif micro.opposing:
                ev.append(Evidence("entry", "entry:micro", -0.25, "1m: " + "; ".join(micro.opposing), features=("micro",)))
        if math.isfinite(ctx.spread_bps) and ctx.spread_bps > 3.0:
            ev.append(Evidence("entry", "entry:spread", -0.2, f"Wide spread {ctx.spread_bps:.1f} bps"))
        return ev

    @staticmethod
    def rr(risk: RiskMetrics, targets: list[TargetLevel]) -> list[Evidence]:
        ev: list[Evidence] = []
        if risk.rr_net:
            r1 = risk.rr_net[0]
            ev.append(Evidence("rr", "rr:tp1", clamp((r1 - 0.8) / 1.2, -1, 1) * 0.7, f"TP1 net {r1:.2f}R after fees & slippage"))
        if risk.calibration_n > 0:  # an uncalibrated (no-edge) prior EV carries no information
            ev.append(Evidence("rr", "rr:ev", clamp(risk.expected_value_r / 0.5, -1, 1) * 0.6, f"Expected value {risk.expected_value_r:+.2f}R ({risk.prob_source})"))
        if targets:
            p = targets[0].reach_prob
            ev.append(Evidence("rr", "rr:reach", clamp((p - 0.45) / 0.3, -1, 1) * 0.3, f"TP1 reach probability {p:.0%} (volatility & obstacles)"))
        return ev


# ==================================================================================================
# qse.scoring.gates
# Fatal Risk Gate — non-compensable conditions.
# ==================================================================================================

class FatalGates:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg

    def data(self, ctx: AnalysisContext, now_ms: int | None = None) -> list[str]:
        out = []
        v5, v1 = ctx.v5, ctx.v1
        for name, v, tf_ms, k in (("5m", v5, 300_000, 60), ("1m", v1, 60_000, 120)):
            t = v.t[-k:]
            if t.size >= 2 and not (abs(t[1:] - t[:-1] - tf_ms) < 1).all():
                out.append(f"{name} data has gaps in the last {k} bars")
        if not (ctx.atr5 > 0 and math.isfinite(ctx.atr5)):
            out.append("invalid ATR")
        if now_ms is not None and ctx.live:
            age = now_ms - ctx.ts
            if age > self.cfg.market_risk.stale_data_s * 1000:
                out.append(f"stale data ({age / 1000:.0f}s old)")
        return out

    def liquidity(self, ctx: AnalysisContext) -> list[str]:
        out = []
        sc = self.cfg.scanner
        mover = "mover" in ctx.tags
        max_spread = sc.movers_max_spread_bps if mover else sc.max_spread_bps
        min_qv = sc.movers_min_quote_volume if mover else sc.min_quote_volume_24h
        if math.isfinite(ctx.spread_bps) and ctx.spread_bps > max_spread:
            out.append(f"spread {ctx.spread_bps:.1f} bps > {max_spread}")
        qv = float(ctx.v5.qv[-288:].sum())
        if qv < min_qv * 0.6:
            out.append(f"24h quote volume {qv / 1e6:.1f}M below minimum")
        return out

    def plan(self, ctx: AnalysisContext, entry: EntryPlan, stop: StopPlan, targets: list[TargetLevel], risk: RiskMetrics) -> list[str]:
        rc = self.cfg.planning.risk
        tc = self.cfg.planning.targets
        ec = self.cfg.planning.entry
        out = []
        if not targets:
            out.append("no realistic target")
            return out
        if risk.rr_net[0] < tc.min_rr_tp1_net:
            out.append(f"TP1 net R:R {risk.rr_net[0]:.2f} < {tc.min_rr_tp1_net}")
        if risk.tp1_net_return_pct < rc.min_tp1_net_pct:
            out.append(f"TP1 net return {risk.tp1_net_return_pct:.3f}% too small after costs")
        cost = risk.entry_fee + risk.slippage_entry + risk.exit_fee_tp
        reward_net = risk.rr_net[0] * risk.risk_net
        if cost > 0 and reward_net < rc.min_tp1_cost_multiple * cost:
            out.append(f"TP1 net reward only {reward_net / cost:.1f}x round-trip cost")
        if risk.risk_net > 0 and cost / risk.risk_net > rc.max_cost_to_risk:
            out.append(f"stop too tight: round-trip cost is {100 * cost / risk.risk_net:.0f}% of the risk "
                       f"(max {100 * rc.max_cost_to_risk:.0f}%)")
        # EV is only a hard gate when probabilities are calibrated on measured outcomes;
        # with the uncalibrated prior (no assumed edge) it is reported but cannot be trusted either way.
        if risk.calibration_n > 0 and risk.expected_value_r < rc.min_ev_r:
            out.append(f"expected value {risk.expected_value_r:+.2f}R below {rc.min_ev_r}")
        if entry.execution is ExecutionType.MARKET:
            slip_bps = entry.expected_slippage / max(entry.preferred, 1e-12) * 1e4
            if slip_bps > ec.market_max_slippage_bps:
                out.append(f"market slippage {slip_bps:.1f} bps too high")
        d = 1 if targets[0].price > entry.preferred else -1
        if (ctx.price - stop.price) * d <= 0:
            out.append("price already beyond the stop")
        if (ctx.price - targets[0].price) * d >= 0:
            out.append("MISSED: price already at TP1")
        return out

    def chased(self, price: float, entry: EntryPlan, stop: StopPlan, targets: list[TargetLevel]) -> bool:
        """True when price has already left the entry zone toward TP1 by too much to chase.
        Not fatal: the setup waits (unpublished) for a retest of the entry zone."""
        ec = self.cfg.planning.entry
        if not targets or entry.execution is ExecutionType.MARKET:
            return False
        d = 1 if targets[0].price > entry.preferred else -1
        moved = (price - entry.preferred) * d
        to_tp1 = abs(targets[0].price - entry.preferred)
        return moved > max(ec.chase_max_frac_tp1 * to_tp1, ec.chase_max_r * stop.distance)

    def market(self, ctx: AnalysisContext, direction) -> list[str]:
        return ctx.risk.fatal(direction, self.cfg.market_risk)


# ==================================================================================================
# qse.scoring.scorer
# Explainable 0-100 quality score with de-duplication and correlation control.
# ==================================================================================================

class Scorer:
    def __init__(self, cfg: ScoringConfig) -> None:
        self.cfg = cfg

    def score(self, evidence: list[Evidence], threshold: float) -> ScoreCard:
        cfg = self.cfg
        best: dict[str, Evidence] = {}
        for e in evidence:
            cur = best.get(e.key)
            if cur is None or abs(e.score) > abs(cur.score):
                best[e.key] = e
        items = sorted(best.values(), key=lambda e: -abs(e.score))
        uses: dict[str, int] = {}
        group_raw = {g: 0.0 for g in FACTOR_GROUPS}
        contrib: list[tuple[Evidence, float]] = []
        for e in items:
            factor = 1.0
            for f in e.features:
                k = uses.get(f, 0)
                factor *= cfg.feature_reuse_discount ** k
                uses[f] = k + 1
            s = e.score * factor
            group_raw[e.group] += s
            contrib.append((e, s))
        group_val: dict[str, float] = {}
        for g, raw in group_raw.items():
            v = math.tanh(raw / cfg.saturation)
            group_val[g] = max(cfg.min_negative_floor, v)
        # bar-level order flow carries less information than tick-level flow
        of_items = [e for e in best.values() if e.group == "order_flow"]
        if of_items and all(e.quality in (DataQuality.REAL_BAR, DataQuality.COARSE_BOOK) for e in of_items):
            group_val["order_flow"] = min(group_val["order_flow"], cfg.bar_level_flow_cap)
        penalties: list[str] = []
        for a, b, rho in cfg.correlated_groups:
            va, vb = group_val.get(a, 0.0), group_val.get(b, 0.0)
            if va > 0 and vb > 0:
                small = a if va * cfg.weights[a] < vb * cfg.weights[b] else b
                group_val[small] *= 1.0 - rho
                penalties.append(f"correlation {a}/{b}: {small} discounted {rho:.0%}")
        points = {g: cfg.weights[g] * group_val[g] for g in FACTOR_GROUPS}
        total = max(0.0, min(100.0, sum(points.values())))
        # per-evidence attribution: leave-one-out change of its group's points
        pos: list[tuple[str, float]] = []
        neg: list[tuple[str, float]] = []
        for e, s in contrib:
            g = e.group
            raw = group_raw[g]
            with_ = max(cfg.min_negative_floor, math.tanh(raw / cfg.saturation))
            without = max(cfg.min_negative_floor, math.tanh((raw - s) / cfg.saturation))
            delta = cfg.weights[g] * (with_ - without)
            if s > 0:
                pos.append((e.text, delta))
            elif s < 0:
                neg.append((e.text, delta))
        pos.sort(key=lambda x: -x[1])
        neg.sort(key=lambda x: x[1])
        return ScoreCard(total=total, grade=self.grade(total, threshold), group_points=points, positives=pos, negatives=neg,
                         threshold=threshold, penalties=penalties)

    def grade(self, total: float, threshold: float) -> Grade:
        th = self.cfg.grade_thresholds
        if total < threshold:
            return Grade.C if total >= th["C"] else Grade.REJECT
        if total >= th["A+"]:
            return Grade.A_PLUS
        if total >= th["A"]:
            return Grade.A
        return Grade.B


# ==================================================================================================
# qse.scoring.threshold
# Adaptive tradable-score threshold.
# ==================================================================================================

class AdaptiveThreshold:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.sent: deque[int] = deque(maxlen=5000)
        self.loss_bump = 0.0
        self.strategy_adj: dict[tuple[str, str, str], float] = {}

    def record_signal(self, ts: int) -> None:
        self.sent.append(ts)

    def frequency_adjust(self, now_ms: int) -> float:
        sc = self.cfg.scoring
        lo, hi = sc.target_signals_per_day
        if not self.sent:
            return 0.0
        span = min(DAY_MS, max(1, now_ms - self.sent[0]))
        if span < 6 * 3_600_000:
            return 0.0  # not enough history to judge frequency
        n = sum(1 for t in self.sent if now_ms - t <= DAY_MS)
        rate = n * DAY_MS / span
        if rate < 0.5 * lo:
            return -min(sc.frequency_adjust_max, 2.0)
        if rate < lo:
            return -1.0
        if rate > 1.5 * hi:
            return sc.frequency_adjust_max
        if rate > hi:
            return 1.5
        return 0.0

    def value(self, regime: Regime, vol: VolRegime, direction: Direction, strategy: str, now_ms: int) -> float:
        sc = self.cfg.scoring
        base = sc.grade_thresholds["B"]
        side = self.cfg.strategies.long if direction is Direction.LONG else self.cfg.strategies.short
        t = base + sc.regime_threshold_adjust.get(regime.value, 0.0) + sc.vol_threshold_adjust.get(vol.value, 0.0)
        t += side.score_offset
        t += self.strategy_adj.get((strategy, regime.value, direction.value), 0.0)
        t += self.frequency_adjust(now_ms)
        t += self.loss_bump
        return clamp(t, sc.grade_thresholds["C"] + 2.0, sc.grade_thresholds["A"])


# ==================================================================================================
# qse.strategy.base
# Strategy base class and direction-aware helpers.
# ==================================================================================================

class Strategy(ABC):
    name: str = "base"
    long_label: str = ""
    short_label: str = ""
    default_confirmation: ConfirmationPolicy = ConfirmationPolicy.PREFERRED
    default_expiry_bars: int = 6
    reversal: bool = False  # counter-trend capable (stricter in strong trends)

    def __init__(self, direction: Direction, cfg: AppConfig) -> None:
        self.direction = direction
        self.d = direction.sign
        self.cfg = cfg
        sc = cfg.strategies
        self.expiry = sc.expiry_bars.get(self.name, self.default_expiry_bars)
        ov = sc.confirmation_override.get(self.name)
        self.confirmation = ConfirmationPolicy(ov) if ov else self.default_confirmation

    @property
    def label(self) -> str:
        return self.long_label if self.d > 0 else self.short_label

    @abstractmethod
    def detect(self, ctx: AnalysisContext) -> Setup | None:  # pragma: no cover - interface
        ...

    # ------------------------------------------------------------------ helpers
    def ev(self, group: str, key: str, score: float, text: str, quality: DataQuality = DataQuality.REAL_BAR,
           features: tuple[str, ...] = ()) -> Evidence:
        return Evidence(group, f"{key}", score, text, quality, features)

    def beyond(self, a: float, b: float) -> float:
        """Signed distance of a beyond b in trade direction (positive = a is 'better side')."""
        return (a - b) * self.d

    def zone(self, p1: float, p2: float, kind: str, tf: str = "5m", strength: float = 0.0, idx: int = -1) -> Zone:
        return Zone(min(p1, p2), max(p1, p2), kind, tf, strength, [kind], idx)

    def proximal(self, z: Zone) -> float:
        """Edge of the zone price meets first coming from the trade side (long: top of demand)."""
        return z.high if self.d > 0 else z.low

    def distal(self, z: Zone) -> float:
        return z.low if self.d > 0 else z.high

    def too_far(self, ctx: AnalysisContext, z: Zone, max_atr: float = 2.0) -> bool:
        """Price already far beyond the zone in trade direction (chasing) or through it the wrong way."""
        a = ctx.atr5
        beyond_prox = self.beyond(ctx.price, self.proximal(z))
        through = self.beyond(self.distal(z), ctx.price)  # >0 when price is past the distal edge (wrong side)
        return beyond_prox > max_atr * a or through > 0.25 * a

    def make_setup(self, ctx: AnalysisContext, poi: Zone, invalidation: float, inv_reason: str, trigger: str,
                   evidence: list[Evidence], *, label: str | None = None, entry_style: str = "level",
                   execution: ExecutionType = ExecutionType.LIMIT, confirmation: ConfirmationPolicy | None = None,
                   stop_anchors: list[tuple[float, str]] | None = None, target_hints: list[TargetHint] | None = None,
                   expiry: int | None = None, meta: dict | None = None) -> Setup | None:
        if not (math.isfinite(invalidation) and math.isfinite(poi.low) and math.isfinite(poi.high)):
            return None
        # invalidation must lie on the losing side of the POI
        if self.beyond(self.distal(poi), invalidation) < 0:
            invalidation = self.distal(poi) - self.d * 0.05 * ctx.atr5
        return Setup(
            symbol=ctx.symbol, direction=self.direction, strategy=self.name, label=label or self.label,
            ts=ctx.ts, bar_index=ctx.now_idx, poi=poi, structural_invalidation=float(invalidation),
            invalidation_reason=inv_reason, trigger=trigger, confirmation=confirmation or self.confirmation,
            evidence=evidence, execution_hint=execution, expiry_bars=expiry or self.expiry, entry_style=entry_style,
            target_hints=target_hints or [], stop_anchors=stop_anchors or [], meta=meta or {},
        )


# ==================================================================================================
# qse.strategy.library
# Strategy library — 12 setup families, each with entry conditions, invalidation and trigger.
# ==================================================================================================

STRONG_POOLS = ("eq", "pd", "session", "htf_swing", "swing_ext", "range")


# ---------------------------------------------------------------------------
# 1. Liquidity sweep + reclaim (incl. failed breakdown / failed breakout)
# ---------------------------------------------------------------------------
class LiquiditySweepReclaim(Strategy):
    name = "liquidity_sweep_reclaim"
    long_label = "LIQUIDITY SWEEP + RECLAIM"
    short_label = "LIQUIDITY SWEEP + REJECTION"
    reversal = True
    default_expiry_bars = 6

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        best = None
        for s in ctx.liq.sweeps:
            if s.direction != d or s.bars_since > 4 or not s.reclaimed or s.failed:
                continue
            if s.pool.kind not in STRONG_POOLS and s.pool.strength < 0.45:
                continue
            score = s.quality * s.pool.strength
            if best is None or score > best[0]:
                best = (score, s)
        if best is None:
            return None
        sw = best[1]
        pool = sw.pool
        if self.beyond(ctx.price, pool.price) < -0.1 * a:  # lost the reclaimed level again
            return None
        ev = []
        ev.append(self.ev("liquidity", f"sweep:{pool.side}@{pool.price:.8g}", 0.55 + 0.6 * sw.quality * pool.strength,
                          f"{'Sell' if d > 0 else 'Buy'}-side liquidity swept ({pool.label}) and reclaimed", features=("sweep",)))
        if pool.kind == "eq":
            ev.append(self.ev("liquidity", "sweep:eq", 0.25, f"Equal {'lows' if d > 0 else 'highs'} x{pool.members} taken", features=("sweep",)))
        if pool.kind in ("pd", "session", "htf_swing"):
            ev.append(self.ev("liquidity", "sweep:external", 0.25, "External liquidity (HTF / session / prior day) swept", features=("sweep",)))
        if sw.delta_ratio * d < -0.08:
            ev.append(self.ev("order_flow", "sweep:trapped", 0.35, f"Trapped {'sellers' if d > 0 else 'buyers'}: aggressive flow into the sweep reversed",
                              features=("kline_delta",)))
        if sw.rvol >= 1.5:
            ev.append(self.ev("volume", "sweep:rvol", 0.25, f"Sweep candle volume {sw.rvol:.1f}x average", features=("rvol",)))
        # structure shift after the sweep (internal or external)
        shift = None
        for e in ctx.s5.internal_events + ctx.s5.events:
            if e.direction == d and e.idx >= sw.idx and e.kind == "CHOCH":
                shift = e
        if shift is not None:
            sc = 0.75 if shift.scope == "external" else 0.45
            if shift.mss:
                sc += 0.2
            ev.append(self.ev("structure", "struct:shift_after_sweep", sc,
                              f"5m {'MSS' if shift.mss else 'CHoCH'} ({shift.scope}) after the sweep", features=("structure_event",)))
        elif ctx.regime.regime.is_strong_trend and ctx.regime.regime.trend_sign == -d:
            return None  # sweep against a strong trend without any structure shift = catching a knife
        rng = ctx.s5.range
        if rng is not None and abs(pool.price - (rng.low if d > 0 else rng.high)) <= 0.4 * a:
            ev.append(self.ev("structure", "struct:range_edge", 0.3, f"Sweep at range {'low' if d > 0 else 'high'} (failed {'breakdown' if d > 0 else 'breakout'})",
                              features=("range",)))
        level = pool.price
        poi = self.zone(level - d * 0.08 * a, level + d * 0.35 * a, "sweep_reclaim")
        # include a reclaim-leg FVG right above the level (long) when present
        for f in ctx.liq.open_fvgs(d):
            if f.idx >= sw.idx and self.beyond(f.low if d > 0 else f.high, level) >= -0.1 * a and abs(f.ce - level) <= 0.8 * a:
                poi = self.zone(min(poi.low, f.low), max(poi.high, f.high), "sweep_reclaim+fvg")
                ev.append(self.ev("liquidity", "fvg:reclaim_leg", 0.2, "Reclaim leg left a fair value gap", features=("fvg",)))
                break
        if self.too_far(ctx, poi, 1.8):
            return None
        counter_strong = ctx.regime.regime.is_strong_trend and ctx.regime.regime.trend_sign == -d
        failed_x = rng is not None and abs(pool.price - (rng.low if d > 0 else rng.high)) <= 0.4 * a
        label = ("FAILED BREAKDOWN + RECLAIM" if d > 0 else "FAILED BREAKOUT + REJECTION") if failed_x else self.label
        if shift is not None:
            label += " + MSS" if shift.mss else " + CHOCH"
        return self.make_setup(
            ctx, poi, sw.extreme, f"{'below' if d > 0 else 'above'} sweep {'low' if d > 0 else 'high'}",
            f"1m {'bullish' if d > 0 else 'bearish'} reclaim/hold of {level:.8g}", ev, label=label, entry_style="level",
            confirmation=ConfirmationPolicy.REQUIRED if counter_strong else None,
            stop_anchors=[(sw.extreme, "sweep extreme")], meta={"level": level, "sweep_idx": sw.idx},
        )


# ---------------------------------------------------------------------------
# 2. Structure shift (CHoCH / MSS) retrace into the displacement leg
# ---------------------------------------------------------------------------
class StructureShiftRetrace(Strategy):
    name = "structure_shift_retrace"
    long_label = "BULLISH CHoCH + RETRACE"
    short_label = "BEARISH CHoCH + RETRACE"
    reversal = True
    default_expiry_bars = 8

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        cand = None
        for e in reversed(ctx.s5.events + ctx.s5.internal_events):
            age = ctx.now_idx - e.idx
            if e.direction != d or e.kind != "CHOCH" or e.failed or age > 15 or age < 1:
                continue
            if e.scope == "internal" and not (e.mss or e.displacement):
                continue
            cand = e
            break
        if cand is None:
            return None
        base = ctx.v5.base
        o_rel = cand.origin_idx - base
        if o_rel < 0:
            return None
        seg_h = ctx.v5.h[o_rel:]
        seg_l = ctx.v5.l[o_rel:]
        leg_ext = float(seg_h.max()) if d > 0 else float(seg_l.min())
        origin = cand.origin_price
        leg = (leg_ext - origin) * d
        if leg < 1.2 * a:
            return None
        retr = (leg_ext - ctx.price) * d / leg
        if retr < 0.2 or retr > 0.88:
            return None
        # POI candidates: FVG / OB created by the shift leg in the discount (long) half
        eq = origin + d * 0.5 * leg
        pois: list[tuple[float, Zone, str]] = []
        for f in ctx.liq.open_fvgs(d):
            if f.idx >= cand.origin_idx and self.beyond(eq, f.ce) >= -0.15 * leg:
                pois.append((0.6 + (0.2 if f.displacement else 0.0), Zone(f.low, f.high, "fvg"), "ce"))
        for ob in ctx.levels.order_blocks:
            if ob.tf == "5m" and ob.event_idx == cand.idx and not ob.invalidated and ob.acts_as == d:
                pois.append((0.7, Zone(ob.low, ob.high, "ob"), "proximal"))
        ote_lo = origin + d * 0.21 * leg
        ote_hi = origin + d * 0.38 * leg
        pois.append((0.45, self.zone(ote_lo, ote_hi, "ote"), "confluence"))
        best = None
        for base_s, z, style in pois:
            conf, _ = ctx.levels.confluence(z.low, z.high)
            dist = z.distance(ctx.price) / a
            s = base_s + 0.4 * conf - 0.1 * dist
            if self.beyond(ctx.price, self.distal(z)) < -0.1 * a:
                continue  # price already through the POI
            if best is None or s > best[0]:
                best = (s, z, style)
        if best is None:
            return None
        _, poi, style = best
        if self.too_far(ctx, poi, 1.6):
            return None
        ev = [
            self.ev("structure", "struct:choch", 0.6 + (0.3 if cand.mss else 0.0) + 0.3 * cand.quality,
                    f"5m {'MSS' if cand.mss else 'CHoCH'} {('bullish' if d > 0 else 'bearish')} ({cand.scope}, quality {cand.quality:.2f})",
                    features=("structure_event",)),
        ]
        if cand.displacement:
            ev.append(self.ev("structure", "struct:displacement", 0.3, f"{'Bullish' if d > 0 else 'Bearish'} displacement through structure", features=("displacement",)))
        if 0.5 <= retr <= 0.79:
            ev.append(self.ev("entry", "entry:ote", 0.25, f"Retrace {retr * 100:.0f}% into optimal trade entry band"))
        # liquidity taken before the shift (sweep at origin)
        for s in ctx.liq.sweeps:
            if s.direction == d and abs(s.idx - cand.origin_idx) <= 3:
                ev.append(self.ev("liquidity", f"sweep:{s.pool.side}@{s.pool.price:.8g}", 0.45 + 0.3 * s.quality,
                                  f"Liquidity swept before the shift ({s.pool.label})", features=("sweep",)))
                break
        ind = inducement_between(ctx.s5.internal_swings, poi, ctx.price, d, ctx.now_idx)
        if ind is not None and ind.swept:
            ev.append(self.ev("liquidity", "liq:inducement", 0.2, "Inducement swept on the way into the POI", features=("sweep",)))
        counter = ctx.mtf.alignment(d) < -0.35
        return self.make_setup(
            ctx, poi, origin, f"{'below' if d > 0 else 'above'} the shift-leg origin (protected {'low' if d > 0 else 'high'})",
            f"price in POI + 1m {'bullish' if d > 0 else 'bearish'} confirmation", ev, entry_style=style,
            confirmation=ConfirmationPolicy.REQUIRED if counter else None, stop_anchors=[(origin, "leg origin")],
            meta={"event_idx": cand.idx, "leg_ext": leg_ext},
        )


# ---------------------------------------------------------------------------
# 3. Breakout / breakdown retest (BOS + retest of the broken level)
# ---------------------------------------------------------------------------
class BreakoutRetest(Strategy):
    name = "breakout_retest"
    long_label = "BREAKOUT RETEST"
    short_label = "BREAKDOWN RETEST"
    default_expiry_bars = 6

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        ev_ = None
        for e in reversed(ctx.s5.events):
            age = ctx.now_idx - e.idx
            if e.direction != d or e.failed or age > 24 or age < 2:
                continue
            if e.quality < 0.4 or e.max_excursion_atr < 0.8:
                continue
            ev_ = e
            break
        if ev_ is None:
            return None
        level = ev_.level
        base = ctx.v5.base
        j = ev_.idx - base
        c = ctx.v5.c[j + 1 :]
        if c.size and bool((((c - level) * d) < -0.2 * a).any()):
            return None  # accepted back through the level -> not a retest, a failure
        # price must be back near the level (retest in progress)
        dist = self.beyond(ctx.price, level)
        recent_ext = float(ctx.v5.l[-3:].min()) if d > 0 else float(ctx.v5.h[-3:].max())
        touching = self.beyond(recent_ext, level) <= 0.4 * a
        if not (-0.25 * a <= dist <= 0.7 * a) or not touching:
            return None
        poi = self.zone(level - d * 0.15 * a, level + d * 0.22 * a, "broken_level")
        for ob in ctx.levels.order_blocks:
            if ob.acts_as == d and not ob.invalidated and abs(ob.mean_threshold - level) <= 0.5 * a:
                poi = self.zone(min(poi.low, ob.low), max(poi.high, ob.high), "broken_level+ob")
                break
        ev = [
            self.ev("structure", "struct:bos", 0.45 + 0.45 * ev_.quality,
                    f"5m {ev_.kind} {'up' if d > 0 else 'down'} (close-based, quality {ev_.quality:.2f})", features=("structure_event",)),
            self.ev("structure", "struct:follow_through", 0.3 if ev_.follow_through else 0.1,
                    f"Follow-through {ev_.max_excursion_atr:.1f} ATR before retest"),
        ]
        if ev_.retested and ev_.retest_held:
            ev.append(self.ev("structure", "struct:retest_held", 0.3, "Broken level retested and held"))
        if ev_.rvol >= 1.4:
            ev.append(self.ev("volume", "vol:breakout", 0.3, f"Breakout volume {ev_.rvol:.1f}x average", features=("rvol",)))
        if ev_.delta_ratio * d >= 0.1:
            ev.append(self.ev("order_flow", "of:breakout_delta", 0.25, f"Breakout candle taker delta {ev_.delta_ratio * 100:+.0f}%",
                              features=("kline_delta",)))
        for p in ctx.liq.pools:
            if p.run and abs(p.price - level) <= 0.3 * a and p.strength >= 0.5:
                ev.append(self.ev("liquidity", "liq:run", 0.25, f"Broke through {p.label} (stops run, acceptance beyond)", features=("sweep",)))
                break
        retest_ext = recent_ext
        flow_ok = ev_.delta_ratio * d >= 0.1 or ctx.flow.aggressive == d
        return self.make_setup(
            ctx, poi, level - d * 0.35 * a, f"5m close back {'below' if d > 0 else 'above'} broken level {level:.8g}",
            f"hold of {level:.8g} + 1m {'rejection' if d > 0 else 'rejection'}", ev, entry_style="level",
            label=self.label + (" + ORDER FLOW" if flow_ok else ""),
            stop_anchors=[(min(retest_ext, level) if d > 0 else max(retest_ext, level), "retest extreme"), (ev_.origin_price, "breakout origin")],
            meta={"level": level},
        )


# ---------------------------------------------------------------------------
# 4. Trend pullback (EMA / VWAP pullback, higher-low / lower-high formation)
# ---------------------------------------------------------------------------
class TrendPullback(Strategy):
    name = "trend_pullback"
    long_label = "TREND PULLBACK (HL)"
    short_label = "TREND PULLBACK (LH)"
    default_expiry_bars = 5

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        rg = ctx.regime.regime
        if rg.trend_sign != d or ctx.s5.trend != d or ctx.mtf.alignment(d) < -0.15:
            return None
        st = ctx.s5
        sh = st.last_swing("H" if d > 0 else "L")
        sl = st.last_swing("L" if d > 0 else "H")
        if sh is None or sl is None:
            return None
        impulse = (sh.price - sl.price) * d
        if impulse < 1.5 * a:
            return None
        retr = (sh.price - ctx.price) * d / impulse
        if not (0.15 <= retr <= 0.8):
            return None
        v = ctx.v5
        dyn = []
        for name in ("ema20", "ema50"):
            x = v.last(name)
            if math.isfinite(x):
                dyn.append((x, f"5m {name.upper()}"))
        vw = v.last("vwap")
        if math.isfinite(vw):
            dyn.append((vw, "VWAP"))
        for k, val in ctx.levels.anchors.items():
            if "swing low" in k and d > 0 or "swing high" in k and d < 0:
                dyn.append((val, k))
        ext2 = float(v.l[-2:].min()) if d > 0 else float(v.h[-2:].max())
        tagged = [(x, lab) for x, lab in dyn if self.beyond(ext2, x) <= 0.15 * a and self.beyond(ctx.price, x) >= -0.1 * a]
        if not tagged:
            return None
        xs = [x for x, _ in tagged]
        poi = self.zone(min(xs) - 0.1 * a, max(xs) + 0.1 * a, "dynamic_support" if d > 0 else "dynamic_resistance")
        if poi.width > 0.7 * a:
            # keep the strongest (closest to price) cluster
            near = min(tagged, key=lambda t: abs(t[0] - ctx.price))
            poi = self.zone(near[0] - 0.12 * a, near[0] + 0.12 * a, poi.kind)
            tagged = [near]
        # protected swing must lie beyond the POI
        prot = st.protected_low if d > 0 else st.protected_high
        inv = prot if math.isfinite(prot) and self.beyond(self.distal(poi), prot) > 0 and abs(self.distal(poi) - prot) <= 3.2 * a else None
        if inv is None:
            # use the most recent internal swing (higher low for longs)
            isw = st.last_swing("L" if d > 0 else "H", "internal")
            if isw is None or self.beyond(self.distal(poi), isw.price) <= 0:
                return None
            inv = isw.price
        vol = v.v
        n = len(v)
        k = max(1, ctx.now_idx - sh.idx)
        pb_vol = float(vol[-min(k, n - 1) :].mean()) if k < n else float(vol[-5:].mean())
        seg = vol[max(0, sl.idx - v.base) : max(0, sh.idx - v.base) + 1]
        imp_vol = float(seg.mean()) if seg.size else pb_vol
        ev = [
            self.ev("structure", "struct:trend", 0.45 + (0.25 if rg.is_strong_trend else 0.0),
                    f"5m {'uptrend' if d > 0 else 'downtrend'} ({rg.value.replace('_', ' ').lower()})", features=("trend",)),
            self.ev("entry", "entry:dynamic", 0.2 + 0.1 * len(tagged), "Pullback into " + " + ".join(l for _, l in tagged)),
        ]
        isw = st.last_swing("L" if d > 0 else "H", "internal")
        if isw is not None and math.isfinite(prot) and self.beyond(isw.price, prot) > 0:
            ev.append(self.ev("structure", "struct:hl", 0.3, f"{'Higher low' if d > 0 else 'Lower high'} forming above protected {'low' if d > 0 else 'high'}"))
        if imp_vol > 0 and pb_vol <= 0.85 * imp_vol:
            ev.append(self.ev("volume", "vol:corrective", 0.3, f"Corrective pullback volume ({pb_vol / imp_vol:.2f}x impulse)", features=("volume_trend",)))
        elif imp_vol > 0 and pb_vol >= 1.3 * imp_vol:
            ev.append(self.ev("volume", "vol:corrective", -0.3, "Pullback volume heavier than impulse", features=("volume_trend",)))
        rsi = v.last("rsi")
        if math.isfinite(rsi) and ((d > 0 and 38 <= rsi <= 58) or (d < 0 and 42 <= rsi <= 62)):
            ev.append(self.ev("momentum", "mom:rsi_reset", 0.2, f"RSI reset to {rsi:.0f} within trend", features=("rsi",)))
        label = ("VWAP PULLBACK" if any(l == "VWAP" for _, l in tagged) else "EMA PULLBACK") + (" (HL)" if d > 0 else " (LH)")
        return self.make_setup(
            ctx, poi, inv, f"{'below' if d > 0 else 'above'} last {'higher low' if d > 0 else 'lower high'}",
            f"1m {'micro BOS up' if d > 0 else 'micro BOS down'} / rejection at {tagged[0][1]}", ev, label=label,
            entry_style="confluence", stop_anchors=[(inv, "structural swing")],
        )


# ---------------------------------------------------------------------------
# 5. FVG continuation (displacement + fair value gap retest)
# ---------------------------------------------------------------------------
class FVGContinuation(Strategy):
    name = "fvg_continuation"
    long_label = "BULLISH FVG CONTINUATION"
    short_label = "BEARISH FVG CONTINUATION"
    default_expiry_bars = 6

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        if ctx.s5.trend != d and ctx.s5.internal_trend != d:
            return None
        best = None
        for f in ctx.liq.open_fvgs(d, 0.7):
            age = ctx.now_idx - f.idx
            if age > 15 or age < 2 or not f.displacement or f.size_atr < 0.3:
                continue
            z = Zone(f.low, f.high, "fvg")
            if self.beyond(ctx.price, self.distal(z)) < 0 or self.beyond(ctx.price, self.proximal(z)) > 0.7 * a:
                continue
            s = f.size_atr - 0.05 * age
            if best is None or s > best[0]:
                best = (s, f)
        if best is None:
            return None
        f = best[1]
        poi = Zone(f.low, f.high, "fvg")
        base = ctx.v5.base
        rel = f.idx - base
        lo = max(0, rel - 4)
        origin = float(ctx.v5.l[lo : rel + 1].min()) if d > 0 else float(ctx.v5.h[lo : rel + 1].max())
        ev = [
            self.ev("liquidity", f"fvg:{f.idx}", 0.45 + 0.2 * clamp(f.size_atr, 0, 1.5), f"Fresh {'bullish' if d > 0 else 'bearish'} FVG ({f.size_atr:.1f} ATR, {f.fill * 100:.0f}% filled)", features=("fvg",)),
            self.ev("structure", "struct:displacement", 0.35, f"{'Bullish' if d > 0 else 'Bearish'} displacement candle created the gap", features=("displacement",)),
        ]
        for e in ctx.s5.events + ctx.s5.internal_events:
            if e.direction == d and abs(e.idx - f.idx) <= 2:
                ev.append(self.ev("structure", "struct:bos", 0.4 + 0.3 * e.quality, f"Displacement broke structure ({e.kind}, {e.scope})", features=("structure_event",)))
                break
        return self.make_setup(
            ctx, poi, self.distal(poi), f"5m close through the FVG {'low' if d > 0 else 'high'}",
            f"price in FVG + 1m {'bullish' if d > 0 else 'bearish'} reaction", ev, entry_style="ce",
            stop_anchors=[(self.distal(poi), "FVG edge"), (origin, "displacement origin")],
        )


# ---------------------------------------------------------------------------
# 6. Order flow reversal: absorption / exhaustion at a level + delta shift
# ---------------------------------------------------------------------------
class OrderFlowAbsorption(Strategy):
    name = "orderflow_absorption"
    long_label = "BULLISH ABSORPTION"
    short_label = "BEARISH ABSORPTION"
    default_confirmation = ConfirmationPolicy.REQUIRED
    reversal = True
    default_expiry_bars = 4

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        evs = [e for e in ctx.flow.events if e.direction == d and ctx.now_idx - e.idx <= 3]
        if not evs:
            return None
        e = max(evs, key=lambda x: x.strength)
        ext = e.price_low if d > 0 else e.price_high
        zone = ctx.levels.zone_at(ext, 0.3 * a)
        at_level = zone is not None and zone.strength >= 0.45
        swept = ctx.liq.recent_sweep(d, within=4) is not None
        rng = ctx.s5.range
        at_range = rng is not None and ((d > 0 and rng.position(ext) <= 0.25) or (d < 0 and rng.position(ext) >= 0.75))
        if not (at_level or swept or at_range):
            return None
        flow_turn = ctx.flow.delta_shift == d or ctx.flow.delta_ratio_last * d > 0.05
        if not flow_turn:
            return None
        ev = [self.ev("order_flow", f"of:{e.kind}", 0.45 + 0.5 * e.strength, e.text, e.quality, features=("kline_delta",))]
        ev.append(self.ev("order_flow", "of:delta_shift", 0.3, f"Delta turned {'positive' if d > 0 else 'negative'} after the {e.kind}", features=("kline_delta",)))
        if at_level:
            ev.append(self.ev("liquidity", "lvl:at_support", 0.25 + 0.3 * zone.strength,
                              f"At {'support' if d > 0 else 'resistance'} zone ({', '.join(sorted(set(zone.sources))[:3])})"))
        if swept:
            ev.append(self.ev("liquidity", "sweep:recent", 0.3, "Liquidity swept into the absorption", features=("sweep",)))
        book = ctx.book
        if book is not None and book.synced and book.quality is DataQuality.REAL_BOOK:
            w = book.nearest_wall("bid" if d > 0 else "ask", 40)
            if w is not None and w.age_s >= 20:
                ev.append(self.ev("order_flow", "book:wall_held", 0.25, f"{'Bid' if d > 0 else 'Ask'} wall {w.size_usd / 1e3:.0f}k held ({w.age_s:.0f}s)", DataQuality.REAL_BOOK, features=("book",)))
        top = e.price_high if d > 0 else e.price_low
        poi = self.zone(ext, top if abs(top - ext) >= 0.15 * a else ext + d * 0.3 * a, "absorption")
        if self.too_far(ctx, poi, 1.4):
            return None
        stop_ref = ext
        if zone is not None:
            stop_ref = min(ext, zone.low) if d > 0 else max(ext, zone.high)
        label = ("SELLER EXHAUSTION" if d > 0 else "BUYER EXHAUSTION") if e.kind == "exhaustion" else self.label
        return self.make_setup(ctx, poi, ext, f"{'below' if d > 0 else 'above'} the absorption extreme",
                               f"1m delta shift + micro {'BOS up' if d > 0 else 'BOS down'}", ev, label=label, entry_style="proximal",
                               stop_anchors=[(stop_ref, "absorption zone")])


# ---------------------------------------------------------------------------
# 7. Range reversal (range edge + value-area rejection)
# ---------------------------------------------------------------------------
class RangeReversal(Strategy):
    name = "range_reversal"
    long_label = "RANGE REVERSAL (LOW)"
    short_label = "RANGE REVERSAL (HIGH)"
    reversal = True
    default_expiry_bars = 6

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        rng = ctx.s5.range
        if rng is None or ctx.regime.regime.is_strong_trend:
            return None
        pos = rng.position(ctx.price)
        if (d > 0 and pos > 0.3) or (d < 0 and pos < 0.7):
            return None
        edge = rng.low if d > 0 else rng.high
        width = rng.high - rng.low
        rej = rejection(ctx.v5, edge + d * 0.05 * a, -d, lookback=3, min_wick_ratio=0.35)
        sweep = ctx.liq.recent_sweep(d, within=4)
        vol = ctx.vol
        val_rej = vol.rejected_val if d > 0 else vol.rejected_vah
        if rej < 0 and sweep is None and not val_rej:
            return None
        ev = [self.ev("structure", "struct:range", 0.35 + 0.08 * (rng.touches_low + rng.touches_high - 4),
                      f"Established range ({rng.touches_high} highs / {rng.touches_low} lows, {rng.width_atr:.1f} ATR)", features=("range",))]
        if rej >= 0:
            ev.append(self.ev("structure", "struct:edge_rejection", 0.35, f"Rejection wick at range {'low' if d > 0 else 'high'}"))
        if sweep is not None:
            ev.append(self.ev("liquidity", f"sweep:{sweep.pool.side}@{sweep.pool.price:.8g}", 0.4 + 0.3 * sweep.quality,
                              f"Range {'low' if d > 0 else 'high'} liquidity swept ({sweep.pool.label})", features=("sweep",)))
        if val_rej:
            ev.append(self.ev("volume", "vol:va_rejection", 0.3, f"Rejected {'below VAL' if d > 0 else 'above VAH'} back into value", features=("profile",)))
        poi = self.zone(edge, edge + d * 0.22 * width, "range_edge")
        inv = edge
        if sweep is not None:
            inv = sweep.extreme
        else:
            inv = float(ctx.v5.l[-4:].min()) if d > 0 else float(ctx.v5.h[-4:].max())
            inv = min(inv, edge) if d > 0 else max(inv, edge)
        hints = [TargetHint(rng.mid, "range midpoint", 0.45, "range_mid"), TargetHint(rng.high if d > 0 else rng.low, f"range {'high' if d > 0 else 'low'}", 0.7, "range_edge")]
        if self.too_far(ctx, poi, 1.2):
            return None
        return self.make_setup(ctx, poi, inv, f"acceptance {'below' if d > 0 else 'above'} the range", f"1m {'reclaim' if d > 0 else 'rejection'} at range edge",
                               ev, entry_style="proximal", target_hints=hints, stop_anchors=[(inv, "range edge extreme")])


# ---------------------------------------------------------------------------
# 8. Compression breakout / volatility squeeze release / range breakout
# ---------------------------------------------------------------------------
class CompressionBreakout(Strategy):
    name = "compression_breakout"
    long_label = "COMPRESSION BREAKOUT"
    short_label = "COMPRESSION BREAKDOWN"
    default_confirmation = ConfirmationPolicy.NONE
    default_expiry_bars = 3

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        p = None
        for name in ("volatility_squeeze_release", "compression_breakout", "range_breakout" if d > 0 else "range_breakdown"):
            q = ctx.pattern(name, d, within=2)
            if q is not None and (p is None or q.quality > p.quality):
                p = q
        if p is None or p.quality < 0.5:
            return None
        if ctx.flow.delta_ratio_3 * d < 0.03:
            return None
        lvl = p.breakout_level
        dist = self.beyond(ctx.price, lvl)
        if dist < -0.1 * a or dist > 1.3 * a:
            return None
        ev = [self.ev("structure", f"pat:{p.name}", 0.45 + 0.5 * p.quality, f"{p.name.replace('_', ' ').title()} {'up' if d > 0 else 'down'} ({p.notes[0] if p.notes else ''})", features=("breakout",))]
        if ctx.vol.expansion or ctx.regime.vol_regime.value == "VOLATILITY_EXPANSION":
            ev.append(self.ev("volume", "vol:expansion", 0.3, "Volume / volatility expanding out of compression", features=("rvol",)))
        momentum_ok = dist <= 0.6 * a and ctx.flow.aggressive == d
        poi = self.zone(lvl - d * 0.1 * a, lvl + d * 0.35 * a, "breakout_level")
        exec_ = ExecutionType.MARKET if momentum_ok else ExecutionType.LIMIT
        conf = ConfirmationPolicy.NONE if momentum_ok else ConfirmationPolicy.PREFERRED
        if momentum_ok:
            poi = self.zone(lvl, ctx.price + d * 0.1 * a, "breakout_momentum")
        label = "VOLATILITY SQUEEZE " + ("BREAKOUT" if d > 0 else "BREAKDOWN") if p.name.startswith("volatility") else (
            ("RANGE BREAKOUT" if d > 0 else "RANGE BREAKDOWN") if p.name.startswith("range") else self.label)
        return self.make_setup(ctx, poi, p.invalidation, "back inside the compression box (midpoint)",
                               "breakout close + aggressive flow" if momentum_ok else f"retest of {lvl:.8g}", ev, label=label,
                               entry_style="momentum" if momentum_ok else "level", execution=exec_, confirmation=conf,
                               target_hints=[TargetHint(p.target, "measured move", 0.4, "measured_move")] if p.target else [],
                               stop_anchors=[(p.invalidation, "box midpoint")], meta={"level": lvl})


# ---------------------------------------------------------------------------
# 9. Bull / bear flag & pennant continuation
# ---------------------------------------------------------------------------
class FlagContinuation(Strategy):
    name = "flag_continuation"
    long_label = "BULL FLAG CONTINUATION"
    short_label = "BEAR FLAG CONTINUATION"
    default_expiry_bars = 4

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        p = None
        for name in (("bull_flag", "bull_pennant") if d > 0 else ("bear_flag", "bear_pennant")):
            q = ctx.pattern(name, d, within=3)
            if q is not None and (p is None or q.quality > p.quality):
                p = q
        if p is None or p.quality < 0.45:
            return None
        lvl = p.breakout_level
        dist = self.beyond(ctx.price, lvl)
        if dist < -0.15 * a or dist > 1.2 * a:
            return None
        ev = [self.ev("structure", f"pat:{p.name}", 0.55 + 0.45 * p.quality, f"{p.name.replace('_', ' ').title()} breakout ({p.notes[0] if p.notes else ''})", features=("breakout",))]
        if ctx.s5.trend == d:
            ev.append(self.ev("structure", "struct:trend", 0.3, "Flag in the direction of 5m structure", features=("trend",)))
        poi = self.zone(lvl - d * 0.1 * a, lvl + d * 0.3 * a, "flag_breakout")
        momentum_ok = dist <= 0.35 * a and ctx.flow.aggressive == d
        return self.make_setup(ctx, poi, p.invalidation, f"{'below' if d > 0 else 'above'} the flag {'low' if d > 0 else 'high'}",
                               "breakout hold / retest of flag boundary", ev, entry_style="momentum" if momentum_ok else "level",
                               execution=ExecutionType.MARKET if momentum_ok else ExecutionType.LIMIT,
                               confirmation=ConfirmationPolicy.NONE if momentum_ok else None,
                               target_hints=[TargetHint(p.target, "flag measured move", 0.5, "measured_move")] if p.target else [],
                               stop_anchors=[(p.invalidation, "flag extreme")], meta={"level": lvl})


# ---------------------------------------------------------------------------
# 10. VWAP reclaim / rejection (session VWAP and anchored VWAPs)
# ---------------------------------------------------------------------------
class VWAPReclaim(Strategy):
    name = "vwap_reclaim"
    long_label = "VWAP RECLAIM"
    short_label = "VWAP REJECTION"
    default_expiry_bars = 5

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        v = ctx.v5
        vw = v.col("vwap")
        c = v.c
        n = len(v)
        if n < 30 or not math.isfinite(vw[-1]):
            return None
        side = (c[-24:-3] - vw[-24:-3]) * d
        if (side < 0).sum() < 8:  # was on the wrong side for a while
            return None
        cross = None
        for j in range(n - 3, n):
            if (c[j] - vw[j]) * d > 0.05 * a and (c[j - 1] - vw[j - 1]) * d <= 0:
                cross = j
        if cross is None:
            return None
        dist = self.beyond(ctx.price, vw[-1])
        if dist < -0.1 * a or dist > 0.9 * a:
            return None
        vs = v.col("vol_sma20")[cross]
        rvol = v.v[cross] / vs if math.isfinite(vs) and vs > 0 else 1.0
        dr = (2 * v.tb[cross] - v.v[cross]) / v.v[cross] if v.v[cross] > 0 else 0.0
        if dr * d < 0:
            return None
        ev = [self.ev("structure", "struct:vwap_reclaim", 0.45, f"Session VWAP {'reclaimed' if d > 0 else 'lost'} after {int((side < 0).sum())} bars on the other side", features=("vwap",))]
        if rvol >= 1.2:
            ev.append(self.ev("volume", "vol:reclaim", 0.25, f"Reclaim candle volume {rvol:.1f}x", features=("rvol",)))
        ev.append(self.ev("order_flow", "of:reclaim_delta", clamp(dr * d / 0.2, 0, 1) * 0.4, f"Reclaim candle taker delta {dr * 100:+.0f}%", features=("kline_delta",)))
        for k, val in ctx.levels.anchors.items():
            if k.startswith("AVWAP") and self.beyond(ctx.price, val) > 0 and abs(ctx.price - val) <= 1.5 * a:
                ev.append(self.ev("entry", "entry:avwap", 0.15, f"Also {'above' if d > 0 else 'below'} {k}"))
                break
        poi = self.zone(vw[-1] - d * 0.1 * a, vw[-1] + d * 0.25 * a, "vwap")
        lo = max(0, cross - 1)
        swing_ext = float(v.l[lo:n].min()) if d > 0 else float(v.h[lo:n].max())
        vw_inv = vw[-1] - d * 0.35 * a
        # invalidation: acceptance back through VWAP or the reclaim retest extreme (whichever is closer to entry, max 1.2 ATR)
        inv = vw_inv if abs(swing_ext - vw[-1]) > 1.2 * a else (min(swing_ext, vw_inv) if d > 0 else max(swing_ext, vw_inv))
        return self.make_setup(ctx, poi, inv, f"back {'below' if d > 0 else 'above'} VWAP / reclaim swing", "VWAP retest hold + 1m confirmation",
                               ev, entry_style="level", stop_anchors=[(inv, "reclaim swing")], meta={"level": float(vw[-1])})


# ---------------------------------------------------------------------------
# 11. Demand / supply zone reaction (order blocks, breakers)
# ---------------------------------------------------------------------------
class DemandSupplyReaction(Strategy):
    name = "demand_supply_reaction"
    long_label = "DEMAND ZONE REACTION"
    short_label = "SUPPLY ZONE REACTION"
    default_expiry_bars = 5

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d = self.d
        v = ctx.v5
        ext2 = float(v.l[-2:].min()) if d > 0 else float(v.h[-2:].max())
        best = None
        for ob in ctx.levels.order_blocks:
            if ob.acts_as != d or ob.mitigation_count > 1:
                continue
            if ob.invalidated and ob.kind != "breaker":
                continue
            if ob.tf == "5m" and ctx.now_idx - ob.idx > 150:
                continue
            z = Zone(ob.low, ob.high, ob.kind)
            tapped = self.beyond(ext2, self.proximal(z)) <= 0 and self.beyond(ctx.price, self.distal(z)) > 0
            if not tapped:
                continue
            tfw = {"5m": 0.0, "15m": 0.15, "1h": 0.3}.get(ob.tf, 0.0)
            s = 0.5 + tfw + (0.15 if ob.displacement else 0) + (0.15 if ob.swept_liquidity else 0) - 0.15 * ob.mitigation_count
            if best is None or s > best[0]:
                best = (s, ob, z)
        if best is None:
            return None
        s, ob, z = best
        o, c, h, l = v.o[-1], v.c[-1], v.h[-1], v.l[-1]
        rngb = max(h - l, 1e-12)
        reacting = (c - o) * d > 0 or (d > 0 and (min(o, c) - l) / rngb >= 0.45) or (d < 0 and (h - max(o, c)) / rngb >= 0.45)
        if not reacting:
            return None
        kind_txt = "breaker block" if ob.kind == "breaker" else ("demand" if d > 0 else "supply") + " order block"
        ev = [self.ev("liquidity", f"ob:{ob.idx}", 0.35 + 0.5 * clamp(s, 0, 1.2) / 1.2,
                      f"{ob.tf} {kind_txt} {'first test' if ob.mitigation_count == 0 else 'second test'}", features=("orderblock",))]
        if ob.swept_liquidity:
            ev.append(self.ev("liquidity", "ob:swept", 0.25, "Zone origin swept liquidity", features=("sweep",)))
        if ob.displacement:
            ev.append(self.ev("structure", "struct:displacement", 0.3, "Zone produced displacement / BOS", features=("displacement",)))
        ev.append(self.ev("structure", "struct:reaction", 0.25, f"{'Bullish' if d > 0 else 'Bearish'} reaction candle inside the zone"))
        label = ("BREAKER RETEST" if ob.kind == "breaker" else self.label)
        return self.make_setup(ctx, z, self.distal(z), f"5m close beyond the zone {'low' if d > 0 else 'high'}", "reaction hold + 1m confirmation",
                               ev, label=label, entry_style="proximal", stop_anchors=[(self.distal(z), "zone distal edge")])


# ---------------------------------------------------------------------------
# 12. Pattern breakouts (double bottom/top, H&S, wedges, triangles, channels, trendlines, rounded)
# ---------------------------------------------------------------------------
PATTERN_NAMES = ("double_", "head_and_shoulders", "inverse_head_and_shoulders", "falling_wedge", "rising_wedge",
                 "ascending_triangle", "descending_triangle", "symmetrical_triangle", "channel_", "rounded_",
                 "trendline_break", "failed_breakout", "failed_breakdown")


class PatternBreakout(Strategy):
    name = "pattern_breakout"
    long_label = "PATTERN BREAKOUT"
    short_label = "PATTERN BREAKDOWN"
    default_expiry_bars = 5

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        best = None
        for p in ctx.patterns:
            if p.direction != d or p.status != "confirmed" or p.bars_since_confirm(ctx.now_idx) > 3:
                continue
            if not any(p.name.startswith(x) for x in PATTERN_NAMES):
                continue
            if best is None or p.quality > best.quality:
                best = p
        if best is None or best.quality < 0.45:
            return None
        p = best
        lvl = p.breakout_level
        dist = self.beyond(ctx.price, lvl)
        if dist < -0.2 * a or dist > 1.2 * a:
            return None
        name = p.name.replace("_", " ").upper()
        ev = [self.ev("structure", f"pat:{p.name}", 0.5 + 0.5 * p.quality, f"{p.name.replace('_', ' ').title()} confirmed ({p.notes[0] if p.notes else ''})", features=("breakout",))]
        poi = self.zone(lvl - d * 0.12 * a, lvl + d * 0.3 * a, "pattern_level")
        inv = p.invalidation
        if self.beyond(self.distal(poi), inv) <= 0:
            inv = self.distal(poi) - d * 0.3 * a
        return self.make_setup(ctx, poi, inv, f"pattern invalidation {inv:.8g}", f"retest of {lvl:.8g} + 1m hold", ev,
                               label=name, entry_style="level",
                               target_hints=[TargetHint(p.target, "pattern measured move", 0.45, "measured_move")] if p.target else [],
                               stop_anchors=[(inv, "pattern invalidation")], meta={"level": lvl})


# ---------------------------------------------------------------------------
# 13. Harmonic PRZ reversal (Bat / ABCD / Gartley / Butterfly / Crab), one strategy per family
# ---------------------------------------------------------------------------
class HarmonicPRZ(Strategy):
    """Completed harmonic pattern whose D point traded into the PRZ and a closed bar already confirmed the
    reversal. The pattern alone is never enough: the entry needs a pullback towards D, a 1m confirmation
    (REQUIRED) and the usual score / cost / R:R gates. Stop behind D (the reversal fails if D breaks)."""
    name = "harmonic"
    patterns: tuple[str, ...] = ()
    long_label = "HARMONIC PRZ REVERSAL"
    short_label = "HARMONIC PRZ REVERSAL"
    default_confirmation = ConfirmationPolicy.REQUIRED
    reversal = True
    default_expiry_bars = 6

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        best = None
        for p in ctx.harmonics:
            if p.direction != d or p.name not in self.patterns:
                continue
            key = (p.quality + (0.05 if p.tf == "15m" else 0.0))
            if best is None or key > best[0]:
                best = (key, p)
        if best is None or best[1].quality < 0.35:
            return None
        p = best[1]
        D = p.d
        if self.beyond(D, ctx.price) > 0:  # price back beyond D: the reversal already failed
            return None
        poi = self.zone(D + d * 0.12 * a, D + d * 0.55 * a, "harmonic_prz")
        if self.too_far(ctx, poi, 1.6):
            return None
        tag = p.name.replace("_", " ").upper()
        ev = [self.ev("structure", f"harm:{p.name}", 0.45 + 0.5 * p.quality,
                      f"{'Bullish' if d > 0 else 'Bearish'} {tag} ({p.tf}) completed in PRZ {p.prz_low:.8g}–{p.prz_high:.8g}: "
                      f"{p.notes[0] if p.notes else ''}", features=("harmonic",)),
              self.ev("structure", "harm:reversal_close", 0.25, f"Closed-bar reversal confirmed off D {D:.8g}", features=("harmonic",))]
        # liquidity taken at D (stops beyond a pool) makes the PRZ reversal more credible
        for sw in ctx.liq.sweeps:
            if sw.direction == d and sw.reclaimed and abs(sw.extreme - D) <= 0.3 * a:
                ev.append(self.ev("liquidity", "harm:sweep_at_d", 0.45, f"D swept {sw.pool.label} and reclaimed", features=("sweep",)))
                break
        if ctx.flow.cvd_divergence == d:
            ev.append(self.ev("order_flow", "harm:cvd_div", 0.2 + 0.3 * ctx.flow.cvd_divergence_strength, "CVD divergence into D",
                              features=("cvd",)))
        hints = [TargetHint(t, f"harmonic {lbl}", 0.55 if k == 0 else 0.45, "measured_move") for k, (t, lbl) in enumerate(p.targets)]
        anchors = [(D, "D point")]
        far = p.prz_low if d > 0 else p.prz_high
        anchors.append((far, "PRZ far edge"))
        return self.make_setup(
            ctx, poi, D, f"{'below' if d > 0 else 'above'} D {D:.8g} (pattern void beyond {p.invalidation:.8g})",
            f"pullback towards D + 1m {'bullish' if d > 0 else 'bearish'} confirmation", ev,
            label=f"HARMONIC {tag} {p.tf} PRZ", entry_style="ce", stop_anchors=anchors, target_hints=hints,
            meta={"pattern": p.name, "pattern_tf": p.tf, "prz": (p.prz_low, p.prz_high), "points": dict(p.points)},
        )


class HarmonicBat(HarmonicPRZ):
    name = "harmonic_bat"
    patterns = ("bat", "alt_bat")


class HarmonicABCD(HarmonicPRZ):
    name = "harmonic_abcd"
    patterns = ("abcd",)


class HarmonicGartley(HarmonicPRZ):
    name = "harmonic_gartley"
    patterns = ("gartley",)


class HarmonicButterflyCrab(HarmonicPRZ):
    name = "harmonic_butterfly_crab"
    patterns = ("butterfly", "crab", "deep_crab")


# ---------------------------------------------------------------------------
# 14. Hikkake: inside bar, false breakout, close back through the opposite side
# ---------------------------------------------------------------------------
class HikkakeReversal(Strategy):
    name = "hikkake"
    long_label = "HIKKAKE (FAILED INSIDE-BAR BREAKDOWN)"
    short_label = "HIKKAKE (FAILED INSIDE-BAR BREAKOUT)"
    reversal = True
    default_expiry_bars = 4

    def detect(self, ctx: AnalysisContext) -> Setup | None:
        d, a = self.d, ctx.atr5
        p = ctx.pattern("bull_hikkake" if d > 0 else "bear_hikkake", d, within=2)
        if p is None or p.quality < 0.35:
            return None
        lvl = p.breakout_level
        if self.beyond(p.invalidation, ctx.price) > 0:
            return None
        poi = self.zone(lvl - d * 0.15 * a, lvl + d * 0.25 * a, "hikkake_level")
        if self.too_far(ctx, poi, 1.5):
            return None
        ev = [self.ev("structure", "pat:hikkake", 0.45 + 0.5 * p.quality,
                      f"Hikkake: false {'breakdown' if d > 0 else 'breakout'} of an inside bar reversed ({p.notes[0] if p.notes else ''})",
                      features=("breakout",))]
        for sw in ctx.liq.sweeps:
            if sw.direction == d and sw.reclaimed and abs(sw.extreme - p.invalidation) <= 0.3 * a:
                ev.append(self.ev("liquidity", "hik:sweep", 0.35, f"False break swept {sw.pool.label}", features=("sweep",)))
                break
        return self.make_setup(ctx, poi, p.invalidation, f"{'below' if d > 0 else 'above'} the false-break extreme",
                               f"retest of the inside-bar {'high' if d > 0 else 'low'} {lvl:.8g} + 1m hold", ev, entry_style="level",
                               target_hints=[TargetHint(p.target, "hikkake mother-bar projection", 0.45, "measured_move")] if p.target else [],
                               stop_anchors=[(p.invalidation, "false-break extreme")], meta={"level": lvl})


STRATEGY_CLASSES: dict[str, type[Strategy]] = {
    cls.name: cls
    for cls in (
        LiquiditySweepReclaim, StructureShiftRetrace, BreakoutRetest, TrendPullback, FVGContinuation,
        OrderFlowAbsorption, RangeReversal, CompressionBreakout, FlagContinuation, VWAPReclaim,
        DemandSupplyReaction, PatternBreakout, HarmonicBat, HarmonicABCD, HarmonicGartley, HarmonicButterflyCrab,
        HikkakeReversal,
    )
}


# ==================================================================================================
# qse.strategy.engines
# LONG and SHORT strategy engines.
# ==================================================================================================

class DirectionalStrategyEngine:
    direction: Direction

    def __init__(self, cfg: AppConfig, side_cfg: StrategySideConfig) -> None:
        self.cfg = cfg
        self.side_cfg = side_cfg
        self.strategies: list[Strategy] = []
        for name in side_cfg.enabled:
            cls = STRATEGY_CLASSES.get(name)
            if cls is None:
                raise ValueError(f"unknown strategy {name!r}")
            self.strategies.append(cls(self.direction, cfg))
        self.errors: dict[str, int] = {}

    def evaluate(self, ctx: AnalysisContext) -> list[Setup]:
        out: list[Setup] = []
        d = self.direction.sign
        for strat in self.strategies:
            try:
                setup = strat.detect(ctx)
            except Exception:  # a broken strategy must never take the engine down, but it is logged loudly
                self.errors[strat.name] = self.errors.get(strat.name, 0) + 1
                log.exception("strategy %s/%s failed on %s", strat.name, self.direction.value, ctx.symbol)
                continue
            if setup is None:
                continue
            fit = regime_fit(strat.name, d, ctx.regime, self.cfg.strategies.regime_fit_override)
            setup.regime_fit = fit
            if fit < 0.15:
                continue
            # counter-trend in a strong trend needs a confirmed structure shift (no early fades)
            rg = ctx.regime.regime
            if strat.reversal and rg.is_strong_trend and rg.trend_sign == -d:
                shift = any(e.direction == d and e.kind == "CHOCH" and (e.mss or e.scope == "external") and ctx.now_idx - e.idx <= 12
                            for e in ctx.s5.events + ctx.s5.internal_events)
                if not shift:
                    continue
            setup.evidence.append(Evidence("mtf", "regime:fit", max(-0.8, min(0.3, (fit - 1.0) * 0.9)),
                                           f"Regime fit {fit:.2f} for {strat.name.replace('_', ' ')} in {ctx.regime.label}"))
            out.append(setup)
        return out


class LongStrategyEngine(DirectionalStrategyEngine):
    direction = Direction.LONG

    def __init__(self, cfg: AppConfig) -> None:
        super().__init__(cfg, cfg.strategies.long)


class ShortStrategyEngine(DirectionalStrategyEngine):
    direction = Direction.SHORT

    def __init__(self, cfg: AppConfig) -> None:
        super().__init__(cfg, cfg.strategies.short)


# ==================================================================================================
# qse.core.pipeline
# Signal Pipeline — the single decision path shared by live trading and backtests.
# ==================================================================================================

@dataclass
class PipelineResult:
    ctx: AnalysisContext
    plans: list[TradePlan] = field(default_factory=list)  # passed gates, score >= floor (sorted best first)
    rejected: list[tuple[str, str, str]] = field(default_factory=list)  # (strategy, direction, reason)
    micro: dict[str, MicroConfirmation] = field(default_factory=dict)

    def tradable(self) -> list[TradePlan]:
        return [p for p in self.plans if p.score is not None and p.score.grade.tradable and not p.gate_failures]


class SignalPipeline:
    def __init__(self, cfg: AppConfig, builder: ContextBuilder, model: ProbabilityModel | None = None,
                 threshold: AdaptiveThreshold | None = None) -> None:
        self.cfg = cfg
        self.builder = builder
        self.long_engine = LongStrategyEngine(cfg)
        self.short_engine = ShortStrategyEngine(cfg)
        self.entry = EntryEngine(cfg)
        self.stop = StopEngine(cfg)
        self.targets = TargetEngine(cfg)
        self.risk = RiskEngine(cfg, model)
        self.evidence = ContextEvidenceBuilder(cfg)
        self.scorer = Scorer(cfg.scoring)
        self.gates = FatalGates(cfg)
        self.threshold = threshold or AdaptiveThreshold(cfg)

    def set_model(self, model: ProbabilityModel) -> None:
        self.risk.model = model

    # ------------------------------------------------------------------
    def evaluate(self, ctx: AnalysisContext, now_ms: int | None = None, score_floor: float | None = None,
                 independent: bool = False) -> PipelineResult:
        res = PipelineResult(ctx)
        data_issues = self.gates.data(ctx, now_ms)
        if data_issues:
            res.rejected.append(("*", "*", "; ".join(data_issues)))
            return res
        setups = self.long_engine.evaluate(ctx) + self.short_engine.evaluate(ctx)
        if not setups:
            return res
        floor = self.cfg.scoring.grade_thresholds["C"] if score_floor is None else score_floor
        liq_issues = self.gates.liquidity(ctx)
        plans: list[TradePlan] = []
        for s in setups:
            out = self.build_plan(ctx, s, now_ms or ctx.ts, extra_failures=liq_issues, micro_cache=res.micro)
            if isinstance(out, Rejection):
                res.rejected.append((s.strategy, s.direction.value, out.reason))
                continue
            if out.gate_failures:
                res.rejected.append((s.strategy, s.direction.value, "; ".join(out.gate_failures)))
                continue
            if out.score is None or out.score.total < floor:
                res.rejected.append((s.strategy, s.direction.value, f"score {out.score.total if out.score else 0:.1f} < floor {floor}"))
                continue
            plans.append(out)
        # independent=True (research): keep every strategy's plan, no cross-strategy resolution
        res.plans = sorted(plans, key=lambda x: -x.score.total) if independent else self._resolve(plans, res)
        return res

    def build_plan(self, ctx: AnalysisContext, setup: Setup, now_ms: int, extra_failures: list[str] | None = None,
                   micro_cache: dict[str, MicroConfirmation] | None = None, risk_multiplier: float = 1.0) -> TradePlan | Rejection:
        d = setup.direction
        key = d.value
        micro = micro_cache.get(key) if micro_cache is not None else None
        if micro is None:
            micro = self.builder.micro.confirm(ctx.v1, d.sign, setup.poi, ctx.flow_bars, ctx.book)
            if micro_cache is not None:
                micro_cache[key] = micro
        entry = self.entry.plan(ctx, setup, micro)
        if isinstance(entry, Rejection):
            return entry
        stop = self.stop.plan(ctx, setup, entry)
        if isinstance(stop, Rejection):
            return stop
        cost_fn = self.risk.cost_fn(ctx, setup, entry, stop)
        targets = self.targets.plan(ctx, setup, entry, stop, cost_fn)
        if isinstance(targets, Rejection) and targets.code == "targets" and entry.alternative is not None \
                and entry.execution.value == "LIMIT":
            # entry optimisation: a deeper fill inside the zone may give the room the first obstacle leaves
            deeper = replace(entry, preferred=entry.alternative, alternative=None,
                             rationale=entry.rationale + ["deeper entry chosen: first obstacle leaves too little room"])
            stop2 = self.stop.plan(ctx, setup, deeper)
            if not isinstance(stop2, Rejection):
                cost2 = self.risk.cost_fn(ctx, setup, deeper, stop2)
                t2 = self.targets.plan(ctx, setup, deeper, stop2, cost2)
                if not isinstance(t2, Rejection):
                    entry, stop, targets = deeper, stop2, t2
        if isinstance(targets, Rejection):
            return targets
        evidence = list(setup.evidence)
        evidence += self.evidence.market(ctx, setup)
        evidence += self.evidence.execution(ctx, setup, entry, micro)
        # provisional score (without R:R group) feeds the probability prior, then the full score
        thr = self.threshold.value(ctx.regime.regime, ctx.regime.vol_regime, d, setup.strategy, now_ms)
        pre = self.scorer.score(evidence, thr)
        feats = make_features(strategy=setup.strategy, direction=d.value, regime=ctx.regime.regime.value,
                              vol_regime=ctx.regime.vol_regime.value, group_points=pre.group_points,
                              stop_atr=stop.atr_multiple, rr1=targets[0].rr_net, n_targets=len(targets),
                              micro_score=micro.score, execution=entry.execution.value,
                              confirmation=setup.confirmation.value, regime_fit=setup.regime_fit)
        risk = self.risk.evaluate(ctx, setup, entry, stop, targets, pre.total, risk_multiplier, feats)
        evidence += self.evidence.rr(risk, targets)
        score = self.scorer.score(evidence, thr)
        plan = TradePlan(setup=setup, entry=entry, stop=stop, targets=targets, risk=risk, score=score,
                         regime_label=ctx.regime.label)
        fails = list(extra_failures or [])
        fails += self.gates.plan(ctx, entry, stop, targets, risk)
        fails += self.gates.market(ctx, d)
        if setup.confirmation.value == "REQUIRED" and not micro.confirmed and entry.execution.value == "MARKET":
            fails.append("required 1m confirmation missing for market execution")
        plan.gate_failures = fails
        setup.meta["await_retest"] = self.gates.chased(ctx.price, entry, stop, targets)
        if fails:
            score.grade = Grade.REJECT
        setup.meta["tick"] = ctx.info.tick_size
        setup.meta["micro_score"] = round(micro.score, 3)
        setup.meta["micro_confirmed"] = micro.confirmed
        return plan

    def _resolve(self, plans: list[TradePlan], res: PipelineResult) -> list[TradePlan]:
        """Keep the best plan per direction; LONG vs SHORT conflicts need a clear score margin."""
        best: dict[str, TradePlan] = {}
        others: dict[str, list[str]] = {}
        for p in sorted(plans, key=lambda x: -x.score.total):
            k = p.direction.value
            if k not in best:
                best[k] = p
            else:
                others.setdefault(k, []).append(p.setup.label)
                res.rejected.append((p.setup.strategy, k, f"lower score than {best[k].setup.strategy}"))
        for k, labels in others.items():
            best[k].setup.meta["also"] = labels[:3]
        if "LONG" in best and "SHORT" in best:
            lo, sh = best["LONG"], best["SHORT"]
            margin = self.cfg.strategies.conflict_margin
            if abs(lo.score.total - sh.score.total) < margin:
                res.rejected.append(("*", "BOTH", f"LONG/SHORT conflict within {margin} points"))
                return []
            loser = sh if lo.score.total > sh.score.total else lo
            res.rejected.append((loser.setup.strategy, loser.direction.value, "opposite direction scored higher"))
            del best[loser.direction.value]
        return sorted(best.values(), key=lambda p: -p.score.total)


# ==================================================================================================
# qse.signals.state
# Signal state machine.
# ==================================================================================================

S = SignalState

ALLOWED: dict[S, frozenset[S]] = {
    S.RAW_CANDIDATE: frozenset({S.ANALYZING, S.CANCELLED}),
    S.ANALYZING: frozenset({S.SETUP_VALIDATED, S.CANCELLED, S.INVALIDATED}),
    S.SETUP_VALIDATED: frozenset({S.ENTRY_ARMED, S.ENTRY_TRIGGERED, S.EXPIRED, S.INVALIDATED, S.CANCELLED, S.MISSED}),
    S.ENTRY_ARMED: frozenset({S.ENTRY_TRIGGERED, S.ENTRY_FILLED, S.EXPIRED, S.INVALIDATED, S.CANCELLED, S.MISSED}),
    S.ENTRY_TRIGGERED: frozenset({S.ENTRY_FILLED, S.EXPIRED, S.INVALIDATED, S.CANCELLED, S.MISSED}),
    S.ENTRY_FILLED: frozenset({S.TP1_HIT, S.STOPPED, S.CLOSED, S.PARTIAL_EXIT}),
    S.PARTIAL_EXIT: frozenset({S.TP1_HIT, S.STOPPED, S.CLOSED}),
    S.TP1_HIT: frozenset({S.TP2_HIT, S.CLOSED, S.STOPPED}),
    S.TP2_HIT: frozenset({S.TP3_HIT, S.CLOSED, S.STOPPED}),
    S.TP3_HIT: frozenset(),
    S.CLOSED: frozenset(),
    S.STOPPED: frozenset(),
    S.INVALIDATED: frozenset(),
    S.EXPIRED: frozenset(),
    S.CANCELLED: frozenset(),
    S.MISSED: frozenset(),
}


class InvalidTransition(Exception):
    pass


@dataclass(slots=True)
class Exit:
    ts: int
    price: float
    fraction: float
    reason: str
    pnl: float  # price units per 1 unit position for this fraction (net of exit fee/slippage)


@dataclass(slots=True)
class StateEvent:
    ts: int
    old: S
    new: S
    reason: str
    data: dict[str, Any] = field(default_factory=dict)


@dataclass
class Signal:
    id: str
    plan: TradePlan
    state: S
    created_ts: int
    expiry_ts: int
    updated_ts: int = 0
    published_ts: int | None = None
    armed_ts: int | None = None
    zone_touch_ts: int | None = None
    fill_ts: int | None = None
    fill_price: float | None = None
    current_stop: float = 0.0
    remaining: float = 1.0
    tp_hit: int = 0
    exits: list[Exit] = field(default_factory=list)
    mae_r: float = 0.0
    mfe_r: float = 0.0
    funding_paid: float = 0.0
    realized_r: float | None = None
    close_ts: int | None = None
    close_reason: str = ""
    telegram_msg_id: int | None = None
    events: list[StateEvent] = field(default_factory=list)
    version: int = 0
    meta: dict[str, Any] = field(default_factory=dict)

    @property
    def symbol(self) -> str:
        return self.plan.symbol

    @property
    def direction(self):
        return self.plan.direction

    @property
    def d(self) -> int:
        return self.plan.direction.sign

    @property
    def published(self) -> bool:
        return self.published_ts is not None

    @property
    def is_open_position(self) -> bool:
        return self.state.is_filled

    @property
    def is_active(self) -> bool:
        return not self.state.is_terminal

    def transition(self, new: S, ts: int, reason: str, **data: Any) -> StateEvent:
        if new not in ALLOWED[self.state]:
            raise InvalidTransition(f"{self.id}: {self.state.value} -> {new.value} not allowed ({reason})")
        ev = StateEvent(ts, self.state, new, reason, dict(data))
        self.state = new
        self.updated_ts = ts
        self.version += 1
        self.events.append(ev)
        if new.is_terminal:
            self.close_ts = ts
            self.close_reason = reason
        return ev


# ==================================================================================================
# qse.utils.ids
# Deterministic, collision-resistant signal identifiers.
# ==================================================================================================

def signal_id(symbol: str, direction: str, strategy: str, ts: int) -> str:
    h = hashlib.blake2s(f"{symbol}|{direction}|{strategy}|{ts}".encode(), digest_size=5).hexdigest().upper()
    return f"{symbol[:-4] if symbol.endswith('USDT') else symbol}-{direction[0]}-{h}"


# ==================================================================================================
# qse.signals.lifecycle
# Signal lifecycle tracking — shared by the live engine and the backtester.
# ==================================================================================================

S = SignalState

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
        rule = self.protection_rule()
        if rule:
            sig.meta["protect_rule"] = rule
        sig.transition(S.ANALYZING, now_ts, "candidate received")
        sig.transition(S.SETUP_VALIDATED, now_ts, f"score {plan.score.total:.1f} ({plan.score.grade.value})" if plan.score else "validated")
        return sig

    def protection_rule(self) -> str:
        rc = self.rc
        bits = []
        if rc.scale_out_r > 0:
            bits.append(f"{rc.scale_out_frac * 100:.0f}% at +{rc.scale_out_r:g}R")
        trig = [f"+{rc.be_trigger_r:g}R"] if rc.be_trigger_r > 0 else []
        if rc.be_trigger_tp1_frac > 0:
            trig.append(f"{rc.be_trigger_tp1_frac * 100:.0f}% of the way to TP1")
        if trig:
            bits.append("SL→BE at " + " or ".join(trig))
        elif rc.scale_out_r > 0:
            bits.append("then SL→BE")
        return ", ".join(bits)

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
    def protection_prices(self, sig: Signal) -> tuple[float | None, float | None]:
        """(stop-move trigger price, scale-out price) still pending for a filled signal before TP1."""
        rc = self.rc
        if sig.fill_price is None or sig.tp_hit > 0 or not sig.plan.targets:
            return None, None
        e, d, R = sig.fill_price, sig.d, sig.plan.stop.distance
        d1 = (sig.plan.targets[0].price - e) * d
        if R <= 0 or d1 <= 0:
            return None, None
        trig = None
        if not sig.meta.get("protected"):
            dists = [x for x in (rc.be_trigger_r * R, rc.be_trigger_tp1_frac * d1) if x > 0]
            if dists and min(dists) < d1:
                trig = e + d * min(dists)
        so = None
        if rc.scale_out_r > 0 and sig.state is S.ENTRY_FILLED and rc.scale_out_r * R < 0.9 * d1:
            so = e + d * rc.scale_out_r * R
        return trig, so

    def protective_stop(self, sig: Signal, travelled: float) -> float:
        """Break-even including the round-trip fees, plus an optional locked profit (at most half of the
        distance price has already travelled, so the new stop is never at or beyond the market)."""
        e = sig.fill_price
        assert e is not None
        fees = sig.meta.get("entry_fee", 0.0) + e * self.rc.maker_fee
        lock = min(self.rc.be_lock_r * sig.plan.stop.distance, 0.5 * travelled)
        return e + sig.d * (fees + max(lock, 0.0))

    def critical_prices(self, sig: Signal) -> list[float]:
        p = sig.plan
        if sig.state.is_filled:
            out = [sig.current_stop]
            if sig.tp_hit < len(p.targets):
                out.append(p.targets[sig.tp_hit].price)
            out += [x for x in self.protection_prices(sig) if x is not None]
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
        # favorable segment: profit protection, then targets in order
        if favorable or a == b:  # a == b: single live trade price
            evs.extend(self._protect(sig, lo, hi, ts))
        n = len(p.targets)
        fr = p.risk.tp_fractions if p.risk.tp_fractions else [1.0]
        base = sig.meta.get("tp_base", 1.0)  # share of the position left for the targets after a scale-out
        while sig.tp_hit < n:
            t = p.targets[sig.tp_hit]
            th = self.through(sig, t.price)
            reached = (hi >= t.price + th) if d > 0 else (lo <= t.price - th)
            if not reached:
                break
            k = sig.tp_hit
            frac = min(fr[k] * base if k < len(fr) else sig.remaining, sig.remaining)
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
                sig.current_stop = be if (be - sig.current_stop) * d > 0 else sig.current_stop
            elif k == 1:
                sig.current_stop = p.targets[0].price
        if favorable and stop_hit:
            # favorable move that started beyond the stop (gap); treat as stop
            return evs + self._stop_out(sig, ts)
        return evs

    def _protect(self, sig: Signal, lo: float, hi: float, ts: int) -> list[StateEvent]:
        """Scale-out / stop-move once price has travelled far enough toward TP1 (favorable segment)."""
        evs: list[StateEvent] = []
        trig, so = self.protection_prices(sig)
        d = sig.d
        R = sig.plan.stop.distance
        if so is not None:
            th = self.through(sig, so)
            if (hi >= so + th) if d > 0 else (lo <= so - th):
                frac = self.rc.scale_out_frac * sig.remaining
                self._exit(sig, ts, so, frac, "scale-out", maker=True, slippage=0.0)
                sig.meta["scaled"] = True
                sig.meta["tp_base"] = sig.remaining
                evs.append(sig.transition(S.PARTIAL_EXIT, ts, f"scale-out {frac * 100:.0f}% at +{self.rc.scale_out_r:g}R, stop to break-even",
                                          price=so))
                trig = so  # protect the remainder now
        if trig is not None and not sig.meta.get("protected"):
            if (hi >= trig) if d > 0 else (lo <= trig):
                stop = self.protective_stop(sig, abs(trig - sig.fill_price))
                if (stop - sig.current_stop) * d > 0:
                    sig.current_stop = stop
                sig.meta["protected"] = True
                moved = abs(trig - sig.fill_price) / R if R > 0 else 0.0
                ev = StateEvent(ts, sig.state, sig.state, f"stop moved to break-even (+{moved:.1f}R reached)",
                                {"kind": "stop_moved", "stop": sig.current_stop})
                sig.events.append(ev)
                sig.version += 1
                evs.append(ev)
        return evs

    def _stop_out(self, sig: Signal, ts: int) -> list[StateEvent]:
        evs = []
        slip = sig.plan.risk.slippage_stop
        at_be = sig.tp_hit > 0 or bool(sig.meta.get("protected"))
        self._exit(sig, ts, sig.current_stop, sig.remaining, "stop" if not at_be else "protective stop", maker=False, slippage=slip)
        if at_be:
            after = f"TP{sig.tp_hit}" if sig.tp_hit > 0 else "profit protection"
            evs.append(sig.transition(S.CLOSED, ts, f"protective stop after {after}"))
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
        sig.meta["protected"] = True
        sig.meta["tp_base"] = sig.remaining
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
        if self.rc.exit_on_invalidation_close and sig.tp_hit == 0 and (close5 - inv) * d < 0:
            return self.close_market(sig, now_ts, close5, f"5m close beyond structural invalidation {inv:.8g}")
        if opposite_shift and sig.state is S.ENTRY_FILLED and sig.fill_price is not None:
            r_now = (close5 - sig.fill_price) * d / p.stop.distance
            if r_now >= 0.3:
                return self.partial_exit(sig, now_ts, close5, 0.5, "opposite MSS: reduce 50%, stop to break-even")
            return self.close_market(sig, now_ts, close5, "opposite MSS after fill: exit")
        return []


def make_signal_id(plan: TradePlan) -> str:
    return signal_id(plan.symbol, plan.direction.value, plan.setup.strategy, plan.setup.ts)


# ==================================================================================================
# qse.signals.portfolio
# Portfolio Correlation & Risk Manager.
# ==================================================================================================

@dataclass(slots=True)
class Exposure:
    signal_id: str
    symbol: str
    direction: int
    risk_mult: float
    opened_ts: int
    filled: bool = False


@dataclass
class PortfolioDecision:
    ok: bool
    reasons: list[str] = field(default_factory=list)
    risk_multiplier: float = 1.0
    threshold_bump: float = 0.0


class PortfolioManager:
    def __init__(self, cfg: PortfolioConfig, returns_fn: Callable[[str, int], np.ndarray | None] | None = None) -> None:
        self.cfg = cfg
        self.returns_fn = returns_fn
        self.active: dict[str, Exposure] = {}
        self.daily_r: dict[int, float] = defaultdict(float)
        self.consecutive_losses = 0
        self.cooldowns: dict[tuple[str, int], int] = {}

    # ------------------------------------------------------------------
    def throttle(self) -> tuple[float, float]:
        """(risk multiplier, threshold bump) from the consecutive-loss state."""
        c = self.cfg
        if self.consecutive_losses >= c.consecutive_loss_threshold:
            extra = self.consecutive_losses - c.consecutive_loss_threshold
            mult = max(0.25, c.consecutive_loss_risk_mult * (0.85 ** extra))
            return mult, c.consecutive_loss_threshold_bump
        return 1.0, 0.0

    def correlation(self, a: str, b: str, now_ts: int) -> float:
        if a == b:
            return 1.0
        if self.returns_fn is None:
            return 0.5  # unknown: assume moderate correlation (crypto majors are usually correlated)
        ra = self.returns_fn(a, now_ts)
        rb = self.returns_fn(b, now_ts)
        if ra is None or rb is None:
            return 0.5
        k = min(ra.size, rb.size, self.cfg.corr_window_bars)
        if k < 30:
            return 0.5
        return rolling_corr(ra[-k:], rb[-k:])

    def check(self, symbol: str, direction: int, now_ts: int) -> PortfolioDecision:
        c = self.cfg
        reasons: list[str] = []
        day = now_ts // DAY_MS
        if self.daily_r[day] <= -c.daily_loss_limit_r:
            reasons.append(f"daily loss limit reached ({self.daily_r[day]:.1f}R)")
        if len(self.active) >= c.max_active_signals:
            reasons.append(f"max active signals ({c.max_active_signals})")
        same_dir = [e for e in self.active.values() if e.direction == direction]
        if len(same_dir) >= c.max_per_direction:
            reasons.append(f"max {('LONG' if direction > 0 else 'SHORT')} signals ({c.max_per_direction})")
        cd = self.cooldowns.get((symbol, direction))
        if cd is not None and now_ts < cd:
            reasons.append(f"cooldown until {(cd - now_ts) / 60000:.0f} more minutes")
        mult, bump = self.throttle()
        corr_risk = 0.0
        for e in same_dir:
            rho = self.correlation(symbol, e.symbol, now_ts)
            if rho >= c.corr_threshold * 0.6:
                corr_risk += max(0.0, rho) * e.risk_mult
        if corr_risk + mult > c.max_correlated_risk_r:
            reasons.append(f"correlated same-direction exposure {corr_risk + mult:.2f}R > {c.max_correlated_risk_r}R")
        return PortfolioDecision(not reasons, reasons, mult, bump)

    def open(self, signal_id: str, symbol: str, direction: int, risk_mult: float, ts: int) -> None:
        self.active[signal_id] = Exposure(signal_id, symbol, direction, risk_mult, ts)

    def mark_filled(self, signal_id: str) -> None:
        if signal_id in self.active:
            self.active[signal_id].filled = True

    def close(self, signal_id: str, ts: int, realized_r: float | None, outcome: str) -> None:
        e = self.active.pop(signal_id, None)
        if e is None:
            return
        c = self.cfg
        if realized_r is not None and e.filled:
            r = realized_r * e.risk_mult
            self.daily_r[ts // DAY_MS] += r
            if r < 0:
                self.consecutive_losses += 1
            elif r > 0:
                self.consecutive_losses = 0
        minutes = c.cooldown_after_stop_min if outcome == "STOPPED" else (
            c.cooldown_after_cancel_min if outcome in ("CANCELLED", "INVALIDATED") else c.cooldown_after_close_min)
        self.cooldowns[(e.symbol, e.direction)] = ts + int(minutes * 60_000)

    def snapshot(self) -> dict:
        return {
            "active": len(self.active),
            "long": sum(1 for e in self.active.values() if e.direction > 0),
            "short": sum(1 for e in self.active.values() if e.direction < 0),
            "consecutive_losses": self.consecutive_losses,
            "today_r": round(next(iter(sorted(self.daily_r.items())[-1:]), (0, 0.0))[1], 3) if self.daily_r else 0.0,
        }


def log_returns(closes: np.ndarray) -> np.ndarray:
    c = closes[np.isfinite(closes) & (closes > 0)]
    return np.diff(np.log(c)) if c.size > 1 else np.empty(0)


# ==================================================================================================
# qse.backtest.engine
# Backtest Engine.
# ==================================================================================================

TFS = (Timeframe.M1, Timeframe.M5, Timeframe.M15, Timeframe.H1, Timeframe.H4)
WARMUP_DAYS = {Timeframe.M1: 2, Timeframe.M5: 5, Timeframe.M15: 8, Timeframe.H1: 14, Timeframe.H4: 45}


# ---------------------------------------------------------------------------
# Records
# ---------------------------------------------------------------------------


@dataclass
class CandidateRecord:
    id: str
    symbol: str
    direction: str
    strategy: str
    label: str
    regime: str
    vol_regime: str
    regime_fit: float
    score: float
    group_points: dict[str, float]
    threshold: float
    execution: str
    confirmation: str
    entry: float
    stop: float
    targets: list[float]
    rr_net: list[float]
    rr_gross: list[float]
    fractions: list[float]
    p_tp1_prior: float
    p_next_prior: list[float]
    be_r: float
    ev_prior: float
    stop_atr: float
    created_ts: int
    published_ts: int | None
    fill_ts: int | None
    close_ts: int | None
    state: str
    close_reason: str
    tp_hit: int
    realized_r: float | None
    mae_r: float
    mfe_r: float
    funding_r: float
    micro_score: float
    await_retest: bool
    day: str
    exits: list[tuple[int, float, float, str]] = field(default_factory=list)
    # exit-policy study: outcome of the same published signal under alternative exit rules
    variants: dict[str, dict[str, Any]] = field(default_factory=dict)

    @property
    def filled(self) -> bool:
        return self.fill_ts is not None


def record_from_signal(sig: Signal) -> CandidateRecord:
    p = sig.plan
    s = p.setup
    r = p.risk
    maker = r.exit_fee_tp / p.targets[0].price if p.targets and p.targets[0].price > 0 else 0.0
    be_r = -(r.entry_fee + r.slippage_entry + p.entry.preferred * maker) / r.risk_net if r.risk_net > 0 else -1.0
    ev_prior, _ = expected_value(r.rr_net, r.tp_fractions, r.p_tp1_prior, r.p_next_prior, be_r)
    return CandidateRecord(
        id=sig.id, symbol=p.symbol, direction=p.direction.value, strategy=s.strategy, label=s.label,
        regime=s.meta.get("regime", ""), vol_regime=s.meta.get("vol_regime", ""), regime_fit=s.regime_fit,
        score=p.score.total if p.score else 0.0, group_points={k: round(v, 3) for k, v in (p.score.group_points.items() if p.score else [])},
        threshold=p.score.threshold if p.score else 0.0, execution=p.entry.execution.value, confirmation=s.confirmation.value,
        entry=p.entry.preferred, stop=p.stop.price, targets=[t.price for t in p.targets], rr_net=list(r.rr_net),
        rr_gross=list(r.rr_gross), fractions=list(r.tp_fractions), p_tp1_prior=r.p_tp1_prior, p_next_prior=list(r.p_next_prior),
        be_r=be_r, ev_prior=ev_prior, stop_atr=p.stop.atr_multiple, created_ts=sig.created_ts, published_ts=sig.published_ts,
        fill_ts=sig.fill_ts, close_ts=sig.close_ts, state=sig.state.value, close_reason=sig.close_reason, tp_hit=sig.tp_hit,
        realized_r=sig.realized_r, mae_r=sig.mae_r, mfe_r=sig.mfe_r,
        funding_r=sig.funding_paid / r.risk_net if r.risk_net > 0 else 0.0,
        micro_score=float(s.meta.get("micro_score", 0.0)), await_retest=bool(s.meta.get("await_retest", False)),
        day=date_str(s.ts), exits=[(e.ts, e.price, e.fraction, e.reason) for e in sig.exits],
    )


# ---------------------------------------------------------------------------
# Data
# ---------------------------------------------------------------------------


def estimate_tick(arr: np.ndarray) -> float:
    """Estimate the price tick from historical prices (exchangeInfo is not archived)."""
    px = np.unique(np.concatenate([arr[-3000:, 1], arr[-3000:, 2], arr[-3000:, 3], arr[-3000:, 4]]))
    if px.size < 3:
        return 0.0
    diffs = np.diff(px)
    diffs = diffs[diffs > 0]
    if diffs.size == 0:
        return 0.0
    m = float(np.percentile(diffs, 1))
    k = math.floor(math.log10(m) + 1e-9)
    for mult in (5.0, 2.0, 1.0):
        cand = mult * 10 ** k
        if cand <= m * 1.0001:
            r = px / cand
            if np.mean(np.abs(r - np.round(r)) < 1e-6) > 0.98:
                return float(cand)
    return float(10 ** k)


def load_history(ac: ArchiveClient, symbol: str, start_ms: int, end_ms: int, with_book: bool = False) -> SymbolHistory | None:
    kl = {}
    for tf in TFS:
        arr = ac.klines(symbol, tf, start_ms - WARMUP_DAYS[tf] * DAY_MS, end_ms)
        if arr.size == 0:
            return None
        kl[tf] = arr
    met = ac.metrics(symbol, start_ms - 2 * DAY_MS, end_ms)
    fund = ac.funding(symbol, start_ms - 2 * DAY_MS, end_ms)
    book = ac.book_depth(symbol, start_ms, end_ms) if with_book else []
    return SymbolHistory(symbol, kl, met, fund, book)


def prefetch(ac: ArchiveClient, symbols: list[str], start_ms: int, end_ms: int, threads: int = 12, with_book: bool = False) -> None:
    """Warm the on-disk cache in parallel (I/O bound)."""
    jobs = []
    with cf.ThreadPoolExecutor(threads) as ex:
        for s in symbols:
            for tf in TFS:
                jobs.append(ex.submit(ac.klines, s, tf, start_ms - WARMUP_DAYS[tf] * DAY_MS, end_ms))
            jobs.append(ex.submit(ac.metrics, s, start_ms - 2 * DAY_MS, end_ms))
            jobs.append(ex.submit(ac.funding, s, start_ms - 2 * DAY_MS, end_ms))
            if with_book:
                jobs.append(ex.submit(ac.book_depth, s, start_ms, end_ms))
        for j in jobs:
            try:
                j.result()
            except Exception as e:  # surfaced, not swallowed: the symbol will fail to load and be skipped
                log.warning("prefetch failed: %s", e)


# ---------------------------------------------------------------------------
# Universe (survivorship-aware)
# ---------------------------------------------------------------------------


def build_universe(ac: ArchiveClient, cfg: AppConfig, start_ms: int, end_ms: int) -> tuple[list[str], dict[str, set[str]]]:
    """Return (pool, active_days) where active_days[day] is that day's TOP-N chosen from the
    *previous* day's statistics. The pool is ranked by the previous month's quote volume over
    every symbol present in the archive (including later-delisted ones)."""
    bc = cfg.backtest
    if bc.universe_mode == "fixed" and bc.symbols:
        pool = list(dict.fromkeys(bc.symbols + cfg.scanner.context_symbols))
    else:
        all_syms = [s for s in ac.list_symbols("monthly/klines") if s not in cfg.scanner.exclude_symbols]
        prev_month_end = start_ms - start_ms % DAY_MS
        t0 = prev_month_end - 31 * DAY_MS
        vols: list[tuple[float, str]] = []

        def qv(sym: str) -> tuple[float, str]:
            try:
                arr = ac.klines(sym, Timeframe.D1, t0, prev_month_end)
                return (float(arr[:, 6].sum()) if arr.size else 0.0), sym
            except Exception:
                return 0.0, sym

        with cf.ThreadPoolExecutor(16) as ex:
            vols = list(ex.map(qv, all_syms))
        vols.sort(reverse=True)
        pool = [s for v, s in vols[: bc.pool_size] if v > 0]
        for cs in cfg.scanner.context_symbols:
            if cs not in pool:
                pool.append(cs)
    return pool, {}


def daily_top(histories: dict[str, SymbolHistory], cfg: AppConfig, start_ms: int, end_ms: int) -> dict[str, set[str]]:
    """Per-day TOP-N from previous-day 5m stats: liquidity, volatility, momentum, volume change."""
    top_n = cfg.backtest.top_n
    out: dict[str, set[str]] = {}
    day = start_ms - start_ms % DAY_MS
    while day < end_ms:
        stats = []
        for sym, h in histories.items():
            k = h.klines[Timeframe.M5]
            prev = k[(k[:, 0] >= day - DAY_MS) & (k[:, 0] < day)]
            prev2 = k[(k[:, 0] >= day - 2 * DAY_MS) & (k[:, 0] < day - DAY_MS)]
            if prev.shape[0] < 200:
                continue
            qv = float(prev[:, 6].sum())
            if qv < cfg.scanner.min_quote_volume_24h:
                continue
            tr = (prev[:, 2] - prev[:, 3]) / prev[:, 4]
            atrp = float(np.mean(tr) * 100)
            ret = abs(float(prev[-1, 4] / prev[0, 1] - 1))
            vchg = float(prev[:, 6].sum() / max(prev2[:, 6].sum(), 1.0)) if prev2.size else 1.0
            stats.append((sym, qv, atrp, ret, vchg))
        if stats:
            arr = np.array([[s[1], s[2], s[3], s[4]] for s in stats])
            ranks = np.argsort(np.argsort(arr, axis=0), axis=0) / max(1, len(stats) - 1)
            vol_ok = np.clip(1.0 - np.abs(arr[:, 1] - np.median(arr[:, 1])) / (np.median(arr[:, 1]) * 3 + 1e-12), 0, 1)
            score = 0.4 * ranks[:, 0] + 0.2 * vol_ok + 0.2 * ranks[:, 2] + 0.2 * ranks[:, 3]
            order = np.argsort(-score)
            chosen = {stats[i][0] for i in order[:top_n]}
            for cs in cfg.scanner.context_symbols:
                if any(s[0] == cs for s in stats):
                    chosen.add(cs)
            out[date_str(day)] = chosen
        day += DAY_MS
    return out


# ---------------------------------------------------------------------------
# Phase 1 worker
# ---------------------------------------------------------------------------


def _opposite_shift(ctx, d: int) -> bool:
    for e in ctx.s5.events[-3:]:
        if e.direction == -d and e.kind == "CHOCH" and e.mss and ctx.now_idx - e.idx <= 1:
            return True
    return False


class ExitVariants:
    """Shadow copies of every published signal, managed with alternative exit rules.

    Entries are identical (a copy is forked at publication); only the post-publication management
    differs (``risk`` overrides such as break-even triggers or scale-outs, and ``tp_pull_atr`` which
    moves every target that many ATR closer to the entry). Used to compare exit policies on exactly
    the same trades.
    """

    def __init__(self, cfg_dump: dict[str, Any], specs: dict[str, dict[str, Any]]) -> None:
        self.trackers: dict[str, tuple[SignalTracker, float]] = {}
        for name, spec in specs.items():
            vc = AppConfig.model_validate(cfg_dump)
            for k, v in spec.get("risk", {}).items():
                setattr(vc.planning.risk, k, v)
            self.trackers[name] = (SignalTracker(vc), float(spec.get("tp_pull_atr", 0.0)))
        self.shadows: dict[str, dict[str, Signal]] = {}

    def fork(self, sig: Signal) -> None:
        out = {}
        for name, (tr, pull) in self.trackers.items():
            v = copy.deepcopy(sig)
            if pull > 0 and v.plan.stop.atr_multiple > 0:
                atr = v.plan.stop.distance / v.plan.stop.atr_multiple
                e = v.plan.entry.preferred
                for t in v.plan.targets:
                    new = t.price - v.d * pull * atr
                    if (new - e) * v.d > 0.25 * v.plan.stop.distance:
                        t.price = new
            rule = tr.protection_rule()
            if rule:
                v.meta["protect_rule"] = rule
            out[name] = v
        self.shadows[sig.id] = out

    def active(self):
        for sid, vs in self.shadows.items():
            for name, v in vs.items():
                if v.is_active:
                    yield self.trackers[name][0], v

    def result(self, sid: str) -> dict[str, dict[str, Any]]:
        out = {}
        for name, v in self.shadows.get(sid, {}).items():
            out[name] = {"state": v.state.value, "realized_r": v.realized_r, "close_ts": v.close_ts, "fill_ts": v.fill_ts,
                         "tp_hit": v.tp_hit, "mfe_r": round(v.mfe_r, 3), "mae_r": round(v.mae_r, 3),
                         "funding_r": v.funding_paid / v.plan.risk.risk_net if v.plan.risk.risk_net > 0 else 0.0,
                         "close_reason": v.close_reason}
        return out


def simulate_symbol(job: dict[str, Any]) -> dict[str, Any]:
    t_start = time.time()
    cfg = AppConfig.model_validate(job["cfg"])
    ac = ArchiveClient(cfg.backtest.cache_dir, cfg.backtest.archive_base_url, cfg.backtest.archive_list_url)
    sym, start, end = job["symbol"], job["start"], job["end"]
    active_days: set[str] = set(job["active_days"])
    hist = load_history(ac, sym, start, end, cfg.backtest.use_book_depth)
    if hist is None:
        return {"symbol": sym, "records": [], "error": "no data"}
    tick = estimate_tick(hist.klines[Timeframe.M1])
    info = SymbolInfo(sym, tick, 0.0)
    sd = SymbolData.create(info, cfg.analysis)
    feed = ReplayFeed(hist, sd)
    feed.warm_until(start)
    ctx_syms = {}
    for cs in (cfg.market_risk.btc_symbol, cfg.market_risk.eth_symbol):
        if cs == sym:
            ctx_syms[cs] = (sd, None)
            continue
        h2 = load_history(ac, cs, start, end)
        if h2 is None:
            continue
        sd2 = SymbolData.create(SymbolInfo(cs, estimate_tick(h2.klines[Timeframe.M1]), 0.0), cfg.analysis)
        f2 = ReplayFeed(h2, sd2)
        f2.warm_until(start)
        ctx_syms[cs] = (sd2, f2)
    builder = ContextBuilder(cfg)
    pipe = SignalPipeline(cfg, builder)
    tracker = SignalTracker(cfg)
    shadows = ExitVariants(job["cfg"], job["variants"]) if job.get("variants") else None
    pending: dict[str, Signal] = {}
    tracked: list[Signal] = []
    finished: list[Signal] = []
    funding_ts = [f[0] for f in hist.funding]
    funding_rates = [f[1] for f in hist.funding]
    fptr = int(np.searchsorted(funding_ts, start)) if funding_ts else 0
    floor = job.get("floor", cfg.backtest.score_floor)
    n_eval = 0
    errors = 0
    for ts, closed in feed.iter_steps():
        if ts > end:
            break
        for cs, (sd2, f2) in ctx_syms.items():
            if f2 is not None:
                while sd2.series[Timeframe.M1].last_open_time + 60_000 < ts:
                    if f2.step() is None:
                        break
        m1 = sd.series[Timeframe.M1]
        b = m1.bar_at(-1)
        o, h, l, c = b.open, b.high, b.low, b.close
        # 1) existing signals see this bar
        for sig in list(tracked) + list(pending.values()):
            tracker.on_bar(sig, b.open_time, o, h, l, c)
        vact = list(shadows.active()) if shadows is not None else []
        for vt, vs in vact:
            vt.on_bar(vs, b.open_time, o, h, l, c)
        # 2) funding
        while fptr < len(funding_ts) and funding_ts[fptr] <= ts:
            for sig in tracked:
                tracker.apply_funding(sig, funding_rates[fptr], c)
            for vt, vs in vact:
                vt.apply_funding(vs, funding_rates[fptr], c)
            fptr += 1
        # 3) time based
        for sig in list(tracked) + list(pending.values()):
            tracker.on_time(sig, ts, c)
        for vt, vs in vact:
            vt.on_time(vs, ts, c)
        # 4) publication of pending setups
        for k, sig in list(pending.items()):
            if not sig.is_active:
                finished.append(sig)
                del pending[k]
                continue
            chased = pipe.gates.chased(c, sig.plan.entry, sig.plan.stop, sig.plan.targets)

            def micro_ok(sig=sig) -> bool:
                mc = builder.micro.confirm(sd.series[Timeframe.M1].view(120), sig.d, sig.plan.setup.poi)
                return mc.confirmed

            ok, why = tracker.ready_to_publish(sig, c, ts, chased, micro_ok)
            if ok:
                tracker.publish(sig, ts, why)
                tracked.append(sig)
                del pending[k]
                if shadows is not None:
                    shadows.fork(sig)
        # 5) 5m evaluation
        day_active = date_str(ts - 1) in active_days
        if Timeframe.M5 in closed and (day_active or tracked or pending):
            try:
                btc = ctx_syms.get(cfg.market_risk.btc_symbol, (None, None))[0]
                eth = ctx_syms.get(cfg.market_risk.eth_symbol, (None, None))[0]
                ctx = builder.build(sd, btc, eth)
            except Exception:
                errors += 1
                log.exception("context build failed %s", sym)
                ctx = None
            if ctx is not None:
                close5 = float(ctx.v5.c[-1])
                for sig in list(tracked) + list(pending.values()):
                    fit = regime_fit(sig.plan.setup.strategy, sig.d, ctx.regime)
                    tracker.on_structure(sig, ts, close5, _opposite_shift(ctx, sig.d), fit)
                if shadows is not None:
                    for vt, vs in list(shadows.active()):
                        fit = regime_fit(vs.plan.setup.strategy, vs.d, ctx.regime)
                        vt.on_structure(vs, ts, close5, _opposite_shift(ctx, vs.d), fit)
                if day_active:
                    n_eval += 1
                    indep = cfg.backtest.independent_strategies
                    res = pipe.evaluate(ctx, score_floor=floor, independent=indep)
                    for plan in res.plans:
                        plan.setup.meta["regime"] = ctx.regime.regime.value
                        plan.setup.meta["vol_regime"] = ctx.regime.vol_regime.value
                        key = f"{plan.setup.strategy}:{plan.direction.value}" if indep else plan.direction.value
                        cur = pending.get(key)
                        if cur is not None and cur.is_active:
                            if plan.score.total <= cur.plan.score.total:
                                continue
                            cur.transition(SignalState.CANCELLED, ts, "replaced by a better setup")
                            finished.append(cur)
                        sig = tracker.create(plan, ts)
                        if plan.entry.execution is ExecutionType.MARKET:
                            tracker.publish(sig, ts, "market execution")
                            tracked.append(sig)
                            pending.pop(key, None)
                            if shadows is not None:
                                shadows.fork(sig)
                        else:
                            pending[key] = sig
        for sig in list(tracked):
            if not sig.is_active:
                finished.append(sig)
                tracked.remove(sig)
    finished.extend(tracked)
    finished.extend(pending.values())
    recs = []
    for s in finished:
        r = asdict(record_from_signal(s))
        if shadows is not None and s.id in shadows.shadows:
            r["variants"] = shadows.result(s.id)
        recs.append(r)
    return {"symbol": sym, "records": recs, "evals": n_eval, "errors": errors, "seconds": time.time() - t_start, "tick": tick}


# ---------------------------------------------------------------------------
# Phase 2 — portfolio simulation
# ---------------------------------------------------------------------------


@dataclass
class TradeResult:
    rec: CandidateRecord
    risk_mult: float
    r: float  # realised R scaled by risk multiplier (0 for unfilled)


class PortfolioSimulator:
    def __init__(self, cfg: AppConfig, closes_5m: dict[str, tuple[np.ndarray, np.ndarray]] | None = None) -> None:
        self.cfg = cfg
        self.closes = closes_5m or {}

    def _returns(self, sym: str, ts: int) -> np.ndarray | None:
        tc = self.closes.get(sym)
        if tc is None:
            return None
        t, c = tc
        k = int(np.searchsorted(t, ts))
        seg = c[max(0, k - self.cfg.portfolio.corr_window_bars - 1) : k]
        return np.diff(np.log(seg)) if seg.size > 30 else None

    def run(self, records: list[CandidateRecord], threshold: float | None = None, min_rr: float | None = None,
            model: ProbabilityModel | None = None, start: int = 0, end: int = 2**62, use_record_threshold: bool = True) -> list[TradeResult]:
        cfg = self.cfg
        pm = PortfolioManager(cfg.portfolio, self._returns)
        recs = sorted((r for r in records if r.published_ts is not None and start <= r.published_ts < end), key=lambda r: r.published_ts)
        active: dict[str, tuple[CandidateRecord, float]] = {}
        out: list[TradeResult] = []

        def settle(until: int) -> None:
            for rid, (rec, mult) in list(active.items()):
                if rec.close_ts is not None and rec.close_ts <= until:
                    if rec.filled:
                        pm.mark_filled(rid)
                    pm.close(rid, rec.close_ts, rec.realized_r, rec.state)
                    del active[rid]

        for rec in recs:
            t = rec.published_ts
            settle(t)
            thr = (rec.threshold if use_record_threshold else cfg.scoring.grade_thresholds["B"]) if threshold is None else threshold
            mult, bump = pm.throttle()
            if rec.score < thr + bump:
                continue
            if min_rr is not None and (not rec.rr_net or rec.rr_net[0] < min_rr):
                continue
            if model is not None:
                p1, pn, n = model.predict(features_from_record(rec), rec.p_tp1_prior, list(rec.p_next_prior))
                if n > 0:
                    g1 = rec.rr_gross[0] if rec.rr_gross else 0.0
                    npg = (rec.rr_net[0] - rec.be_r) / g1 if (g1 > 0 and rec.rr_net) else 1.0
                    prot = protection_from_config(cfg.planning.risk, g1, npg, rec.be_r, rec.be_r)
                    ev, _ = expected_value(rec.rr_net, rec.fractions, p1, pn, rec.be_r, prot)
                    if ev < cfg.planning.risk.min_ev_r:
                        continue
            # same symbol handling
            clash = [(rid, r) for rid, (r, _) in active.items() if r.symbol == rec.symbol]
            skip = False
            for rid, other in clash:
                if other.direction == rec.direction:
                    skip = True
                    break
                filled_now = other.fill_ts is not None and other.fill_ts <= t
                if filled_now or rec.score < other.score + cfg.portfolio.opposite_replace_margin:
                    skip = True
                    break
                # cancel the unfilled opposite signal (it never contributed risk)
                pm.close(rid, t, None, "CANCELLED")
                del active[rid]
                for tr in out:
                    if tr.rec.id == rid:
                        tr.r = 0.0
                        tr.rec = _cancelled(tr.rec, t)
            if skip:
                continue
            dec = pm.check(rec.symbol, 1 if rec.direction == "LONG" else -1, t)
            if not dec.ok:
                continue
            pm.open(rec.id, rec.symbol, 1 if rec.direction == "LONG" else -1, dec.risk_multiplier, t)
            active[rec.id] = (rec, dec.risk_multiplier)
            r = (rec.realized_r or 0.0) * dec.risk_multiplier if rec.filled else 0.0
            out.append(TradeResult(rec, dec.risk_multiplier, r))
        return out


def _cancelled(rec: CandidateRecord, ts: int) -> CandidateRecord:
    d = asdict(rec)
    d.update(state="CANCELLED", close_reason="replaced by opposite signal", fill_ts=None, realized_r=None, close_ts=ts)
    return CandidateRecord(**d)


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------


def run_phase1(cfg: AppConfig, start_ms: int, end_ms: int, symbols: list[str] | None = None, workers: int = 0,
               progress: bool = True, variants: dict[str, dict[str, Any]] | None = None) -> tuple[list[CandidateRecord], dict[str, Any]]:
    bc = cfg.backtest
    ac = ArchiveClient(bc.cache_dir, bc.archive_base_url, bc.archive_list_url)
    t0 = time.time()
    if symbols:
        pool = list(dict.fromkeys(symbols + cfg.scanner.context_symbols))
    else:
        pool, _ = build_universe(ac, cfg, start_ms, end_ms)
    log.info("backtest universe pool", extra={"data": {"n": len(pool), "symbols": pool}})
    prefetch(ac, pool, start_ms, end_ms, with_book=bc.use_book_depth)
    hists = {}
    for s in pool:
        h = load_history(ac, s, start_ms, end_ms)
        if h is not None:
            hists[s] = h
    tops = daily_top(hists, cfg, start_ms, end_ms)
    del hists
    days_by_sym: dict[str, list[str]] = {}
    for day, syms in tops.items():
        for s in syms:
            days_by_sym.setdefault(s, []).append(day)
    jobs = [{"cfg": cfg.model_dump(), "symbol": s, "start": start_ms, "end": end_ms, "active_days": days, "variants": variants}
            for s, days in days_by_sym.items()]
    n_workers = workers or bc.workers or (1 if is_android() else (os.cpu_count() or 2))
    records: list[CandidateRecord] = []
    stats: dict[str, Any] = {"symbols": {}, "pool": pool, "daily_top": {k: sorted(v) for k, v in tops.items()}}
    def collect(sym: str, res: dict[str, Any] | None, err: Exception | None) -> None:
        if err is not None:
            log.error("symbol simulation failed: %s (%r)", sym, err)
            stats["symbols"][sym] = {"error": repr(err)}
            return
        assert res is not None
        records.extend(CandidateRecord(**r) for r in res["records"])
        stats["symbols"][sym] = {k: res.get(k) for k in ("evals", "errors", "seconds", "tick")} | {"records": len(res["records"])}
        if progress:
            log.info("symbol done", extra={"data": {"symbol": sym, **stats["symbols"][sym]}})

    pool = None
    if n_workers > 1 and len(jobs) > 1:
        try:
            pool = cf.ProcessPoolExecutor(n_workers)
        except (ImportError, OSError, NotImplementedError) as e:
            # e.g. Android: no working sem_open -> multiprocessing is unavailable
            log.warning("process pool unavailable (%r): running symbols sequentially", e)
    if pool is None:
        for j in jobs:
            try:
                collect(j["symbol"], simulate_symbol(j), None)
            except Exception as e:
                log.exception("symbol simulation failed: %s", j["symbol"])
                collect(j["symbol"], None, e)
    else:
        with pool as ex:
            futs = {ex.submit(simulate_symbol, j): j["symbol"] for j in jobs}
            for fut in cf.as_completed(futs):
                try:
                    collect(futs[fut], fut.result(), None)
                except Exception as e:
                    collect(futs[fut], None, e)
    stats["elapsed_s"] = time.time() - t0
    return records, stats


def load_closes(cfg: AppConfig, symbols: list[str], start_ms: int, end_ms: int) -> dict[str, tuple[np.ndarray, np.ndarray]]:
    ac = ArchiveClient(cfg.backtest.cache_dir, cfg.backtest.archive_base_url, cfg.backtest.archive_list_url)
    out = {}
    for s in symbols:
        arr = ac.klines(s, Timeframe.M5, start_ms - 2 * DAY_MS, end_ms)
        if arr.size:
            out[s] = (arr[:, 0] + 300_000, arr[:, 4])
    return out


# ==================================================================================================
# qse.learning.model
# Calibrated probability model (meta-labelling).
# ==================================================================================================

class LogisticModel:
    def __init__(self, l2: float = 3.0, max_iter: int = 50) -> None:
        self.l2 = l2
        self.max_iter = max_iter
        self.mu: np.ndarray | None = None
        self.sd: np.ndarray | None = None
        self.w: np.ndarray | None = None
        self.b: float = 0.0

    def fit(self, X: np.ndarray, y: np.ndarray, offset: np.ndarray | None = None) -> "LogisticModel":
        n, k = X.shape
        self.mu = X.mean(axis=0)
        self.sd = X.std(axis=0)
        self.sd[self.sd < 1e-9] = 1.0
        Z = (X - self.mu) / self.sd
        off = np.zeros(n) if offset is None else offset
        w = np.zeros(k)
        b = math.log((y.mean() + 1e-3) / (1 - y.mean() + 1e-3)) - float(off.mean())
        for _ in range(self.max_iter):
            eta = Z @ w + b + off
            p = 1.0 / (1.0 + np.exp(-np.clip(eta, -30, 30)))
            W = np.clip(p * (1 - p), 1e-6, None)
            g_w = Z.T @ (p - y) + self.l2 * w
            g_b = float((p - y).sum())
            H = (Z.T * W) @ Z + self.l2 * np.eye(k)
            Hb = float(W.sum())
            Hwb = Z.T @ W
            # solve the joint system [H Hwb; Hwb' Hb] [dw; db] = [g_w; g_b]
            A = np.zeros((k + 1, k + 1))
            A[:k, :k] = H
            A[:k, k] = Hwb
            A[k, :k] = Hwb
            A[k, k] = Hb
            g = np.concatenate([g_w, [g_b]])
            try:
                step = np.linalg.solve(A, g)
            except np.linalg.LinAlgError:
                break
            w -= step[:k]
            b -= step[k]
            if np.abs(step).max() < 1e-6:
                break
        self.w, self.b = w, b
        return self

    def predict_logit(self, X: np.ndarray) -> np.ndarray:
        assert self.w is not None and self.mu is not None and self.sd is not None
        return ((X - self.mu) / self.sd) @ self.w + self.b

    def to_dict(self) -> dict[str, Any]:
        return {"l2": self.l2, "mu": self.mu.tolist(), "sd": self.sd.tolist(), "w": self.w.tolist(), "b": self.b}

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "LogisticModel":
        m = cls(d["l2"])
        m.mu, m.sd, m.w, m.b = np.array(d["mu"]), np.array(d["sd"]), np.array(d["w"]), float(d["b"])
        return m


def logit(p: np.ndarray | float) -> np.ndarray | float:
    p = np.clip(p, 1e-4, 1 - 1e-4)
    return np.log(p / (1 - p))


@dataclass
class CalibratedModel:
    version: str
    logistic: LogisticModel
    next_lift: dict[str, list[float]]  # strategy -> [lift for TP2|TP1, lift for TP3|TP2]
    n_train: int
    meta: dict[str, Any] = field(default_factory=dict)

    # ---- ProbabilityModel protocol
    def predict(self, feats: dict, prior_p1: float, prior_next: list[float]) -> tuple[float, list[float], int]:
        x = np.array([[feats.get(k, 0.0) for k in FEATURE_NAMES]])
        eta = float(self.logistic.predict_logit(x)[0]) + float(logit(prior_p1))
        p1 = 1.0 / (1.0 + math.exp(-clamp(eta, -30, 30)))
        strat = next((k[2:] for k, v in feats.items() if k.startswith("s_") and v == 1.0), "")
        lifts = self.next_lift.get(strat, self.next_lift.get("*", [1.0, 1.0]))
        nxt = [clamp(q * (lifts[i] if i < len(lifts) else 1.0), 0.03, 0.97) for i, q in enumerate(prior_next)]
        return p1, nxt, self.n_train

    def predict_records(self, recs: list) -> np.ndarray:
        X = to_matrix([features_from_record(r) for r in recs])
        off = np.array([logit(r.p_tp1_prior) for r in recs])
        eta = self.logistic.predict_logit(X) + off
        return 1.0 / (1.0 + np.exp(-np.clip(eta, -30, 30)))

    # ---- persistence
    def to_json(self) -> str:
        return json.dumps({"version": self.version, "logistic": self.logistic.to_dict(), "next_lift": self.next_lift,
                           "n_train": self.n_train, "meta": self.meta, "features": list(FEATURE_NAMES)}, indent=1)

    @classmethod
    def from_json(cls, s: str) -> "CalibratedModel":
        d = json.loads(s)
        lg = LogisticModel.from_dict(d["logistic"])
        feats = list(d.get("features") or [])
        if feats and feats != list(FEATURE_NAMES):
            # a newer engine may only *add* features (e.g. a new strategy's one-hot column): those get weight 0 and
            # the model keeps its trained behaviour for everything it was trained on. Anything else is refused.
            missing = [f for f in feats if f not in FEATURE_NAMES]
            if missing:
                raise ValueError("model feature set does not match this engine version")
            pos = {f: k for k, f in enumerate(feats)}
            k_new = len(FEATURE_NAMES)
            mu, sd, w = np.zeros(k_new), np.ones(k_new), np.zeros(k_new)
            for j, f in enumerate(FEATURE_NAMES):
                if f in pos:
                    mu[j], sd[j], w[j] = lg.mu[pos[f]], lg.sd[pos[f]], lg.w[pos[f]]
            lg.mu, lg.sd, lg.w = mu, sd, w
        return cls(d["version"], lg, d["next_lift"], int(d["n_train"]), d.get("meta", {}))


def train_model(records: list, version: str, l2: float = 3.0, prior_strength: float = 20.0) -> CalibratedModel:
    """Fit on *filled* records: y = TP1 reached before the stop. The structural prior enters as an
    offset (logit p_prior) so the model learns the *lift* over driftless odds."""
    fil = [r for r in records if r.fill_ts is not None and r.realized_r is not None]
    if len(fil) < 30:
        raise ValueError(f"not enough filled trades to train ({len(fil)})")
    X = to_matrix([features_from_record(r) for r in fil])
    y = np.array([1.0 if r.tp_hit >= 1 else 0.0 for r in fil])
    off = np.array([logit(r.p_tp1_prior) for r in fil])
    lg = LogisticModel(l2).fit(X, y, off)
    # conditional continuation lifts (TP2|TP1, TP3|TP2), Beta-binomial shrinkage toward the global lift
    def lifts(rs: list) -> tuple[list[float], list[int]]:
        out, ns = [], []
        for k in (1, 2):
            base = [r for r in rs if r.tp_hit >= k and len(r.targets) > k and len(r.p_next_prior) >= k]
            if not base:
                out.append(1.0)
                ns.append(0)
                continue
            hit = sum(1 for r in base if r.tp_hit >= k + 1)
            exp_ = sum(r.p_next_prior[k - 1] for r in base)
            out.append(hit / exp_ if exp_ > 0 else 1.0)
            ns.append(len(base))
        return out, ns

    glob, gn = lifts(fil)
    nl: dict[str, list[float]] = {"*": [clamp(x, 0.3, 2.0) for x in glob]}
    for s in sorted({r.strategy for r in fil}):
        l_s, n_s = lifts([r for r in fil if r.strategy == s])
        nl[s] = [clamp((n * ls + prior_strength * g) / (n + prior_strength), 0.3, 2.0) for ls, n, g in zip(l_s, n_s, glob)]
    return CalibratedModel(version, lg, nl, len(fil), {"positives": int(y.sum()), "base_rate": float(y.mean())})


def brier(p: np.ndarray, y: np.ndarray) -> float:
    return float(np.mean((p - y) ** 2)) if y.size else float("nan")


def log_loss(p: np.ndarray, y: np.ndarray) -> float:
    p = np.clip(p, 1e-4, 1 - 1e-4)
    return float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p))) if y.size else float("nan")


def auc(p: np.ndarray, y: np.ndarray) -> float:
    pos = p[y == 1]
    neg = p[y == 0]
    if pos.size == 0 or neg.size == 0:
        return float("nan")
    order = np.argsort(np.concatenate([pos, neg]))
    ranks = np.empty_like(order, dtype=float)
    ranks[order] = np.arange(1, order.size + 1)
    return float((ranks[: pos.size].sum() - pos.size * (pos.size + 1) / 2) / (pos.size * neg.size))


# ==================================================================================================
# qse.backtest.walkforward
# Walk-forward validation and out-of-sample evaluation.
# ==================================================================================================

def to_trades(results: list[TradeResult]) -> list[TradeOutcome]:
    out = []
    for tr in results:
        r = tr.rec
        out.append(TradeOutcome(r.id, r.symbol, r.direction, r.strategy, r.regime, r.published_ts or 0, r.fill_ts, r.close_ts, r.state,
                         r.tp_hit, len(r.targets), tr.r if r.filled else 0.0, r.mae_r, r.mfe_r, list(r.exits)))
    return out


@dataclass
class FoldResult:
    train: tuple[str, str]
    test: tuple[str, str]
    params: dict[str, Any]
    is_metrics: dict[str, Any]
    oos_metrics: dict[str, Any]
    model_metrics: dict[str, Any] = field(default_factory=dict)
    oos_trades: list[TradeOutcome] = field(default_factory=list)
    policy_metrics: dict[str, Any] = field(default_factory=dict)
    policy_trades: list[TradeOutcome] = field(default_factory=list)


def objective(m: dict[str, Any], min_trades: int) -> float:
    n = m.get("filled", 0)
    if n < min_trades:
        return -1e9 + n
    # expectancy scaled by sqrt(n): favours robust, repeatable edges over tiny lucky samples
    return float(m["expectancy_r"]) * np.sqrt(n)


def model_quality(model: CalibratedModel, recs: list[CandidateRecord]) -> dict[str, float]:
    fil = [r for r in recs if r.fill_ts is not None and r.realized_r is not None]
    if not fil:
        return {}
    y = np.array([1.0 if r.tp_hit >= 1 else 0.0 for r in fil])
    p_model = model.predict_records(fil)
    p_prior = np.array([r.p_tp1_prior for r in fil])
    return {"n": len(fil), "brier_model": brier(p_model, y), "brier_prior": brier(p_prior, y), "auc_model": auc(p_model, y),
            "auc_prior": auc(p_prior, y), "mean_pred": float(p_model.mean()), "base_rate": float(y.mean())}


def walk_forward(cfg: AppConfig, records: list[CandidateRecord], start_ms: int, end_ms: int,
                 closes: dict | None = None) -> list[FoldResult]:
    wf = cfg.backtest.walk_forward
    sim = PortfolioSimulator(cfg, closes)
    folds: list[FoldResult] = []
    t = start_ms
    fold_i = 0
    while t + (wf.train_days + wf.test_days) * DAY_MS <= end_ms + DAY_MS // 2:
        tr0, tr1 = t, t + wf.train_days * DAY_MS
        te0, te1 = tr1, min(end_ms, tr1 + wf.test_days * DAY_MS)
        train_recs = [r for r in records if r.published_ts is not None and tr0 <= r.published_ts < tr1]
        test_recs = [r for r in records if r.published_ts is not None and te0 <= r.published_ts < te1]
        model = None
        mq: dict[str, Any] = {}
        try:
            # leakage-free model selection: fit on the first 70% of the train window (outcomes closed
            # before the inner split), validate on the last 30%; the test window is never consulted.
            inner = tr0 + int(0.7 * (tr1 - tr0))
            fit_recs = [r for r in train_recs if r.close_ts is not None and r.close_ts < inner]
            val_recs = [r for r in train_recs if r.published_ts >= inner and r.close_ts is not None and r.close_ts < tr1]
            model = train_model(fit_recs, f"wf{fold_i}", l2=cfg.learning.l2, prior_strength=cfg.learning.prior_strength)
            mq = {"inner_val": model_quality(model, val_recs), "test": model_quality(model, test_recs)}
            iv = mq["inner_val"]
            mq["used"] = bool(iv) and iv.get("n", 0) >= cfg.learning.min_samples and \
                iv["brier_model"] <= iv["brier_prior"] - cfg.learning.min_brier_improvement
            if not mq["used"]:
                model = None
        except ValueError as e:
            mq = {"error": str(e), "used": False}
        best = None
        grid = []
        for thr in wf.score_thresholds:
            for mrr in wf.min_rr_values:
                for use_model in ((False, True) if model is not None else (False,)):
                    res = sim.run(train_recs, threshold=thr, min_rr=mrr, model=model if use_model else None, start=tr0, end=tr1)
                    m = summarize(to_trades(res), cfg.planning.risk.account_risk_pct)
                    obj = objective(m, wf.min_trades_train)
                    grid.append((obj, thr, mrr, use_model, m))
                    if best is None or obj > best[0]:
                        best = (obj, thr, mrr, use_model, m)
        assert best is not None
        _, thr, mrr, use_model, is_m = best
        oos = sim.run(test_recs, threshold=thr, min_rr=mrr, model=model if use_model else None, start=te0, end=te1)
        oos_trades = to_trades(oos)
        oos_m = summarize(oos_trades, cfg.planning.risk.account_risk_pct)
        # the policy the live engine actually runs: configured threshold + calibrated EV gate when a
        # validated model exists (no parameter search)
        pol = sim.run(test_recs, model=model, start=te0, end=te1)
        policy_trades = to_trades(pol)
        policy_m = summarize(policy_trades, cfg.planning.risk.account_risk_pct)
        folds.append(FoldResult((date_str(tr0), date_str(tr1 - 1)), (date_str(te0), date_str(te1 - 1)),
                                {"score_threshold": thr, "min_rr": mrr, "ev_gate_model": use_model}, is_m, oos_m, mq, oos_trades,
                                policy_m, policy_trades))
        log.info("walk-forward fold", extra={"data": {"fold": fold_i, "params": folds[-1].params,
                                                      "is_exp": is_m.get("expectancy_r"), "oos_exp": oos_m.get("expectancy_r"),
                                                      "oos_n": oos_m.get("filled")}})
        t += wf.test_days * DAY_MS
        fold_i += 1
    return folds


# ==================================================================================================
# qse.learning.embedded
# Calibration model embedded in the single-file build.
# ==================================================================================================

EMBEDDED_MODEL_JSON: str | None = '{"version":"20261203-171802","logistic":{"l2":25.0,"mu":[1.36834772483443,0.7454909410643131,0.8718670309579821,0.22053170528158056,0.16249866271907396,0.8428682450423209,0.09210929936813021,-0.002503676032269602,0.01727749274728777,1.3609011101093123,0.9994258104894886,-0.05457896204841286,1.7841672296625999,0.30284067877437887,0.0,0.010133926797281723,0.9571648352739783,0.11765290307197075,0.040317132297420816,0.07707745499344275,0.14060326670110876,0.18294718435798593,0.005007352064539204,0.03757501092874459,0.035369391566983266,0.021917100504709297,0.034693796447164485,0.24142590311171164,0.0654135039542185,0.09144378651194214,0.13654969598219607,0.08848309025155983,0.13150260302825578,0.20975241425903113,0.006279060525374558,0.011286412589913763,0.32470293685172674,0.23727298016929618,0.1710249175376545,0.11163215832770337,0.07369947939434884,0.4063704645709971],"sd":[0.6006166844489075,0.5660642172443716,0.7761889671449386,0.2439968725222399,0.5538229997611769,0.15599359593134907,0.08659751232085784,0.9999968657983446,0.5769117945530369,0.43566041813683837,0.3774059224570343,0.3099833545934356,0.6456581660941326,0.2317337233772769,1.0,0.1001560298980611,0.19482541108169613,0.32219667513912637,0.19670196018539005,0.2667143058128411,0.3476118353767857,0.38662321722001824,0.0705852568872934,0.19016605765081995,0.18471166099409025,0.14641291339969745,0.18300310635412143,0.4279479365745659,0.24725407469770277,0.28823917225174905,0.3433713390914581,0.2839961848176936,0.3379492098305877,0.40713184470324204,0.07899135347803768,0.10563630758770437,0.4682637500934728,0.42541099310065933,0.3765307359549831,0.3149133524554513,0.2612812012588609,0.49115528104181855],"w":[0.04786844371717483,0.01808007550885165,0.008422009505830176,0.0016400721423399367,0.04357035850107404,-0.0030584267188561924,0.0031552245324386044,-0.039483684205842355,0.005021516928468978,-0.11159425822261866,-0.06962845930748204,0.042747388573198736,-0.00434452751814505,0.015598807871943494,0.0,-0.007357052779493567,-0.007196137442660678,0.007629824905690508,0.021476622700761668,-0.01068803028567077,0.00853747910056109,-0.030612874897639905,0.001631350282029706,0.011529386858223061,0.011609391638441732,0.004397962169121227,0.014140126753768446,-0.004633967276854476,-0.002688627875545775,0.005151467743859425,-0.015564948327963315,-0.0038751692485945945,-0.014014244664994128,0.02047635293590247,0.013404463142952771,-0.01040336560181805,0.0029895537363197064,-0.014207180314871382,0.018089997949047733,0.013217010986461109,0.002734673613366634,-0.011491847523757514],"b":-0.15126530866054602},"next_lift":{"*":[0.9858823973406728,0.9181168477499783],"breakout_retest":[0.9652179303963252,0.8606949919928362],"compression_breakout":[0.9775374683563876,0.973718451581723],"demand_supply_reaction":[0.9761360015086686,0.9003096041061308],"flag_continuation":[0.9343658279628948,0.7335002683719212],"fvg_continuation":[0.9715371037434608,1.0485884436838024],"liquidity_sweep_reclaim":[1.0349502235545938,0.7915613138538116],"orderflow_absorption":[0.9135037696370482,0.9340588717732925],"pattern_breakout":[1.0238862744133703,0.943037777777673],"range_reversal":[1.1365853220319668,0.9573130044020596],"structure_shift_retrace":[1.051225987639029,0.8778993958258036],"trend_pullback":[0.845164959963347,0.7753594170440323],"vwap_reclaim":[0.9868774814655523,0.8558675249337586]},"n_train":50326,"meta":{"positives":19576,"base_rate":0.38898382545801374,"validation":{"train":{"n":50326,"brier_model":0.2304800448297133,"brier_prior":0.2325279878768685,"auc_model":0.6020099441492984,"auc_prior":0.5954181792206152,"mean_pred":0.38898382545801374,"base_rate":0.38898382545801374},"holdout":{"n":14094,"brier_model":0.23332031905958467,"brier_prior":0.23531077761175437,"auc_model":0.5971823019428656,"auc_prior":0.5920082649828008,"mean_pred":0.40476229498392974,"base_rate":0.4013764722576983},"split":"2026-11-01","passed":true,"holdout_policy_with_model":{"signals":9,"filled":5,"win_rate":0.6,"profit_factor":1.3821154552491135,"expectancy_r":0.15284966574268188,"net_r":0.7642483287134094,"max_drawdown_r":2.000045583644795},"holdout_policy_without_model":{"signals":754,"filled":503,"win_rate":0.3538767395626243,"profit_factor":0.5901788268232193,"expectancy_r":-0.22213137850809483,"net_r":-111.7320833895717,"max_drawdown_r":115.78823611800527}}},"features":["g_structure","g_liquidity","g_order_flow","g_volume","g_mtf","g_entry","g_momentum","dir","dir_x_mtf","stop_atr","rr1","log_rr1","n_targets","micro","market","required_conf","regime_fit","s_liquidity_sweep_reclaim","s_structure_shift_retrace","s_breakout_retest","s_trend_pullback","s_fvg_continuation","s_orderflow_absorption","s_range_reversal","s_compression_breakout","s_flag_continuation","s_vwap_reclaim","s_demand_supply_reaction","s_pattern_breakout","r_STRONG_BULLISH_TREND","r_WEAK_BULLISH_TREND","r_STRONG_BEARISH_TREND","r_WEAK_BEARISH_TREND","r_SIDEWAYS","r_ACCUMULATION","r_DISTRIBUTION","r_TRANSITIONAL","v_VOLATILITY_COMPRESSION","v_VOLATILITY_EXPANSION","v_HIGH_VOLATILITY","v_LOW_VOLATILITY","v_NORMAL_VOLATILITY"]}'


# ==================================================================================================
# qse.learning.registry
# Model registry: versioning, validation-gated activation, rollback.
# ==================================================================================================

class ModelRegistry:
    def __init__(self, models_dir: str = "models") -> None:
        self.dir = Path(models_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.path = self.dir / "registry.json"

    def _read(self) -> dict:
        if self.path.is_file():
            return json.loads(self.path.read_text(encoding="utf-8"))
        return {"active": None, "history": []}

    def _write(self, d: dict) -> None:
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(d, indent=1), encoding="utf-8")
        tmp.replace(self.path)

    def _materialize_embedded(self) -> None:
        """Before the first write, persist the embedded model as an ordinary, active version so that
        creating models/registry.json (e.g. by a quick backtest) never silently drops it."""
        if self.path.is_file() or not EMBEDDED_MODEL_JSON:
            return
        m = CalibratedModel.from_json(EMBEDDED_MODEL_JSON)
        (self.dir / f"calibration-{m.version}.json").write_text(EMBEDDED_MODEL_JSON, encoding="utf-8")
        self._write({"active": m.version, "history": [{"version": m.version, "created": int(time.time()), "source": "embedded",
                                                       "activated": True, "previous_active": None,
                                                       "validation": m.meta.get("validation", {})}]})

    def save(self, model: CalibratedModel, validation: dict, activate: bool) -> Path:
        self._materialize_embedded()
        p = self.dir / f"calibration-{model.version}.json"
        model.meta["validation"] = validation
        p.write_text(model.to_json(), encoding="utf-8")
        reg = self._read()
        reg["history"].append({"version": model.version, "created": int(time.time()), "validation": validation,
                               "activated": bool(activate), "previous_active": reg.get("active")})
        if activate:
            reg["active"] = model.version
        self._write(reg)
        log.info("model saved", extra={"data": {"version": model.version, "activated": activate, **validation}})
        return p

    def active_version(self) -> str | None:
        if not self.path.is_file() and EMBEDDED_MODEL_JSON:
            return "embedded:" + str(CalibratedModel.from_json(EMBEDDED_MODEL_JSON).version)
        return self._read().get("active")

    def load(self, version: str) -> CalibratedModel:
        return CalibratedModel.from_json((self.dir / f"calibration-{version}.json").read_text(encoding="utf-8"))

    def load_active(self) -> ProbabilityModel:
        if not self.path.is_file() and EMBEDDED_MODEL_JSON:
            try:
                return CalibratedModel.from_json(EMBEDDED_MODEL_JSON)
            except Exception:
                log.exception("embedded model failed to load; falling back to prior")
                return PriorModel()
        v = self.active_version()
        if not v:
            return PriorModel()
        try:
            return self.load(v)
        except Exception:
            log.exception("active model %s failed to load; falling back to prior", v)
            return PriorModel()

    def rollback(self, reason: str) -> str | None:
        """Re-activate the previously active version (or the prior if none)."""
        self._materialize_embedded()
        reg = self._read()
        cur = reg.get("active")
        prev = None
        for h in reversed(reg["history"]):
            if h["version"] == cur:
                prev = h.get("previous_active")
                break
        reg["active"] = prev
        reg["history"].append({"version": prev, "created": int(time.time()), "rollback_from": cur, "reason": reason})
        self._write(reg)
        log.warning("model rollback", extra={"data": {"from": cur, "to": prev, "reason": reason}})
        return prev

    def set_active(self, version: str | None) -> None:
        self._materialize_embedded()
        reg = self._read()
        if version is not None and not (self.dir / f"calibration-{version}.json").is_file():
            raise FileNotFoundError(version)
        reg["history"].append({"version": version, "created": int(time.time()), "manual_from": reg.get("active")})
        reg["active"] = version
        self._write(reg)


# ==================================================================================================
# qse.backtest.runner
# Backtest orchestration used by the CLI: Phase 1 -> Phase 2 -> walk-forward -> calibration -> report.
# ==================================================================================================

def calibrate_and_register(cfg: AppConfig, records: list[CandidateRecord], end_ms: int, start_ms: int,
                           closes: dict | None = None) -> dict[str, Any]:
    """Train on the first 80% of the period, validate on the last 20%; activate only if it beats the prior."""
    split = start_ms + int(0.8 * (end_ms - start_ms))
    train = [r for r in records if r.close_ts is not None and r.close_ts < split]
    hold = [r for r in records if r.published_ts is not None and r.published_ts >= split]
    version = time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    try:
        model = train_model(train, version, l2=cfg.learning.l2, prior_strength=cfg.learning.prior_strength)
    except ValueError as e:
        return {"error": str(e)}
    q_train = model_quality(model, train)
    q_hold = model_quality(model, hold)
    ok = bool(q_hold) and q_hold.get("n", 0) >= cfg.learning.min_samples and \
        q_hold["brier_model"] <= q_hold["brier_prior"] - cfg.learning.min_brier_improvement
    validation = {"train": q_train, "holdout": q_hold, "split": date_str(split), "passed": ok}
    # what the live policy (configured threshold + this model's EV gate) would have done on the holdout
    sim = PortfolioSimulator(cfg, closes)
    for name, mdl in (("holdout_policy_with_model", model), ("holdout_policy_without_model", None)):
        res = sim.run(hold, model=mdl, start=split, end=end_ms + 1)
        m = summarize(to_trades(res), cfg.planning.risk.account_risk_pct)
        validation[name] = {k: m.get(k) for k in ("signals", "filled", "win_rate", "profit_factor", "expectancy_r", "net_r", "max_drawdown_r")}
    reg = ModelRegistry(cfg.learning.models_dir)
    activate = ok
    cur = reg.active_version()
    if ok and cur:
        try:
            cur_n = reg.load(cur).n_train
        except Exception:
            cur_n = 0
        if model.n_train < cur_n:
            # never silently replace a model trained on more data (e.g. after a small test run)
            activate = False
            validation["not_activated_reason"] = (f"active model {cur} was trained on more trades ({cur_n} > {model.n_train}); "
                                                  f"activate explicitly with: model activate {version}")
    reg.save(model, validation, activate=activate)
    return {"version": version, "activated": activate, **validation}


def run(cfg: AppConfig, start: str, end: str, symbols: list[str] | None, out_dir: str, workers: int = 0,
        records_path: str | None = None) -> Path:
    start_ms, end_ms = parse_date(start), parse_date(end)
    if records_path:
        records = load_records(records_path)
        stats: dict[str, Any] = {"loaded_from": records_path}
    else:
        records, stats = run_phase1(cfg, start_ms, end_ms, symbols, workers)
        save_records(out_dir, records)  # persist immediately: phase 1 is the expensive part
    syms = sorted({r.symbol for r in records})
    closes = load_closes(cfg, syms, start_ms, end_ms)
    sim = PortfolioSimulator(cfg, closes)
    full = sim.run(records, start=start_ms, end=end_ms + 1)
    folds = walk_forward(cfg, records, start_ms, end_ms, closes)
    model_info = calibrate_and_register(cfg, records, end_ms, start_ms, closes)
    filled = [r for r in records if r.fill_ts is not None]
    meta = {
        "period": f"{start} .. {end}",
        "symbols (pool)": ", ".join(stats.get("pool", syms)),
        "candidates recorded (score >= floor)": len(records),
        "published": sum(1 for r in records if r.published_ts is not None),
        "filled": len(filled),
        "fees": f"maker {cfg.planning.risk.maker_fee * 100:.3f}% / taker {cfg.planning.risk.taker_fee * 100:.3f}%",
        "limit fill model": f"trade-through >= {cfg.backtest.limit_trade_through_ticks} tick / {cfg.backtest.limit_trade_through_bps} bps",
        "intra-bar ordering": "1m bars; ambiguous bars simulated both ways, worse outcome kept",
        "order-flow data": "kline taker-buy volume (REAL_BAR); no tick/L2 history in this backtest",
        "phase-1 seconds": round(float(stats.get("elapsed_s", 0.0)), 1),
        "default tradable threshold (B)": cfg.scoring.grade_thresholds["B"],
    }
    path = write_report(out_dir, "QSE Backtest & Walk-Forward Report", meta, to_trades(full), folds, records,
                        cfg.planning.risk.account_risk_pct, model_info)
    log.info("report written", extra={"data": {"path": str(path)}})
    return path


# ==================================================================================================
# qse.data.normalize
# Data Normalisation: Binance WebSocket payloads -> domain models (with validation).
# ==================================================================================================

def parse_kline(d: dict) -> tuple[str, str, Bar]:
    k = d["k"]
    bar = Bar(int(k["t"]), float(k["o"]), float(k["h"]), float(k["l"]), float(k["c"]), float(k["v"]), int(k["T"]),
              float(k["q"]), int(k["n"]), float(k["V"]), float(k["Q"]), bool(k["x"]))
    return d["s"], k["i"], bar


def parse_agg_trade(d: dict) -> tuple[str, Trade]:
    return d["s"], Trade(int(d["T"]), float(d["p"]), float(d["q"]), bool(d["m"]), int(d["a"]))


def parse_book_ticker(d: dict) -> tuple[str, BookTicker]:
    return d["s"], BookTicker(int(d.get("T") or d.get("E") or 0), float(d["b"]), float(d["B"]), float(d["a"]), float(d["A"]))


def parse_mark_price(d: dict) -> tuple[str, float, float, int]:
    """Returns (symbol, mark price, funding rate, next funding time)."""
    r = d.get("r")
    fr = float(r) if r not in (None, "") else float("nan")
    return d["s"], float(d["p"]), fr, int(d.get("T", 0) or 0)


def parse_force_order(d: dict) -> tuple[str, LiquidationEvent]:
    o = d["o"]
    price = float(o.get("ap") or o.get("p"))
    qty = float(o.get("z") or o.get("q"))
    return o["s"], LiquidationEvent(int(o["T"]), o["S"], price, qty)


def parse_ticker_24h(d: dict) -> dict:
    return {
        "symbol": d["s"], "last": float(d["c"]), "open": float(d["o"]), "high": float(d["h"]), "low": float(d["l"]),
        "quote_volume": float(d["q"]), "volume": float(d["v"]), "trades": int(d.get("n", 0)),
        "change_pct": float(d["P"]) if d.get("P") not in (None, "") else float("nan"), "ts": int(d.get("E", 0)),
    }


# ==================================================================================================
# qse.data.order_book
# Local L2 order book with Binance futures sequence validation and wall tracking.
# ==================================================================================================

BANDS = (("0.1%", 0.001), ("0.25%", 0.0025), ("0.5%", 0.005), ("1%", 0.01))


@dataclass
class LocalOrderBook:
    symbol: str
    bids: dict[float, float] = field(default_factory=dict)
    asks: dict[float, float] = field(default_factory=dict)
    last_update_id: int = 0
    synced: bool = False
    buffer: deque = field(default_factory=lambda: deque(maxlen=5000))
    last_event_ms: int = 0
    resyncs: int = 0
    gaps: int = 0
    _first_applied: bool = False

    def reset(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self.synced = False
        self._first_applied = False
        self.last_update_id = 0

    def on_event(self, ev: dict) -> bool:
        """Apply a depthUpdate event. Returns False when a resync is required."""
        self.last_event_ms = int(ev.get("E", 0))
        if not self.synced:
            self.buffer.append(ev)
            return True
        return self._apply(ev)

    def load_snapshot(self, snap: dict) -> bool:
        self.bids = {float(p): float(q) for p, q in snap.get("bids", []) if float(q) > 0}
        self.asks = {float(p): float(q) for p, q in snap.get("asks", []) if float(q) > 0}
        self.last_update_id = int(snap["lastUpdateId"])
        self.synced = True
        self._first_applied = False
        buffered = list(self.buffer)
        self.buffer.clear()
        for ev in buffered:
            if not self._apply(ev):
                return False
        return True

    def _apply(self, ev: dict) -> bool:
        U, u, pu = int(ev["U"]), int(ev["u"]), int(ev.get("pu", -1))
        if u < self.last_update_id:
            return True  # older than snapshot: drop
        if not self._first_applied:
            if not (U <= self.last_update_id <= u):
                self.gaps += 1
                self.synced = False
                return False
            self._first_applied = True
        elif pu != self.last_update_id:
            self.gaps += 1
            self.synced = False
            return False
        for p, q in ev.get("b", []):
            px, qty = float(p), float(q)
            if qty == 0:
                self.bids.pop(px, None)
            else:
                self.bids[px] = qty
        for p, q in ev.get("a", []):
            px, qty = float(p), float(q)
            if qty == 0:
                self.asks.pop(px, None)
            else:
                self.asks[px] = qty
        self.last_update_id = u
        return True

    def best(self) -> tuple[float, float]:
        bb = max(self.bids) if self.bids else float("nan")
        ba = min(self.asks) if self.asks else float("nan")
        return bb, ba

    def ticker(self, now_ms: int) -> BookTicker:
        """Best bid / ask as a BookTicker (lite-stream mode derives the top of book from the L2 book)."""
        bb, ba = max(self.bids), min(self.asks)
        return BookTicker(now_ms, bb, self.bids[bb], ba, self.asks[ba])

    def arrays(self, band: float) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, float]:
        bb, ba = self.best()
        mid = 0.5 * (bb + ba)
        bp = np.fromiter(self.bids.keys(), float, len(self.bids))
        bq = np.fromiter(self.bids.values(), float, len(self.bids))
        ap = np.fromiter(self.asks.keys(), float, len(self.asks))
        aq = np.fromiter(self.asks.values(), float, len(self.asks))
        mb = bp >= mid * (1 - band)
        ma = ap <= mid * (1 + band)
        return bp[mb], bq[mb], ap[ma], aq[ma], mid

    def prune(self, band: float = 0.05) -> None:
        """Drop levels far from mid to bound memory (they are re-sent if they matter)."""
        bb, ba = self.best()
        if not (bb == bb and ba == ba):
            return
        mid = 0.5 * (bb + ba)
        for p in [p for p in self.bids if p < mid * (1 - band)]:
            del self.bids[p]
        for p in [p for p in self.asks if p > mid * (1 + band)]:
            del self.asks[p]


class WallTracker:
    """Detects large resting orders and classifies how they disappear."""

    def __init__(self, multiple: float = 6.0, min_usd: float = 40_000.0, band_pct: float = 1.2, near_bps: float = 15.0) -> None:
        self.multiple = multiple
        self.min_usd = min_usd
        self.band = band_pct / 100.0
        self.near_bps = near_bps
        self.walls: dict[tuple[str, float], Wall] = {}
        self.events: deque[Wall] = deque(maxlen=200)
        self.new_walls: deque[tuple[int, str]] = deque(maxlen=500)

    def update(self, book: LocalOrderBook, now_ms: int, traded_hi: float, traded_lo: float) -> None:
        if not book.synced or not book.bids or not book.asks:
            return
        bp, bq, ap, aq, mid = book.arrays(self.band)
        seen: set[tuple[str, float]] = set()
        for side, px, qty in (("bid", bp, bq), ("ask", ap, aq)):
            if px.size < 5:
                continue
            notional = px * qty
            med = float(np.median(notional))
            thr = max(self.min_usd, self.multiple * med)
            for p, n in zip(px[notional >= thr], notional[notional >= thr]):
                key = (side, float(p))
                seen.add(key)
                w = self.walls.get(key)
                if w is None:
                    self.walls[key] = Wall(float(p), side, float(n), float(n / med) if med > 0 else 0.0, now_ms, now_ms, float(n))
                    self.new_walls.append((now_ms, side))
                else:
                    w.size_usd = float(n)
                    w.peak_usd = max(w.peak_usd, float(n))
                    w.multiple = float(n / med) if med > 0 else 0.0
                    w.last_seen = now_ms
                w2 = self.walls[key]
                w2.distance_bps = abs(w2.price - mid) / mid * 1e4
        for key in [k for k in self.walls if k not in seen]:
            w = self.walls.pop(key)
            traded_through = (w.side == "bid" and traded_lo <= w.price) or (w.side == "ask" and traded_hi >= w.price)
            if traded_through:
                w.status = "consumed"
            elif w.distance_bps <= self.near_bps:
                w.status = "pulled_near"
            else:
                w.status = "pulled"
            w.last_seen = now_ms
            self.events.append(w)

    def features(self, book: LocalOrderBook, now_ms: int, spread_bps: float) -> BookFeatures:
        imb: dict[str, float] = {}
        bd: dict[str, float] = {}
        ad: dict[str, float] = {}
        if book.synced and book.bids and book.asks:
            bp, bq, ap, aq, mid = book.arrays(0.01)
            for label, frac in BANDS:
                b = float((bp[bp >= mid * (1 - frac)] * bq[bp >= mid * (1 - frac)]).sum())
                a = float((ap[ap <= mid * (1 + frac)] * aq[ap <= mid * (1 + frac)]).sum())
                bd[label], ad[label] = b, a
                imb[label] = (b - a) / (b + a) if (b + a) > 0 else 0.0
        else:
            mid = float("nan")
        recent = [w for w in self.events if now_ms - w.last_seen <= 120_000]
        sp_bid = sum(1 for w in recent if w.side == "bid" and w.status == "pulled_near")
        sp_ask = sum(1 for w in recent if w.side == "ask" and w.status == "pulled_near")
        st_bid = sum(1 for t, s in self.new_walls if s == "bid" and now_ms - t <= 60_000)
        st_ask = sum(1 for t, s in self.new_walls if s == "ask" and now_ms - t <= 60_000)
        return BookFeatures(now_ms, DataQuality.REAL_BOOK, mid, spread_bps, imb, bd, ad,
                            walls=[w for w in self.walls.values()], recent_wall_events=recent,
                            spoof_suspect_bid=sp_bid, spoof_suspect_ask=sp_ask, stacking_bid=st_bid, stacking_ask=st_ask,
                            synced=book.synced)


# ==================================================================================================
# qse.exchange.limits
# Rate limiting and circuit breaking for exchange access.
# ==================================================================================================

class WeightLimiter:
    """Binance request-weight limiter (rolling 60 s window), kept in sync with the
    ``X-MBX-USED-WEIGHT-1M`` response header and able to pause on 429/418 bans."""

    def __init__(self, max_per_min: int, safety: float = 0.7) -> None:
        self.budget = max(1, int(max_per_min * safety))
        self.events: deque[tuple[float, int]] = deque()
        self.server_used = 0
        self.server_ts = 0.0
        self.paused_until = 0.0
        self._lock = asyncio.Lock()

    def _used(self, now: float) -> int:
        while self.events and now - self.events[0][0] > 60.0:
            self.events.popleft()
        local = sum(w for _, w in self.events)
        if now - self.server_ts < 60.0:
            return max(local, self.server_used)
        return local

    async def acquire(self, weight: int) -> None:
        async with self._lock:
            while True:
                now = time.monotonic()
                if now < self.paused_until:
                    await asyncio.sleep(self.paused_until - now)
                    continue
                if self._used(now) + weight <= self.budget:
                    self.events.append((now, weight))
                    return
                wait = 60.0 - (now - self.events[0][0]) if self.events else 1.0
                await asyncio.sleep(max(0.05, min(wait, 5.0)))

    def update_from_header(self, used: int | None) -> None:
        if used is not None:
            self.server_used = used
            self.server_ts = time.monotonic()

    def pause(self, seconds: float) -> None:
        self.paused_until = max(self.paused_until, time.monotonic() + seconds)

    @property
    def usage(self) -> float:
        return self._used(time.monotonic()) / self.budget


class CountLimiter:
    """Simple N-requests-per-window limiter (e.g. /futures/data: 1000 req / 5 min / IP)."""

    def __init__(self, max_requests: int, window_s: float, safety: float = 0.5) -> None:
        self.max = max(1, int(max_requests * safety))
        self.window = window_s
        self.ts: deque[float] = deque()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        async with self._lock:
            while True:
                now = time.monotonic()
                while self.ts and now - self.ts[0] > self.window:
                    self.ts.popleft()
                if len(self.ts) < self.max:
                    self.ts.append(now)
                    return
                await asyncio.sleep(max(0.05, self.window - (now - self.ts[0])))


@dataclass
class CircuitBreaker:
    """CLOSED -> OPEN after N consecutive failures; HALF_OPEN after ``reset_s``; CLOSED on success."""

    name: str
    failure_threshold: int = 5
    reset_s: float = 60.0
    failures: int = 0
    opened_at: float = 0.0
    state: str = "CLOSED"

    def allow(self) -> bool:
        if self.state == "OPEN":
            if time.monotonic() - self.opened_at >= self.reset_s:
                self.state = "HALF_OPEN"
                return True
            return False
        return True

    def success(self) -> None:
        self.failures = 0
        self.state = "CLOSED"

    def failure(self) -> None:
        self.failures += 1
        if self.state == "HALF_OPEN" or self.failures >= self.failure_threshold:
            self.state = "OPEN"
            self.opened_at = time.monotonic()


class CircuitOpenError(Exception):
    pass


# ==================================================================================================
# qse.exchange.rest
# Exchange Manager — Binance USDT-M Futures REST client (public market data only).
# ==================================================================================================

def kline_weight(limit: int) -> int:
    return 1 if limit < 100 else 2 if limit < 500 else 5 if limit <= 1000 else 10


def depth_weight(limit: int) -> int:
    return 2 if limit <= 50 else 5 if limit <= 100 else 10 if limit <= 500 else 20


class BinanceRestError(Exception):
    def __init__(self, status: int, body: str) -> None:
        super().__init__(f"HTTP {status}: {body[:300]}")
        self.status = status
        self.body = body


class BinanceRest:
    def __init__(self, cfg: BinanceConfig) -> None:
        self.cfg = cfg
        self.base = cfg.rest_base_url.rstrip("/")
        self.weights = WeightLimiter(cfg.max_weight_per_min, cfg.weight_safety_fraction)
        self.fdata = CountLimiter(cfg.futures_data_max_per_5min, 300.0, cfg.futures_data_safety_fraction)
        self.breakers = {g: CircuitBreaker(g, cfg.circuit_failure_threshold, cfg.circuit_reset_s) for g in ("market", "futures_data")}
        headers = {"X-MBX-APIKEY": cfg.api_key} if cfg.api_key else {}
        self.http = HttpClient(cfg.request_timeout_s, max_workers=8, headers=headers)
        self.stats = {"requests": 0, "errors": 0, "retries": 0, "last_error": ""}
        self.server_time_offset_ms = 0

    async def close(self) -> None:
        await self.http.close()

    async def get(self, path: str, params: dict[str, Any] | None = None, weight: int = 1, group: str = "market") -> Any:
        br = self.breakers[group]
        if not br.allow():
            raise CircuitOpenError(f"circuit {group} open")
        attempt = 0
        while True:
            if group == "futures_data":
                await self.fdata.acquire()
            await self.weights.acquire(weight)
            self.stats["requests"] += 1
            try:
                resp = await self.http.get(self.base + path, params)
                used = resp.headers.get("x-mbx-used-weight-1m")
                self.weights.update_from_header(int(used) if used and used.isdigit() else None)
                if resp.status == 200:
                    try:
                        data = resp.json()
                    except ValueError as e:
                        raise BinanceRestError(502, f"invalid JSON: {e}") from e
                    br.success()
                    return data
                body = resp.text()
                if resp.status in (418, 429):
                    ra = float(resp.headers.get("retry-after", "60" if resp.status == 418 else "5"))
                    self.weights.pause(ra)
                    log.warning("binance rate limit", extra={"data": {"status": resp.status, "retry_after": ra, "path": path}})
                    raise BinanceRestError(resp.status, body)
                if 400 <= resp.status < 500:
                    br.success()  # request-level error, endpoint is healthy
                    raise BinanceRestError(resp.status, body)
                raise BinanceRestError(resp.status, body)
            except BinanceRestError as e:
                retryable = e.status >= 500 or e.status in (418, 429)
                if not retryable or attempt >= self.cfg.max_retries:
                    self.stats["errors"] += 1
                    self.stats["last_error"] = str(e)
                    if retryable:
                        br.failure()
                    raise
            except (HttpError, asyncio.TimeoutError) as e:
                if attempt >= self.cfg.max_retries:
                    self.stats["errors"] += 1
                    self.stats["last_error"] = repr(e)
                    br.failure()
                    raise
            attempt += 1
            self.stats["retries"] += 1
            await asyncio.sleep(min(30.0, 0.5 * 2 ** attempt) * (0.5 + random.random()))

    # ------------------------------------------------------------------ endpoints
    async def ping(self) -> bool:
        await self.get("/fapi/v1/ping")
        return True

    async def server_time(self) -> int:
        d = await self.get("/fapi/v1/time")
        self.server_time_offset_ms = int(d["serverTime"]) - int(time.time() * 1000)
        return int(d["serverTime"])

    async def exchange_info(self) -> dict[str, SymbolInfo]:
        d = await self.get("/fapi/v1/exchangeInfo", weight=1)
        out: dict[str, SymbolInfo] = {}
        for s in d.get("symbols", []):
            tick = step = 0.0
            min_qty, min_notional = 0.0, 5.0
            for f in s.get("filters", []):
                if f.get("filterType") == "PRICE_FILTER":
                    tick = float(f["tickSize"])
                elif f.get("filterType") == "LOT_SIZE":
                    step = float(f["stepSize"])
                    min_qty = float(f["minQty"])
                elif f.get("filterType") == "MIN_NOTIONAL":
                    min_notional = float(f.get("notional", 5.0))
            out[s["symbol"]] = SymbolInfo(
                symbol=s["symbol"], tick_size=tick, step_size=step, min_qty=min_qty, min_notional=min_notional,
                price_precision=int(s.get("pricePrecision", 8)), qty_precision=int(s.get("quantityPrecision", 8)),
                onboard_date=int(s.get("onboardDate", 0)), underlying_type=s.get("underlyingType", ""),
                status=s.get("status", ""), contract_type=s.get("contractType", ""), quote_asset=s.get("quoteAsset", ""),
                maint_margin_pct=float(s.get("maintMarginPercent", 0.4)) / 100.0 if s.get("maintMarginPercent") else 0.004,
            )
        return out

    async def klines(self, symbol: str, interval: str, limit: int = 500, start_ms: int | None = None,
                     end_ms: int | None = None) -> list[Bar]:
        p: dict[str, Any] = {"symbol": symbol, "interval": interval, "limit": limit}
        if start_ms is not None:
            p["startTime"] = start_ms
        if end_ms is not None:
            p["endTime"] = end_ms
        d = await self.get("/fapi/v1/klines", p, weight=kline_weight(limit))
        now = int(time.time() * 1000) + self.server_time_offset_ms
        out = []
        for k in d:
            close_t = int(k[6])
            out.append(Bar(int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5]), close_t,
                           float(k[7]), int(k[8]), float(k[9]), float(k[10]), closed=close_t < now))
        return out

    async def depth(self, symbol: str, limit: int = 1000) -> dict[str, Any]:
        return await self.get("/fapi/v1/depth", {"symbol": symbol, "limit": limit}, weight=depth_weight(limit))

    async def tickers_24h(self) -> list[dict[str, Any]]:
        return await self.get("/fapi/v1/ticker/24hr", weight=40)

    async def book_tickers(self) -> list[dict[str, Any]]:
        return await self.get("/fapi/v1/ticker/bookTicker", weight=5)

    async def premium_index(self) -> list[dict[str, Any]]:
        return await self.get("/fapi/v1/premiumIndex", weight=10)

    async def open_interest_hist(self, symbol: str, period: str = "5m", limit: int = 200) -> list[DerivativesSnapshot]:
        oi = await self.get("/futures/data/openInterestHist", {"symbol": symbol, "period": period, "limit": limit}, group="futures_data")
        top = await self.get("/futures/data/topLongShortPositionRatio", {"symbol": symbol, "period": period, "limit": limit}, group="futures_data")
        glob = await self.get("/futures/data/globalLongShortAccountRatio", {"symbol": symbol, "period": period, "limit": limit}, group="futures_data")
        top_m = {int(x["timestamp"]): float(x["longShortRatio"]) for x in top}
        glob_m = {int(x["timestamp"]): float(x["longShortRatio"]) for x in glob}
        out = []
        for x in oi:
            ts = int(x["timestamp"])
            out.append(DerivativesSnapshot(ts=ts, open_interest=float(x["sumOpenInterest"]), open_interest_value=float(x["sumOpenInterestValue"]),
                                           top_trader_ls_ratio=top_m.get(ts, float("nan")), global_ls_ratio=glob_m.get(ts, float("nan"))))
        return out


# ==================================================================================================
# qse.exchange.wsclient
# Minimal RFC 6455 WebSocket client on asyncio streams (standard library only).
# ==================================================================================================

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class ConnectionClosed(Exception):
    def __init__(self, code: int = 1006, reason: str = "") -> None:
        super().__init__(f"websocket closed ({code}) {reason}".strip())
        self.code = code
        self.reason = reason


class MiniWebSocket:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, max_size: int) -> None:
        self.reader = reader
        self.writer = writer
        self.max_size = max_size
        self._send_lock = asyncio.Lock()
        self.closed = False
        self._ping_task: asyncio.Task | None = None

    # ------------------------------------------------------------------ connect
    @classmethod
    async def open(cls, url: str, open_timeout: float = 15.0, max_size: int = 2**24, ping_interval: float | None = 30.0,
                   user_agent: str = "qse-signal-engine/1.0") -> "MiniWebSocket":
        u = urllib.parse.urlsplit(url)
        if u.scheme not in ("ws", "wss"):
            raise ValueError(f"unsupported websocket URL: {url}")
        secure = u.scheme == "wss"
        host = u.hostname or ""
        port = u.port or (443 if secure else 80)
        path = (u.path or "/") + (f"?{u.query}" if u.query else "")
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=ssl_context() if secure else None, server_hostname=host if secure else None,
                                    limit=2**20),
            open_timeout,
        )
        key = base64.b64encode(os.urandom(16)).decode()
        host_hdr = host if u.port is None else f"{host}:{port}"
        req = (f"GET {path} HTTP/1.1\r\nHost: {host_hdr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
               f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\nUser-Agent: {user_agent}\r\n\r\n")
        writer.write(req.encode())
        await writer.drain()
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), open_timeout)
        lines = head.decode("latin-1").split("\r\n")
        status = lines[0].split(" ", 2)
        if len(status) < 2 or status[1] != "101":
            writer.close()
            raise ConnectionError(f"websocket handshake failed: {lines[0]}")
        headers = {}
        for ln in lines[1:]:
            if ":" in ln:
                k, v = ln.split(":", 1)
                headers[k.strip().lower()] = v.strip()
        expect = base64.b64encode(hashlib.sha1((key + GUID).encode()).digest()).decode()
        if headers.get("sec-websocket-accept") != expect:
            writer.close()
            raise ConnectionError("websocket handshake: bad Sec-WebSocket-Accept")
        ws = cls(reader, writer, max_size)
        if ping_interval:
            ws._ping_task = asyncio.create_task(ws._keepalive(ping_interval))
        return ws

    # ------------------------------------------------------------------ frames
    async def _send_frame(self, opcode: int, payload: bytes) -> None:
        if self.closed and opcode != 0x8:
            raise ConnectionClosed(1006, "send on closed socket")
        n = len(payload)
        head = bytes([0x80 | opcode])
        if n < 126:
            head += bytes([0x80 | n])
        elif n < 65536:
            head += bytes([0x80 | 126]) + struct.pack("!H", n)
        else:
            head += bytes([0x80 | 127]) + struct.pack("!Q", n)
        mask = os.urandom(4)
        masked = _xor_mask(payload, mask)
        async with self._send_lock:
            self.writer.write(head + mask + masked)
            await self.writer.drain()

    async def _read_frame(self) -> tuple[bool, int, bytes]:
        try:
            b1, b2 = await self.reader.readexactly(2)
            fin = bool(b1 & 0x80)
            opcode = b1 & 0x0F
            masked = bool(b2 & 0x80)
            n = b2 & 0x7F
            if n == 126:
                (n,) = struct.unpack("!H", await self.reader.readexactly(2))
            elif n == 127:
                (n,) = struct.unpack("!Q", await self.reader.readexactly(8))
            if n > self.max_size:
                raise ConnectionClosed(1009, "message too big")
            mask = await self.reader.readexactly(4) if masked else b""
            data = await self.reader.readexactly(n) if n else b""
        except (asyncio.IncompleteReadError, ConnectionError) as e:
            self.closed = True
            raise ConnectionClosed(1006, repr(e)) from e
        if masked:
            data = _xor_mask(data, mask)
        return fin, opcode, data

    async def recv(self) -> str | bytes:
        parts: list[bytes] = []
        first_op = None
        while True:
            fin, op, data = await self._read_frame()
            if op == 0x9:  # ping -> pong
                await self._send_frame(0xA, data)
                continue
            if op == 0xA:  # pong
                continue
            if op == 0x8:  # close
                code = struct.unpack("!H", data[:2])[0] if len(data) >= 2 else 1005
                if not self.closed:
                    try:
                        await self._send_frame(0x8, data[:2])
                    except (ConnectionError, ConnectionClosed):
                        pass
                self.closed = True
                raise ConnectionClosed(code, data[2:].decode("utf-8", errors="replace"))
            if op in (0x1, 0x2):
                first_op = op
                parts = [data]
            elif op == 0x0:
                parts.append(data)
            if sum(len(p) for p in parts) > self.max_size:
                raise ConnectionClosed(1009, "message too big")
            if fin and first_op is not None:
                msg = b"".join(parts)
                return msg.decode("utf-8") if first_op == 0x1 else msg

    async def send(self, data: str | bytes) -> None:
        if isinstance(data, str):
            await self._send_frame(0x1, data.encode("utf-8"))
        else:
            await self._send_frame(0x2, data)

    async def close(self, code: int = 1000) -> None:
        if self._ping_task is not None:
            self._ping_task.cancel()
        if not self.closed:
            self.closed = True
            try:
                await asyncio.wait_for(self._send_frame(0x8, struct.pack("!H", code)), 2.0)
            except (ConnectionError, ConnectionClosed, asyncio.TimeoutError, OSError):
                pass
        try:
            self.writer.close()
        except OSError:
            pass

    async def _keepalive(self, interval: float) -> None:
        while not self.closed:
            await asyncio.sleep(interval)
            try:
                await self._send_frame(0x9, b"qse")
            except (ConnectionError, ConnectionClosed, OSError):
                return

    async def __aenter__(self) -> "MiniWebSocket":
        return self

    async def __aexit__(self, *exc) -> None:
        await self.close()


def _xor_mask(data: bytes, mask: bytes) -> bytes:
    n = len(data)
    if n == 0:
        return data
    m = (mask * (n // 4 + 1))[:n]
    return (int.from_bytes(data, "big") ^ int.from_bytes(m, "big")).to_bytes(n, "big")


class _Connect:
    """``async with ws_connect(...) as ws`` for the built-in client."""

    def __init__(self, url: str, **kw) -> None:
        self.url = url
        self.kw = kw
        self.ws: MiniWebSocket | None = None

    async def __aenter__(self) -> MiniWebSocket:
        self.ws = await MiniWebSocket.open(self.url, **self.kw)
        return self.ws

    async def __aexit__(self, *exc) -> None:
        if self.ws is not None:
            await self.ws.close()


def ws_connect(url: str, client: str = "auto", open_timeout: float = 15.0, ping_interval: float = 60.0,
               max_size: int = 2**24):
    """Open a WebSocket with the ``websockets`` package when available, else the built-in client."""
    if client in ("auto", "websockets"):
        try:
            import websockets

            return websockets.connect(url, open_timeout=open_timeout, ping_interval=ping_interval, ping_timeout=ping_interval,
                                      max_size=max_size, close_timeout=5)
        except ImportError:
            if client == "websockets":
                raise
    return _Connect(url, open_timeout=open_timeout, ping_interval=ping_interval, max_size=max_size)


# ==================================================================================================
# qse.exchange.ws
# WebSocket Manager — Binance USDT-M routed market streams.
# ==================================================================================================

try:
    import orjson

    def _loads(b):  # type: ignore[no-redef]
        return orjson.loads(b)
except ImportError:  # pragma: no cover
    def _loads(b):  # type: ignore[no-redef]
        return json.loads(b)


Handler = Callable[[str, dict], None]
ReconnectCb = Callable[[str, set[str]], Awaitable[None] | None]

PUBLIC_SUFFIXES = ("@depth", "@bookTicker", "!bookTicker")


def route_of(stream: str) -> str:
    return "public" if any(x in stream for x in PUBLIC_SUFFIXES) else "market"


@dataclass
class ConnStats:
    connected: bool = False
    connects: int = 0
    reconnects: int = 0
    messages: int = 0
    last_msg_mono: float = 0.0
    connected_since: float = 0.0
    last_error: str = ""
    subscribed: int = 0


@dataclass
class WSConnection:
    name: str
    route: str
    url_base: str
    streams: set[str] = field(default_factory=set)
    stats: ConnStats = field(default_factory=ConnStats)
    pending_sub: set[str] = field(default_factory=set)
    pending_unsub: set[str] = field(default_factory=set)
    task: asyncio.Task | None = None
    ws: object | None = None
    req_id: int = 0


class WSManager:
    def __init__(self, cfg: BinanceConfig, on_message: Handler) -> None:
        self.cfg = cfg
        self.on_message = on_message
        self.conns: list[WSConnection] = []
        self.reconnect_callbacks: list[ReconnectCb] = []
        self._stop = asyncio.Event()
        self._ctl_lock = asyncio.Lock()

    # ------------------------------------------------------------------ public API
    def stream_conn(self, stream: str) -> WSConnection | None:
        for c in self.conns:
            if stream in c.streams:
                return c
        return None

    async def subscribe(self, streams: list[str]) -> None:
        async with self._ctl_lock:
            by_route: dict[str, list[str]] = defaultdict(list)
            for s in streams:
                if self.stream_conn(s) is None:
                    by_route[route_of(s)].append(s)
            for route, ss in by_route.items():
                for s in ss:
                    conn = self._conn_with_room(route)
                    conn.streams.add(s)
                    conn.pending_sub.add(s)
                    conn.pending_unsub.discard(s)

    async def unsubscribe(self, streams: list[str]) -> None:
        async with self._ctl_lock:
            for s in streams:
                c = self.stream_conn(s)
                if c is not None:
                    c.streams.discard(s)
                    c.pending_unsub.add(s)
                    c.pending_sub.discard(s)

    def all_streams(self) -> set[str]:
        out: set[str] = set()
        for c in self.conns:
            out |= c.streams
        return out

    async def start(self) -> None:
        for c in self.conns:
            if c.task is None:
                c.task = asyncio.create_task(self._run(c), name=f"ws-{c.name}")

    async def stop(self) -> None:
        self._stop.set()
        for c in self.conns:
            if c.ws is not None:
                try:
                    await c.ws.close()  # type: ignore[attr-defined]
                except Exception as e:  # closing an already-broken socket during shutdown
                    log.debug("ws close during shutdown failed: %r", e)
        tasks = [c.task for c in self.conns if c.task is not None]
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def health(self) -> dict:
        now = time.monotonic()
        return {c.name: {"route": c.route, "connected": c.stats.connected, "streams": len(c.streams),
                         "msgs": c.stats.messages, "reconnects": c.stats.reconnects,
                         "last_msg_age_s": round(now - c.stats.last_msg_mono, 1) if c.stats.last_msg_mono else None,
                         "last_error": c.stats.last_error} for c in self.conns}

    # ------------------------------------------------------------------ internals
    def _conn_with_room(self, route: str) -> WSConnection:
        for c in self.conns:
            if c.route == route and len(c.streams) < self.cfg.ws_max_streams_per_conn:
                return c
        base = self.cfg.ws_public_url if route == "public" else self.cfg.ws_market_url
        c = WSConnection(name=f"{route}-{sum(1 for x in self.conns if x.route == route)}", route=route, url_base=base.rstrip("/"))
        self.conns.append(c)
        if not self._stop.is_set() and any(x.task is not None for x in self.conns):
            c.task = asyncio.create_task(self._run(c), name=f"ws-{c.name}")
        return c

    async def _run(self, c: WSConnection) -> None:
        backoff = 1.0
        while not self._stop.is_set():
            if not c.streams:
                await asyncio.sleep(1.0)
                continue
            initial = sorted(c.streams)[:50]  # keep the URL short; the rest is subscribed in-band
            url = f"{c.url_base}/stream?streams=" + "/".join(initial)
            try:
                async with ws_connect(url, self.cfg.ws_client, open_timeout=self.cfg.ws_open_timeout_s,
                                      ping_interval=self.cfg.ws_ping_interval_s, max_size=2**24) as ws:
                    c.ws = ws
                    first = c.stats.connects > 0
                    c.stats.connects += 1
                    if first:
                        c.stats.reconnects += 1
                    c.stats.connected = True
                    c.stats.connected_since = time.monotonic()
                    c.stats.last_msg_mono = time.monotonic()
                    c.pending_sub = set(c.streams) - set(initial)
                    c.pending_unsub.clear()
                    backoff = 1.0
                    log.info("ws connected", extra={"data": {"conn": c.name, "streams": len(c.streams), "reconnect": first}})
                    if first:
                        await self._fire_reconnect(c)
                    await self._session(c, ws)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # network errors, handshake failures, protocol errors
                c.stats.last_error = repr(e)[:200]
                if not self._stop.is_set():
                    log.warning("ws error on %s: %s", c.name, c.stats.last_error, extra={"data": {"conn": c.name}})
            finally:
                c.stats.connected = False
                c.ws = None
            if self._stop.is_set():
                break
            await asyncio.sleep(backoff * (0.5 + random.random()))
            backoff = min(self.cfg.ws_max_backoff_s, backoff * 2)

    async def _session(self, c: WSConnection, ws) -> None:
        ctl = asyncio.create_task(self._control_loop(c, ws))
        try:
            while not self._stop.is_set():
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=self.cfg.ws_stale_timeout_s)
                except asyncio.TimeoutError:
                    log.warning("ws stale: no data", extra={"data": {"conn": c.name, "timeout_s": self.cfg.ws_stale_timeout_s}})
                    return
                c.stats.messages += 1
                c.stats.last_msg_mono = time.monotonic()
                try:
                    msg = _loads(raw)
                except ValueError:
                    continue
                if "stream" in msg and "data" in msg:
                    try:
                        self.on_message(msg["stream"], msg["data"])
                    except Exception:
                        log.exception("ws handler failed for %s", msg.get("stream"))
                elif "result" in msg or "error" in msg:
                    if msg.get("error"):
                        log.warning("ws control error", extra={"data": {"conn": c.name, "msg": msg}})
                if time.monotonic() - c.stats.connected_since > self.cfg.ws_proactive_reconnect_s:
                    log.info("ws proactive reconnect (24h limit)", extra={"data": {"conn": c.name}})
                    return
        finally:
            ctl.cancel()
            await asyncio.gather(ctl, return_exceptions=True)

    async def _control_loop(self, c: WSConnection, ws) -> None:
        """Send SUBSCRIBE / UNSUBSCRIBE batches, spaced to stay under the incoming-message limit."""
        gap = 1.0 / max(0.5, self.cfg.ws_max_msgs_per_sec)
        while True:
            sent = False
            if c.pending_unsub:
                batch = sorted(c.pending_unsub)[:100]
                c.req_id += 1
                await ws.send(json.dumps({"method": "UNSUBSCRIBE", "params": batch, "id": c.req_id}))
                c.pending_unsub -= set(batch)
                sent = True
            elif c.pending_sub:
                batch = sorted(c.pending_sub)[:100]
                c.req_id += 1
                await ws.send(json.dumps({"method": "SUBSCRIBE", "params": batch, "id": c.req_id}))
                c.pending_sub -= set(batch)
                sent = True
            c.stats.subscribed = len(c.streams)
            await asyncio.sleep(gap if sent else 0.5)

    async def _fire_reconnect(self, c: WSConnection) -> None:
        for cb in self.reconnect_callbacks:
            try:
                r = cb(c.route, set(c.streams))
                if asyncio.iscoroutine(r):
                    await r
            except Exception:
                log.exception("reconnect callback failed")


# ==================================================================================================
# qse.data.market_data
# Market Data Engine (live).
# ==================================================================================================

BarCb = Callable[[str, Timeframe, Bar], Awaitable[None] | None]
TradeCb = Callable[[str, Trade], None]
TF_BY_VALUE = {tf.value: tf for tf in ANALYSIS_TFS}


class MarketDataEngine:
    def __init__(self, cfg: AppConfig, rest: BinanceRest) -> None:
        self.cfg = cfg
        self.rest = rest
        self.ws = WSManager(cfg.binance, self._on_ws)
        self.ws.reconnect_callbacks.append(self._on_reconnect)
        self.infos: dict[str, SymbolInfo] = {}
        self.symbols: dict[str, SymbolData] = {}
        self.books: dict[str, LocalOrderBook] = {}
        self.walls: dict[str, WallTracker] = {}
        self.tickers: dict[str, dict] = {}
        self.marks: dict[str, tuple[float, float, int]] = {}
        self.bar_callbacks: list[BarCb] = []
        self.trade_callbacks: list[TradeCb] = []
        self.degraded: dict[str, str] = {}
        self._tasks: list[asyncio.Task] = []
        self._resync_q: asyncio.Queue[tuple[str, str]] = asyncio.Queue()
        self._resync_pending: set[tuple[str, str]] = set()
        self._stop = asyncio.Event()
        self.started_mono = time.monotonic()
        b = cfg.binance
        # lite streams: best bid/ask from the local L2 book instead of a bookTicker stream, slower depth diffs
        self.lite = b.use_l2_book and (b.lite_streams == "on" or (b.lite_streams == "auto" and is_android()))
        self.depth_speed = "500ms" if self.lite else b.depth_stream_speed

    # ------------------------------------------------------------------ lifecycle
    async def start(self) -> None:
        self.infos = await self.rest.exchange_info()
        await self.rest.server_time()
        await self.ws.subscribe(["!ticker@arr", "!markPrice@arr@1s", "!forceOrder@arr"])
        await self.ws.start()
        self._tasks += [
            asyncio.create_task(self._resync_worker(), name="md-resync"),
            asyncio.create_task(self._wall_loop(), name="md-walls"),
            asyncio.create_task(self._derivatives_loop(), name="md-derivatives"),
            asyncio.create_task(self._exchange_info_loop(), name="md-exinfo"),
        ]

    async def stop(self) -> None:
        self._stop.set()
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await self.ws.stop()

    def streams_for(self, sym: str) -> list[str]:
        s = sym.lower()
        out = [f"{s}@kline_{tf.value}" for tf in ANALYSIS_TFS]
        if self.cfg.binance.use_agg_trades:
            out.append(f"{s}@aggTrade")
        if not self.lite:
            out.append(f"{s}@bookTicker")
        if self.cfg.binance.use_l2_book:
            out.append(f"{s}@depth@{self.depth_speed}")
        return out

    async def add_symbol(self, sym: str) -> bool:
        if sym in self.symbols:
            return True
        info = self.infos.get(sym)
        if info is None:
            log.warning("unknown symbol %s", sym)
            return False
        price_hint = self.tickers.get(sym, {}).get("last", 0.0)
        step = footprint_step(price_hint, self.cfg.analysis.footprint_step_bps, info.tick_size) if price_hint else info.tick_size
        sd = SymbolData.create(info, self.cfg.analysis, with_flow=self.cfg.binance.use_agg_trades, flow_step=step,
                               flow_floor_usd=self.cfg.analysis.large_trade_min_usd)
        self.symbols[sym] = sd
        if self.cfg.binance.use_l2_book:
            self.books[sym] = LocalOrderBook(sym)
            a = self.cfg.analysis
            self.walls[sym] = WallTracker(a.wall_multiple, a.wall_min_usd, a.wall_band_pct)
        # subscribe first so book events are buffered while we backfill / snapshot
        await self.ws.subscribe(self.streams_for(sym))
        try:
            await self._backfill_all(sym)
            await self._poll_derivatives(sym)
        except Exception as e:
            self.degraded[sym] = f"backfill failed: {e!r}"[:200]
            log.exception("backfill failed for %s", sym)
        if self.cfg.binance.use_l2_book:
            self._schedule(sym, "book")
        return True

    async def remove_symbol(self, sym: str) -> None:
        if sym not in self.symbols:
            return
        await self.ws.unsubscribe(self.streams_for(sym))
        self.symbols.pop(sym, None)
        self.books.pop(sym, None)
        self.walls.pop(sym, None)
        self.degraded.pop(sym, None)

    # ------------------------------------------------------------------ backfill / resync
    async def _backfill_all(self, sym: str) -> None:
        sd = self.symbols[sym]
        for tf in ANALYSIS_TFS:
            await self._backfill_tf(sd, tf, full=True)

    async def _backfill_tf(self, sd: SymbolData, tf: Timeframe, full: bool = False) -> None:
        limit = self.cfg.binance.backfill_limits.get(tf.value, 500)
        series = sd.series[tf]
        if full or len(series) == 0:
            bars = await self.rest.klines(sd.symbol, tf.value, limit=min(1500, limit))
            series.reset()
            for b in bars:
                if b.closed:
                    sd.add_bar(tf, b)
        else:
            start = series.last_open_time + tf.ms
            bars = await self.rest.klines(sd.symbol, tf.value, limit=1000, start_ms=start)
            for b in bars:
                if not b.closed:
                    continue
                r = sd.add_bar(tf, b)
                if r == AppendResult.GAP:  # REST itself returned a hole: rebuild from scratch
                    await self._backfill_tf(sd, tf, full=True)
                    return
        sd.needs_resync.discard(tf)

    def _schedule(self, sym: str, kind: str) -> None:
        key = (sym, kind)
        if key not in self._resync_pending:
            self._resync_pending.add(key)
            self._resync_q.put_nowait(key)

    async def _resync_worker(self) -> None:
        while not self._stop.is_set():
            sym, kind = await self._resync_q.get()
            self._resync_pending.discard((sym, kind))
            sd = self.symbols.get(sym)
            if sd is None:
                continue
            try:
                if kind == "book":
                    book = self.books.get(sym)
                    if book is None:
                        continue
                    book.reset()
                    await asyncio.sleep(0.5)  # let a few events buffer
                    snap = await self.rest.depth(sym, self.cfg.binance.depth_snapshot_limit)
                    ok = book.load_snapshot(snap)
                    book.resyncs += 1
                    if not ok:
                        await asyncio.sleep(1.0)
                        self._schedule(sym, "book")
                elif kind.startswith("bars:"):
                    tf = TF_BY_VALUE[kind[5:]]
                    await self._backfill_tf(sd, tf)
                self.degraded.pop(sym, None)
            except Exception as e:
                self.degraded[sym] = f"resync {kind} failed: {e!r}"[:200]
                log.warning("resync failed", extra={"data": {"symbol": sym, "kind": kind, "error": repr(e)[:200]}})
                await asyncio.sleep(5.0)
                self._schedule(sym, kind)

    async def _on_reconnect(self, route: str, streams: set[str]) -> None:
        syms = {s.split("@")[0].upper() for s in streams if "@" in s and not s.startswith("!")}
        for sym in syms:
            sd = self.symbols.get(sym)
            if sd is None:
                continue
            if route == "public":
                self._schedule(sym, "book")
            else:
                if sd.flow is not None:
                    sd.flow.mark_gap()
                for tf in ANALYSIS_TFS:
                    self._schedule(sym, f"bars:{tf.value}")

    # ------------------------------------------------------------------ dispatch
    def _on_ws(self, stream: str, data) -> None:
        if isinstance(data, list):
            if stream.startswith("!ticker"):
                for d in data:
                    t = parse_ticker_24h(d)
                    self.tickers[t["symbol"]] = t
            elif stream.startswith("!markPrice"):
                for d in data:
                    sym, mp, fr, nft = parse_mark_price(d)
                    self.marks[sym] = (mp, fr, nft)
                    sd = self.symbols.get(sym)
                    if sd is not None:
                        sd.mark_price, sd.funding_rate, sd.next_funding_ts = mp, fr, nft
            return
        e = data.get("e")
        if e == "kline":
            sym, interval, bar = parse_kline(data)
            sd = self.symbols.get(sym)
            tf = TF_BY_VALUE.get(interval)
            if sd is None or tf is None:
                return
            sd.last_event_ms = int(data.get("E", 0))
            if not bar.closed:
                sd.series[tf].forming = bar
                return
            r = sd.add_bar(tf, bar)
            if r == AppendResult.GAP:
                self._schedule(sym, f"bars:{tf.value}")
                return
            if r != AppendResult.OK:
                return
            if tf is Timeframe.M1 and sd.flow is not None:
                sd.flow.flush_until(bar.close_time + 1)
            for cb in self.bar_callbacks:
                res = cb(sym, tf, bar)
                if asyncio.iscoroutine(res):
                    asyncio.ensure_future(res)
        elif e == "aggTrade":
            sym, tr = parse_agg_trade(data)
            sd = self.symbols.get(sym)
            if sd is None:
                return
            if sd.flow is not None:
                sd.flow.on_trade(tr)
            sd.last_price = tr.price
            sd.last_price_ts = tr.ts
            for cb in self.trade_callbacks:
                cb(sym, tr)
        elif e == "bookTicker" or ("b" in data and "a" in data and "B" in data and "u" in data and e is None):
            sym, bt = parse_book_ticker(data)
            sd = self.symbols.get(sym)
            if sd is not None:
                sd.book_ticker = bt
        elif e == "depthUpdate":
            sym = data["s"]
            book = self.books.get(sym)
            if book is not None and not book.on_event(data):
                self._schedule(sym, "book")
        elif e == "forceOrder":
            sym, liq = parse_force_order(data)
            sd = self.symbols.get(sym)
            if sd is not None:
                sd.liquidations.append(liq)

    # ------------------------------------------------------------------ periodic jobs
    async def _wall_loop(self) -> None:
        interval = self.cfg.analysis.wall_scan_interval_s
        n = 0
        while not self._stop.is_set():
            await asyncio.sleep(interval)
            n += 1
            now = int(time.time() * 1000)
            for sym, book in list(self.books.items()):
                sd = self.symbols.get(sym)
                wt = self.walls.get(sym)
                if sd is None or wt is None:
                    continue
                try:
                    if self.lite and book.synced and book.bids and book.asks:
                        sd.book_ticker = book.ticker(now)
                    hi, lo = sd.flow.take_poll_range() if sd.flow is not None else (float("-inf"), float("inf"))
                    wt.update(book, now, hi, lo)
                    spread = sd.book_ticker.spread_bps if sd.book_ticker else float("nan")
                    sd.book = wt.features(book, now, spread)
                    if n % 30 == 0:
                        book.prune()
                except Exception:
                    log.exception("wall tracking failed for %s", sym)

    async def _poll_derivatives(self, sym: str) -> None:
        sd = self.symbols.get(sym)
        if sd is None:
            return
        snaps = await self.rest.open_interest_hist(sym, "5m", 60 if sd.derivatives else 300)
        have = {d.ts for d in sd.derivatives}
        for s in snaps:
            if s.ts not in have:
                sd.derivatives.append(s)
        if sd.derivatives:
            ordered = sorted(sd.derivatives, key=lambda x: x.ts)
            sd.derivatives.clear()
            sd.derivatives.extend(ordered)

    async def _derivatives_loop(self) -> None:
        while not self._stop.is_set():
            await asyncio.sleep(self.cfg.binance.derivatives_poll_s)
            for sym in list(self.symbols):
                try:
                    await self._poll_derivatives(sym)
                except Exception as e:
                    log.warning("OI poll failed", extra={"data": {"symbol": sym, "error": repr(e)[:150]}})

    async def _exchange_info_loop(self) -> None:
        """Refresh symbol status hourly (delistings, maintenance -> status != TRADING)."""
        while not self._stop.is_set():
            await asyncio.sleep(3600)
            try:
                infos = await self.rest.exchange_info()
                self.infos.update(infos)
                for sym, sd in self.symbols.items():
                    if sym in infos:
                        sd.info.status = infos[sym].status
            except Exception as e:
                log.warning("exchangeInfo refresh failed", extra={"data": {"error": repr(e)[:150]}})

    # ------------------------------------------------------------------ integrity
    def data_issues(self, sym: str, now_ms: int) -> list[str]:
        sd = self.symbols.get(sym)
        if sd is None:
            return ["not tracked"]
        out = []
        if sym in self.degraded:
            out.append(self.degraded[sym])
        if sd.needs_resync:
            out.append("bars resync pending: " + ",".join(tf.value for tf in sd.needs_resync))
        last1 = sd.series[Timeframe.M1].last_open_time
        if last1 > 0 and now_ms - (last1 + 60_000) > self.cfg.market_risk.stale_data_s * 1000:
            out.append(f"1m klines stale ({(now_ms - last1) / 1000:.0f}s)")
        return out


# ==================================================================================================
# qse.monitoring.health
# Health Monitoring: component status, data freshness, event-loop lag, degraded mode, /health endpoint.
# ==================================================================================================

def _max_rss_mb() -> float | None:
    try:
        import resource  # Unix only
    except ImportError:  # Windows
        return None
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)


class HealthMonitor:
    def __init__(self, cfg: HealthConfig) -> None:
        self.cfg = cfg
        self.providers: dict[str, Callable[[], dict[str, Any]]] = {}
        self.loop_lag_s = 0.0
        self.degraded = False
        self.degraded_reason = ""
        self.started = time.time()
        self._tasks: list[asyncio.Task] = []
        self._server: asyncio.AbstractServer | None = None
        self.on_degraded_change: list[Callable[[bool, str], None]] = []
        self.checks: list[Callable[[], tuple[bool, str]]] = []

    def register(self, name: str, fn: Callable[[], dict[str, Any]]) -> None:
        self.providers[name] = fn

    def add_check(self, fn: Callable[[], tuple[bool, str]]) -> None:
        """A check returns (healthy, reason). Any unhealthy check puts the engine in degraded mode."""
        self.checks.append(fn)

    def snapshot(self) -> dict[str, Any]:
        out: dict[str, Any] = {"uptime_s": round(time.time() - self.started), "loop_lag_s": round(self.loop_lag_s, 3),
                               "degraded": self.degraded, "degraded_reason": self.degraded_reason,
                               "max_rss_mb": _max_rss_mb()}
        for k, fn in self.providers.items():
            try:
                out[k] = fn()
            except Exception as e:
                out[k] = {"error": repr(e)[:200]}
        return out

    def evaluate(self) -> None:
        bad = []
        if self.loop_lag_s > self.cfg.max_event_loop_lag_s:
            bad.append(f"event loop lag {self.loop_lag_s:.2f}s")
        for chk in self.checks:
            try:
                ok, why = chk()
            except Exception as e:
                ok, why = False, f"check failed: {e!r}"
            if not ok:
                bad.append(why)
        now_bad = bool(bad)
        reason = "; ".join(bad)
        if now_bad != self.degraded:
            log.warning("health state change", extra={"data": {"degraded": now_bad, "reason": reason}})
            for cb in self.on_degraded_change:
                try:
                    cb(now_bad, reason)
                except Exception:
                    log.exception("degraded callback failed")
        self.degraded, self.degraded_reason = now_bad, reason

    async def _lag_loop(self) -> None:
        while True:
            t0 = time.monotonic()
            await asyncio.sleep(1.0)
            self.loop_lag_s = max(0.0, time.monotonic() - t0 - 1.0)

    async def _log_loop(self) -> None:
        while True:
            await asyncio.sleep(self.cfg.log_interval_s)
            self.evaluate()
            log.info("health", extra={"data": self.snapshot()})

    async def start(self) -> None:
        self._tasks = [asyncio.create_task(self._lag_loop(), name="health-lag"), asyncio.create_task(self._log_loop(), name="health-log")]
        if self.cfg.http_enabled:
            try:
                self._server = await asyncio.start_server(self._handle_http, self.cfg.host, self.cfg.port)
                log.info("health endpoint", extra={"data": {"url": f"http://{self.cfg.host}:{self.cfg.port}/health"}})
            except OSError as e:
                log.warning("health endpoint not started", extra={"data": {"error": repr(e)}})

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _handle_http(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Minimal HTTP/1.1 handler: GET /health -> JSON (503 when degraded)."""
        try:
            line = await asyncio.wait_for(reader.readline(), 5.0)
            while True:  # drain request headers
                h = await asyncio.wait_for(reader.readline(), 5.0)
                if h in (b"\r\n", b"\n", b""):
                    break
            parts = line.decode("latin-1").split()
            if len(parts) >= 2 and parts[0] == "GET" and parts[1].split("?")[0] in ("/health", "/"):
                body = json.dumps(self.snapshot(), default=str).encode()
                status = "503 Service Unavailable" if self.degraded else "200 OK"
            else:
                body, status = b'{"error": "not found"}', "404 Not Found"
            writer.write(f"HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n"
                         f"Connection: close\r\n\r\n".encode() + body)
            await writer.drain()
        except (asyncio.TimeoutError, ConnectionError, OSError):
            pass  # client went away; nothing to answer
        finally:
            writer.close()


# ==================================================================================================
# qse.notify.strategy_record
# Measured record of every 5m strategy, each tested alone on Binance archive data.
# ==================================================================================================

STUDY_PERIOD = '2026-08-01 .. 2026-11-25'
STRATEGY_RECORD: dict[str, dict[str, Any]] = {'breakout_retest': {'n': 1256,
                     'win': 0.4522,
                     'avg_r': -0.0934,
                     'ci': [-0.1396, -0.0478],
                     'halves': [-0.1114, -0.0777],
                     'proven': False,
                     'fails': ['mean -0.093R <= 0',
                               'CI lower bound <= -0.05R',
                               'first half -0.111R',
                               'second half -0.078R',
                               'tradable-threshold subset -0.158R']},
 'compression_breakout': {'n': 1126,
                          'win': 0.4716,
                          'avg_r': -0.0889,
                          'ci': [-0.1444, -0.0307],
                          'halves': [-0.112, -0.0685],
                          'proven': False,
                          'fails': ['mean -0.089R <= 0',
                                    'CI lower bound <= -0.05R',
                                    'first half -0.112R',
                                    'second half -0.068R',
                                    'tradable-threshold subset -0.179R']},
 'demand_supply_reaction': {'n': 3364,
                            'win': 0.4382,
                            'avg_r': -0.1224,
                            'ci': [-0.1537, -0.0923],
                            'halves': [-0.1376, -0.1106],
                            'proven': False,
                            'fails': ['mean -0.122R <= 0',
                                      'CI lower bound <= -0.05R',
                                      'first half -0.138R',
                                      'second half -0.111R',
                                      'tradable-threshold subset -0.107R']},
 'flag_continuation': {'n': 624,
                       'win': 0.4728,
                       'avg_r': -0.0471,
                       'ci': [-0.1337, 0.0443],
                       'halves': [-0.0268, -0.0698],
                       'proven': False,
                       'fails': ['mean -0.047R <= 0',
                                 'CI lower bound <= -0.05R',
                                 'first half -0.027R',
                                 'second half -0.070R',
                                 'tradable-threshold subset -0.080R']},
 'fvg_continuation': {'n': 2304,
                      'win': 0.4154,
                      'avg_r': -0.1255,
                      'ci': [-0.1658, -0.0873],
                      'halves': [-0.1737, -0.0849],
                      'proven': False,
                      'fails': ['mean -0.125R <= 0',
                                'CI lower bound <= -0.05R',
                                'first half -0.174R',
                                'second half -0.085R',
                                'tradable-threshold subset -0.148R']},
 'harmonic_abcd': {'n': 41,
                   'win': 0.3902,
                   'avg_r': -0.1313,
                   'ci': [-0.3538, 0.0845],
                   'halves': [0.0927, -0.1943],
                   'proven': False,
                   'fails': ['only 41 filled trades (< 100)',
                             'mean -0.131R <= 0',
                             'CI lower bound <= -0.05R',
                             'second half -0.194R']},
 'harmonic_bat': {'n': 5,
                  'win': 0.6,
                  'avg_r': 0.3102,
                  'ci': None,
                  'halves': [1.1979, 0.0883],
                  'proven': False,
                  'fails': ['only 5 filled trades (< 100)', 'no CI']},
 'harmonic_butterfly_crab': {'n': 3,
                             'win': 0.3333,
                             'avg_r': -0.0321,
                             'ci': None,
                             'halves': [-1.0, 0.4519],
                             'proven': False,
                             'fails': ['only 3 filled trades (< 100)',
                                       'mean -0.032R <= 0',
                                       'no CI',
                                       'first half -1.000R']},
 'harmonic_gartley': {'n': 7,
                      'win': 0.5714,
                      'avg_r': -0.0809,
                      'ci': None,
                      'halves': [0.1855, -0.2808],
                      'proven': False,
                      'fails': ['only 7 filled trades (< 100)',
                                'mean -0.081R <= 0',
                                'no CI',
                                'second half -0.281R']},
 'hikkake': {'n': 1185,
             'win': 0.4549,
             'avg_r': -0.133,
             'ci': [-0.1889, -0.0753],
             'halves': [-0.1786, -0.0929],
             'proven': False,
             'fails': ['mean -0.133R <= 0',
                       'CI lower bound <= -0.05R',
                       'first half -0.179R',
                       'second half -0.093R']},
 'liquidity_sweep_reclaim': {'n': 2176,
                             'win': 0.4481,
                             'avg_r': -0.1202,
                             'ci': [-0.1559, -0.0851],
                             'halves': [-0.1421, -0.1022],
                             'proven': False,
                             'fails': ['mean -0.120R <= 0',
                                       'CI lower bound <= -0.05R',
                                       'first half -0.142R',
                                       'second half -0.102R']},
 'orderflow_absorption': {'n': 269,
                          'win': 0.4349,
                          'avg_r': -0.164,
                          'ci': [-0.2516, -0.0739],
                          'halves': [-0.1445, -0.1815],
                          'proven': False,
                          'fails': ['mean -0.164R <= 0',
                                    'CI lower bound <= -0.05R',
                                    'first half -0.144R',
                                    'second half -0.181R']},
 'pattern_breakout': {'n': 1843,
                      'win': 0.4466,
                      'avg_r': -0.1158,
                      'ci': [-0.1532, -0.0776],
                      'halves': [-0.1264, -0.1078],
                      'proven': False,
                      'fails': ['mean -0.116R <= 0',
                                'CI lower bound <= -0.05R',
                                'first half -0.126R',
                                'second half -0.108R']},
 'range_reversal': {'n': 1030,
                    'win': 0.4796,
                    'avg_r': -0.1202,
                    'ci': [-0.1706, -0.0724],
                    'halves': [-0.1221, -0.1187],
                    'proven': False,
                    'fails': ['mean -0.120R <= 0',
                              'CI lower bound <= -0.05R',
                              'first half -0.122R',
                              'second half -0.119R',
                              'tradable-threshold subset -0.266R']},
 'structure_shift_retrace': {'n': 1424,
                             'win': 0.4705,
                             'avg_r': -0.0641,
                             'ci': [-0.1131, -0.013],
                             'halves': [-0.0968, -0.034],
                             'proven': False,
                             'fails': ['mean -0.064R <= 0',
                                       'CI lower bound <= -0.05R',
                                       'first half -0.097R',
                                       'second half -0.034R',
                                       'tradable-threshold subset -0.102R']},
 'trend_pullback': {'n': 2329,
                    'win': 0.4461,
                    'avg_r': -0.0947,
                    'ci': [-0.1332, -0.056],
                    'halves': [-0.1135, -0.0763],
                    'proven': False,
                    'fails': ['mean -0.095R <= 0',
                              'CI lower bound <= -0.05R',
                              'first half -0.114R',
                              'second half -0.076R',
                              'tradable-threshold subset -0.163R']},
 'vwap_reclaim': {'n': 869,
                  'win': 0.4603,
                  'avg_r': -0.0982,
                  'ci': [-0.1691, -0.0289],
                  'halves': [-0.1474, -0.0542],
                  'proven': False,
                  'fails': ['mean -0.098R <= 0',
                            'CI lower bound <= -0.05R',
                            'first half -0.147R',
                            'second half -0.054R']}}


def strategy_record(strategy: str) -> dict[str, Any] | None:
    return STRATEGY_RECORD.get(strategy)


def is_proven(strategy: str) -> bool:
    rec = STRATEGY_RECORD.get(strategy)
    return bool(rec and rec.get("proven"))


def observation_reasons(plan: Any) -> list[str]:
    """Why a 5m plan is only an observation and not a trade candidate; an empty list means it is a candidate.
    One rule for the Telegram banners and for the decision to send: an unproven strategy, or a calibrated
    expected value below zero."""
    out: list[str] = []
    rec = STRATEGY_RECORD.get(plan.setup.strategy)
    if not (rec and rec.get("proven")):
        out.append(f"unproven strategy (backtest avg {rec['avg_r']:+.2f}R per trade)" if rec
                   else "unproven strategy (no backtest record yet)")
    r = plan.risk
    if r.calibration_n > 0 and r.expected_value_r < 0:
        out.append(f"negative expected value ({r.expected_value_r:+.2f}R)")
    return out


def record_line(strategy: str) -> str:
    rec = STRATEGY_RECORD.get(strategy)
    if not rec:
        return "Backtest record: none yet for this strategy — unproven"
    ci = rec.get("ci") or [None, None]
    ci_txt = f" [{ci[0]:+.2f}, {ci[1]:+.2f}]" if ci[0] is not None else ""
    verdict = "PROVEN" if rec.get("proven") else "NOT PROVEN"
    if rec["n"] < 100:
        verdict += " (sample too small to judge)"
    return (f"Backtest record ({STUDY_PERIOD}, tested alone, fees incl.): {rec['n']} trades · win {rec['win'] * 100:.0f}% · "
            f"avg {rec['avg_r']:+.2f}R{ci_txt} → {verdict}")


# ==================================================================================================
# qse.notify.telegram
# Telegram Manager — async delivery with rate limiting, retries and message editing.
# ==================================================================================================

@dataclass
class OutMsg:
    method: str
    payload: dict[str, Any]
    future: asyncio.Future | None = None
    attempts: int = 0
    created: float = field(default_factory=time.monotonic)


class TelegramManager:
    def __init__(self, cfg: TelegramConfig) -> None:
        self.cfg = cfg
        self.q: asyncio.Queue[OutMsg] = asyncio.Queue()
        self._http_client: HttpClient | None = None
        self._task: asyncio.Task | None = None
        self._last_sent: dict[str, float] = {}
        self._pause_until = 0.0
        self.stats = {"sent": 0, "edited": 0, "failed": 0, "dropped": 0, "queue": 0}
        self._dry_id = 0

    @property
    def enabled(self) -> bool:
        return self.cfg.enabled and (self.cfg.dry_run or bool(self.cfg.bot_token and self.cfg.chat_id))

    async def start(self) -> None:
        if self.enabled and self._task is None:
            self._task = asyncio.create_task(self._worker(), name="telegram")

    async def stop(self, drain_s: float = 5.0) -> None:
        t0 = time.monotonic()
        while not self.q.empty() and time.monotonic() - t0 < drain_s:
            await asyncio.sleep(0.1)
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        if self._http_client is not None:
            await self._http_client.close()

    # ------------------------------------------------------------------ public API
    def send(self, text: str, chat_id: str | None = None, reply_to: int | None = None) -> asyncio.Future:
        payload: dict[str, Any] = {"chat_id": chat_id or self.cfg.chat_id, "text": text, "parse_mode": "HTML",
                                   "disable_web_page_preview": True}
        if reply_to:
            payload["reply_to_message_id"] = reply_to
            payload["allow_sending_without_reply"] = True
        return self._enqueue("sendMessage", payload)

    def edit(self, message_id: int, text: str, chat_id: str | None = None) -> asyncio.Future:
        payload = {"chat_id": chat_id or self.cfg.chat_id, "message_id": message_id, "text": text, "parse_mode": "HTML",
                   "disable_web_page_preview": True}
        return self._enqueue("editMessageText", payload)

    def admin(self, text: str) -> None:
        if self.cfg.admin_chat_id:
            self.send(text, chat_id=self.cfg.admin_chat_id)

    def _enqueue(self, method: str, payload: dict[str, Any]) -> asyncio.Future:
        fut: asyncio.Future = asyncio.get_event_loop().create_future()
        if not self.enabled:
            fut.set_result(None)
            return fut
        self.q.put_nowait(OutMsg(method, payload, fut))
        self.stats["queue"] = self.q.qsize()
        return fut

    # ------------------------------------------------------------------ worker
    def _http(self) -> HttpClient:
        if self._http_client is None:
            self._http_client = HttpClient(self.cfg.timeout_s, max_workers=2)
        return self._http_client

    async def _worker(self) -> None:
        while True:
            m = await self.q.get()
            self.stats["queue"] = self.q.qsize()
            chat = str(m.payload.get("chat_id"))
            wait = max(self._pause_until - time.monotonic(), self._last_sent.get(chat, 0.0) + self.cfg.min_interval_s - time.monotonic())
            if wait > 0:
                await asyncio.sleep(wait)
            try:
                res = await self._call(m)
                self._last_sent[chat] = time.monotonic()
                if m.future is not None and not m.future.done():
                    m.future.set_result(res)
            except _Retry as r:
                m.attempts += 1
                if m.attempts >= self.cfg.max_attempts:
                    self.stats["dropped"] += 1
                    log.error("telegram message dropped", extra={"data": {"method": m.method, "error": r.reason}})
                    if m.future is not None and not m.future.done():
                        m.future.set_result(None)
                else:
                    delay = r.after if r.after else min(60.0, 2 ** m.attempts) * (0.5 + random.random())
                    asyncio.get_event_loop().call_later(delay, self.q.put_nowait, m)

    async def _call(self, m: OutMsg) -> Any:
        if self.cfg.dry_run:
            self._dry_id += 1
            log.info("telegram dry-run", extra={"data": {"method": m.method, "text": m.payload.get("text", "")[:4000]}})
            return self._dry_id if m.method == "sendMessage" else True
        url = f"{self.cfg.api_base}/bot{self.cfg.bot_token}/{m.method}"
        try:
            resp = await self._http().request("POST", url, json_body=m.payload)
            data = resp.json() or {}
        except (HttpError, asyncio.TimeoutError, ValueError) as e:
            self.stats["failed"] += 1
            raise _Retry(repr(e)[:150])
        if data.get("ok"):
            if m.method == "sendMessage":
                self.stats["sent"] += 1
                return int(data["result"]["message_id"])
            self.stats["edited"] += 1
            return True
        code = data.get("error_code")
        desc = str(data.get("description", ""))
        if code == 429:
            after = float((data.get("parameters") or {}).get("retry_after", 5))
            self._pause_until = time.monotonic() + after
            raise _Retry("429", after)
        if m.method == "editMessageText" and "message is not modified" in desc:
            return True
        if code and 400 <= int(code) < 500:
            # permanent error (bad chat id, message to edit not found...): do not retry forever
            self.stats["failed"] += 1
            log.error("telegram rejected request", extra={"data": {"method": m.method, "code": code, "description": desc[:200]}})
            if m.method == "editMessageText" and "message to edit not found" in desc:
                return False
            return None
        self.stats["failed"] += 1
        raise _Retry(f"{code}: {desc[:120]}")


class _Retry(Exception):
    def __init__(self, reason: str, after: float = 0.0) -> None:
        super().__init__(reason)
        self.reason = reason
        self.after = after


# ==================================================================================================
# qse.scanner.universe
# Dynamic TOP-N universe scanner.
# ==================================================================================================

@dataclass
class ScanRow:
    symbol: str
    score: float = 0.0
    components: dict[str, float] = field(default_factory=dict)
    excluded: str = ""
    quote_volume: float = 0.0
    spread_bps: float = float("nan")
    atr_pct: float = float("nan")
    rvol: float = float("nan")
    roc_1h: float = float("nan")
    change_pct: float = 0.0  # signed 24h change
    mover: bool = False  # candidate for the "movers" group
    mover_excluded: str = ""
    depth_usd: float = float("nan")


def book_quality(bt: dict | None, depth: dict, band_pct: float) -> tuple[float, float]:
    """(spread in bps, min(bid, ask) notional within +-band_pct of mid).

    * Spread: the smaller of two independent snapshots (bulk bookTicker and the depth snapshot), so a
      momentary widening in one sample does not exclude an otherwise liquid market.
    * Depth: notional inside a *price band* rather than "top N levels" — with a tiny tick size
      (e.g. 1000PEPE) N levels cover only a sliver of the price and would understate liquidity.
      If the snapshot does not reach the band edge the value is a lower bound.
    """
    bids = [(float(p), float(q)) for p, q in depth.get("bids", [])]
    asks = [(float(p), float(q)) for p, q in depth.get("asks", [])]
    spreads = []
    if bids and asks:
        b, a = bids[0][0], asks[0][0]
        if a > b > 0:
            spreads.append((a - b) / ((a + b) / 2) * 1e4)
    if bt:
        b, a = float(bt["bidPrice"]), float(bt["askPrice"])
        if a > b > 0:
            spreads.append((a - b) / ((a + b) / 2) * 1e4)
    spread = min(spreads) if spreads else float("nan")
    if not (bids and asks):
        return spread, 0.0
    mid = (bids[0][0] + asks[0][0]) / 2
    lo, hi = mid * (1 - band_pct / 100), mid * (1 + band_pct / 100)
    bd = sum(p * q for p, q in bids if p >= lo)
    ad = sum(p * q for p, q in asks if p <= hi)
    return spread, min(bd, ad)


class Scanner:
    def __init__(self, cfg: AppConfig, rest: BinanceRest) -> None:
        self.cfg = cfg
        self.rest = rest
        self.current: dict[str, float] = {}  # symbol -> time added (monotonic)
        self.last_rows: list[ScanRow] = []
        self.last_scan_ts = 0.0
        self.movers: dict[str, float] = {}  # symbol -> 24h change of the current movers group

    def eligible(self, info: SymbolInfo | None, ticker: dict | None, now_ms: int, min_qv: float | None = None) -> str:
        sc = self.cfg.scanner
        if info is None:
            return "no exchange info"
        if info.status != "TRADING":
            return f"status {info.status}"
        if info.contract_type != "PERPETUAL" or info.quote_asset != "USDT":
            return "not a USDT perpetual"
        if info.symbol in sc.exclude_symbols:
            return "excluded by config"
        if info.underlying_type in sc.exclude_underlying_types:
            return f"underlying {info.underlying_type} excluded"
        if info.onboard_date and now_ms - info.onboard_date < sc.min_listing_age_days * 86_400_000:
            return "listed too recently (insufficient history)"
        if ticker is None:
            return "no ticker"
        if ticker["quote_volume"] < (sc.min_quote_volume_24h if min_qv is None else min_qv):
            return "24h quote volume below minimum"
        return ""

    def stage1(self, infos: dict[str, SymbolInfo], tickers: dict[str, dict], now_ms: int) -> list[ScanRow]:
        rows = []
        sc = self.cfg.scanner
        floor = min(sc.min_quote_volume_24h, sc.movers_min_quote_volume) if sc.movers_n > 0 else sc.min_quote_volume_24h
        for sym, info in infos.items():
            t = tickers.get(sym)
            why = self.eligible(info, t, now_ms, floor)
            if why:
                continue
            assert t is not None
            rng = (t["high"] - t["low"]) / t["last"] * 100 if t["last"] > 0 else 0.0
            chg = t.get("change_pct", 0.0)
            chg = chg if isinstance(chg, (int, float)) and math.isfinite(chg) else 0.0
            rows.append(ScanRow(sym, quote_volume=t["quote_volume"], change_pct=chg, components={"range24": rng, "chg": abs(chg)}))
        if not rows:
            return []
        liq = cross_rank([math.log(r.quote_volume) for r in rows])
        mv = cross_rank([r.components["range24"] + r.components["chg"] for r in rows])
        for r, a, b in zip(rows, liq, mv):
            r.score = 0.6 * a + 0.4 * b
        rows.sort(key=lambda r: -r.score)
        return rows

    async def stage2(self, rows: list[ScanRow]) -> list[ScanRow]:
        sc = self.cfg.scanner
        try:
            bts = {b["symbol"]: b for b in await self.rest.book_tickers()}
        except Exception as e:
            log.warning("bookTicker fetch failed", extra={"data": {"error": repr(e)[:150]}})
            bts = {}
        sem = asyncio.Semaphore(8)

        async def one(r: ScanRow) -> None:
            async with sem:
                try:
                    kl = await self.rest.klines(r.symbol, "15m", limit=99)
                    dp = await self.rest.depth(r.symbol, 100)
                except Exception as e:
                    r.excluded = r.mover_excluded = f"stage2 data error: {e!r}"[:120]
                    return
            closed = [k for k in kl if k.closed]
            if len(closed) < 60:
                r.excluded = r.mover_excluded = "insufficient 15m history"
                return
            h = np.array([k.high for k in closed])
            l = np.array([k.low for k in closed])
            c = np.array([k.close for k in closed])
            v = np.array([k.quote_volume for k in closed])
            prev_c = np.concatenate([[c[0]], c[:-1]])
            tr = np.maximum(h - l, np.maximum(abs(h - prev_c), abs(l - prev_c)))
            atr14 = tr[-14:].mean()
            r.atr_pct = float(atr14 / c[-1] * 100)
            sums = np.convolve(v, np.ones(4), "valid")
            r.rvol = float(sums[-1] / max(sums[:-4].mean(), 1e-9))
            r.roc_1h = float((c[-1] / c[-5] - 1) * 100)
            roc4 = float((c[-1] / c[-17] - 1) * 100)
            vz = float((v[-1] - v[:-1].mean()) / max(v[:-1].std(), 1e-9))
            exp_ = float(tr[-4:].mean() / max(tr[-48:].mean(), 1e-12))
            bbw = []
            for i in range(20, len(c) + 1):
                w = c[i - 20 : i]
                bbw.append(4 * w.std() / w.mean())
            bbw = np.array(bbw)
            bbw_pct = float((bbw < bbw[-1]).mean() * 100)
            vol_trend = float(np.polyfit(np.arange(12), v[-12:], 1)[0] * 12 / max(v[-12:].mean(), 1e-9))
            prep = clamp((40 - bbw_pct) / 40, 0, 1) * clamp(vol_trend, 0, 1.5) / 1.5
            r.spread_bps, r.depth_usd = book_quality(bts.get(r.symbol), dp, sc.depth_band_pct)
            r.components.update(rvol=r.rvol, atr_pct=r.atr_pct, mom=abs(r.roc_1h) + 0.5 * abs(roc4), anomaly=vz, expansion=exp_, prep=prep)
            if r.mover:
                if math.isfinite(r.spread_bps) and r.spread_bps > sc.movers_max_spread_bps:
                    r.mover_excluded = f"spread {r.spread_bps:.1f} bps"
                elif r.depth_usd < sc.movers_min_book_depth_usd:
                    r.mover_excluded = f"thin book ({r.depth_usd / 1e3:.0f}k)"
                elif not (sc.min_atr_pct_15m * 0.5 <= r.atr_pct <= sc.movers_max_atr_pct_15m):
                    r.mover_excluded = f"ATR% {r.atr_pct:.2f} outside mover band"
            if r.quote_volume < sc.min_quote_volume_24h:
                r.excluded = "24h quote volume below minimum"
            elif math.isfinite(r.spread_bps) and r.spread_bps > sc.max_spread_bps:
                r.excluded = f"spread {r.spread_bps:.1f} bps"
            elif r.depth_usd < sc.min_book_depth_usd:
                r.excluded = f"thin book ({r.depth_usd / 1e3:.0f}k)"
            elif not (sc.min_atr_pct_15m * 0.5 <= r.atr_pct <= sc.max_atr_pct_15m * 1.5):
                r.excluded = f"ATR% {r.atr_pct:.2f} outside tradable band"

        await asyncio.gather(*(one(r) for r in rows))
        ok = [r for r in rows if not r.excluded]
        if not ok:
            return rows
        w = sc.weights
        ranks = {
            "liquidity": cross_rank([math.log(max(r.quote_volume, 1.0)) for r in ok]),
            "rvol": cross_rank([r.components["rvol"] for r in ok]),
            "momentum": cross_rank([r.components["mom"] for r in ok]),
            "anomaly": cross_rank([r.components["anomaly"] for r in ok]),
            "expansion": cross_rank([r.components["expansion"] for r in ok]),
            "depth": cross_rank([math.log(max(r.depth_usd, 1.0)) for r in ok]),
            "spread": 1.0 - cross_rank([r.spread_bps if math.isfinite(r.spread_bps) else 99.0 for r in ok]),
        }
        lo, hi = sc.min_atr_pct_15m, sc.max_atr_pct_15m
        for i, r in enumerate(ok):
            a = r.atr_pct
            vol_s = 1.0 if lo <= a <= hi else clamp(1.0 - (lo - a) / lo if a < lo else 1.0 - (a - hi) / hi, 0.0, 1.0)
            comp = {k: float(v[i]) for k, v in ranks.items()}
            comp["volatility"] = vol_s
            comp["preparation"] = r.components["prep"]
            r.score = sum(w.get(k, 0.0) * comp.get(k, 0.0) for k in w)
            r.components.update({f"c_{k}": round(v, 3) for k, v in comp.items()})
        return rows

    def select(self, rows: list[ScanRow], pinned: set[str]) -> tuple[list[str], set[str], set[str]]:
        sc = self.cfg.scanner
        now = time.monotonic()
        ok = sorted((r for r in rows if not r.excluded), key=lambda r: -r.score)
        by = {r.symbol: r for r in ok}
        if not ok:
            return list(self.current), set(), set()
        cutoff = ok[min(sc.top_n, len(ok)) - 1].score
        keep = {s for s, t0 in self.current.items() if s in by and (by[s].score >= cutoff - sc.hysteresis_margin or now - t0 < sc.min_tenure_s)}
        final = sorted(keep, key=lambda s: -by[s].score)[: sc.top_n]
        for r in ok:
            if len(final) >= sc.top_n:
                break
            if r.symbol not in final:
                final.append(r.symbol)
        for cs in sc.context_symbols:
            if cs not in final and cs in by:
                final.append(cs)
        # movers: biggest 24h gainers / losers that passed the (looser) mover filters, on top of the TOP-N
        cands = sorted((r for r in rows if r.mover and not r.mover_excluded and r.symbol not in final), key=lambda r: -abs(r.change_pct))
        held = [r for r in cands if r.symbol in self.movers and now - self.current.get(r.symbol, now) < sc.min_tenure_s]
        movers = (held + [r for r in cands if r not in held])[: sc.movers_n]
        self.movers = {r.symbol: r.change_pct for r in movers}
        final += [r.symbol for r in movers]
        added = set(final) - set(self.current)
        removed = (set(self.current) - set(final)) - pinned
        for s in added:
            self.current[s] = now
        for s in removed:
            self.current.pop(s, None)
        return final, added, removed

    async def scan(self, infos: dict[str, SymbolInfo], tickers: dict[str, dict], pinned: set[str]) -> tuple[list[str], set[str], set[str]]:
        now_ms = int(time.time() * 1000)
        s1 = self.stage1(infos, tickers, now_ms)
        if not s1:
            return list(self.current), set(), set()
        sc = self.cfg.scanner
        cand = [r for r in s1 if r.quote_volume >= sc.min_quote_volume_24h][: sc.stage2_candidates]
        if sc.movers_n > 0:
            pool = [r for r in s1 if r.quote_volume >= sc.movers_min_quote_volume and abs(r.change_pct) >= sc.movers_min_change_pct]
            if sc.movers_direction == "gainers":
                pool = [r for r in pool if r.change_pct > 0]
            elif sc.movers_direction == "losers":
                pool = [r for r in pool if r.change_pct < 0]
            pool.sort(key=lambda r: -abs(r.change_pct))
            names = {r.symbol for r in cand}
            for r in pool[: 2 * sc.movers_n] + [r for r in s1 if r.symbol in self.movers]:
                r.mover = True  # previous movers are re-checked against the mover filters too
                if r.symbol not in names:
                    cand.append(r)
                    names.add(r.symbol)
        names = {r.symbol for r in cand}
        by1 = {r.symbol: r for r in s1}
        for s in list(self.current) + self.cfg.scanner.context_symbols:
            if s not in names and s in by1:
                cand.append(by1[s])
                names.add(s)
        rows = await self.stage2(cand)
        self.last_rows = rows
        self.last_scan_ts = time.time()
        return self.select(rows, pinned)


# ==================================================================================================
# qse.learning.drift
# Concept-drift detection on live outcomes (one-sided CUSUM on calibration residuals).
# ==================================================================================================

@dataclass
class CusumDetector:
    k: float = 0.12  # tolerated optimism (probability points) before evidence accumulates
    h: float = 10.0  # decision threshold
    min_samples: int = 30
    n: int = 0
    s: float = 0.0

    def update(self, p_pred: float, y: float) -> bool:
        self.n += 1
        self.s = max(0.0, self.s + (p_pred - y) - self.k)
        return self.n >= self.min_samples and self.s > self.h

    def reset(self) -> None:
        self.n, self.s = 0, 0.0


class DriftMonitor:
    def __init__(self, k: float = 0.12, h: float = 10.0, min_samples: int = 30) -> None:
        self.params = (k, h, min_samples)
        self.detectors: dict[str, CusumDetector] = {}
        self.alarms: list[tuple[str, int]] = []

    def observe(self, strategy: str, hit_tp1: bool, p_pred: float, ts: int) -> bool:
        y = 1.0 if hit_tp1 else 0.0
        det = self.detectors.setdefault(strategy, CusumDetector(*self.params))
        glob = self.detectors.setdefault("*", CusumDetector(*self.params))
        a1 = det.update(p_pred, y)
        a2 = glob.update(p_pred, y)
        if a1 or a2:
            self.alarms.append((strategy if a1 else "*", ts))
            det.reset()
            if a2:
                glob.reset()
            return True
        return False


# ==================================================================================================
# qse.notify.formatter
# Telegram message formatting (HTML parse mode).
# ==================================================================================================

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


# ==================================================================================================
# qse.storage.serde
# Generic dataclass <-> JSON (de)serialisation used for signal persistence and recovery.
# ==================================================================================================

__all__ = ["to_jsonable", "from_jsonable"]


@lru_cache(maxsize=None)
def _hints(cls: type) -> dict[str, Any]:
    return typing.get_type_hints(cls)  # resolved in the module that defines ``cls``


def from_jsonable(tp: Any, data: Any) -> Any:
    if data is None:
        return None
    origin = get_origin(tp)
    if origin in (typing.Union, types.UnionType):
        args = [a for a in get_args(tp) if a is not type(None)]
        for a in args:
            try:
                return from_jsonable(a, data)
            except (TypeError, ValueError, KeyError):
                continue
        return data
    if origin in (list, typing.List):
        (a,) = get_args(tp) or (Any,)
        return [from_jsonable(a, x) for x in data]
    if origin in (tuple, typing.Tuple):
        args = get_args(tp)
        if len(args) == 2 and args[1] is Ellipsis:
            return tuple(from_jsonable(args[0], x) for x in data)
        if args:
            return tuple(from_jsonable(a, x) for a, x in zip(args, data))
        return tuple(data)
    if origin in (dict, typing.Dict):
        args = get_args(tp)
        vt = args[1] if len(args) == 2 else Any
        return {k: from_jsonable(vt, v) for k, v in data.items()}
    if isinstance(tp, type) and issubclass(tp, enum.Enum):
        return tp(data)
    if isinstance(tp, type) and dataclasses.is_dataclass(tp):
        hints = _hints(tp)
        kwargs = {}
        for f in dataclasses.fields(tp):
            if f.name in data:
                kwargs[f.name] = from_jsonable(hints.get(f.name, Any), data[f.name])
        return tp(**kwargs)
    if tp is float and data is None:
        return float("nan")
    if tp is float:
        return float(data)
    if tp is int and isinstance(data, (int, float)):
        return int(data)
    return data


# ==================================================================================================
# qse.storage.database
# Database Manager — SQLite (WAL) persistence on a dedicated thread.
# ==================================================================================================

SCHEMA = """
CREATE TABLE IF NOT EXISTS signals (
  id TEXT PRIMARY KEY, symbol TEXT NOT NULL, direction TEXT NOT NULL, strategy TEXT NOT NULL,
  state TEXT NOT NULL, grade TEXT, score REAL, created_ts INTEGER, updated_ts INTEGER, published_ts INTEGER,
  fill_ts INTEGER, close_ts INTEGER, entry REAL, stop REAL, tp1 REAL, tp2 REAL, tp3 REAL, fill_price REAL,
  realized_r REAL, tp_hit INTEGER, telegram_msg_id INTEGER, version INTEGER, payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_signals_state ON signals(state);
CREATE INDEX IF NOT EXISTS ix_signals_symbol ON signals(symbol, created_ts);
CREATE TABLE IF NOT EXISTS signal_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT, signal_id TEXT NOT NULL, ts INTEGER NOT NULL, old_state TEXT, new_state TEXT,
  reason TEXT, data TEXT
);
CREATE INDEX IF NOT EXISTS ix_events_signal ON signal_events(signal_id);
CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT, updated_ts INTEGER);
CREATE TABLE IF NOT EXISTS health_log (ts INTEGER, component TEXT, status TEXT, detail TEXT);
"""

ACTIVE_STATES = tuple(s.value for s in SignalState if not s.is_terminal)


def signal_to_row(sig: Signal) -> dict[str, Any]:
    p = sig.plan
    tps = [t.price for t in p.targets] + [None, None, None]
    payload = {
        "plan": to_jsonable(p), "expiry_ts": sig.expiry_ts, "armed_ts": sig.armed_ts, "zone_touch_ts": sig.zone_touch_ts,
        "current_stop": sig.current_stop, "remaining": sig.remaining, "exits": to_jsonable(sig.exits), "mae_r": sig.mae_r,
        "mfe_r": sig.mfe_r, "funding_paid": sig.funding_paid, "close_reason": sig.close_reason, "meta": to_jsonable(sig.meta),
    }
    return {
        "id": sig.id, "symbol": p.symbol, "direction": p.direction.value, "strategy": p.setup.strategy, "state": sig.state.value,
        "grade": p.score.grade.value if p.score else None, "score": p.score.total if p.score else None,
        "created_ts": sig.created_ts, "updated_ts": sig.updated_ts, "published_ts": sig.published_ts, "fill_ts": sig.fill_ts,
        "close_ts": sig.close_ts, "entry": p.entry.preferred, "stop": p.stop.price, "tp1": tps[0], "tp2": tps[1], "tp3": tps[2],
        "fill_price": sig.fill_price, "realized_r": sig.realized_r, "tp_hit": sig.tp_hit, "telegram_msg_id": sig.telegram_msg_id,
        "version": sig.version, "payload": json.dumps(payload, default=str),
    }


def signal_from_row(row: sqlite3.Row) -> Signal:
    payload = json.loads(row["payload"])
    plan = from_jsonable(TradePlan, payload["plan"])
    sig = Signal(id=row["id"], plan=plan, state=SignalState(row["state"]), created_ts=row["created_ts"],
                 expiry_ts=payload["expiry_ts"], updated_ts=row["updated_ts"] or 0)
    sig.published_ts = row["published_ts"]
    sig.armed_ts = payload.get("armed_ts")
    sig.zone_touch_ts = payload.get("zone_touch_ts")
    sig.fill_ts = row["fill_ts"]
    sig.fill_price = row["fill_price"]
    sig.current_stop = payload.get("current_stop", plan.stop.price)
    sig.remaining = payload.get("remaining", 1.0)
    sig.tp_hit = row["tp_hit"] or 0
    sig.exits = [from_jsonable(Exit, e) for e in payload.get("exits", [])]
    sig.mae_r, sig.mfe_r = payload.get("mae_r", 0.0), payload.get("mfe_r", 0.0)
    sig.funding_paid = payload.get("funding_paid", 0.0)
    sig.realized_r = row["realized_r"]
    sig.close_ts = row["close_ts"]
    sig.close_reason = payload.get("close_reason", "")
    sig.telegram_msg_id = row["telegram_msg_id"]
    sig.version = row["version"] or 0
    sig.meta = payload.get("meta", {})
    return sig


class Database:
    def __init__(self, path: str) -> None:
        self.path = path
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._ex = ThreadPoolExecutor(max_workers=1, thread_name_prefix="db")
        self._conn: sqlite3.Connection | None = None
        self.stats = {"writes": 0, "errors": 0, "last_latency_ms": 0.0}

    def _connect(self) -> sqlite3.Connection:
        if self._conn is None:
            c = sqlite3.connect(self.path, check_same_thread=False, isolation_level=None)
            c.row_factory = sqlite3.Row
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("PRAGMA synchronous=NORMAL")
            c.executescript(SCHEMA)
            self._conn = c
        return self._conn

    async def _run(self, fn, *args):
        loop = asyncio.get_running_loop()
        t0 = time.perf_counter()
        try:
            return await loop.run_in_executor(self._ex, fn, *args)
        except Exception:
            self.stats["errors"] += 1
            raise
        finally:
            self.stats["last_latency_ms"] = (time.perf_counter() - t0) * 1000

    async def init(self) -> None:
        await self._run(self._connect)

    async def close(self) -> None:
        def _close():
            if self._conn is not None:
                self._conn.close()
                self._conn = None

        await self._run(_close)
        self._ex.shutdown(wait=True)

    # ------------------------------------------------------------------ signals
    def _save(self, sig: Signal, events: list[StateEvent]) -> None:
        c = self._connect()
        row = signal_to_row(sig)
        cols = ",".join(row)
        qs = ",".join("?" for _ in row)
        upd = ",".join(f"{k}=excluded.{k}" for k in row if k != "id")
        c.execute("BEGIN")
        try:
            c.execute(f"INSERT INTO signals ({cols}) VALUES ({qs}) ON CONFLICT(id) DO UPDATE SET {upd}", list(row.values()))
            for ev in events:
                c.execute("INSERT INTO signal_events (signal_id, ts, old_state, new_state, reason, data) VALUES (?,?,?,?,?,?)",
                          (sig.id, ev.ts, ev.old.value, ev.new.value, ev.reason, json.dumps(to_jsonable(ev.data), default=str)))
            c.execute("COMMIT")
        except Exception:
            c.execute("ROLLBACK")
            raise
        self.stats["writes"] += 1

    async def save_signal(self, sig: Signal, events: list[StateEvent] | None = None) -> None:
        await self._run(self._save, sig, list(events or []))

    def _load_active(self) -> list[Signal]:
        c = self._connect()
        rows = c.execute(f"SELECT * FROM signals WHERE state IN ({','.join('?' for _ in ACTIVE_STATES)})", ACTIVE_STATES).fetchall()
        out = []
        for r in rows:
            try:
                out.append(signal_from_row(r))
            except Exception:
                log.exception("could not restore signal %s", r["id"])
        return out

    async def load_active(self) -> list[Signal]:
        return await self._run(self._load_active)

    def _closed(self, since_ts: int) -> list[dict[str, Any]]:
        c = self._connect()
        rows = c.execute("SELECT * FROM signals WHERE close_ts IS NOT NULL AND close_ts >= ? AND published_ts IS NOT NULL", (since_ts,)).fetchall()
        return [dict(r) for r in rows]

    async def closed_since(self, since_ts: int) -> list[dict[str, Any]]:
        return await self._run(self._closed, since_ts)

    # ------------------------------------------------------------------ kv / health
    def _kv_set(self, k: str, v: Any) -> None:
        self._connect().execute("INSERT INTO kv (k, v, updated_ts) VALUES (?,?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v, updated_ts=excluded.updated_ts",
                                (k, json.dumps(v, default=str), int(time.time() * 1000)))

    async def kv_set(self, k: str, v: Any) -> None:
        await self._run(self._kv_set, k, v)

    def _kv_get(self, k: str) -> Any:
        r = self._connect().execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
        return json.loads(r["v"]) if r else None

    async def kv_get(self, k: str) -> Any:
        return await self._run(self._kv_get, k)

    def _health(self, component: str, status: str, detail: str) -> None:
        self._connect().execute("INSERT INTO health_log (ts, component, status, detail) VALUES (?,?,?,?)",
                                (int(time.time() * 1000), component, status, detail[:1000]))

    async def health_event(self, component: str, status: str, detail: str) -> None:
        await self._run(self._health, component, status, detail)


# ==================================================================================================
# qse.signals.manager
# Live Signal Manager.
# ==================================================================================================

class SignalManager:
    def __init__(self, cfg: AppConfig, pipeline: SignalPipeline, portfolio: PortfolioManager, db: Database,
                 telegram: TelegramManager, micro_fn: Callable[[Signal], bool], drift: DriftMonitor | None = None,
                 on_drift: Callable[[str], None] | None = None, shadow_fn: Callable[[], bool] | None = None,
                 book_fn: Callable[[str], Any] | None = None) -> None:
        self.cfg = cfg
        self.pipeline = pipeline
        self.tracker = SignalTracker(cfg)
        self.portfolio = portfolio
        self.db = db
        self.tg = telegram
        self.micro_fn = micro_fn
        self.drift = drift or DriftMonitor(cfg.learning.drift_delta, cfg.learning.drift_lambda, cfg.learning.min_samples)
        self.on_drift = on_drift
        self.shadow_fn = shadow_fn or (lambda: False)
        self.book_fn = book_fn  # symbol -> live BookTicker (best bid / ask) or None
        self.pending: dict[tuple[str, str], Signal] = {}
        self.active: dict[str, Signal] = {}
        self.by_symbol: dict[str, set[str]] = defaultdict(set)
        self.rejections: dict[str, int] = defaultdict(int)
        self._lock = asyncio.Lock()

    # ------------------------------------------------------------------ helpers
    def pinned_symbols(self) -> set[str]:
        return {s.symbol for s in self.active.values()} | {k[0] for k in self.pending}

    def _index(self, sig: Signal) -> None:
        self.by_symbol[sig.symbol].add(sig.id)

    def _drop(self, sig: Signal) -> None:
        self.active.pop(sig.id, None)
        self.by_symbol[sig.symbol].discard(sig.id)
        for k, v in list(self.pending.items()):
            if v.id == sig.id:
                del self.pending[k]

    async def restore(self) -> int:
        sigs = await self.db.load_active()
        for s in sigs:
            if s.published:
                self.active[s.id] = s
                self.portfolio.open(s.id, s.symbol, s.d, s.plan.risk.risk_multiplier, s.published_ts or s.created_ts)
                if s.state.is_filled:
                    self.portfolio.mark_filled(s.id)
            else:
                self.pending[(s.symbol, s.direction.value)] = s
            self._index(s)
        log.info("signals restored", extra={"data": {"active": len(self.active), "pending": len(self.pending)}})
        return len(sigs)

    # ------------------------------------------------------------------ evaluation results
    async def on_evaluation(self, res: PipelineResult, now_ms: int) -> None:
        ctx = res.ctx
        async with self._lock:
            await self._structure_checks(ctx, now_ms)
            for plan in res.tradable():
                await self._consider(plan, ctx, now_ms)

    async def _structure_checks(self, ctx: AnalysisContext, now_ms: int) -> None:
        close5 = float(ctx.v5.c[-1])
        for sid in list(self.by_symbol.get(ctx.symbol, ())):
            sig = self.active.get(sid) or next((p for p in self.pending.values() if p.id == sid), None)
            if sig is None or not sig.is_active:
                continue
            d = sig.d
            opp = any(e.direction == -d and e.kind == "CHOCH" and e.mss and ctx.now_idx - e.idx <= 1 for e in ctx.s5.events[-3:])
            fit = regime_fit(sig.plan.setup.strategy, d, ctx.regime)
            evs = self.tracker.on_structure(sig, now_ms, close5, opp, fit)
            if evs:
                await self._handle(sig, evs)

    async def _consider(self, plan: TradePlan, ctx: AnalysisContext, now_ms: int) -> None:
        pc = self.cfg.portfolio
        sym, dkey = plan.symbol, plan.direction.value
        # 1) active (published) signals on the same symbol
        for sid in list(self.by_symbol.get(sym, ())):
            old = self.active.get(sid)
            if old is None or not old.is_active:
                continue
            if old.direction == plan.direction:
                if not old.state.is_filled and plan.score.total >= old.plan.score.total + pc.replace_margin:
                    evs = [old.transition(SignalState.CANCELLED, now_ms, f"replaced by a stronger setup ({plan.setup.label})")]
                    await self._handle(old, evs)
                else:
                    self.rejections["duplicate"] += 1
                    return
            else:
                if not old.state.is_filled:
                    if plan.score.total >= old.plan.score.total + pc.opposite_replace_margin:
                        evs = [old.transition(SignalState.CANCELLED, now_ms, "opposite setup with higher quality")]
                        await self._handle(old, evs)
                    else:
                        self.rejections["opposite_weaker"] += 1
                        return
                elif pc.close_on_opposite_filled and plan.score.grade.value in ("A+", "A"):
                    evs = self.tracker.close_market(old, now_ms, ctx.price, f"opposite {plan.score.grade.value} signal")
                    await self._handle(old, evs)
                else:
                    self.rejections["opposite_open_position"] += 1
                    return
        # 2) pending (unpublished) setup for the same symbol/direction: keep the better one
        cur = self.pending.get((sym, dkey))
        if cur is not None and cur.is_active:
            if plan.score.total <= cur.plan.score.total:
                return
            cur.transition(SignalState.CANCELLED, now_ms, "replaced by a better pending setup")
            await self.db.save_signal(cur, cur.events[-1:])
            self._drop(cur)
        dec = self.portfolio.check(sym, plan.direction.sign, now_ms)
        if not dec.ok:
            self.rejections["portfolio"] += 1
            log.info("portfolio rejected", extra={"data": {"symbol": sym, "dir": dkey, "reasons": dec.reasons}})
            return
        plan.risk.risk_multiplier = dec.risk_multiplier
        plan.setup.meta["decimals"] = ctx.info.price_decimals()
        sig = self.tracker.create(plan, now_ms)
        rc = self.cfg.planning.risk
        sig.meta["risk_pct"] = rc.account_risk_pct
        far = plan.entry.zone_high if plan.direction.sign > 0 else plan.entry.zone_low   # worst fill in the zone
        if far > 0:
            sig.meta["max_leverage"] = max_safe_leverage(abs(far - plan.stop.price) / far, rc.maintenance_margin_rate,
                                                         rc.liquidation_buffer, rc.max_leverage_display)
        self.pending[(sym, dkey)] = sig
        self._index(sig)
        await self.db.save_signal(sig, sig.events)
        if plan.entry.execution.value == "MARKET":
            await self._try_publish(sig, ctx.price, now_ms)

    # ------------------------------------------------------------------ publication
    async def on_minute(self, sym: str, close: float, now_ms: int) -> None:
        """1m close: expiry / time stops / arming of pending setups."""
        async with self._lock:
            for sid in list(self.by_symbol.get(sym, ())):
                sig = self.active.get(sid) or next((p for p in self.pending.values() if p.id == sid), None)
                if sig is None:
                    continue
                evs = self.tracker.on_time(sig, now_ms, close)
                if evs:
                    await self._handle(sig, evs)
            for key, sig in list(self.pending.items()):
                if key[0] != sym or not sig.is_active:
                    continue
                await self._try_publish(sig, close, now_ms)

    async def _try_publish(self, sig: Signal, price: float, now_ms: int) -> None:
        p = sig.plan
        chased = self.pipeline.gates.chased(price, p.entry, p.stop, p.targets)
        ok, why = self.tracker.ready_to_publish(sig, price, now_ms, chased, lambda: self.micro_fn(sig))
        if not ok:
            return
        dec = self.portfolio.check(sig.symbol, sig.d, now_ms)
        if not dec.ok:
            evs = [sig.transition(SignalState.CANCELLED, now_ms, "portfolio limits at publication: " + "; ".join(dec.reasons))]
            await self._handle(sig, evs)
            return
        ev = self.tracker.publish(sig, now_ms, why)
        if self.book_fn is not None:
            try:
                bt = self.book_fn(sig.symbol)
            except Exception:
                bt = None
            # only a fresh top of book is shown (never a stale or invented quote)
            if bt is not None and bt.bid > 0 and bt.ask >= bt.bid and abs(now_ms - bt.ts) <= 15_000:
                sig.meta["book"] = {"bid": bt.bid, "ask": bt.ask, "spread_bps": (bt.ask - bt.bid) / bt.mid * 1e4, "ts": bt.ts}
        self.pending.pop((sig.symbol, sig.direction.value), None)
        self.active[sig.id] = sig
        self.portfolio.open(sig.id, sig.symbol, sig.d, p.risk.risk_multiplier, now_ms)
        self.pipeline.threshold.record_signal(now_ms)
        obs = observation_reasons(p)
        held = bool(obs) and not self.cfg.telegram.send_observations
        held = held or (self.cfg.telegram.unproven_policy == "suppress" and not is_proven(p.setup.strategy))
        if obs:
            sig.meta["observation"] = obs
        if self.shadow_fn() or held:
            sig.meta["shadow"] = True  # tracked and stored for calibration, not sent
        else:
            msg_id = await self.tg.send(signal_message(sig))
            if isinstance(msg_id, int):
                sig.telegram_msg_id = msg_id
        await self.db.save_signal(sig, [ev])
        log.info("signal published" + (" (shadow)" if sig.meta.get("shadow") else ""), extra={"data": {"id": sig.id, "symbol": sig.symbol, "dir": sig.direction.value,
                                                     "strategy": p.setup.strategy, "score": round(p.score.total, 1),
                                                     "observation": obs,
                                                     "entry": p.entry.preferred, "stop": p.stop.price,
                                                     "tps": [t.price for t in p.targets]}})

    # ------------------------------------------------------------------ ticks
    def on_trade(self, sym: str, ts: int, price: float) -> None:
        for sid in list(self.by_symbol.get(sym, ())):
            sig = self.active.get(sid)
            if sig is None or not sig.is_active:
                continue
            evs = self.tracker.on_price(sig, ts, price)
            if evs:
                # render the Telegram texts now: by the time the handler runs the state may have moved on
                texts = self._render(sig, evs)
                asyncio.ensure_future(self._handle_locked(sig, evs, texts))

    async def _handle_locked(self, sig: Signal, evs: list[StateEvent], texts: tuple[str, str] | None = None) -> None:
        async with self._lock:
            await self._handle(sig, evs, texts)

    @staticmethod
    def _render(sig: Signal, evs: list[StateEvent]) -> tuple[str, str]:
        reason = evs[-1].reason
        return signal_message(sig, status_line(sig, reason)), event_reply(sig, reason, evs[-1].data.get("kind", ""))

    async def _handle(self, sig: Signal, evs: list[StateEvent], texts: tuple[str, str] | None = None) -> None:
        for ev in evs:
            if ev.new is SignalState.ENTRY_FILLED:
                self.portfolio.mark_filled(sig.id)
        if not sig.is_active:
            self.portfolio.close(sig.id, sig.close_ts or int(time.time() * 1000), sig.realized_r, sig.state.value)
            if sig.fill_ts is not None and sig.realized_r is not None:
                hit = sig.tp_hit >= 1
                if self.drift.observe(sig.plan.setup.strategy, hit, sig.plan.risk.p_tp1, sig.close_ts or 0) and self.on_drift:
                    self.on_drift(sig.plan.setup.strategy)
            self._drop(sig)
        await self.db.save_signal(sig, evs)
        if sig.published and sig.telegram_msg_id and self.cfg.telegram.edit_on_update:
            full, reply = texts or self._render(sig, evs)
            self.tg.edit(sig.telegram_msg_id, full)
            if any((e.new.value in self.cfg.telegram.reply_on_events and e.new is not e.old)
                   or (e.data.get("kind") == "stop_moved" and "STOP_MOVED" in self.cfg.telegram.reply_on_events) for e in evs):
                self.tg.send(reply, reply_to=sig.telegram_msg_id)

    def snapshot(self) -> dict:
        return {"pending": len(self.pending), "active": len(self.active),
                "filled": sum(1 for s in self.active.values() if s.state.is_filled), "rejections": dict(self.rejections),
                "portfolio": self.portfolio.snapshot()}


# ==================================================================================================
# qse.swing.core
# 4h swing signals: indicators, the entry rule, the trade plan and the position tracker.
# ==================================================================================================

SW_H_MS = 3_600_000
SW_BAR_MS = 4 * SW_H_MS

# ---------------------------------------------------------------------------- indicators


def sw_ema(x: np.ndarray, span: int) -> np.ndarray:
    """Exponential moving average, recursive form seeded with the first value (pandas ``ewm(span, adjust=False,
    min_periods=span)``)."""
    a = 2.0 / (span + 1.0)
    out = np.empty(len(x))
    y = math.nan
    for i, v in enumerate(x):
        y = v if i == 0 else a * v + (1 - a) * y
        out[i] = y
    out[: span - 1] = math.nan
    return out


def sw_wilder(x: np.ndarray, period: int, start: int = 0) -> np.ndarray:
    """Wilder smoothing (``ewm(alpha=1/period, adjust=False)``) starting at index ``start``."""
    a = 1.0 / period
    out = np.full(len(x), math.nan)
    y = math.nan
    for i in range(start, len(x)):
        y = x[i] if i == start else a * x[i] + (1 - a) * y
        out[i] = y
    return out


def sw_atr(h: np.ndarray, l: np.ndarray, c: np.ndarray, period: int = 14) -> np.ndarray:
    tr = np.empty(len(c))
    tr[0] = h[0] - l[0]
    if len(c) > 1:
        pc = c[:-1]
        tr[1:] = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - pc), np.abs(l[1:] - pc)))
    out = sw_wilder(tr, period)
    out[: period - 1] = math.nan
    return out


def sw_rsi(c: np.ndarray, period: int = 14) -> np.ndarray:
    out = np.full(len(c), math.nan)
    if len(c) < 2:
        return out
    d = np.diff(c)
    up = np.concatenate(([math.nan], np.clip(d, 0, None)))
    dn = np.concatenate(([math.nan], np.clip(-d, 0, None)))
    au, ad = sw_wilder(up, period, 1), sw_wilder(dn, period, 1)
    with np.errstate(divide="ignore", invalid="ignore"):
        rs = au / ad
        out = 100.0 - 100.0 / (1.0 + rs)
    out[(ad == 0) & (au > 0)] = 100.0
    return out


def sw_rolling_max(x: np.ndarray, n: int) -> np.ndarray:
    out = np.full(len(x), math.nan)
    for i in range(n - 1, len(x)):
        out[i] = x[i - n + 1: i + 1].max()
    return out


def sw_rolling_min(x: np.ndarray, n: int) -> np.ndarray:
    return -sw_rolling_max(-x, n)


# ---------------------------------------------------------------------------- rule


@dataclass(slots=True)
class SwingSetup:
    symbol: str
    direction: int  # +1 long, -1 short
    bar_open_ts: int  # open time of the 4h bar whose close produced the setup
    close: float
    atr: float
    rsi_prev: float
    rsi: float
    ema_fast: float
    ema_slow: float
    stop_distance: float  # price units, already clipped
    extreme: float  # 3-bar high (short) / low (long) used for the stop


def swing_detect(sc: SwingConfig, symbol: str, t: np.ndarray, h: np.ndarray, l: np.ndarray, c: np.ndarray) -> list[SwingSetup]:
    """All setups in the series (one per bar where the rule fires); the live engine uses the last closed bar."""
    n = len(c)
    if n < max(sc.ema_slow, sc.min_history_bars // 2) + 2:
        return []
    ef, es = sw_ema(c, sc.ema_fast), sw_ema(c, sc.ema_slow)
    r = sw_rsi(c, sc.rsi_period)
    a = sw_atr(h, l, c, sc.atr_period)
    hi = sw_rolling_max(h, sc.stop_lookback_bars)
    lo = sw_rolling_min(l, sc.stop_lookback_bars)
    out = []
    for i in range(1, n):
        if not (math.isfinite(es[i]) and math.isfinite(a[i]) and a[i] >= 0.001 * c[i] and math.isfinite(r[i]) and math.isfinite(r[i - 1])):
            continue
        d = 0
        if sc.direction in ("short", "both") and ef[i] < es[i] and c[i] < es[i] and r[i - 1] > sc.rsi_short_level >= r[i]:
            d = -1
        elif sc.direction in ("long", "both") and ef[i] > es[i] and c[i] > es[i] and r[i - 1] < sc.rsi_long_level <= r[i]:
            d = 1
        if d == 0:
            continue
        ext = hi[i] if d < 0 else lo[i]
        raw = (ext + sc.stop_buffer_atr * a[i] - c[i]) if d < 0 else (c[i] - (ext - sc.stop_buffer_atr * a[i]))
        dist = min(max(raw, sc.min_stop_atr * a[i]), sc.max_stop_atr * a[i])
        out.append(SwingSetup(symbol, d, int(t[i]), float(c[i]), float(a[i]), float(r[i - 1]), float(r[i]), float(ef[i]),
                              float(es[i]), float(dist), float(ext)))
    return out


# ---------------------------------------------------------------------------- plan + tracker


@dataclass
class SwingSignal:
    id: str
    symbol: str
    direction: int
    created_ts: int  # ms, when the signal was issued (entry time)
    setup_bar_ts: int
    entry: float
    stop: float
    initial_stop: float
    tp1: float
    tp2: float
    tp1_frac: float
    expiry_ts: int
    atr: float
    rsi: float
    remaining: float = 1.0
    tp_hit: int = 0
    pnl: float = 0.0  # price units per 1 unit of size, net of fees
    status: str = "OPEN"  # OPEN | CLOSED
    close_reason: str = ""
    close_ts: int | None = None
    close_price: float | None = None
    msg_id: int | None = None
    last_check_ts: int = 0
    mfe: float = 0.0
    meta: dict[str, Any] = field(default_factory=dict)

    @property
    def risk(self) -> float:
        return abs(self.entry - self.initial_stop)

    @property
    def realized_r(self) -> float:
        return self.pnl / self.risk if self.risk > 0 else 0.0

    def to_dict(self) -> dict[str, Any]:
        return {k: getattr(self, k) for k in self.__dataclass_fields__}

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "SwingSignal":
        return cls(**{k: v for k, v in d.items() if k in cls.__dataclass_fields__})


def swing_make_signal(sc: SwingConfig, s: SwingSetup, entry: float, now_ms: int, tick: float = 0.0) -> SwingSignal:
    d, dist = s.direction, s.stop_distance

    def rnd(p: float, mode: str) -> float:
        if tick <= 0:
            return p
        q = p / tick
        q = math.floor(q + 1e-9) if mode == "down" else math.ceil(q - 1e-9) if mode == "up" else round(q)
        return round(q * tick, 12)

    # stop rounded away from the entry, targets rounded towards it (conservative)
    stop = rnd(entry - d * dist, "down" if d > 0 else "up")
    tp1 = rnd(entry + d * sc.tp1_r * dist, "down" if d > 0 else "up")
    tp2 = rnd(entry + d * sc.tp2_r * dist, "down" if d > 0 else "up")
    sid = f"SW-{s.symbol.replace('USDT', '')}-{'S' if d < 0 else 'L'}-{s.bar_open_ts // 1000 % 10_000_000:07d}"
    return SwingSignal(sid, s.symbol, d, now_ms, s.bar_open_ts, entry, stop, stop, tp1, tp2, sc.tp1_frac,
                       now_ms + int(sc.max_hold_hours * SW_H_MS), s.atr, s.rsi, pnl=-sc.taker_fee * entry)


def swing_update(sc: SwingConfig, sig: SwingSignal, bars: list[tuple[int, float, float, float, float]]) -> list[tuple[str, float, int]]:
    """Advance an open signal through 1m bars (open_ts, o, h, l, c), oldest first.

    Conservative ordering inside a bar: the stop is checked before the targets, and a target counts only once
    price trades ``tp_through_frac`` through it (a resting limit is not filled by a mere touch). Returns events
    (kind, price, ts) with kind in TP1, TP2, STOP, BE_STOP, TIME.
    """
    ev: list[tuple[str, float, int]] = []
    d = sig.direction
    for ts, o, h, l, c in bars:
        if sig.status != "OPEN" or ts < sig.last_check_ts:
            continue
        sig.last_check_ts = ts + 60_000
        sig.mfe = max(sig.mfe, ((h - sig.entry) if d > 0 else (sig.entry - l)) / sig.risk if sig.risk > 0 else 0.0)
        if ts >= sig.expiry_ts:
            _swing_close(sc, sig, o, ts, "TIME", maker=False)
            ev.append(("TIME", o, ts))
            break
        hit_stop = (l <= sig.stop) if d > 0 else (h >= sig.stop)
        if hit_stop:
            px = min(o, sig.stop) if d > 0 else max(o, sig.stop)
            kind = "BE_STOP" if sig.tp_hit else "STOP"
            _swing_close(sc, sig, px, ts, kind, maker=False)
            ev.append((kind, px, ts))
            break
        thr = 1 + d * sc.tp_through_frac
        if sig.tp_hit == 0 and ((h >= sig.tp1 * thr) if d > 0 else (l <= sig.tp1 * thr)):
            q = min(sig.tp1_frac, sig.remaining)
            sig.pnl += q * ((sig.tp1 - sig.entry) * d - sc.maker_fee * sig.tp1)
            sig.remaining -= q
            sig.tp_hit = 1
            # break-even stop that also covers the round-trip fees of the remainder
            sig.stop = sig.entry + d * 2 * sc.taker_fee * sig.entry
            ev.append(("TP1", sig.tp1, ts))
        if sig.tp_hit == 1 and ((h >= sig.tp2 * thr) if d > 0 else (l <= sig.tp2 * thr)):
            sig.pnl += sig.remaining * ((sig.tp2 - sig.entry) * d - sc.maker_fee * sig.tp2)
            sig.remaining = 0.0
            sig.tp_hit = 2
            sig.status, sig.close_reason, sig.close_ts, sig.close_price = "CLOSED", "TP2", ts, sig.tp2
            ev.append(("TP2", sig.tp2, ts))
            break
    return ev


def _swing_close(sc: SwingConfig, sig: SwingSignal, px: float, ts: int, reason: str, maker: bool) -> None:
    fee = (sc.maker_fee if maker else sc.taker_fee) * px
    sig.pnl += sig.remaining * ((px - sig.entry) * sig.direction - fee)
    sig.remaining = 0.0
    sig.status, sig.close_reason, sig.close_ts, sig.close_price = "CLOSED", reason, ts, px


# ==================================================================================================
# qse.swing.engine
# Live 4h swing signal engine: scans the top USDT perpetuals at every 4h close, publishes setups to
# ==================================================================================================

SWING_EVIDENCE = ("Backtest, top-60 USDT perps, fees incl., avg per signal: 2024 −0.01R · 2025 +0.17R · 2026 (Jan–Nov) "
                  "+0.19R, ≈55% winners. Taking max 10 at once: +0.01 / +0.07 / +0.07R, worst drawdown ≈48R. "
                  "Works while altcoins trend down; flat in the 2024 bull market. Not a guarantee.")


def _sw_decimals(tick: float, price: float) -> int:
    if 0 < tick < 1:
        s = f"{tick:.10f}".rstrip("0")
        return len(s.split(".")[1]) if "." in s else 0
    if tick >= 1:
        return 0
    return 2 if price >= 10 else 6


def _sw_px(v: float, dec: int) -> str:
    return f"{v:,.{dec}f}"


def swing_message(cfg: AppConfig, sig: SwingSignal, tick: float = 0.0) -> str:
    sc = cfg.swing
    rc = cfg.planning.risk
    dec = _sw_decimals(tick, sig.entry)
    side = "SHORT" if sig.direction < 0 else "LONG"
    risk_pct = sig.risk / sig.entry * 100
    notional = sc.risk_pct / risk_pct * 100 if risk_pct > 0 else 0.0
    pct = lambda p: (p - sig.entry) / sig.entry * 100  # noqa: E731
    trend = "EMA50 < EMA200, close < EMA200" if sig.direction < 0 else "EMA50 > EMA200, close > EMA200"
    trig = (f"RSI14 back below {sc.rsi_short_level:.0f} ({sig.meta.get('rsi_prev', 0):.0f} → {sig.rsi:.0f})" if sig.direction < 0
            else f"RSI14 back above {sc.rsi_long_level:.0f} ({sig.meta.get('rsi_prev', 0):.0f} → {sig.rsi:.0f})")
    lines = [
        f"<b>🌊 SWING SIGNAL — {side} (4h)</b>",
        "",
        f"Symbol: #{html.escape(sig.symbol)}",
        "Timeframe: 4h · holding up to " f"{sc.max_hold_hours / 24:.0f} days",
        f"Setup: {'fade the relief rally inside a 4h downtrend' if sig.direction < 0 else 'buy the dip inside a 4h uptrend'}",
        f"• Trend: {trend}",
        f"• Trigger: {trig} on the 4h close {fmt_ts(sig.setup_bar_ts + SW_BAR_MS)}",
        "",
        "<b>📍 ENTRY</b>",
        f"Entry: {_sw_px(sig.entry, dec)} (market, now)",
        "",
        "<b>🛑 STOP LOSS</b>",
        f"{_sw_px(sig.stop, dec)}  ({pct(sig.stop):+.2f}%, {sig.risk / sig.atr:.1f} ATR4h) — beyond the last 3 bars "
        f"{'high' if sig.direction < 0 else 'low'} + 0.5 ATR",
        f"Sizing: risk {sc.risk_pct:g}% of the account → notional ≈ {notional:.0f}% of equity",
        f"Max leverage: {max_safe_leverage(sig.risk / sig.entry, rc.maintenance_margin_rate, rc.liquidation_buffer, rc.max_leverage_display)}× "
        "isolated — more can liquidate the position before the stop is reached",
        "",
        "<b>🎯 TAKE PROFIT</b>",
        f"TP1: {_sw_px(sig.tp1, dec)} ({pct(sig.tp1):+.2f}%) — {sc.tp1_r:g}R · close {sig.tp1_frac * 100:.0f}%, then stop → break-even",
        f"TP2: {_sw_px(sig.tp2, dec)} ({pct(sig.tp2):+.2f}%) — {sc.tp2_r:g}R · close the rest",
        f"Time exit: {fmt_ts(sig.expiry_ts)} at market if neither is hit",
        "",
        "<b>📊 EVIDENCE</b>",
        html.escape(SWING_EVIDENCE),
        f"⚠️ Max {sc.max_open} swing signals open at once; they are correlated (altcoins move together).",
        "",
        f"Signal ID: <code>{html.escape(sig.id)}</code>",
        f"Generated At: {fmt_ts(sig.created_ts)}",
    ]
    return "\n".join(lines)


def swing_reply(sig: SwingSignal, kind: str, price: float, tick: float = 0.0) -> str:
    dec = _sw_decimals(tick, sig.entry)
    tag = f"#{sig.symbol} {('SHORT' if sig.direction < 0 else 'LONG')} 4h ({sig.id})"
    if kind == "TP1":
        return (f"✅ TP1 hit @ {_sw_px(price, dec)} — {tag}\n{sig.tp1_frac * 100:.0f}% closed; stop moved to break-even "
                f"{_sw_px(sig.stop, dec)}. Remaining target TP2 {_sw_px(sig.tp2, dec)}.")
    res = f"result {sig.realized_r:+.2f}R (fees incl.)"
    if kind == "TP2":
        return f"🎯 TP2 hit @ {_sw_px(price, dec)} — {tag}\nSignal closed, {res}."
    if kind == "BE_STOP":
        return f"🛡 Break-even stop hit @ {_sw_px(price, dec)} — {tag}\nSignal closed after TP1, {res}."
    if kind == "STOP":
        return f"🛑 Stop loss hit @ {_sw_px(price, dec)} — {tag}\nSignal closed, {res}."
    if kind == "TIME":
        return f"⏱ Time exit @ {_sw_px(price, dec)} — {tag}\nHolding limit reached, {res}."
    return f"{kind} @ {_sw_px(price, dec)} — {tag}"


class SwingEngine:
    STATE_KEY = "swing_state"

    def __init__(self, cfg: AppConfig, rest, tg=None, db=None) -> None:
        self.cfg = cfg
        self.sc = cfg.swing
        self.rest = rest
        self.tg = tg
        self.db = db
        self.open: list[SwingSignal] = []
        self.history: list[dict[str, Any]] = []
        self.seen: list[str] = []
        self.info: dict[str, Any] = {}
        self.stats = {"scans": 0, "signals": 0, "last_scan_ms": 0, "errors": 0}

    # ------------------------------------------------------------------ state
    async def start(self) -> None:
        if self.db is not None:
            st = await self.db.kv_get(self.STATE_KEY) or {}
            self.open = [SwingSignal.from_dict(d) for d in st.get("open", [])]
            self.history = st.get("history", [])
            self.seen = st.get("seen", [])
            if self.open:
                log.info("swing signals restored", extra={"data": {"open": [s.id for s in self.open]}})

    async def _save(self) -> None:
        if self.db is not None:
            await self.db.kv_set(self.STATE_KEY, {"open": [s.to_dict() for s in self.open], "history": self.history[-300:],
                                                  "seen": self.seen[-1000:]})

    def tick(self, sym: str) -> float:
        i = self.info.get(sym)
        return float(getattr(i, "tick_size", 0.0) or 0.0) if i is not None else 0.0

    # ------------------------------------------------------------------ universe + scan
    async def universe(self) -> list[str]:
        if not self.info:
            self.info = await self.rest.exchange_info()
        excl = set(self.cfg.scanner.exclude_symbols)
        rows = []
        for t in await self.rest.tickers_24h():
            s = t.get("symbol", "")
            i = self.info.get(s)
            if i is None or s in excl or not s.endswith("USDT"):
                continue
            if getattr(i, "contract_type", "PERPETUAL") not in ("PERPETUAL", "") or getattr(i, "status", "TRADING") not in ("TRADING", ""):
                continue
            qv = float(t.get("quoteVolume", 0.0) or 0.0)
            if qv >= self.sc.min_quote_volume_24h:
                rows.append((qv, s))
        rows.sort(reverse=True)
        return [s for _, s in rows[: self.sc.universe_top_n]]

    async def evaluate(self, sym: str, now_ms: int) -> tuple[SwingSetup | None, dict[str, Any]]:
        """Setup on the last *closed* 4h bar (if any) and a status snapshot for the watchlist."""
        bars = await self.rest.klines(sym, "4h", limit=max(self.sc.history_bars, self.sc.min_history_bars + 1))
        closed = [b for b in bars if b.close_time < now_ms]
        live_px = bars[-1].close if bars else math.nan
        snap: dict[str, Any] = {"symbol": sym, "bars": len(closed), "price": live_px}
        if len(closed) < self.sc.min_history_bars:
            snap["note"] = "history too short"
            return None, snap
        t = np.array([b.open_time for b in closed], dtype=np.int64)
        h = np.array([b.high for b in closed])
        l = np.array([b.low for b in closed])
        c = np.array([b.close for b in closed])
        setups = swing_detect(self.sc, sym, t, h, l, c)
        es, ef, r = sw_ema(c, self.sc.ema_slow), sw_ema(c, self.sc.ema_fast), sw_rsi(c, self.sc.rsi_period)
        snap.update({"downtrend": bool(ef[-1] < es[-1] and c[-1] < es[-1]), "uptrend": bool(ef[-1] > es[-1] and c[-1] > es[-1]),
                     "rsi": float(r[-1]), "last_close_ts": int(t[-1]) + SW_BAR_MS})
        last = setups[-1] if setups and setups[-1].bar_open_ts == int(t[-1]) else None
        return last, snap

    async def scan_once(self, now_ms: int | None = None, publish: bool = True) -> tuple[list[SwingSignal], list[dict[str, Any]]]:
        now_ms = now_ms or int(time.time() * 1000)
        uni = await self.universe()
        new: list[SwingSignal] = []
        snaps: list[dict[str, Any]] = []
        open_syms = {s.symbol for s in self.open}
        for sym in uni:
            try:
                setup, snap = await self.evaluate(sym, now_ms)
            except Exception as e:  # one bad symbol must not stop the scan
                self.stats["errors"] += 1
                log.warning("swing evaluate failed", extra={"data": {"symbol": sym, "error": repr(e)}})
                continue
            snaps.append(snap)
            if setup is None:
                continue
            key = f"{sym}:{setup.bar_open_ts}"
            late = now_ms - (setup.bar_open_ts + SW_BAR_MS)
            snap["setup"] = "SHORT" if setup.direction < 0 else "LONG"
            if key in self.seen or sym in open_syms or late > 30 * 60_000:
                continue
            if len(self.open) >= self.sc.max_open:
                snap["skipped"] = "max open swing signals reached"
                continue
            entry = float(snap["price"]) if math.isfinite(snap["price"]) else setup.close
            sig = swing_make_signal(self.sc, setup, entry, now_ms, self.tick(sym))
            sig.meta["rsi_prev"] = setup.rsi_prev
            sig.last_check_ts = now_ms - now_ms % 60_000
            self.seen.append(key)
            new.append(sig)
            if publish:
                self.open.append(sig)
                open_syms.add(sym)
                self.stats["signals"] += 1
                log.info("swing signal", extra={"data": {"id": sig.id, "symbol": sym, "entry": sig.entry, "stop": sig.stop,
                                                         "tp1": sig.tp1, "tp2": sig.tp2}})
                if self.tg is not None:
                    try:
                        sig.msg_id = await self.tg.send(swing_message(self.cfg, sig, self.tick(sym)))
                    except Exception as e:
                        log.warning("swing telegram send failed: %r", e)
        self.stats["scans"] += 1
        self.stats["last_scan_ms"] = now_ms
        if publish:
            await self._save()
        return new, snaps

    # ------------------------------------------------------------------ tracking
    async def track_once(self, now_ms: int | None = None) -> list[tuple[SwingSignal, str, float]]:
        now_ms = now_ms or int(time.time() * 1000)
        out = []
        for sig in list(self.open):
            minutes = int((now_ms - sig.last_check_ts) / 60_000) + 2
            if minutes < 2:
                continue
            try:
                bars = await self.rest.klines(sig.symbol, "1m", limit=min(1000, max(minutes, 2)))
            except Exception as e:
                self.stats["errors"] += 1
                log.warning("swing track failed", extra={"data": {"symbol": sig.symbol, "error": repr(e)}})
                continue
            rows = [(b.open_time, b.open, b.high, b.low, b.close) for b in bars if b.close_time < now_ms]
            for kind, price, ts in swing_update(self.sc, sig, rows):
                out.append((sig, kind, price))
                log.info("swing event", extra={"data": {"id": sig.id, "event": kind, "price": price, "r": round(sig.realized_r, 3)}})
                if self.tg is not None:
                    try:
                        self.tg.send(swing_reply(sig, kind, price, self.tick(sig.symbol)), reply_to=sig.msg_id)
                    except Exception as e:
                        log.warning("swing telegram reply failed: %r", e)
            if sig.status != "OPEN":
                self.open.remove(sig)
                self.history.append({"id": sig.id, "symbol": sig.symbol, "direction": sig.direction, "created_ts": sig.created_ts,
                                     "close_ts": sig.close_ts, "reason": sig.close_reason, "r": round(sig.realized_r, 4),
                                     "tp_hit": sig.tp_hit})
        if out:
            await self._save()
        return out

    # ------------------------------------------------------------------ loop
    async def run(self, stop: asyncio.Event) -> None:
        log.info("swing engine started", extra={"data": {"direction": self.sc.direction, "top_n": self.sc.universe_top_n,
                                                         "open": len(self.open)}})
        next_scan = 0.0
        while not stop.is_set():
            now = time.time()
            if now >= next_scan:
                bar_close = (int(now * 1000) // SW_BAR_MS) * SW_BAR_MS
                if int(now * 1000) - bar_close >= self.sc.scan_delay_s * 1000:
                    try:
                        await self.scan_once()
                    except Exception as e:
                        self.stats["errors"] += 1
                        log.warning("swing scan failed: %r", e)
                        await asyncio.sleep(30)
                        continue
                    next_scan = (bar_close + SW_BAR_MS) / 1000 + self.sc.scan_delay_s
                else:
                    next_scan = bar_close / 1000 + self.sc.scan_delay_s
            try:
                await self.track_once()
            except Exception as e:
                self.stats["errors"] += 1
                log.warning("swing tracking failed: %r", e)
            try:
                await asyncio.wait_for(stop.wait(), timeout=max(5.0, min(self.sc.check_interval_s, next_scan - time.time())))
            except asyncio.TimeoutError:
                pass


async def run_swing_scan(cfg: AppConfig) -> int:
    """One-off scan printed to the console (no Telegram, no state change)."""
    pass  # (bundled) from qse.exchange.rest import BinanceRest

    rest = BinanceRest(cfg.binance)
    eng = SwingEngine(cfg, rest)
    now = int(time.time() * 1000)
    try:
        new, snaps = await eng.scan_once(now, publish=False)
    except Exception as e:  # network / exchange errors: explain instead of a traceback
        print(f"4h swing scan failed: {str(e)[:300]}")
        if "451" in str(e):
            print("HTTP 451: Binance blocks this network location. Run it from a network that can reach Binance.")
        return 1
    finally:
        await rest.close()
    print(f"\n4h swing scan — {fmt_ts(now)} — universe {len(snaps)} symbols (direction: {cfg.swing.direction})")
    print("Signals on the last closed 4h bar:" if new else "No new signal on the last closed 4h bar.")
    for s in new:
        print(f"  {s.symbol:14s} {'SHORT' if s.direction < 0 else 'LONG'} entry {s.entry:.6g} stop {s.stop:.6g} "
              f"TP1 {s.tp1:.6g} TP2 {s.tp2:.6g}")
    lvl = cfg.swing.rsi_short_level
    watch = sorted([x for x in snaps if x.get("downtrend") and math.isfinite(x.get("rsi", math.nan)) and x["rsi"] > lvl],
                   key=lambda x: x["rsi"])
    print(f"\nWatchlist — 4h downtrend with RSI above {lvl:.0f} (a SHORT fires when a 4h bar closes back at/below {lvl:.0f}):")
    for x in watch[:15]:
        print(f"  {x['symbol']:14s} RSI {x['rsi']:5.1f}  price {x['price']:.6g}")
    if not watch:
        print("  (none right now)")
    dn = sum(1 for x in snaps if x.get("downtrend"))
    print(f"\nMarket breadth: {dn}/{len(snaps)} symbols in a 4h downtrend.")
    return 0


# ==================================================================================================
# qse.core.app
# Live application orchestrator.
# ==================================================================================================

def five_minute_policy(cfg: AppConfig) -> str:
    """One line on which 5m signals reach Telegram (logged and sent to the admin chat at start-up)."""
    n_proven = sum(1 for r in STRATEGY_RECORD.values() if r.get("proven"))
    if cfg.telegram.send_observations:
        txt = ("5m: observations are sent too (telegram.send_observations=true): unproven strategies and negative "
               "expected value, with warning banners")
    else:
        txt = (f"5m: only trade candidates are sent (proven strategy and calibrated EV >= 0); {n_proven} of "
               f"{len(STRATEGY_RECORD)} 5m strategies are proven, the rest are tracked as observations, not sent")
    if cfg.planning.risk.min_ev_r < 0:
        txt += f" · planning.risk.min_ev_r={cfg.planning.risk.min_ev_r:g} lets negative-EV plans through the EV filter"
    return txt

class LiveApp:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.rest = BinanceRest(cfg.binance)
        self.md = MarketDataEngine(cfg, self.rest)
        self.scanner = Scanner(cfg, self.rest)
        self.calendar = EventCalendar(cfg.market_risk.events_file)
        self.builder = ContextBuilder(cfg, self.calendar)
        self.registry = ModelRegistry(cfg.learning.models_dir)
        self.pipeline = SignalPipeline(cfg, self.builder, self.registry.load_active())
        self.portfolio = PortfolioManager(cfg.portfolio, self._returns)
        self.db = Database(cfg.database.path)
        self.tg = TelegramManager(cfg.telegram)
        self.health = HealthMonitor(cfg.health)
        self.signals = SignalManager(cfg, self.pipeline, self.portfolio, self.db, self.tg, self._micro_ok, on_drift=self._on_drift,
                                     shadow_fn=self._shadow, book_fn=self._book)
        self.swing = SwingEngine(cfg, self.rest, self.tg, self.db) if cfg.swing.enabled else None
        self.top: list[str] = []
        self.eval_q: asyncio.Queue[tuple[str, int]] = asyncio.Queue()
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task] = []
        self.eval_stats = {"evaluations": 0, "skipped_data": 0, "last_eval_ms": 0.0, "plans": 0}
        self._ws_down_since: dict[str, float] = {}

    # ------------------------------------------------------------------ lifecycle
    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        for s in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(s, self._stop.set)
            except NotImplementedError:  # pragma: no cover (Windows)
                pass
        if not self.tg.enabled:
            log.warning("Telegram disabled or not configured: signals will only be logged")
        log.info("starting QSE live engine", extra={"data": {"model": self.registry.active_version() or "prior (uncalibrated)",
                                                             "publish_mode": self.cfg.telegram.publish_mode, "shadow": self._shadow(),
                                                             "lite_streams": self.md.lite,
                                                             "movers_n": self.cfg.scanner.movers_n,
                                                             "swing_4h": self.cfg.swing.enabled}})
        if self._shadow():
            log.warning("SHADOW MODE: signals are tracked and stored but NOT sent to Telegram "
                        "(no validated calibration model; run `python main.py backtest` or set telegram.publish_mode)")
        five_m_note = five_minute_policy(self.cfg)
        log.info(five_m_note)
        await self.db.init()
        await self.tg.start()
        self._register_health()
        await self.health.start()
        self.md.bar_callbacks.append(self._on_bar)
        self.md.trade_callbacks.append(self._on_trade)
        await self.md.start()
        await self.signals.restore()
        for sym in self.signals.pinned_symbols() | set(self.cfg.scanner.context_symbols):
            await self.md.add_symbol(sym)
        self._tasks = [
            asyncio.create_task(self._scan_loop(), name="scanner"),
            asyncio.create_task(self._eval_worker(), name="evaluator"),
            asyncio.create_task(self._housekeeping(), name="housekeeping"),
        ]
        if self.swing is not None:
            await self.swing.start()
            self._tasks.append(asyncio.create_task(self.swing.run(self._stop), name="swing"))
        self.tg.admin("QSE live engine started · " + five_m_note)
        await self._stop.wait()
        await self.shutdown()

    async def shutdown(self) -> None:
        log.info("shutting down")
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await self.md.stop()
        await self.health.stop()
        await self.tg.stop()
        await self.db.close()
        await self.rest.close()
        log.info("shutdown complete")

    # ------------------------------------------------------------------ callbacks
    def _on_bar(self, sym: str, tf: Timeframe, bar: Bar) -> None:
        ts = bar.close_time + 1
        if tf is Timeframe.M1:
            asyncio.ensure_future(self.signals.on_minute(sym, bar.close, ts))
        elif tf is Timeframe.M5:
            asyncio.get_running_loop().call_later(self.cfg.analysis.eval_delay_s, self.eval_q.put_nowait, (sym, ts))

    def _on_trade(self, sym: str, tr: Trade) -> None:
        self.signals.on_trade(sym, tr.ts, tr.price)

    def _micro_ok(self, sig: Signal) -> bool:
        sd = self.md.symbols.get(sig.symbol)
        if sd is None:
            return False
        mc = self.builder.micro.confirm(sd.series[Timeframe.M1].view(120), sig.d, sig.plan.setup.poi,
                                        sd.flow.recent(30) if sd.flow else None, sd.book)
        return mc.confirmed

    def _returns(self, sym: str, ts: int) -> np.ndarray | None:
        sd = self.md.symbols.get(sym)
        if sd is None or len(sd.series[Timeframe.M5]) < 40:
            return None
        return log_returns(sd.series[Timeframe.M5].view(self.cfg.portfolio.corr_window_bars + 1).c)

    def _book(self, sym: str):
        sd = self.md.symbols.get(sym)
        return sd.book_ticker if sd is not None else None

    def _shadow(self) -> bool:
        mode = self.cfg.telegram.publish_mode
        if mode == "shadow":
            return True
        if mode == "calibrated_only":
            return isinstance(self.pipeline.risk.model, PriorModel)
        return False

    def _on_drift(self, strategy: str) -> None:
        prev = self.registry.rollback(f"drift detected on {strategy}")
        self.pipeline.set_model(self.registry.load_active())
        msg = f"⚠️ Model drift detected ({strategy}); rolled back to {prev or 'prior (uncalibrated)'}"
        log.warning(msg)
        self.tg.admin(msg)

    # ------------------------------------------------------------------ evaluation
    async def _eval_worker(self) -> None:
        cfg = self.cfg
        while True:
            sym, ts = await self.eval_q.get()
            sd = self.md.symbols.get(sym)
            if sd is None:
                continue
            now = int(time.time() * 1000) + self.rest.server_time_offset_ms
            issues = self.md.data_issues(sym, now)
            m1_last = sd.series[Timeframe.M1].last_open_time + 60_000
            if m1_last < ts:
                issues.append("1m bar for this 5m close not received")
            if issues:
                self.eval_stats["skipped_data"] += 1
                log.info("evaluation skipped (data integrity)", extra={"data": {"symbol": sym, "issues": issues}})
                continue
            t0 = time.perf_counter()
            try:
                btc = self.md.symbols.get(cfg.market_risk.btc_symbol)
                eth = self.md.symbols.get(cfg.market_risk.eth_symbol)
                spread = sd.book_ticker.spread_bps if sd.book_ticker else None
                live_px = sd.last_price if now - sd.last_price_ts < 10_000 else None
                ctx = self.builder.build(sd, btc, eth, live_price=live_px, spread_bps=spread, live=True,
                                         exchange_degraded=self.health.degraded, degraded_reason=self.health.degraded_reason)
                if ctx is None:
                    continue
                mover_chg = self.scanner.movers.get(sym)
                if mover_chg is not None:
                    ctx.tags.add("mover")
                res = self.pipeline.evaluate(ctx, now)
                if mover_chg is not None:
                    for p in res.plans:
                        p.setup.meta["mover"] = True
                        p.setup.meta["mover_chg"] = round(mover_chg, 2)
                if sym not in self.top:
                    res.plans = []  # symbols kept only for tracking open signals do not generate new ones
                self.eval_stats["plans"] += len(res.tradable())
                await self.signals.on_evaluation(res, now)
            except Exception:
                log.exception("evaluation failed for %s", sym)
            finally:
                self.eval_stats["evaluations"] += 1
                self.eval_stats["last_eval_ms"] = round((time.perf_counter() - t0) * 1000, 1)
            await asyncio.sleep(0)

    # ------------------------------------------------------------------ scanner
    async def _scan_loop(self) -> None:
        sc = self.cfg.scanner
        n_perp = sum(1 for i in self.md.infos.values() if i.status == "TRADING" and i.contract_type == "PERPETUAL")
        need = max(1, min(50, int(0.8 * n_perp)))
        for _ in range(30):  # wait for the all-market ticker stream
            if len(self.md.tickers) >= need:
                break
            await asyncio.sleep(1.0)
        if len(self.md.tickers) < need:
            try:
                for d in await self.rest.tickers_24h():
                    self.md.tickers[d["symbol"]] = {"symbol": d["symbol"], "last": float(d["lastPrice"]), "open": float(d["openPrice"]),
                                                    "high": float(d["highPrice"]), "low": float(d["lowPrice"]),
                                                    "quote_volume": float(d["quoteVolume"]), "volume": float(d["volume"]),
                                                    "trades": int(d.get("count", 0)), "change_pct": float(d["priceChangePercent"]), "ts": 0}
            except Exception:
                log.exception("REST ticker fallback failed")
        last_full = 0.0
        while True:
            try:
                if time.monotonic() - last_full >= sc.full_interval_s or not self.top:
                    pinned = self.signals.pinned_symbols()
                    top, added, removed = await self.scanner.scan(self.md.infos, self.md.tickers, pinned)
                    last_full = time.monotonic()
                    for s in sorted(added):
                        await self.md.add_symbol(s)
                    keep = pinned | set(sc.context_symbols) | set(top)
                    for s in sorted(removed):
                        if s not in keep:
                            await self.md.remove_symbol(s)
                    self.top = top
                    await self.db.kv_set("scanner_top", {"ts": int(time.time() * 1000), "top": top,
                                                         "rows": [{"s": r.symbol, "score": round(r.score, 3), "excluded": r.excluded,
                                                                   "atr_pct": r.atr_pct, "rvol": r.rvol, "spread_bps": r.spread_bps}
                                                                  for r in self.scanner.last_rows[:60]]})
                    log.info("scanner TOP updated", extra={"data": {"top": [s for s in top if s not in self.scanner.movers],
                                                                    "movers": self.scanner.movers,
                                                                    "added": sorted(added), "removed": sorted(removed)}})
            except Exception:
                log.exception("scanner iteration failed")
            await asyncio.sleep(sc.fast_interval_s)

    # ------------------------------------------------------------------ housekeeping / health
    async def _housekeeping(self) -> None:
        while True:
            await asyncio.sleep(60)
            self.calendar.reload()
            for sym in self.signals.pinned_symbols():
                if sym not in self.md.symbols:
                    await self.md.add_symbol(sym)

    def _register_health(self) -> None:
        h = self.health
        h.register("ws", self.md.ws.health)
        h.register("rest", lambda: dict(self.rest.stats, weight_usage=round(self.rest.weights.usage, 3),
                                        breakers={k: b.state for k, b in self.rest.breakers.items()}))
        h.register("market_data", lambda: {"symbols": len(self.md.symbols), "degraded": dict(self.md.degraded),
                                           "books_synced": sum(1 for b in self.md.books.values() if b.synced)})
        h.register("signals", self.signals.snapshot)
        h.register("telegram", lambda: dict(self.tg.stats))
        h.register("db", lambda: dict(self.db.stats))
        h.register("scanner", lambda: {"top": self.top, "last_scan": self.scanner.last_scan_ts})
        h.register("evaluator", lambda: dict(self.eval_stats, queue=self.eval_q.qsize()))
        h.register("model", lambda: {"active": self.registry.active_version() or "prior"})

        def ws_check() -> tuple[bool, str]:
            now = time.monotonic()
            for c in self.md.ws.conns:
                if not c.stats.connected:
                    t0 = self._ws_down_since.setdefault(c.name, now)
                    if now - t0 > 30:
                        return False, f"websocket {c.name} down {now - t0:.0f}s"
                else:
                    self._ws_down_since.pop(c.name, None)
            return True, ""

        def data_check() -> tuple[bool, str]:
            now = int(time.time() * 1000)
            syms = list(self.md.symbols)
            if not syms:
                return True, ""
            bad = [s for s in syms if self.md.data_issues(s, now)]
            btc = self.cfg.market_risk.btc_symbol
            if btc in self.md.symbols and self.md.data_issues(btc, now):
                return False, "BTC context data unavailable"
            if len(bad) / len(syms) > self.cfg.health.degraded_symbol_fraction:
                return False, f"{len(bad)}/{len(syms)} symbols with data issues"
            return True, ""

        h.add_check(ws_check)
        h.add_check(data_check)
        h.on_degraded_change.append(lambda bad, why: self.tg.admin(("⚠️ DEGRADED: " + why) if bad else "✅ Engine healthy again"))


async def run_scan_once(cfg: AppConfig) -> int:
    rest = BinanceRest(cfg.binance)
    try:
        infos = await rest.exchange_info()
        tickers = {}
        for d in await rest.tickers_24h():
            tickers[d["symbol"]] = {"symbol": d["symbol"], "last": float(d["lastPrice"]), "open": float(d["openPrice"]),
                                    "high": float(d["highPrice"]), "low": float(d["lowPrice"]), "quote_volume": float(d["quoteVolume"]),
                                    "volume": float(d["volume"]), "trades": int(d.get("count", 0)),
                                    "change_pct": float(d["priceChangePercent"]), "ts": 0}
        sc = Scanner(cfg, rest)
        top, _, _ = await sc.scan(infos, tickers, set())
        print(f"{'symbol':16s} {'score':>6s} {'ATR%15m':>8s} {'RVOL':>6s} {'spread':>7s}  excluded")
        for r in sorted(sc.last_rows, key=lambda r: -r.score)[:40]:
            print(f"{r.symbol:16s} {r.score:6.3f} {r.atr_pct:8.3f} {r.rvol:6.2f} {r.spread_bps:7.2f}  {r.excluded}")
        quality = [s for s in top if s not in sc.movers]
        print(f"TOP ({len(quality)}/{cfg.scanner.top_n}):", ", ".join(quality))
        if len(quality) < cfg.scanner.top_n:
            print(f"Only {len(quality)} symbols passed the liquidity / spread / depth / volatility filters right now "
                  "(reasons in the last column above).")
        if sc.movers:
            print("MOVERS (24h):", ", ".join(f"{s} {c:+.1f}%" for s, c in sc.movers.items()))
        rejected = [r for r in sc.last_rows if r.mover and r.mover_excluded]
        if rejected:
            print("Movers not taken:", ", ".join(f"{r.symbol} {r.change_pct:+.1f}% ({r.mover_excluded})" for r in rejected[:12]))
        return 0
    finally:
        await rest.close()


# ==================================================================================================
# main
# QSE command line.
# ==================================================================================================

#!/usr/bin/env python3




CONFIG_CANDIDATES = ("config/config.yaml", "config/config.json", "config.yaml", "config.json")


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="qse", description="Binance USDT-M Futures 5m Quant Signal Engine")
    ap.add_argument("--config", default=None, help="YAML/JSON config file (default: auto-detect, else built-in defaults)")
    ap.add_argument("--home", default=None, help="working directory (default: the folder of this file)")
    sub = ap.add_subparsers(dest="cmd")
    sub.add_parser("live", help="run the live signal engine")
    sub.add_parser("scan", help="one-off dynamic TOP-N scan (needs exchange access)")
    sub.add_parser("swing-scan", help="one-off 4h swing scan: signals on the last closed 4h bar + watchlist")
    sub.add_parser("setup", help="Telegram setup wizard (writes .env)")
    sub.add_parser("test-telegram", help="send a Telegram test message")
    sub.add_parser("menu", help="interactive menu")
    b = sub.add_parser("backtest", help="historical replay + walk-forward + calibration report")
    b.add_argument("--start", required=True)
    b.add_argument("--end", required=True)
    b.add_argument("--symbols", default="", help="comma separated fixed universe (default: survivorship-aware archive TOP)")
    b.add_argument("--out", default="reports/latest")
    b.add_argument("--workers", type=int, default=0)
    r = sub.add_parser("report", help="re-run portfolio phase / walk-forward from saved records")
    r.add_argument("--records", required=True)
    r.add_argument("--start", required=True)
    r.add_argument("--end", required=True)
    r.add_argument("--out", default="reports/rerun")
    m = sub.add_parser("model", help="calibration model registry")
    m.add_argument("action", choices=["list", "rollback", "activate", "prior"])
    m.add_argument("version", nargs="?")
    return ap


def run_command(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    lc = cfg.logging
    setup_logging(lc.level, lc.json_format, lc.file if args.cmd == "live" else None, lc.max_bytes, lc.backup_count)

    if args.cmd == "backtest":
        pass  # (bundled) from qse.backtest.runner import run

        syms = [s.strip().upper() for s in args.symbols.split(",") if s.strip()] or None
        path = run(cfg, args.start, args.end, syms, args.out, args.workers)
        print(f"report: {path}")
        return 0
    if args.cmd == "report":
        pass  # (bundled) from qse.backtest.runner import run

        path = run(cfg, args.start, args.end, None, args.out, records_path=args.records)
        print(f"report: {path}")
        return 0
    if args.cmd == "model":
        pass  # (bundled) from qse.learning.registry import ModelRegistry

        reg = ModelRegistry(cfg.learning.models_dir)
        if args.action == "list":
            print(f"active model: {reg.active_version() or 'none (prior, uncalibrated)'}")
            for h in reg._read().get("history", []):
                val = h.get("validation", {})
                print(f"  {h.get('version')}  activated={h.get('activated')}  holdout_passed={val.get('passed')}"
                      f"  train_n={val.get('train', {}).get('n')}")
        elif args.action == "rollback":
            print("active:", reg.rollback("manual rollback"))
        elif args.action == "activate":
            reg.set_active(args.version)
            print("active:", args.version)
        else:
            reg.set_active(None)
            print("active: prior (uncalibrated)")
        return 0
    if args.cmd == "scan":
        pass  # (bundled) from qse.core.app import run_scan_once

        return asyncio.run(run_scan_once(cfg))
    if args.cmd == "swing-scan":
        pass  # (bundled) from qse.swing.engine import run_swing_scan

        return asyncio.run(run_swing_scan(cfg))
    if args.cmd == "setup":
        setup_telegram(cfg)
        return 0
    if args.cmd == "test-telegram":
        return 0 if send_test_message(cfg) else 1
    if args.cmd == "live":
        pass  # (bundled) from qse.core.app import LiveApp

        app = LiveApp(cfg)
        try:
            asyncio.run(app.run())
        except KeyboardInterrupt:
            pass
        return 0
    return 1


def main(argv: list[str] | None = None) -> int:
    ap = build_parser()
    args = ap.parse_args(argv)
    home = Path(args.home) if args.home else Path(sys.argv[0] or __file__).resolve().parent
    if home.is_dir():
        os.chdir(home)
    if args.config is None:
        args.config = next((c for c in CONFIG_CANDIDATES if Path(c).is_file()), None)
    if args.cmd in (None, "menu"):
        interactive = bool(sys.stdin) and sys.stdin.isatty()
        if args.cmd is None and not interactive and not hasattr(sys, "getandroidapilevel"):
            ap.print_help()  # no terminal attached and no command: print usage instead of waiting for input
            return 0

        def sub_command(argv_list: list[str]) -> int:
            sub_args = ap.parse_args((["--config", args.config] if args.config else []) + argv_list)
            return run_command(sub_args)

        return run_menu(args.config, sub_command)
    return run_command(args)


if __name__ == "__main__":
    sys.exit(main())
