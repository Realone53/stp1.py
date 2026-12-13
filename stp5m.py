#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""STP5M — Binance USDT-M Futures 5m LONG/SHORT signal engine (single file, class based).

ANALYSIS AND TELEGRAM SIGNALS ONLY. This file contains no code that places, modifies or cancels
orders on Binance and never reads account balances. Only public market data is used.

Commands (no argument opens a menu, handy on Android / Pydroid 3):
    python stp5m.py live                      real-time engine (WebSocket + Telegram)
    python stp5m.py research --start 2026-03-01 --split 2026-08-01 --end 2026-11-30
                                              downloads Binance archive data, tests every strategy alone,
                                              dev/holdout + walk-forward, writes the report and the approvals
    python stp5m.py confluence [--write-approvals]
                                              pre-registered study of the v2 confluence engines (15m liquidity
                                              sweep + micro BOS, 15m trend breakout/retest, 15m Bat/AB=CD PRZ):
                                              dev walk-forward 2026-03..11, untouched holdout 2025-07..12
    python stp5m.py adaptive [--write-scorecard]
                                              walk-forward test of the live publishing policy (learning quality
                                              gate over all 18 detectors), 2025-07..12 + 2026-03..11
    python stp5m.py backtest --start ... --end ... [--strategy NAME]
    python stp5m.py report                    shadow / published signal outcomes stored in SQLite
    python stp5m.py setup                     change Telegram token / chat id (secrets.json or .env)
    python stp5m.py check [--send-test]       where credentials come from (masked); bot / chat / API check
    python stp5m.py selftest                  built-in checks (no network)

Two signal sources:
  FLOW engine (default publisher, ~34 signals/day): buyer/seller flow and positioning (taker delta, CVD, volume,
      open interest, top-trader and global long/short ratios, order-book imbalance, funding, BTC residual) ->
      ridge model of the next hour's move in ATR units -> causal daily threshold (previous 7 days) -> market entry,
      3 ATR stop, 1.5x stop target, 2 h time exit -> followed on 1m bars, net R after costs -> Telegram + SQLite.
      Holdout (2025-07..12 + 2026-09..11, costs included): -0.022R per trade, 47.6% wins: NO profit evidence
      (reports/flow_research/report.md).
  Pattern detectors (shadow by default): causal features (structure, regime, liquidity, order flow) ->
      independent strategy detectors -> trade planner -> per-strategy score -> publishing policy ("shadow":
      tracked, not sent; "adaptive" learning quality gate; "approved"; "all") -> state machine (shared by the live
      engine and the backtest).
Both write to SQLite; a daily results message covers both.

Requires: Python >= 3.10 and numpy. Optional: websockets, certifi, orjson.
"""

# ====================================== USER SETTINGS ============================================
# Credentials are NOT written in this file. They are read, in this order (the first one found wins), from
#   1) environment variables,
#   2) `secrets.json` next to this script (or the file given with --secrets), e.g.
#        {"TELEGRAM_BOT_TOKEN": "123456:ABC...", "TELEGRAM_CHAT_ID": "-100123456789"}
#   3) the `.env` file next to this script (KEY=VALUE lines),
# with the same names stp1.py uses:
#     TELEGRAM_BOT_TOKEN=123456:ABC...        (or QSE_TELEGRAM_BOT_TOKEN)
#     TELEGRAM_CHAT_ID=-100123456789          (or QSE_TELEGRAM_CHAT_ID)
#     TELEGRAM_ADMIN_CHAT_ID=...              optional: start-up / error notices
#     BINANCE_API_KEY=...                     optional: not needed, only public data is used
# Other keys in secrets.json (for example BINANCE_API_SECRET) are ignored and never loaded: this program
# has no order / account code. `python stp5m.py check` shows where each value came from (masked) and
# verifies the bot and the chat; `python stp5m.py setup` changes the token / chat id in the file that
# already holds them (secrets.json if it exists, otherwise .env).
# Any setting in the Settings classes below can be overridden in `stp5m_config.json`, e.g.
#     {"universe": {"top_n": 20}, "telegram": {"send_unapproved": false}, "engine": {"max_active": 6}}
# Flow engine (default Telegram publisher), e.g. {"flow": {"per_day_raw": 160, "publish": true}}:
#     per_day_raw 120 -> ~26 signals/day, 160 -> ~34/day · "publish": false keeps them in SQLite only ·
#     "enabled": false turns the engine off
# Pattern-detector policy, e.g. {"quality": {"policy": "adaptive", "ev_min": 0.05}}:
#     "shadow" (default) tracked only · "adaptive" learning quality gate · "approved" research approvals only ·
#     "all" every setup
# =================================================================================================

from __future__ import annotations

import argparse
import asyncio
import base64
import contextlib
import csv
import dataclasses
import enum
import gzip
import heapq
import hashlib
import html
import io
import json
import logging
import logging.handlers
import math
import os
import random
import socket
import sqlite3
import ssl
import struct
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
import zipfile
import zlib
from collections import Counter, defaultdict, deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Optional

import numpy as np

try:  # optional, faster JSON
    import orjson as _orjson

    def jloads(b: bytes | str) -> Any:
        return _orjson.loads(b)
except ImportError:  # pragma: no cover - optional dependency
    def jloads(b: bytes | str) -> Any:
        return json.loads(b)

VERSION = "1.0.0"
HERE = Path(__file__).resolve().parent
ENV_FILE = HERE / ".env"
SECRETS_FILE = HERE / "secrets.json"
CONFIG_FILE = HERE / "stp5m_config.json"
DEFAULT_DB = HERE / "stp5m_data" / "stp5m.sqlite3"
DEFAULT_CACHE = HERE / "stp5m_data" / "archive"

MIN1 = 60_000
MIN5 = 300_000
MIN15 = 900_000
HOUR = 3_600_000
H4 = 14_400_000
DAY = 86_400_000

log = logging.getLogger("stp5m")


# =================================================================================================
# Settings
# =================================================================================================

@dataclass
class BinanceSettings:
    rest_url: str = "https://fapi.binance.com"
    # Binance routes futures streams by type (legacy /ws and /stream paths were retired in 2026):
    ws_public_url: str = "wss://fstream.binance.com/public"   # depth, bookTicker
    ws_market_url: str = "wss://fstream.binance.com/market"   # kline, aggTrade, markPrice
    api_key: str = ""
    timeout_s: float = 10.0
    max_weight_per_min: int = 1800       # Binance limit is 2400 / min per IP; stay well below
    max_streams_per_conn: int = 120
    stale_stream_s: float = 30.0         # a connection with no message for this long is restarted
    proactive_reconnect_h: float = 23.0  # Binance closes connections after 24 h
    depth_snapshot_limit: int = 1000


@dataclass
class TelegramSettings:
    enabled: bool = True
    bot_token: str = ""
    chat_id: str = ""
    admin_chat_id: str = ""
    api_base: str = "https://api.telegram.org"
    min_interval_s: float = 1.1          # per chat
    max_per_minute: int = 18             # Telegram allows ~20 / min in groups
    max_attempts: int = 6
    send_unapproved: bool = False        # True: strategies without evidence are sent with a warning banner
    send_updates: bool = True            # fill / TP / SL / cancel follow-ups (as replies)


@dataclass
class UniverseSettings:
    top_n: int = 20
    refresh_min: float = 15.0
    min_quote_volume: float = 20e6       # 24 h USDT volume
    max_spread_bps: float = 8.0
    min_range_pct: float = 0.0           # optional 24 h high-low range filter (0 = off, as in the research)
    max_range_pct: float = 0.0           # 0 = off
    min_listing_days: int = 14
    keep_rank: int = 30                  # hysteresis: a member stays until it falls below this rank
    underlying_types: list[str] = field(default_factory=lambda: ["COIN"])  # crypto only (no TradFi perps)
    exclude: list[str] = field(default_factory=lambda: ["USDCUSDT", "BTCDOMUSDT"])
    context_symbol: str = "BTCUSDT"


@dataclass
class CostSettings:
    maker_fee: float = 0.0002            # Binance USDT-M VIP0
    taker_fee: float = 0.0005
    stop_slippage_bps: float = 3.0       # stops / time exits are market orders
    market_slippage_bps: float = 2.0
    trade_through_bps: float = 1.0       # a limit counts as filled only when price trades THROUGH it
    backtest_spread_bps: float = 2.0     # ASSUMPTION: the archive has no 2026 spread history


@dataclass
class PlanSettings:
    max_cost_r: float = 0.20             # fees + slippage of a stopped trade must stay below 0.20 R
    min_tp1_net_r: float = 0.8           # TP1 net of costs must pay at least 0.8 R, otherwise rejected
    min_tp_gap_r: float = 0.5            # TP2 / TP3 must be at least 0.5 R beyond the previous target
    min_target_r: float = 0.15           # liquidity closer than this is noise, not TP1
    stop_buffer_atr: float = 0.10
    stop_spread_mult: float = 2.0
    min_stop_atr: float = 0.5
    max_stop_atr: float = 5.0
    arm_distance_atr: float = 1.2        # the limit is published only when price is this close (no chasing)
    runaway_frac: float = 0.8            # cancel an unfilled signal once price covered 80 % of the way to TP1
    max_hold_min: int = 720
    level_merge_atr: float = 0.25
    target_front_atr: float = 0.08       # targets sit in front of the liquidity, not on it


@dataclass
class EngineSettings:
    max_active: int = 6
    max_per_direction: int = 4
    cooldown_after_stop_min: int = 30
    micro_confirm_max_1m: int = 6
    data_stale_s: float = 90.0
    history_5m: int = 2400               # >= the research warm-up (8 days of 5m bars)
    history_1m: int = 600
    history_15m: int = 700
    history_1h: int = 600
    oi_poll_s: float = 300.0
    use_trades: bool = False             # aggTrade stream for signals in play: fills / stops / targets in true order
    depth_stream: str = "depth@500ms"
    depth_sample_s: float = 30.0         # same cadence as the archive's bookDepth snapshots
    health_log_s: float = 60.0
    db_path: str = str(DEFAULT_DB)
    log_file: str = str(HERE / "stp5m_data" / "stp5m.log")
    log_level: str = "INFO"


@dataclass
class QualitySettings:
    """Live publishing policy (pre-registered in reports/adaptive_research/preregistration.md).
    adaptive: a setup is sent when the learning scorecard's expected net R for it (strategy/direction ->
              regime -> coin, recent trades weigh more) reaches the threshold; a run of losing SENT signals
              raises the threshold automatically (brake), recovered results lower it again.
    approved: only strategies that passed the research holdout test (plus `telegram.send_unapproved`).
    all:      every setup that passes the trade planner (no quality gate).
    shadow:   (default) no pattern-detector signal is sent; every setup is still tracked as a shadow trade and the
              gate keeps learning. Telegram signals come from the flow engine (FlowSettings) instead, which
              measured -0.02R per trade on its holdout versus -0.20R for the gated detectors."""
    policy: str = "shadow"
    half_life_days: float = 90.0         # a trade closed 90 days ago counts half as much as one closed now
    shrink_k: float = 30.0               # small samples are pulled toward the parent cell (in trades)
    ev_min: float = 0.05                 # send when the expected net R per filled trade is at least this
    brake_window: int = 40               # the last N closed SENT trades drive the brake
    brake_levels: list[list[float]] = field(default_factory=lambda: [[-0.15, 0.05], [-0.30, 0.10]])
    grade_a: float = 0.15
    grade_b: float = 0.10
    daily_report: bool = True            # Telegram summary of the sent signals' results once a day (UTC)
    daily_report_hour_utc: int = 0


@dataclass
class FlowSettings:
    """Flow engine (pre-registered: reports/flow_research/preregistration.md; result: report.md).
    A ridge model on 41 order-flow / positioning / order-book / BTC-context features predicts the next hour's move
    in ATR units. A causal daily threshold keeps the rate near `per_day_raw` candidates per day (about 34 signals
    per day after the one-open-signal-per-coin rule). Market entry after the 5m close, stop `stop_atr` x ATR,
    target `target_x` x the stop distance, exit at market after `hold_bars` 5m bars."""
    enabled: bool = True
    publish: bool = True                 # send flow signals to Telegram (False: tracked in SQLite only)
    per_day_raw: float = 160.0           # holdout: 120 -> 26 signals/day, 160 -> 34 signals/day (same mean R)
    window_days: int = 7                 # the threshold comes from the previous 7 days of predictions
    atr_min_bps: float = 40.0            # 5m ATR >= 0.40 %: keeps costs a small part of the stop distance
    stop_atr: float = 3.0
    target_x: float = 1.5
    hold_bars: int = 24                  # 2 hours
    metrics_delay_min: int = 15          # a metrics row stamped T is used from T + 15 min (see the research report)
    metrics_pages: int = 2               # 2 x 500 rows of 5m metrics history at start (>= 3 days for the z-scores)
    poll_s: float = 300.0
    log_round: bool = True               # one INFO line per 5m close: threshold, strongest coins, decisions


@dataclass
class ResearchSettings:
    cache_dir: str = str(DEFAULT_CACHE)
    archive_url: str = "https://data.binance.vision"
    top_n: int = 20
    warmup_days: int = 8
    workers: int = 0
    use_book_depth: bool = True
    score_grid: list[float] = field(default_factory=lambda: [0.0, 50.0, 55.0, 60.0, 65.0, 70.0, 75.0])
    min_dev_regime_n: int = 30
    min_dev_n: int = 60
    min_holdout_n: int = 100
    strategies: list[str] = field(default_factory=list)   # detectors used by a research run (empty = all)
    # perpetuals on non-crypto underlyings (stocks, ETFs, metals, oil) seen in the archive's volume
    # ranking; the archive does not record the underlying type, so they are listed here explicitly.
    tradfi: list[str] = field(default_factory=lambda: [
        "XAUUSDT", "XAGUSDT", "CLUSDT", "BZUSDT", "MUUSDT", "SNDKUSDT", "SKHYNIXUSDT", "SKHYUSDT", "SOXLUSDT",
        "KORUUSDT", "SPCXUSDT", "EWYUSDT", "DRAMUSDT", "NFLXUSDT", "AMDLUSDT", "INXUSDT", "TSLAUSDT", "NVDAUSDT",
        "AAPLUSDT", "MSTRUSDT", "COINUSDT", "HOODUSDT", "CRCLUSDT", "METAUSDT", "GOOGLUSDT", "AMZNUSDT",
        "MSFTUSDT", "QQQUSDT", "SPYUSDT", "PLTRUSDT", "AMDUSDT", "INTCUSDT", "XPTUSDT", "XPDUSDT", "NATGASUSDT",
        "COPPERUSDT", "TQQQUSDT", "SQQQUSDT", "BABAUSDT", "ORCLUSDT", "AVGOUSDT", "TSMUSDT", "UNHUSDT",
        "GMEUSDT", "SPXUSDT_INDEX", "EWJUSDT", "BTCDOMUSDT", "USDCUSDT",
        # stock / ETF / pre-IPO perpetuals found in the 2026 ranking (weekend volume share < 6 %, stock tickers)
        "SAMSUNGUSDT", "MRVLUSDT", "MUUUSDT", "NBISUSDT", "SNXXUSDT", "AXTIUSDT", "CBRSUSDT", "IBMUSDT",
        "CRWVUSDT", "SOXSUSDT", "INTWUSDT", "BNCUSDT", "LITEUSDT", "AAOIUSDT", "ANTHROPICUSDT", "BMNRUSDT",
        "BACUSDT", "ASMLUSDT"])


@dataclass
class Settings:
    binance: BinanceSettings = field(default_factory=BinanceSettings)
    telegram: TelegramSettings = field(default_factory=TelegramSettings)
    universe: UniverseSettings = field(default_factory=UniverseSettings)
    costs: CostSettings = field(default_factory=CostSettings)
    plan: PlanSettings = field(default_factory=PlanSettings)
    engine: EngineSettings = field(default_factory=EngineSettings)
    research: ResearchSettings = field(default_factory=ResearchSettings)
    quality: QualitySettings = field(default_factory=QualitySettings)
    flow: FlowSettings = field(default_factory=FlowSettings)


_SECRET_ENV = {
    ("telegram", "bot_token"): ("QSE_TELEGRAM_BOT_TOKEN", "TELEGRAM_BOT_TOKEN"),
    ("telegram", "chat_id"): ("QSE_TELEGRAM_CHAT_ID", "TELEGRAM_CHAT_ID"),
    ("telegram", "admin_chat_id"): ("QSE_TELEGRAM_ADMIN_CHAT_ID", "TELEGRAM_ADMIN_CHAT_ID"),
    ("binance", "api_key"): ("QSE_BINANCE_API_KEY", "BINANCE_API_KEY"),
}


SECRET_NAMES = frozenset(n for names in _SECRET_ENV.values() for n in names)
# env name -> (kind, file name, value) for values this program loaded from a file. A name that is not here,
# or whose value was changed since, came from the real environment. Never printed or logged.
_CRED_SOURCE: dict[str, tuple[str, str, str]] = {}
_SOURCE_RANK = {"environment": 0, "secrets": 1, "dotenv": 2}


def load_dotenv(path: Path | str = ENV_FILE) -> None:
    """Minimal .env reader (KEY=VALUE). Variables already in the environment win."""
    p = Path(path)
    if not p.is_file():
        return
    for raw in p.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k, v = k.strip(), v.strip().strip('"').strip("'")
        if k and k not in os.environ:
            os.environ[k] = v
            _CRED_SOURCE[k] = ("dotenv", p.name, v)


def read_secrets_json(path: Path | str) -> dict[str, Any]:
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


def load_secrets_json(path: Path | str = SECRETS_FILE) -> list[str]:
    """Load the known credential names (see SECRET_NAMES) from a JSON secrets file into the environment.
    Variables already in the environment win. Every other key (e.g. BINANCE_API_SECRET) is NOT loaded;
    their names are returned so the caller can say that they are ignored."""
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


def update_secrets_json(values: dict[str, str], path: Path | str = SECRETS_FILE) -> None:
    """Set keys in a JSON secrets file, keeping every other key (and every other secret) untouched."""
    p = Path(path)
    data = read_secrets_json(p)
    data.update(values)
    tmp = p.with_name(p.name + ".tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    with contextlib.suppress(OSError):
        os.chmod(tmp, 0o600)
    os.replace(tmp, p)


def _origin(name: str) -> tuple[str, str]:
    """(kind, label) of an environment variable: loaded from secrets.json / .env, or set in the environment."""
    src = _CRED_SOURCE.get(name)
    if src and os.environ.get(name) == src[2]:
        return src[0], src[1]
    return "environment", "environment"


def resolve_secret(section: str, key: str) -> tuple[str, str]:
    """(value, source label) of a credential. Source order: environment > secrets.json > .env; within one
    source the QSE_ name is preferred over the plain name. ('', '') when it is not set anywhere."""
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


def update_env_file(values: dict[str, str], path: Path | str = ENV_FILE) -> None:
    """Set keys in .env, keeping every other line (and every other secret) untouched."""
    p = Path(path)
    lines = p.read_text(encoding="utf-8").splitlines() if p.is_file() else []
    done: set[str] = set()
    out = []
    for line in lines:
        k = line.split("=", 1)[0].strip() if "=" in line and not line.strip().startswith("#") else None
        if k in values:
            out.append(f"{k}={values[k]}")
            done.add(k)
        else:
            out.append(line)
    out += [f"{k}={v}" for k, v in values.items() if k not in done]
    p.write_text("\n".join(out) + "\n", encoding="utf-8")
    with contextlib.suppress(OSError):
        os.chmod(p, 0o600)


def _apply(obj: Any, data: dict[str, Any], path: str = "") -> None:
    for k, v in data.items():
        if not hasattr(obj, k):
            raise ValueError(f"unknown setting: {path}{k}")
        cur = getattr(obj, k)
        if dataclasses.is_dataclass(cur) and isinstance(v, dict):
            _apply(cur, v, f"{path}{k}.")
        elif isinstance(cur, bool):
            setattr(obj, k, bool(v))
        elif isinstance(cur, (int, float, str)):
            setattr(obj, k, type(cur)(v))
        else:
            setattr(obj, k, v)


def load_settings(config: Path | str | None = None, dotenv: Path | str | None = ENV_FILE,
                  secrets: Path | str | None = SECRETS_FILE) -> Settings:
    """Settings = defaults <- stp5m_config.json; credentials from environment > secrets.json > .env."""
    if secrets:
        load_secrets_json(secrets)
    if dotenv:
        load_dotenv(dotenv)
    s = Settings()
    p = Path(config) if config else CONFIG_FILE
    if p.is_file():
        _apply(s, json.loads(p.read_text(encoding="utf-8")))
        s.config_file = p.name
    elif config:
        raise FileNotFoundError(f"config file not found: {p}")
    for (sec, key) in _SECRET_ENV:
        val, _ = resolve_secret(sec, key)
        if val:
            setattr(getattr(s, sec), key, val)
    return s


_SECRET_WORDS = ("token", "secret", "key", "chat_id", "password")


def settings_diff(s: "Settings") -> list[str]:
    """'section.name=value' for every setting that differs from the defaults. Credentials are never listed."""
    base, out = Settings(), []
    for f in dataclasses.fields(s):
        cur, ref = getattr(s, f.name), getattr(base, f.name)
        if not dataclasses.is_dataclass(cur):
            continue
        for g in dataclasses.fields(cur):
            if (f.name, g.name) in _SECRET_ENV or any(w in g.name.lower() for w in _SECRET_WORDS):
                continue
            v, d = getattr(cur, g.name), getattr(ref, g.name)
            if v != d:
                out.append(f"{f.name}.{g.name}={v:g}" if isinstance(v, float) else f"{f.name}.{g.name}={v}")
    return out


def settings_line(s: "Settings") -> str:
    """Which config file was read and what it changed, so a wrongly named file is visible at once."""
    src = getattr(s, "config_file", None)
    head = f"ayar dosyası: {src} okundu" if src else f"ayar dosyası yok ({CONFIG_FILE.name} bulunamadı): varsayılan ayarlar"
    diffs = settings_diff(s)
    return head + (" · varsayılandan farklı: " + ", ".join(diffs) if diffs else " · tüm ayarlar varsayılan")


def mask(secret: str) -> str:
    """Never print a token / key in full."""
    if not secret:
        return "(not set)"
    return secret[:4] + "…" + secret[-2:] if len(secret) > 8 else "…"


def setup_logging(level: str = "INFO", file: str | None = None) -> None:
    root = logging.getLogger()
    for h in list(root.handlers):
        root.removeHandler(h)
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(name)s: %(message)s", "%Y-%m-%d %H:%M:%S")
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    root.addHandler(sh)
    if file:
        Path(file).parent.mkdir(parents=True, exist_ok=True)
        fh = logging.handlers.RotatingFileHandler(file, maxBytes=20_000_000, backupCount=3, encoding="utf-8")
        fh.setFormatter(fmt)
        root.addHandler(fh)
    root.setLevel(getattr(logging, level.upper(), logging.INFO))


# =================================================================================================
# Small utilities
# =================================================================================================

def now_ms() -> int:
    return int(time.time() * 1000)


def utc(ts_ms: int | float, fmt: str = "%Y-%m-%d %H:%M") -> str:
    return time.strftime(fmt, time.gmtime(ts_ms / 1000.0))


def parse_day(s: str) -> int:
    """'2026-03-01' -> epoch ms (UTC midnight)."""
    import calendar
    return int(calendar.timegm(time.strptime(s, "%Y-%m-%d")) * 1000)


def clamp(x: float, lo: float, hi: float) -> float:
    return lo if x < lo else hi if x > hi else x


def fnum(x: float | None, nd: int = 2) -> str:
    return "–" if x is None or (isinstance(x, float) and not math.isfinite(x)) else f"{x:+.{nd}f}"


def round_tick(p: float, tick: float, mode: str = "nearest") -> float:
    if tick <= 0:
        return p
    q = p / tick
    q = math.floor(q + 1e-9) if mode == "down" else math.ceil(q - 1e-9) if mode == "up" else round(q)
    nd = max(0, -int(math.floor(math.log10(tick)))) if tick < 1 else 0
    return round(q * tick, nd + 2)


def price_fmt(p: float | None, tick: float) -> str:
    if p is None:
        return "–"
    nd = max(0, -int(math.floor(math.log10(tick)))) if 0 < tick < 1 else 0
    return f"{p:.{nd}f}"


def estimate_tick(prices: np.ndarray) -> float:
    """Tick size from price data (the archive has no exchangeInfo). Smallest positive step seen."""
    p = np.unique(np.round(prices[np.isfinite(prices)][-5000:], 8))
    if p.size < 3:
        return 0.0
    d = np.diff(p)
    d = d[d > 0]
    if d.size == 0:
        return 0.0
    t = float(np.min(d))
    exp = math.floor(math.log10(t))
    return round(10 ** exp * max(1, round(t / 10 ** exp)), 12)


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
    """Network-level failure (DNS, TLS, timeout, reset). HTTP status codes are returned, not raised."""


def http_request(url: str, method: str = "GET", body: bytes | None = None, headers: dict[str, str] | None = None,
                 timeout: float = 10.0) -> tuple[int, dict[str, str], bytes]:
    """Blocking HTTP(S) request with the stdlib (works on Android). Returns (status, headers, body)."""
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    ctx = ssl_context() if url.startswith("https") else None
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as r:
            return r.status, {k.lower(): v for k, v in r.headers.items()}, r.read()
    except urllib.error.HTTPError as e:
        try:
            data = e.read()
        except Exception:
            data = b""
        return e.code, {k.lower(): v for k, v in (e.headers or {}).items()}, data
    except (urllib.error.URLError, TimeoutError, socket.timeout, ConnectionError, ssl.SSLError, OSError) as e:
        raise HttpError(f"{method} {redact_url(url)}: {e}") from e


def redact_url(url: str) -> str:
    """URL without query string and without the Telegram bot token (never logged)."""
    base = url.split("?")[0]
    i = base.find("/bot")
    if i >= 0:
        j = base.find("/", i + 4)
        base = base[:i] + "/bot***" + (base[j:] if j >= 0 else "")
    return base


# =================================================================================================
# Bars and causal indicators
# =================================================================================================

BAR_FIELDS = ("t", "o", "h", "l", "c", "v", "qv", "n", "tbv", "tbq")


class Bars:
    """Column store of klines. t = open time (ms). Taker buy volume is REAL exchange data (bar level)."""

    __slots__ = ("tf_ms", *BAR_FIELDS, "complete")

    def __init__(self, tf_ms: int, arrays: dict[str, np.ndarray] | None = None, complete: np.ndarray | None = None):
        self.tf_ms = tf_ms
        n = 0 if arrays is None else len(arrays["t"])
        for f in BAR_FIELDS:
            dt = np.int64 if f == "t" else np.float64
            setattr(self, f, np.asarray(arrays[f], dtype=dt) if arrays is not None else np.zeros(0, dt))
        self.complete = np.ones(n, bool) if complete is None else np.asarray(complete, bool)

    def __len__(self) -> int:
        return int(self.t.size)

    @property
    def close_time(self) -> np.ndarray:
        return self.t + self.tf_ms

    @classmethod
    def from_rows(cls, tf_ms: int, rows: Iterable[Iterable[Any]]) -> "Bars":
        """Binance kline rows: [open_time, o, h, l, c, v, close_time, qv, n, tbv, tbq, ignore]."""
        rows = list(rows)
        if not rows:
            return cls(tf_ms)
        a = np.array([[float(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5]), float(r[7]),
                       float(r[8]), float(r[9]), float(r[10])] for r in rows], dtype=np.float64)
        order = np.argsort(a[:, 0], kind="stable")
        a = a[order]
        keep = np.concatenate([[True], np.diff(a[:, 0]) > 0])
        a = a[keep]
        return cls(tf_ms, {f: a[:, i] for i, f in enumerate(BAR_FIELDS)})

    def slice(self, a: int, b: int | None = None) -> "Bars":
        return Bars(self.tf_ms, {f: getattr(self, f)[a:b] for f in BAR_FIELDS}, self.complete[a:b])

    def tail(self, n: int) -> "Bars":
        return self.slice(max(0, len(self) - n))

    def upto_close(self, t_close: int) -> "Bars":
        """Bars whose close time <= t_close (what is known at that moment)."""
        k = int(np.searchsorted(self.t + self.tf_ms, t_close, side="right"))
        return self.slice(0, k)

    def concat(self, other: "Bars") -> "Bars":
        if len(other) == 0:
            return self
        if len(self) == 0:
            return other
        arr = {f: np.concatenate([getattr(self, f), getattr(other, f)]) for f in BAR_FIELDS}
        comp = np.concatenate([self.complete, other.complete])
        order = np.argsort(arr["t"], kind="stable")
        arr = {f: v[order] for f, v in arr.items()}
        comp = comp[order]
        keep = np.concatenate([np.diff(arr["t"]) > 0, [True]])  # later duplicate wins
        return Bars(self.tf_ms, {f: v[keep] for f, v in arr.items()}, comp[keep])

    def aggregate(self, tf_ms: int) -> "Bars":
        """Aggregate (e.g. 1m -> 5m). A bucket is `complete` only if every sub-bar is present."""
        if len(self) == 0:
            return Bars(tf_ms)
        k = self.t // tf_ms
        starts = np.flatnonzero(np.concatenate([[True], np.diff(k) != 0]))
        ends = np.concatenate([starts[1:], [len(self)]])
        cnt = ends - starts
        out = {
            "t": k[starts] * tf_ms,
            "o": self.o[starts],
            "h": np.maximum.reduceat(self.h, starts),
            "l": np.minimum.reduceat(self.l, starts),
            "c": self.c[ends - 1],
        }
        for f in ("v", "qv", "n", "tbv", "tbq"):
            out[f] = np.add.reduceat(getattr(self, f), starts)
        need = tf_ms // self.tf_ms
        comp = (cnt == need) & np.logical_and.reduceat(self.complete, starts)
        return Bars(tf_ms, out, comp)

    def gaps(self) -> int:
        if len(self) < 2:
            return 0
        return int(np.sum(np.diff(self.t) // self.tf_ms - 1))


def ema(x: np.ndarray, n: int) -> np.ndarray:
    out = np.full(x.size, np.nan)
    if x.size == 0:
        return out
    a = 2.0 / (n + 1.0)
    first = np.flatnonzero(np.isfinite(x))
    if first.size == 0:
        return out
    i0 = int(first[0])
    v = float(x[i0])
    out[i0] = v
    xs = x.tolist()
    for i in range(i0 + 1, x.size):
        xi = xs[i]
        if xi == xi:  # not NaN
            v = v + a * (xi - v)
        out[i] = v
    return out


def rma(x: np.ndarray, n: int) -> np.ndarray:
    """Wilder smoothing, seeded with the mean of the first n values."""
    out = np.full(x.size, np.nan)
    if x.size < n:
        return out
    v = float(np.mean(x[:n]))
    out[n - 1] = v
    xs = x.tolist()
    for i in range(n, x.size):
        v = v + (xs[i] - v) / n
        out[i] = v
    return out


def true_range(h: np.ndarray, l: np.ndarray, c: np.ndarray) -> np.ndarray:
    pc = np.concatenate([[c[0]], c[:-1]]) if c.size else c
    return np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc)))


def atr(h: np.ndarray, l: np.ndarray, c: np.ndarray, n: int = 14) -> np.ndarray:
    return rma(true_range(h, l, c), n)


def _windows(x: np.ndarray, n: int) -> np.ndarray:
    return np.lib.stride_tricks.sliding_window_view(x, n)


def rolling_max(x: np.ndarray, n: int) -> np.ndarray:
    """max of x[i-n+1 .. i] (inclusive of i)."""
    out = np.full(x.size, np.nan)
    if x.size >= n:
        out[n - 1:] = _windows(x, n).max(axis=1)
    return out


def rolling_min(x: np.ndarray, n: int) -> np.ndarray:
    out = np.full(x.size, np.nan)
    if x.size >= n:
        out[n - 1:] = _windows(x, n).min(axis=1)
    return out


def rolling_mean(x: np.ndarray, n: int) -> np.ndarray:
    out = np.full(x.size, np.nan)
    if x.size >= n:
        cs = np.cumsum(np.insert(np.nan_to_num(x), 0, 0.0))
        out[n - 1:] = (cs[n:] - cs[:-n]) / n
    return out


def rolling_std(x: np.ndarray, n: int) -> np.ndarray:
    out = np.full(x.size, np.nan)
    if x.size >= n:
        xx = np.nan_to_num(x)
        c1 = np.cumsum(np.insert(xx, 0, 0.0))
        c2 = np.cumsum(np.insert(xx * xx, 0, 0.0))
        m = (c1[n:] - c1[:-n]) / n
        v = (c2[n:] - c2[:-n]) / n - m * m
        out[n - 1:] = np.sqrt(np.maximum(v, 0.0))
    return out


def rolling_median(x: np.ndarray, n: int) -> np.ndarray:
    out = np.full(x.size, np.nan)
    if x.size >= n:
        out[n - 1:] = np.median(_windows(x, n), axis=1)
    return out


def shift(x: np.ndarray, k: int, fill: float = np.nan) -> np.ndarray:
    out = np.full(x.size, fill, dtype=np.float64)
    if k > 0:
        out[k:] = x[:-k]
    elif k < 0:
        out[:k] = x[-k:]
    else:
        out[:] = x
    return out


def map_htf(t_close_fast: np.ndarray, t_close_slow: np.ndarray, values: np.ndarray) -> np.ndarray:
    """Value of the last SLOW bar that had closed at each FAST close time (no lookahead)."""
    idx = np.searchsorted(t_close_slow, t_close_fast, side="right") - 1
    out = np.full(t_close_fast.size, np.nan)
    ok = idx >= 0
    out[ok] = values[idx[ok]]
    return out


def map_htf_index(t_close_fast: np.ndarray, t_close_slow: np.ndarray) -> np.ndarray:
    return np.searchsorted(t_close_slow, t_close_fast, side="right") - 1


def efficiency_ratio(c: np.ndarray, n: int) -> np.ndarray:
    out = np.full(c.size, np.nan)
    if c.size > n:
        num = np.abs(c[n:] - c[:-n])
        den = rolling_mean(np.abs(np.diff(c, prepend=c[0])), n)[n:] * n
        out[n:] = np.where(den > 0, num / den, 0.0)
    return out


def rolling_corr(a: np.ndarray, b: np.ndarray, n: int) -> np.ndarray:
    out = np.full(a.size, np.nan)
    if a.size < n:
        return out
    ma, mb = rolling_mean(a, n), rolling_mean(b, n)
    mab = rolling_mean(a * b, n)
    sa, sb = rolling_std(a, n), rolling_std(b, n)
    with np.errstate(invalid="ignore", divide="ignore"):
        out = (mab - ma * mb) / (sa * sb)
    return np.where(np.isfinite(out), out, np.nan)


# ------------------------------------------------------------------------------------- swings

@dataclass(slots=True)
class Swings:
    """Fractal pivots. A pivot at bar `idx` is only KNOWN at `conf` = idx + right (non-repainting)."""
    idx: np.ndarray      # pivot bar
    conf: np.ndarray     # bar at which the pivot is confirmed
    price: np.ndarray
    kind: np.ndarray     # +1 swing high, -1 swing low
    swept: np.ndarray    # first bar after idx that traded beyond the pivot (len(bars) if never)

    def known(self, i: int) -> np.ndarray:
        """Indices (into these arrays) of pivots confirmed at or before bar i."""
        return np.flatnonzero(self.conf <= i)

    def __len__(self) -> int:
        return int(self.idx.size)


def find_swings(h: np.ndarray, l: np.ndarray, left: int = 3, right: int = 3) -> Swings:
    n = h.size
    if n < left + right + 1:
        e = np.zeros(0, np.int64)
        return Swings(e, e, np.zeros(0), e, e)
    w = left + right + 1
    hw, lw = _windows(h, w), _windows(l, w)
    centre_h, centre_l = h[left:n - right], l[left:n - right]
    # strict on the left, non-strict on the right: a flat top prints one pivot (the first bar)
    ph = (centre_h > hw[:, :left].max(axis=1)) & (centre_h >= hw[:, left + 1:].max(axis=1))
    pl = (centre_l < lw[:, :left].min(axis=1)) & (centre_l <= lw[:, left + 1:].min(axis=1))
    hi = np.flatnonzero(ph) + left
    lo = np.flatnonzero(pl) + left
    idx = np.concatenate([hi, lo])
    kind = np.concatenate([np.ones(hi.size, np.int64), -np.ones(lo.size, np.int64)])
    price = np.concatenate([h[hi], l[lo]])
    order = np.lexsort((kind, idx))
    idx, kind, price = idx[order], kind[order], price[order]
    swept = np.full(idx.size, n, np.int64)
    swept[kind == 1] = _first_beyond(h, idx[kind == 1], price[kind == 1], +1)
    swept[kind == -1] = _first_beyond(l, idx[kind == -1], price[kind == -1], -1)
    return Swings(idx.astype(np.int64), (idx + right).astype(np.int64), price, kind, swept)


def _first_beyond(x: np.ndarray, idx: np.ndarray, level: np.ndarray, sign: int) -> np.ndarray:
    """For each (idx, level): first j > idx with x[j] beyond level (sign +1: x > level). O(n log n)."""
    n = x.size
    out = np.full(idx.size, n, np.int64)
    if idx.size == 0:
        return out
    # sparse table of running extremes for binary search
    v = x if sign > 0 else -x
    lv = level if sign > 0 else -level
    levels = [v]
    k = 1
    while (1 << k) <= n:
        prev = levels[-1]
        step = 1 << (k - 1)
        nxt = np.maximum(prev[:-step], prev[step:]) if prev.size > step else prev[:0]
        levels.append(nxt)
        k += 1
    for m in range(idx.size):
        pos = int(idx[m]) + 1
        if pos >= n:
            continue
        target = lv[m]
        # jump in powers of two while the block max stays <= target
        for kk in range(len(levels) - 1, -1, -1):
            tab = levels[kk]
            if pos < tab.size and tab[pos] <= target:
                pos += 1 << kk
                if pos >= n:
                    break
        if pos < n and v[pos] > target:
            out[m] = pos
    return out


# ------------------------------------------------------------------------------------- structure

@dataclass(slots=True)
class Structure:
    trend: np.ndarray       # +1 after a bullish break, -1 after a bearish break, 0 before any
    bos_up: np.ndarray
    bos_dn: np.ndarray
    choch_up: np.ndarray
    choch_dn: np.ndarray
    mss_up: np.ndarray      # CHoCH with displacement (body >= 1 ATR, or close well beyond with aggressive delta)
    mss_dn: np.ndarray
    last_sh: np.ndarray     # most recent confirmed swing high price known at bar i
    last_sl: np.ndarray
    broken_level: np.ndarray  # level broken at bar i (NaN otherwise)
    label: np.ndarray       # per swing: 'HH','LH','HL','LL' or ''


def market_structure(o: np.ndarray, h: np.ndarray, l: np.ndarray, c: np.ndarray, a: np.ndarray, dr: np.ndarray,
                     sw: Swings) -> Structure:
    n = c.size
    trend = np.zeros(n, np.int8)
    z = lambda: np.zeros(n, bool)  # noqa: E731
    bos_up, bos_dn, choch_up, choch_dn, mss_up, mss_dn = z(), z(), z(), z(), z(), z()
    last_sh, last_sl, broken = np.full(n, np.nan), np.full(n, np.nan), np.full(n, np.nan)
    label = np.array([""] * len(sw), dtype=object)
    order = np.argsort(sw.conf, kind="stable")
    k = 0
    sh = sl = math.nan
    sh_broken = sl_broken = True
    prev_hi = prev_lo = math.nan
    t = 0
    cl, op, at, drl = c.tolist(), o.tolist(), a.tolist(), dr.tolist()
    for i in range(n):
        while k < order.size and sw.conf[order[k]] <= i:
            s = int(order[k])
            p = float(sw.price[s])
            if sw.kind[s] == 1:
                label[s] = "" if prev_hi != prev_hi else ("HH" if p > prev_hi else "LH")
                prev_hi, sh, sh_broken = p, p, False
            else:
                label[s] = "" if prev_lo != prev_lo else ("HL" if p > prev_lo else "LL")
                prev_lo, sl, sl_broken = p, p, False
            k += 1
        ci = cl[i]
        ai = at[i] if at[i] == at[i] else 0.0
        if not sh_broken and ci > sh:
            sh_broken = True
            broken[i] = sh
            disp = abs(ci - op[i]) >= ai > 0 or (ci - sh >= 0.3 * ai > 0 and drl[i] > 0.1)
            if t == -1:
                choch_up[i] = True
                mss_up[i] = disp
            else:
                bos_up[i] = True
            t = 1
        elif not sl_broken and ci < sl:
            sl_broken = True
            broken[i] = sl
            disp = abs(ci - op[i]) >= ai > 0 or (sl - ci >= 0.3 * ai > 0 and drl[i] < -0.1)
            if t == 1:
                choch_dn[i] = True
                mss_dn[i] = disp
            else:
                bos_dn[i] = True
            t = -1
        trend[i] = t
        last_sh[i], last_sl[i] = sh, sl
    return Structure(trend, bos_up, bos_dn, choch_up, choch_dn, mss_up, mss_dn, last_sh, last_sl, broken, label)


# ------------------------------------------------------------------------------------- regimes

REGIMES = {2: "STRONG_UPTREND", 1: "WEAK_UPTREND", 0: "RANGE", -1: "WEAK_DOWNTREND", -2: "STRONG_DOWNTREND"}
VOL_STATES = {0: "NORMAL_VOL", 1: "LOW_VOL", 2: "HIGH_VOL", 3: "COMPRESSION", 4: "EXPANSION"}


@dataclass
class HTF:
    """Higher-timeframe (15m / 1h) arrays with their swings."""
    bars: Bars
    atr: np.ndarray
    e20: np.ndarray
    e50: np.ndarray
    er: np.ndarray
    dir: np.ndarray
    swings: Swings
    struct: Structure
    regime: np.ndarray
    vol_rel: np.ndarray
    maturity: np.ndarray


def build_htf(b: Bars, left: int = 2, right: int = 2) -> HTF:
    c = b.c
    a = atr(b.h, b.l, c, 14)
    e20, e50 = ema(c, 20), ema(c, 50)
    er = efficiency_ratio(c, 24)
    d = np.where((e20 > e50) & (c > e50), 1, np.where((e20 < e50) & (c < e50), -1, 0)).astype(np.int8)
    sw = find_swings(b.h, b.l, left, right)
    dr = np.where(b.qv > 0, (2 * b.tbq - b.qv) / np.maximum(b.qv, 1e-12), 0.0)
    st = market_structure(b.o, b.h, b.l, c, a, dr, sw)
    reg = np.zeros(c.size, np.int8)
    strong = (st.trend == d) & (np.nan_to_num(er) >= 0.30)
    reg[d == 1] = 1
    reg[d == -1] = -1
    reg[(d == 1) & strong] = 2
    reg[(d == -1) & strong] = -2
    reg[np.nan_to_num(er, nan=1.0) < 0.10] = 0
    ap = a / np.maximum(c, 1e-12)
    vol_rel = ap / rolling_median(ap, 168)
    mat = np.zeros(c.size, np.int32)
    run = 0
    dl = d.tolist()
    for i in range(c.size):
        run = run + 1 if i > 0 and dl[i] == dl[i - 1] else 0
        mat[i] = run
    return HTF(b, a, e20, e50, er, d, sw, st, reg, vol_rel, mat)


# ------------------------------------------------------------------------------------- features

@dataclass
class ExtSeries:
    """Optional external series. Every value carries the time at which it became KNOWN."""
    oi: tuple[np.ndarray, np.ndarray] | None = None          # (known_ms, open interest in contracts)
    depth: tuple[np.ndarray, np.ndarray, np.ndarray] | None = None  # (snapshot_ms, imb ±0.2 %, imb ±1 %)
    funding: tuple[np.ndarray, np.ndarray] | None = None     # (funding_ms, settled rate)


def align_known(t_query: np.ndarray, t_known: np.ndarray, values: np.ndarray, max_age_ms: int | None = None) -> np.ndarray:
    """Latest value whose known time <= query time; NaN when none (or older than max_age_ms)."""
    out = np.full(t_query.size, np.nan)
    if t_known is None or t_known.size == 0:
        return out
    idx = np.searchsorted(t_known, t_query, side="right") - 1
    ok = idx >= 0
    out[ok] = values[idx[ok]]
    if max_age_ms is not None:
        age = np.full(t_query.size, np.inf)
        age[ok] = t_query[ok] - t_known[idx[ok]]
        out[age > max_age_ms] = np.nan
    return out


class Features:
    """All causal features on the 5m grid. Value at index i uses only data known at the CLOSE of bar i."""

    def __init__(self, symbol: str, m5: Bars, m15: Bars, h1: Bars, ext: ExtSeries | None = None,
                 btc: "Features | None" = None, tick: float = 0.0):
        self.symbol = symbol
        self.m5 = m5
        self.tick = tick or estimate_tick(m5.c)
        b = m5
        self.n = n = len(b)
        self.t, self.tc = b.t, b.t + MIN5
        self.o, self.h, self.l, self.c, self.qv = b.o, b.h, b.l, b.c, b.qv
        self.complete = b.complete
        self.atr = atr(b.h, b.l, b.c, 14)
        tr = true_range(b.h, b.l, b.c)
        self.atr6 = rma(tr, 6)
        self.atr48 = rma(tr, 48)
        self.ema20, self.ema50 = ema(b.c, 20), ema(b.c, 50)
        self.body = np.abs(b.c - b.o)
        self.rng = b.h - b.l
        with np.errstate(invalid="ignore", divide="ignore"):
            self.clv = np.where(self.rng > 0, (b.c - b.l) / self.rng, 0.5)
            self.dr = np.where(b.qv > 0, (2 * b.tbq - b.qv) / b.qv, 0.0)  # taker delta / volume, REAL (kline)
        delta = 2 * b.tbq - b.qv
        self.cvd = np.cumsum(delta)
        s6 = rolling_mean(delta, 6) * 6
        q6 = rolling_mean(b.qv, 6) * 6
        with np.errstate(invalid="ignore", divide="ignore"):
            self.flow6 = np.where(q6 > 0, s6 / q6, 0.0)
        lq = np.log1p(b.qv)
        with np.errstate(invalid="ignore", divide="ignore"):
            self.vz = (lq - rolling_mean(lq, 96)) / rolling_std(lq, 96)
        self.vz = np.where(np.isfinite(self.vz), self.vz, 0.0)
        self._session_levels()
        self.sw = find_swings(b.h, b.l, 3, 3)
        self.st = market_structure(b.o, b.h, b.l, b.c, self.atr, self.dr, self.sw)
        # higher timeframes
        self.h15 = build_htf(m15) if len(m15) else None
        self.h1 = build_htf(h1) if len(h1) else None
        self._htf_maps()
        self._vol_state()
        self._external(ext or ExtSeries())
        self._btc(btc)

    # ------------------------------------------------------------------ helpers
    def _session_levels(self) -> None:
        tc = self.tc
        day = (self.t // DAY).astype(np.int64)
        tp = (self.h + self.l + self.c) / 3.0
        v = np.maximum(self.m5.v, 0.0)
        starts = np.flatnonzero(np.concatenate([[True], np.diff(day) != 0]))
        seg = np.repeat(np.arange(starts.size), np.diff(np.concatenate([starts, [self.n]])))
        def seg_cumsum(x: np.ndarray) -> np.ndarray:
            cs = np.cumsum(x)
            base = np.concatenate([[0.0], cs[starts[1:] - 1]]) if starts.size > 1 else np.array([0.0])
            return cs - base[seg]
        cv, cpv, cp2v = seg_cumsum(v), seg_cumsum(tp * v), seg_cumsum(tp * tp * v)
        with np.errstate(invalid="ignore", divide="ignore"):
            self.vwap = np.where(cv > 0, cpv / cv, tp)
            self.vwap_sd = np.sqrt(np.maximum(np.where(cv > 0, cp2v / cv, tp * tp) - self.vwap ** 2, 0.0))
        dh, dl = self.h.copy(), self.l.copy()
        for a_, b_ in zip(starts, np.concatenate([starts[1:], [self.n]])):
            dh[a_:b_] = np.maximum.accumulate(self.h[a_:b_])
            dl[a_:b_] = np.minimum.accumulate(self.l[a_:b_])
        self.day_high, self.day_low = dh, dl
        # prior UTC day high / low: only complete days are used
        pdh, pdl = np.full(self.n, np.nan), np.full(self.n, np.nan)
        ends = np.concatenate([starts[1:], [self.n]])
        for j in range(1, starts.size):
            a_, b_ = starts[j - 1], ends[j - 1]
            if b_ - a_ >= 280:  # at least ~23 h of bars
                pdh[starts[j]:ends[j]] = self.h[a_:b_].max()
                pdl[starts[j]:ends[j]] = self.l[a_:b_].min()
        self.pdh, self.pdl = pdh, pdl
        # Asia session (00:00-08:00 UTC) range, known only after 08:00
        tod = (self.t % DAY)
        ash, asl = np.full(self.n, np.nan), np.full(self.n, np.nan)
        for a_, b_ in zip(starts, ends):
            mask_ = tod[a_:b_] < 8 * HOUR
            if mask_.sum() >= 90:
                last = a_ + int(np.flatnonzero(mask_)[-1])
                ash[last + 1:b_] = self.h[a_:last + 1].max()
                asl[last + 1:b_] = self.l[a_:last + 1].min()
        self.asia_high, self.asia_low = ash, asl

    def _htf_maps(self) -> None:
        nanv = np.full(self.n, np.nan)
        if self.h1 is not None and len(self.h1.bars):
            tcs = self.h1.bars.t + HOUR
            self.h1_idx = map_htf_index(self.tc, tcs)
            ok = self.h1_idx >= 0
            def m(x: np.ndarray, fill: float = np.nan) -> np.ndarray:
                out = np.full(self.n, fill)
                out[ok] = x[self.h1_idx[ok]]
                return out
            self.h1_e20, self.h1_e50, self.h1_atr = m(self.h1.e20), m(self.h1.e50), m(self.h1.atr)
            self.h1_er, self.h1_vol_rel = m(self.h1.er), m(self.h1.vol_rel)
            self.h1_dir = m(self.h1.dir.astype(float), 0).astype(np.int8)
            self.regime = m(self.h1.regime.astype(float), 0).astype(np.int8)
            self.maturity = m(self.h1.maturity.astype(float), 0)
            self.h1_trend = m(self.h1.struct.trend.astype(float), 0).astype(np.int8)
            with np.errstate(invalid="ignore", divide="ignore"):
                self.extension = (self.c - self.h1_e20) / self.h1_atr
        else:
            self.h1_idx = np.full(self.n, -1)
            self.h1_e20 = self.h1_e50 = self.h1_atr = self.h1_er = self.h1_vol_rel = self.extension = nanv
            self.h1_dir = self.regime = self.h1_trend = np.zeros(self.n, np.int8)
            self.maturity = np.zeros(self.n)
        self.h15_trend = np.zeros(self.n, np.int8)
        if self.h15 is not None and len(self.h15.bars):
            idx = map_htf_index(self.tc, self.h15.bars.t + MIN15)
            ok = idx >= 0
            self.h15_trend[ok] = self.h15.struct.trend[idx[ok]]

    def htf_swing_conf5(self, htf: HTF | None, tf_ms: int) -> np.ndarray:
        """5m index at which each HTF pivot becomes known (its confirming HTF bar has closed)."""
        if htf is None or len(htf.swings) == 0:
            return np.zeros(0, np.int64)
        known_ms = htf.bars.t[htf.swings.conf] + tf_ms
        return np.searchsorted(self.tc, known_ms, side="left").astype(np.int64)

    def _vol_state(self) -> None:
        with np.errstate(invalid="ignore", divide="ignore"):
            ratio = self.atr6 / self.atr48
        self.exp_ratio = ratio
        vs = np.zeros(self.n, np.int8)
        vr = np.nan_to_num(self.h1_vol_rel, nan=1.0)
        vs[vr < 0.75] = 1
        vs[vr > 1.4] = 2
        r = np.nan_to_num(ratio, nan=1.0)
        vs[r < 0.65] = 3
        vs[r > 1.6] = 4
        self.vol_state = vs

    def _external(self, ext: ExtSeries) -> None:
        self.has_oi = ext.oi is not None and ext.oi[0].size > 0
        if self.has_oi:
            self.oi = align_known(self.tc, ext.oi[0], ext.oi[1], max_age_ms=15 * MIN1)
            with np.errstate(invalid="ignore", divide="ignore"):
                ch = self.oi / shift(self.oi, 3) - 1.0
            self.oi_chg3 = ch
            sd = rolling_std(np.nan_to_num(ch), 288)
            with np.errstate(invalid="ignore", divide="ignore"):
                self.oi_z = np.where(sd > 0, ch / sd, np.nan)
        else:
            self.oi = self.oi_chg3 = self.oi_z = np.full(self.n, np.nan)
        self.has_depth = ext.depth is not None and ext.depth[0].size > 0
        if self.has_depth:
            self.imb02 = align_known(self.tc, ext.depth[0], ext.depth[1], max_age_ms=2 * MIN1)
            self.imb1 = align_known(self.tc, ext.depth[0], ext.depth[2], max_age_ms=2 * MIN1)
        else:
            self.imb02 = self.imb1 = np.full(self.n, np.nan)
        self.funding = (align_known(self.tc, ext.funding[0], ext.funding[1]) if ext.funding is not None
                        else np.full(self.n, np.nan))

    def _btc(self, btc: "Features | None") -> None:
        self.btc_ret3 = np.full(self.n, np.nan)
        self.btc_regime = np.zeros(self.n, np.int8)
        self.btc_corr = np.full(self.n, np.nan)
        if btc is None or btc is self or btc.n == 0:
            if btc is self:
                with np.errstate(invalid="ignore", divide="ignore"):
                    self.btc_ret3 = (self.c - shift(self.c, 3)) / self.atr
                self.btc_regime = self.regime.copy()
                self.btc_corr = np.ones(self.n)
            return
        j = np.searchsorted(btc.tc, self.tc, side="left")
        ok = (j < btc.n)
        ok[ok] &= btc.tc[j[ok]] == self.tc[ok]
        with np.errstate(invalid="ignore", divide="ignore"):
            br3 = (btc.c - shift(btc.c, 3)) / btc.atr
            bret = np.diff(np.log(btc.c), prepend=np.nan)
        self.btc_ret3[ok] = br3[j[ok]]
        self.btc_regime[ok] = btc.regime[j[ok]]
        bret_al = np.full(self.n, np.nan)
        bret_al[ok] = bret[j[ok]]
        aret = np.diff(np.log(self.c), prepend=np.nan)
        self.btc_corr = rolling_corr(np.nan_to_num(aret), np.nan_to_num(bret_al), 288)

    # ------------------------------------------------------------------ queries
    def regime_name(self, i: int) -> str:
        return REGIMES.get(int(self.regime[i]), "RANGE")

    def vol_name(self, i: int) -> str:
        return VOL_STATES.get(int(self.vol_state[i]), "NORMAL_VOL")

    def swings_known(self, i: int, kind: int, lookback: int = 300, unswept: bool = False) -> list[tuple[int, float]]:
        """(pivot index, price) of 5m pivots known at bar i, newest first."""
        sw = self.sw
        hi = int(np.searchsorted(sw.idx, i - 3, side="right"))  # conf = idx+3 <= i
        out = []
        for s in range(hi - 1, -1, -1):
            if sw.idx[s] < i - lookback:
                break
            if sw.kind[s] != kind or sw.conf[s] > i:
                continue
            if unswept and sw.swept[s] <= i:
                continue
            out.append((int(sw.idx[s]), float(sw.price[s])))
        return out

    def htf_levels(self, i: int, kind: int) -> list[tuple[float, str]]:
        """Unswept 15m / 1h pivots known at bar i (liquidity resting above highs / below lows)."""
        out: list[tuple[float, str]] = []
        for htf, tf_ms, tag in ((self.h15, MIN15, "15m"), (self.h1, HOUR, "1h")):
            if htf is None or len(htf.swings) == 0:
                continue
            conf5 = self.htf_swing_conf5(htf, tf_ms)
            sw = htf.swings
            # still unswept at bar i: no 5m high/low beyond it since the pivot bar
            for s in np.flatnonzero((conf5 <= i) & (sw.kind == kind))[-12:]:
                p = float(sw.price[s])
                piv_t = htf.bars.t[sw.idx[s]] + tf_ms
                a = int(np.searchsorted(self.tc, piv_t, side="left"))
                seg_h = self.h[a:i + 1] if kind == 1 else self.l[a:i + 1]
                if seg_h.size and ((kind == 1 and seg_h.max() > p) or (kind == -1 and seg_h.min() < p)):
                    continue
                out.append((p, f"{tag} swing {'high' if kind == 1 else 'low'}"))
        return out

    def quality(self, i: int) -> dict[str, Any]:
        """Data quality at bar i: which optional inputs are present."""
        return {"complete_bar": bool(self.complete[i]),
                "oi": bool(np.isfinite(self.oi[i])),
                "depth": bool(np.isfinite(self.imb02[i])),
                "htf": bool(self.h1_idx[i] >= 0 and np.isfinite(self.h1_atr[i])),
                "btc": bool(np.isfinite(self.btc_ret3[i]))}


# =================================================================================================
# Strategy detectors — each one is independent and testable on its own
# =================================================================================================

@dataclass
class Setup:
    symbol: str
    strategy: str
    direction: int              # +1 LONG, -1 SHORT
    i: int                      # 5m bar index; detection happens at the CLOSE of this bar
    t: int                      # detection time (ms) = close time of bar i
    zone_lo: float
    zone_hi: float
    ideal: float                # ideal limit entry (inside the zone)
    stop_anchor: float          # structural extreme (wick / sweep / pattern end); the stop goes beyond it
    invalidation: float         # a 5m CLOSE beyond this cancels the setup before it fills
    hints: list[tuple[float, str]]  # pattern targets (measured moves, harmonic retracements, ...)
    confirm: str                # 'none' or 'micro' (1m confirmation before the limit is published)
    expiry_bars: int
    quality: float              # 0..1 from the detector (ratio fit, wick, displacement, ...)
    label: str
    evidence: list[str] = field(default_factory=list)
    meta: dict[str, Any] = field(default_factory=dict)

    @property
    def side(self) -> str:
        return "LONG" if self.direction > 0 else "SHORT"


class Detector:
    name = "base"
    family = "reversal"          # 'reversal' or 'continuation' (used by the regime fit hypothesis)
    confirm = "none"
    expiry_bars = 6
    needs_oi = False

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:  # pragma: no cover - abstract
        raise NotImplementedError

    # common checks ------------------------------------------------------------------------------
    def make(self, F: Features, d: int, i: int, zone: tuple[float, float], ideal: float, anchor: float, inval: float,
             hints: list[tuple[float, str]], quality: float, label: str, evidence: list[str], **meta: Any) -> Setup | None:
        lo, hi = min(zone), max(zone)
        a = F.atr[i]
        if not (np.isfinite(a) and a > 0 and lo <= ideal <= hi):
            return None
        c = F.c[i]
        if d * (c - ideal) <= 0:            # the limit would be marketable now: never chase
            return None
        if d * (ideal - anchor) <= 0:        # the stop anchor must be on the losing side of the entry
            return None
        return Setup(F.symbol, self.name, d, i, int(F.tc[i]), lo, hi, ideal, anchor, inval, hints, self.confirm,
                     self.expiry_bars, float(clamp(quality, 0.0, 1.0)), label, evidence, meta)


def _valid_idx(F: Features, idxs: np.ndarray, warm: int = 120) -> np.ndarray:
    idxs = np.asarray(idxs, np.int64)
    idxs = idxs[(idxs >= warm) & (idxs < F.n)]
    return idxs[F.complete[idxs] & np.isfinite(F.atr[idxs])]


class SweepReclaim(Detector):
    """Price runs the stops beyond a significant level and closes back inside on the same or next bar."""
    name, family = "sweep_reclaim", "reversal"
    expiry_bars = 6

    def levels(self, F: Features, i: int, d: int) -> list[tuple[float, str, float]]:
        """Liquidity resting on the opposite side (lows for a long), known BEFORE the sweep bar."""
        j = i - 2
        out: list[tuple[float, str, float]] = []
        kind = -1 if d > 0 else 1
        for nm, arr, w in (("prior-day low" if d > 0 else "prior-day high", F.pdl if d > 0 else F.pdh, 1.0),
                           ("Asia low" if d > 0 else "Asia high", F.asia_low if d > 0 else F.asia_high, 0.8)):
            v = arr[j]
            if np.isfinite(v):
                out.append((float(v), nm, w))
        for p, tag in F.htf_levels(j, kind):
            out.append((p, tag, 0.9 if tag.startswith("1h") else 0.7))
        for _, p in F.swings_known(j, kind, lookback=96, unswept=True)[:4]:
            out.append((p, "5m swing " + ("low" if d > 0 else "high"), 0.5))
        return out

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:
        out = []
        idxs = _valid_idx(F, idxs)
        lo12 = shift(rolling_min(F.l, 12), 1)
        hi12 = shift(rolling_max(F.h, 12), 1)
        for i in idxs:
            a = F.atr[i]
            for d in (1, -1):
                ext = min(F.l[i], F.l[i - 1]) if d > 0 else max(F.h[i], F.h[i - 1])
                if d > 0 and not (ext < lo12[i - 1] or F.l[i] < lo12[i]):
                    continue
                if d < 0 and not (ext > hi12[i - 1] or F.h[i] > hi12[i]):
                    continue
                best = None
                for lvl, tag, w in self.levels(F, i, d):
                    depth = d * (lvl - ext)                 # how far beyond the level price went
                    if not (0.05 * a <= depth <= 1.5 * a):
                        continue
                    if d * (F.c[i] - lvl) <= 0.02 * a:      # must CLOSE back on the right side
                        continue
                    if d * (F.c[i - 2] - lvl) <= 0:         # level was not already lost before the sweep
                        continue
                    if best is None or w > best[2]:
                        best = (lvl, tag, w, depth)
                if best is None:
                    continue
                lvl, tag, w, depth = best
                wick = (min(F.o[i], F.c[i]) - F.l[i]) if d > 0 else (F.h[i] - max(F.o[i], F.c[i]))
                q = 0.45 * w + 0.25 * clamp(wick / max(F.rng[i], 1e-12) / 0.5, 0, 1) + 0.15 * clamp(F.vz[i] / 2, 0, 1) \
                    + 0.15 * (1.0 if F.dr[i] * d > 0 else 0.0)
                ideal = lvl + d * 0.05 * a
                s = self.make(F, d, i, (lvl - d * 0.15 * a, lvl + d * 0.3 * a), ideal, ext, lvl - d * 0.25 * a, [], q,
                              f"LIQUIDITY SWEEP + RECLAIM ({tag})",
                              [f"swept {tag} by {depth / a:.2f} ATR and closed back", f"volume z {F.vz[i]:+.1f}"],
                              level=lvl, level_tag=tag)
                if s:
                    out.append(s)
        return out


class FailedBreak(Detector):
    """A close outside a range that is rejected back inside within 1-3 bars (trapped breakout traders)."""
    name, family = "failed_break", "reversal"
    expiry_bars = 6

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:
        out = []
        idxs = _valid_idx(F, idxs)
        rh_all = shift(rolling_max(F.h, 36), 1)
        rl_all = shift(rolling_min(F.l, 36), 1)
        for i in idxs:
            a = F.atr[i]
            for k in (1, 2, 3):
                b = i - k
                rh, rl = rh_all[b], rl_all[b]
                if not (np.isfinite(rh) and np.isfinite(rl)):
                    continue
                height = rh - rl
                if not (1.5 * a <= height <= 6 * a):
                    continue
                for d in (-1, 1):  # d = direction of the TRADE (opposite the failed break)
                    edge = rh if d < 0 else rl
                    if -d * (F.c[b] - edge) < 0.1 * a:            # breakout bar closed beyond the edge
                        continue
                    seg_c = F.c[b + 1:i]
                    if seg_c.size and np.any(-d * (seg_c - edge) < -0.05 * a):  # failure must be at bar i (first)
                        continue
                    if (-d) * (edge - F.c[i]) < 0.05 * a:            # bar i closes back inside
                        continue
                    ext = F.h[b:i + 1].max() if d < 0 else F.l[b:i + 1].min()
                    if abs(ext - edge) > 2.0 * a:
                        continue
                    ideal = edge - (-d) * 0.1 * a  # just inside the range
                    q = 0.4 + 0.3 * clamp(abs(F.c[i] - edge) / a, 0, 1) + 0.3 * (1.0 if F.dr[i] * d > 0 else 0.0)
                    s = self.make(F, d, i, (edge - (-d) * 0.3 * a, edge + (-d) * 0.1 * a), ideal, ext,
                                  edge + (-d) * 0.15 * a, [((rh + rl) / 2, "range mid"), (rl if d < 0 else rh, "range edge")],
                                  q, "FAILED BREAKOUT" if d < 0 else "FAILED BREAKDOWN",
                                  [f"close outside the {36}-bar range rejected after {k} bar(s)"], edge=edge, height=height)
                    if s:
                        out.append(s)
        return out


class BreakoutRetest(Detector):
    """Displacement close out of a range; limit waits for the retest of the broken edge."""
    name, family = "breakout_retest", "continuation"
    expiry_bars = 8

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:
        out = []
        idxs = _valid_idx(F, idxs)
        rh_all = shift(rolling_max(F.h, 36), 1)
        rl_all = shift(rolling_min(F.l, 36), 1)
        for i in idxs:
            a = F.atr[i]
            rh, rl = rh_all[i], rl_all[i]
            if not (np.isfinite(rh) and np.isfinite(rl)):
                continue
            height = rh - rl
            if not (1.5 * a <= height <= 6 * a):
                continue
            for d in (1, -1):
                edge = rh if d > 0 else rl
                if d * (F.c[i] - edge) < 0.15 * a or F.body[i] < 0.6 * a or d * (F.c[i] - F.o[i]) <= 0:
                    continue
                if (F.clv[i] if d > 0 else 1 - F.clv[i]) < 0.7 or F.vz[i] < 0.5:
                    continue
                mid = (rh + rl) / 2
                q = 0.35 + 0.25 * clamp(F.body[i] / a / 1.5, 0, 1) + 0.2 * clamp(F.vz[i] / 2.5, 0, 1) \
                    + 0.2 * (1.0 if F.dr[i] * d > 0.1 else 0.0)
                s = self.make(F, d, i, (edge - d * 0.15 * a, edge + d * 0.25 * a), edge + d * 0.05 * a, mid,
                              edge - d * 0.25 * a, [(edge + d * height, "measured move")], q,
                              "BREAKOUT + RETEST" if d > 0 else "BREAKDOWN + RETEST",
                              [f"displacement close {abs(F.c[i] - edge) / a:.2f} ATR beyond the 36-bar range",
                               f"taker delta {F.dr[i] * 100:+.0f}% of bar volume"], edge=edge, height=height)
                if s:
                    out.append(s)
        return out


class CompressionExpansion(Detector):
    """Volatility compression box, then an expansion bar out of it; limit at half of the expansion bar."""
    name, family = "compression_expansion", "continuation"
    expiry_bars = 6

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:
        out = []
        idxs = _valid_idx(F, idxs)
        bh_all = shift(rolling_max(F.h, 12), 1)
        bl_all = shift(rolling_min(F.l, 12), 1)
        for i in idxs:
            a48 = F.atr48[i - 1]
            bh, bl = bh_all[i], bl_all[i]
            if not (np.isfinite(a48) and np.isfinite(bh)) or bh - bl > 2.2 * a48 or not (F.exp_ratio[i - 1] < 0.8):
                continue
            if F.rng[i] < 1.6 * a48 or F.vz[i] < 1.0:
                continue
            a = F.atr[i]
            for d in (1, -1):
                edge = bh if d > 0 else bl
                if d * (F.c[i] - edge) < 0.1 * a or (F.clv[i] if d > 0 else 1 - F.clv[i]) < 0.7:
                    continue
                half = (F.h[i] + F.l[i]) / 2
                ideal = max(edge, half) if d > 0 else min(edge, half)
                zone = (edge, F.h[i] - 0.3 * F.rng[i]) if d > 0 else (edge, F.l[i] + 0.3 * F.rng[i])
                if d * (zone[1] - ideal) < 0:
                    zone = (ideal, ideal)
                mid = (bh + bl) / 2
                q = 0.4 + 0.3 * clamp(F.rng[i] / a48 / 3, 0, 1) + 0.3 * (1.0 if F.dr[i] * d > 0.15 else 0.0)
                s = self.make(F, d, i, zone, ideal, mid, edge - d * 0.2 * a, [(edge + d * 1.5 * (bh - bl), "box projection")], q,
                              "COMPRESSION → EXPANSION", [f"12-bar box {(bh - bl) / a48:.1f} ATR, expansion bar {F.rng[i] / a48:.1f} ATR"],
                              box=(bl, bh))
                if s:
                    out.append(s)
        return out


class FlagPennant(Detector):
    """Pole (>= 3 ATR in <= 8 bars), shallow consolidation (4-15 bars, <= 50 % retrace), break of the flag."""
    name, family = "flag_pennant", "continuation"
    expiry_bars = 6

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:
        out = []
        idxs = _valid_idx(F, idxs, warm=150)
        for i in idxs:
            a = F.atr[i]
            for d in (1, -1):
                prior_ext = F.h[i - 4:i].max() if d > 0 else F.l[i - 4:i].min()
                if d * (F.c[i] - prior_ext) <= 0 or F.body[i] < 0.4 * a:
                    continue
                found = None
                for L in range(4, 16):
                    cs, ce = i - L, i - 1            # consolidation bars
                    p = cs - 1                       # pole end
                    if p - 8 < 0:
                        break
                    ch, cl = F.h[cs:ce + 1].max(), F.l[cs:ce + 1].min()
                    if d > 0:
                        top = F.h[p]
                        start = F.l[p - 8:p].min()
                        pole = top - start
                        if pole < 3 * a or ch > top + 0.1 * a or cl < top - 0.5 * pole or (ch - cl) > 0.6 * pole:
                            continue
                        if F.c[i] <= ch + 0.05 * a:
                            continue
                        found = (L, ch, cl, pole, top)
                    else:
                        bot = F.l[p]
                        start = F.h[p - 8:p].max()
                        pole = start - bot
                        if pole < 3 * a or cl < bot - 0.1 * a or ch > bot + 0.5 * pole or (ch - cl) > 0.6 * pole:
                            continue
                        if F.c[i] >= cl - 0.05 * a:
                            continue
                        found = (L, ch, cl, pole, bot)
                    break
                if found is None:
                    continue
                L, ch, cl, pole, ext = found
                edge = ch if d > 0 else cl
                anchor = cl if d > 0 else ch
                retr = (ext - cl) / pole if d > 0 else (ch - ext) / pole
                q = 0.4 + 0.3 * clamp(1 - retr / 0.5, 0, 1) + 0.3 * clamp(pole / a / 6, 0, 1)
                s = self.make(F, d, i, (edge - d * 0.2 * a, edge + d * 0.25 * a), edge + d * 0.05 * a, anchor,
                              edge - d * 0.3 * a, [(edge + d * pole, "flagpole projection")], q,
                              ("BULL" if d > 0 else "BEAR") + (" PENNANT" if (ch - cl) < 0.3 * pole else " FLAG"),
                              [f"pole {pole / a:.1f} ATR, {L}-bar consolidation retracing {retr * 100:.0f}%"], pole=pole)
                if s:
                    out.append(s)
        return out


class DoubleTopBottom(Detector):
    """Two equal swing extremes with a neckline between them; entry on the neckline retest after the break."""
    name, family = "double_top_bottom", "reversal"
    expiry_bars = 8

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:
        out = []
        idxs = _valid_idx(F, idxs)
        for i in idxs:
            a = F.atr[i]
            for d in (1, -1):
                kind = -d  # a double bottom (long) is made of two swing LOWS
                ext = F.swings_known(i, kind, lookback=160)
                if len(ext) < 2:
                    continue
                (i2, p2), (i1, p1) = ext[0], ext[1]
                if not (6 <= i2 - i1 <= 120) or i - i2 > 60:
                    continue
                if abs(p2 - p1) > max(0.35 * a, 0.0015 * F.c[i]):
                    continue
                seg = F.h[i1:i2 + 1] if d > 0 else F.l[i1:i2 + 1]
                neck = seg.max() if d > 0 else seg.min()
                bottom = min(p1, p2) if d > 0 else max(p1, p2)
                height = d * (neck - bottom)
                if height < 1.5 * a:
                    continue
                # between the second pivot and now price must not have closed beyond the neckline before bar i
                if d * (F.c[i] - neck) < 0.05 * a or np.any(d * (F.c[i2:i] - neck) > 0):
                    continue
                q = 0.4 + 0.3 * clamp(1 - abs(p2 - p1) / max(0.35 * a, 1e-12), 0, 1) + 0.3 * clamp(height / a / 4, 0, 1)
                s = self.make(F, d, i, (neck - d * 0.15 * a, neck + d * 0.25 * a), neck + d * 0.05 * a, bottom,
                              neck - d * 0.5 * height, [(neck + d * height, "measured move")], q,
                              "DOUBLE BOTTOM" if d > 0 else "DOUBLE TOP",
                              [f"pivots {i2 - i1} bars apart, height {height / a:.1f} ATR, neckline broken"], neck=neck)
                if s:
                    out.append(s)
        return out


class HeadShoulders(Detector):
    """Head and shoulders / inverse: three pivots, neckline through the two troughs, break then retest."""
    name, family = "head_shoulders", "reversal"
    expiry_bars = 8

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:
        out = []
        idxs = _valid_idx(F, idxs)
        for i in idxs:
            a = F.atr[i]
            for d in (-1, 1):  # d=-1: classic H&S (short) built from swing highs
                peaks = F.swings_known(i, -d, lookback=200)
                troughs = F.swings_known(i, d, lookback=200)
                if len(peaks) < 3 or len(troughs) < 2:
                    continue
                (irs, rs), (ihd, hd), (ils, ls) = peaks[0], peaks[1], peaks[2]
                if not (ils < ihd < irs) or i - irs > 40:
                    continue
                t1 = [(k, p) for k, p in troughs if ils < k < ihd]
                t2 = [(k, p) for k, p in troughs if ihd < k < irs]
                if not t1 or not t2:
                    continue
                (k1, p1), (k2, p2) = t1[0], t2[0]
                if d < 0 and not (hd > ls + 0.5 * a and hd > rs + 0.5 * a):
                    continue
                if d > 0 and not (hd < ls - 0.5 * a and hd < rs - 0.5 * a):
                    continue
                neck_at = lambda x: p1 + (p2 - p1) * (x - k1) / max(k2 - k1, 1)  # noqa: E731
                head_h = abs(hd - neck_at(ihd))
                if head_h < 2 * a or abs(ls - rs) > max(0.5 * a, 0.3 * head_h):
                    continue
                nk = neck_at(i)
                if d * (F.c[i] - nk) < 0.05 * a:
                    continue
                prev = np.array([neck_at(x) for x in range(irs, i)])
                if prev.size and np.any(d * (F.c[irs:i] - prev) > 0):
                    continue  # only the FIRST close through the neckline
                q = 0.4 + 0.3 * clamp(1 - abs(ls - rs) / max(0.3 * head_h, 1e-12), 0, 1) + 0.3 * clamp(head_h / a / 5, 0, 1)
                s = self.make(F, d, i, (nk - d * 0.15 * a, nk + d * 0.25 * a), nk + d * 0.05 * a, rs,
                              nk - d * 0.4 * abs(rs - nk), [(nk + d * head_h, "measured move")], q,
                              "INVERSE HEAD & SHOULDERS" if d > 0 else "HEAD & SHOULDERS",
                              [f"head {head_h / a:.1f} ATR beyond the neckline, shoulders within {abs(ls - rs) / a:.2f} ATR"],
                              neck=nk)
                if s:
                    out.append(s)
        return out


class FVGRetest(Detector):
    """Three-bar fair value gap left by a displacement bar; limit at the middle of the gap."""
    name, family = "fvg_retest", "continuation"
    expiry_bars = 12

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:
        out = []
        idxs = _valid_idx(F, idxs)
        for i in idxs:
            a = F.atr[i]
            for d in (1, -1):
                lo_gap = F.h[i - 2] if d > 0 else F.h[i]
                hi_gap = F.l[i] if d > 0 else F.l[i - 2]
                gap = hi_gap - lo_gap
                if gap < 0.3 * a:
                    continue
                k = i - 1
                if F.body[k] < 1.0 * a or d * (F.c[k] - F.o[k]) <= 0 or F.vz[k] < 0.5:
                    continue
                anchor = F.l[k] if d > 0 else F.h[k]
                ideal = (lo_gap + hi_gap) / 2
                q = 0.4 + 0.3 * clamp(gap / a, 0, 1) + 0.3 * (1.0 if F.dr[k] * d > 0.15 else 0.0)
                far = lo_gap if d > 0 else hi_gap
                s = self.make(F, d, i, (lo_gap, hi_gap), ideal, anchor, far - d * 0.1 * a, [], q,
                              "BULLISH FVG RETEST" if d > 0 else "BEARISH FVG RETEST",
                              [f"gap {gap / a:.2f} ATR after a {F.body[k] / a:.1f} ATR displacement bar"], gap=(lo_gap, hi_gap))
                if s:
                    out.append(s)
        return out


class SupplyDemand(Detector):
    """Tight base (1-4 small bars) left by an impulsive departure (>= 2 ATR in 3 bars); first retest only."""
    name, family = "supply_demand", "reversal"
    expiry_bars = 36

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:
        out = []
        idxs = _valid_idx(F, idxs)
        for i in idxs:
            a = F.atr[i]
            dep0 = i - 2                          # departure bars i-2..i
            for d in (1, -1):
                move = d * (F.c[i] - F.o[dep0])
                if move < 2.0 * a or F.body[dep0] < 0.6 * a or d * (F.c[dep0] - F.o[dep0]) <= 0:
                    continue
                best = None
                for nb in (1, 2, 3, 4):
                    b0, b1 = dep0 - nb, dep0 - 1
                    if b0 < 2:
                        break
                    if np.any(F.rng[b0:b1 + 1] > 0.8 * a):
                        break
                    best = (b0, b1)
                if best is None:
                    continue
                b0, b1 = best
                zlo, zhi = F.l[b0:b1 + 1].min(), F.h[b0:b1 + 1].max()
                proximal, distal = (zhi, zlo) if d > 0 else (zlo, zhi)
                dep_ext = F.l[dep0:i + 1].min() if d > 0 else F.h[dep0:i + 1].max()
                if d * (dep_ext - distal) < 0:      # departure dipped back through the base
                    continue
                q = 0.4 + 0.3 * clamp(move / a / 4, 0, 1) + 0.3 * clamp(F.vz[dep0] / 2, 0, 1)
                s = self.make(F, d, i, (zlo, zhi), proximal, distal, distal - d * 0.1 * a, [], q,
                              "DEMAND ZONE" if d > 0 else "SUPPLY ZONE",
                              [f"{b1 - b0 + 1}-bar base, departure {move / a:.1f} ATR in 3 bars"], base=(zlo, zhi))
                if s:
                    out.append(s)
        return out


# --------------------------------------------------------------------------------- harmonics

HARMONIC_TEMPLATES = {
    # name: (B/XA range, D/XA core, D tolerance, BC projection range)
    "gartley": ((0.58, 0.66), 0.786, 0.035, (1.13, 1.618)),
    "bat": ((0.382, 0.50), 0.886, 0.035, (1.618, 2.618)),
    "alt_bat": ((0.30, 0.382), 1.13, 0.045, (2.0, 3.618)),
    "butterfly": ((0.75, 0.82), 1.27, 0.05, (1.618, 2.618)),
    "crab": ((0.382, 0.618), 1.618, 0.06, (2.24, 3.618)),
    "deep_crab": ((0.85, 0.92), 1.618, 0.06, (2.0, 3.618)),
}
C_RETRACE = (0.382, 0.886)


def zigzag(F: Features, i: int, lookback: int = 220) -> list[tuple[int, float, int]]:
    """Alternating pivots known at bar i (consecutive same-kind pivots keep the extreme). Oldest first."""
    sw = F.sw
    hi = int(np.searchsorted(sw.idx, i - 3, side="right"))
    lo = int(np.searchsorted(sw.idx, i - lookback, side="left"))
    pts: list[tuple[int, float, int]] = []
    for s in range(lo, hi):
        k, p, kd = int(sw.idx[s]), float(sw.price[s]), int(sw.kind[s])
        if pts and pts[-1][2] == kd:
            if (kd == 1 and p >= pts[-1][1]) or (kd == -1 and p <= pts[-1][1]):
                pts[-1] = (k, p, kd)
            continue
        pts.append((k, p, kd))
    return pts


class Harmonic(Detector):
    """XABCD / AB=CD with explicit Fibonacci ratios. D must be a CONFIRMED pivot (3 bars on each side)."""
    family = "reversal"
    expiry_bars = 6
    patterns: tuple[str, ...] = ()

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:
        out = []
        idxs = _valid_idx(F, idxs, warm=230)
        conf_set = set(F.sw.conf.tolist())
        for i in idxs:
            if int(i) not in conf_set:
                continue  # only at the bar where a new pivot (the D candidate) is confirmed
            pts = zigzag(F, int(i))
            if len(pts) < 4:
                continue
            a = F.atr[i]
            D = pts[-1]
            if F.sw.conf[np.searchsorted(F.sw.idx, D[0])] != i:
                continue
            d = 1 if D[2] == -1 else -1   # D at a swing low -> long
            # D must still be the extreme since it printed
            seg = F.l[D[0]:i + 1] if d > 0 else F.h[D[0]:i + 1]
            if (d > 0 and seg.min() < D[1]) or (d < 0 and seg.max() > D[1]):
                continue
            res = self.match(pts, a)
            if res is None:
                continue
            name, ratios, pts_used, quality, hints, inval = res
            Dp = D[1]
            bounce = d * (F.c[i] - Dp)
            if bounce <= 0.2 * a:
                continue
            ideal = Dp + d * 0.4 * bounce
            s = self.make(F, d, int(i), (Dp + d * 0.2 * bounce, Dp + d * 0.7 * bounce), ideal, min(Dp, inval) if d > 0 else max(Dp, inval),
                          Dp, hints, quality, f"HARMONIC {name.upper().replace('_', ' ')}",
                          ["; ".join(f"{k} {v:.3f}" for k, v in ratios.items()), "D confirmed as a 5m pivot (3 bars each side)"],
                          pattern=name, points=pts_used, ratios=ratios)
            if s:
                out.append(s)
        return out

    def match(self, pts: list[tuple[int, float, int]], a: float):  # pragma: no cover - overridden
        raise NotImplementedError


class HarmonicXABCD(Harmonic):
    def match(self, pts, a):
        if len(pts) < 5:
            return None
        X, A, B, C, D = pts[-5:]
        xa, ab, bc, cd = abs(A[1] - X[1]), abs(A[1] - B[1]), abs(C[1] - B[1]), abs(C[1] - D[1])
        if xa < 4 * a or min(ab, bc, cd) < 1.0 * a or D[0] - X[0] > 200:
            return None
        bxa, cab, dxa, bcp = ab / xa, bc / ab, abs(A[1] - D[1]) / xa, cd / max(bc, 1e-12)
        if not (C_RETRACE[0] - 0.02 <= cab <= C_RETRACE[1] + 0.02):
            return None
        best = None
        for name in self.patterns:
            (b_lo, b_hi), core, tol, (p_lo, p_hi) = HARMONIC_TEMPLATES[name]
            if not (b_lo - 0.02 <= bxa <= b_hi + 0.02 and core - tol <= dxa <= core + tol and p_lo - 0.1 <= bcp <= p_hi + 0.25):
                continue
            if core < 1.0 and (D[1] - X[1]) * (A[1] - X[1]) <= 0:
                continue  # retracement patterns: D may not pass X
            q = 1.0 - 0.6 * abs(dxa - core) / tol - 0.2 * (0 if b_lo <= bxa <= b_hi else 1)
            if best is None or q > best[3]:
                sgn = 1 if A[1] > X[1] else -1
                inval = A[1] - sgn * (core + tol + 0.05) * xa
                ad = abs(A[1] - D[1])
                dd = 1 if D[2] == -1 else -1
                hints = [(D[1] + dd * 0.382 * ad, "0.382 AD"), (D[1] + dd * 0.618 * ad, "0.618 AD"), (C[1], "point C")]
                best = (name, {"B/XA": bxa, "C/AB": cab, "D/XA": dxa, "CD/BC": bcp}, [X, A, B, C, D], q, hints, inval)
        return best


class HarmonicBat(HarmonicXABCD):
    name, patterns = "harmonic_bat", ("bat", "alt_bat")


class HarmonicGartley(HarmonicXABCD):
    name, patterns = "harmonic_gartley", ("gartley",)


class HarmonicButterflyCrab(HarmonicXABCD):
    name, patterns = "harmonic_butterfly_crab", ("butterfly", "crab", "deep_crab")


class HarmonicABCD(Harmonic):
    name = "harmonic_abcd"

    def match(self, pts, a):
        A, B, C, D = pts[-4:]
        ab, bc, cd = abs(A[1] - B[1]), abs(C[1] - B[1]), abs(C[1] - D[1])
        if min(ab, cd) < 1.5 * a or bc < 0.8 * a:
            return None
        cab, cdab, bcp = bc / ab, cd / ab, cd / max(bc, 1e-12)
        tsym = (D[0] - C[0]) / max(B[0] - A[0], 1)
        if not (C_RETRACE[0] <= cab <= C_RETRACE[1] and 0.9 <= cdab <= 1.1 and 1.13 <= bcp <= 2.618 and 0.5 <= tsym <= 2.0):
            return None
        dd = 1 if D[2] == -1 else -1
        ad = abs(A[1] - D[1])
        q = 1.0 - 0.5 * abs(cdab - 1.0) / 0.1 - 0.2 * abs(math.log(tsym)) / math.log(2)
        hints = [(D[1] + dd * 0.382 * ad, "0.382 AD"), (D[1] + dd * 0.618 * ad, "0.618 AD"), (C[1], "point C")]
        inval = D[1] - dd * 0.15 * cd
        return ("abcd", {"C/AB": cab, "CD/AB": cdab, "CD/BC": bcp, "time CD/AB": tsym}, [A, B, C, D], q, hints, inval)


class LiquidationFlush(Detector):
    """Forced-liquidation cascade: >= 3 ATR move in <= 3 bars on a volume spike while open interest DROPS,
    then the first bounce. Needs real OI history (Binance 5m metrics); without OI it produces nothing."""
    name, family, needs_oi = "liquidation_flush", "reversal", True
    expiry_bars = 6

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:
        out = []
        if not F.has_oi:
            return out
        idxs = _valid_idx(F, idxs)
        for i in idxs:
            if not np.isfinite(F.oi_chg3[i]):
                continue
            oi_drop = F.oi_chg3[i] <= -0.008 or (np.isfinite(F.oi_z[i]) and F.oi_z[i] <= -2.0)
            if not oi_drop:
                continue
            for d in (1, -1):    # d = trade direction (long after a downside flush)
                for k in (1, 2, 3):
                    s0 = i - k
                    a0 = F.atr48[s0 - 1]
                    if not np.isfinite(a0):
                        continue
                    ext = F.l[s0 + 1:i + 1].min() if d > 0 else F.h[s0 + 1:i + 1].max()
                    move = d * (F.c[s0] - ext)
                    if move < 3.0 * a0 or F.vz[s0 + 1:i + 1].max() < 2.0:
                        continue
                    bounce = d * (F.c[i] - ext)
                    if bounce < 0.15 * move or (F.clv[i] if d > 0 else 1 - F.clv[i]) < 0.5:
                        continue
                    ideal = ext + d * 0.5 * bounce
                    q = 0.4 + 0.3 * clamp(move / a0 / 6, 0, 1) + 0.3 * clamp(-F.oi_chg3[i] / 0.03, 0, 1)
                    s = self.make(F, d, int(i), (ext + d * 0.25 * bounce, ext + d * 0.75 * bounce), ideal, ext, ext,
                                  [(ext + d * 0.5 * move, "50% of the flush"), (ext + d * 0.786 * move, "78.6% of the flush"),
                                   (F.c[s0], "flush origin")], q,
                                  "LIQUIDATION FLUSH REVERSAL",
                                  [f"{move / a0:.1f} ATR in {k} bar(s), volume z {F.vz[s0 + 1:i + 1].max():.1f}",
                                   f"open interest {F.oi_chg3[i] * 100:+.2f}% in 15 min (positions forced out)"],
                                  move=move)
                    if s:
                        out.append(s)
                        break
        return out


class HTFPullback(Detector):
    """1h trend (EMA + structure + efficiency), 5m pullback into the 1h value zone, 5m CHoCH back with the
    trend; limit on the retest of the broken 5m swing, stop under the pullback low."""
    name, family = "htf_pullback", "continuation"
    expiry_bars = 6

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:
        out = []
        idxs = _valid_idx(F, idxs, warm=200)
        for i in idxs:
            ha = F.h1_atr[i]
            if not np.isfinite(ha):
                continue
            for d in (1, -1):
                if F.h1_dir[i] != d or F.h1_trend[i] != d or not (F.h1_er[i] >= 0.2):
                    continue
                if not ((F.st.choch_up[i] or F.st.bos_up[i]) if d > 0 else (F.st.choch_dn[i] or F.st.bos_dn[i])):
                    continue
                lvl = F.st.broken_level[i]
                if not np.isfinite(lvl):
                    continue
                pb = F.l[i - 36:i + 1].min() if d > 0 else F.h[i - 36:i + 1].max()
                e20, e50 = F.h1_e20[i], F.h1_e50[i]
                if d > 0 and not (pb <= e20 + 0.25 * ha and pb >= e50 - 0.25 * ha):
                    continue
                if d < 0 and not (pb >= e20 - 0.25 * ha and pb <= e50 + 0.25 * ha):
                    continue
                if d * F.extension[i] > 2.0:
                    continue
                a = F.atr[i]
                q = 0.4 + 0.3 * clamp(F.h1_er[i] / 0.5, 0, 1) + 0.3 * (1.0 if F.flow6[i] * d > 0 else 0.0)
                s = self.make(F, d, int(i), (lvl - d * 0.2 * a, lvl + d * 0.2 * a), lvl, pb, pb, [], q,
                              "1H TREND PULLBACK + 5M CHOCH",
                              [f"1h trend {REGIMES.get(int(F.regime[i]), '')}, pullback to the 1h EMA20 zone",
                               "5m structure turned back with the trend"], level=lvl)
                if s:
                    out.append(s)
        return out


# =================================================================================================
# Confluence engines (v2): 15m liquidity map -> 5m trigger -> order-flow confirmation
# =================================================================================================
# Every rule and number below was fixed in reports/confluence_research/preregistration.md BEFORE any
# result was computed.
#   A  lq_sweep_mss     a 15m / 1h / prior-day / prior-week / Asia liquidity pool (equal highs / lows weigh
#                       more) is swept on 5m, the close comes back inside, then a 5m micro BOS confirms
#   B  tr_break_retest  15m trend + 5m base breakout with volume, taker-delta and OI confirmation and
#                       fake-breakout controls; the limit waits for the retest of the broken edge
#   C  h15_prz          15m Bat or AB=CD potential reversal zone reached on 5m, then a 5m micro BOS
# All three: LIMIT entry on the retracement (never chasing), structural stop beyond the swept / reversal
# extreme, targets at the next liquidity, TP1 capped at a realistic distance, net R after costs.

V2_NAMES = ("lq_sweep_mss", "tr_break_retest", "h15_prz")
V2_POOL_W = {"1h": 1.5, "15m": 1.0, "5m": 0.5, "pd": 1.5, "pw": 2.0, "asia": 1.0}
V2_PIVOT_SRC = ("1h", "15m", "5m")
V2_SRC_NAME = {
    ("1h", 1): "1h tepe", ("1h", -1): "1h dip", ("15m", 1): "15m tepe", ("15m", -1): "15m dip",
    ("5m", 1): "5m tepe", ("5m", -1): "5m dip", ("pd", 1): "önceki gün tepesi", ("pd", -1): "önceki gün dibi",
    ("pw", 1): "önceki hafta tepesi", ("pw", -1): "önceki hafta dibi",
    ("asia", 1): "Asya seansı tepesi", ("asia", -1): "Asya seansı dibi"}
V2_MIN_POOL_W = 1.5          # at least a 1h pivot, a prior-day level or 15m equal highs / lows
V2_TP1_CAP_R = 2.0           # first liquidity farther than this (net R): a fixed partial TP1 is inserted
V2_TP1_FIXED_R = 1.2
V2_WEIGHTS = {"level": 0.20, "pattern": 0.20, "orderflow": 0.25, "context": 0.15, "geometry": 0.12, "btc": 0.08}


@dataclass
class Pool:
    """Resting liquidity: nearby levels clustered together (stops sit just beyond the cluster's extreme)."""
    price: float
    weight: float
    kind: int                  # +1 highs (buy stops above), -1 lows (sell stops below)
    parts: dict[str, int]      # source -> number of levels from that source

    @property
    def touches(self) -> int:
        return sum(n for s, n in self.parts.items() if s in V2_PIVOT_SRC)

    @property
    def label(self) -> str:
        bits = []
        if self.touches >= 2:
            piv = [f"{s}×{self.parts[s]}" if self.parts[s] > 1 else s for s in V2_PIVOT_SRC if self.parts.get(s)]
            bits.append(("eşit tepeler" if self.kind == 1 else "eşit dipler") + f" ({', '.join(piv)})")
        for src in ("pw", "pd", "asia", "1h", "15m", "5m"):
            n = self.parts.get(src, 0)
            if n and not (self.touches >= 2 and src in V2_PIVOT_SRC):
                bits.append(V2_SRC_NAME[(src, self.kind)] + (f" ×{n}" if n > 1 else ""))
        return " + ".join(bits)


def _v2(F: Features) -> dict[Any, Any]:
    """Per-Features cache for the v2 engines (Features never change after construction)."""
    c = F.__dict__.get("_v2cache")
    if c is None:
        c = F.__dict__["_v2cache"] = {}
    return c


def v2_h15(F: Features) -> dict[str, np.ndarray]:
    """15m direction / efficiency / ATR / EMA20 and the 24 h (96 x 15m) dealing range on the 5m grid,
    always from the last CLOSED 15m bar."""
    c = _v2(F)
    if "h15" in c:
        return c["h15"]
    n = F.n
    out = {k: np.full(n, np.nan) for k in ("er", "atr", "e20", "rhi", "rlo")}
    out["dir"] = np.zeros(n, np.int8)
    H = F.h15
    if H is not None and len(H.bars):
        idx = map_htf_index(F.tc, H.bars.t + MIN15)
        ok = idx >= 0
        for k, arr in (("er", H.er), ("atr", H.atr), ("e20", H.e20),
                       ("rhi", rolling_max(H.bars.h, 96)), ("rlo", rolling_min(H.bars.l, 96))):
            out[k][ok] = arr[idx[ok]]
        out["dir"][ok] = H.dir[idx[ok]]
    c["h15"] = out
    return out


def v2_a15(F: Features, i: int) -> float:
    a = v2_h15(F)["atr"][i]
    return float(a) if np.isfinite(a) and a > 0 else 2.0 * float(F.atr[i])


def v2_week(F: Features) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Prior ISO-week high / low (from complete 1h weeks) and the week-to-date high / low on the 5m grid."""
    c = _v2(F)
    if "pw" in c:
        return c["pw"]
    n = F.n
    pwh, pwl = np.full(n, np.nan), np.full(n, np.nan)
    w5 = (F.t // DAY + 3) // 7                      # Monday-based week number (1970-01-01 was a Thursday)
    H = F.h1
    if H is not None and len(H.bars):
        b = H.bars
        wk = (b.t // DAY + 3) // 7
        uw, st_ = np.unique(wk, return_index=True)
        en_ = np.concatenate([st_[1:], [len(b)]])
        weeks = {int(w): (float(b.h[s:e].max()), float(b.l[s:e].min()), int(e - s)) for w, s, e in zip(uw, st_, en_)}
        for w in np.unique(w5):
            prev = weeks.get(int(w) - 1)
            if prev is not None and prev[2] >= 160:  # the previous week is (almost) complete: >= 160 of 168 h
                m = w5 == w
                pwh[m], pwl[m] = prev[0], prev[1]
    wtdh, wtdl = F.h.copy(), F.l.copy()
    starts = np.flatnonzero(np.concatenate([[True], np.diff(w5) != 0]))
    for a_, b_ in zip(starts, np.concatenate([starts[1:], [n]])):
        wtdh[a_:b_] = np.maximum.accumulate(F.h[a_:b_])
        wtdl[a_:b_] = np.minimum.accumulate(F.l[a_:b_])
    c["pw"] = (pwh, pwl, wtdh, wtdl)
    return c["pw"]


def v2_htf_pivots(F: Features, htf: HTF | None, tf_ms: int, i: int, kind: int, max_n: int = 16,
                  max_age_ms: int = 3 * DAY) -> list[float]:
    """Unswept pivots of a higher timeframe known at the close of 5m bar i, newest first."""
    if htf is None or len(htf.swings) == 0:
        return []
    sw, b = htf.swings, htf.bars
    known = _v2(F).get(("known", tf_ms))
    if known is None:
        known = _v2(F)[("known", tf_ms)] = b.t[sw.conf] + tf_ms   # a pivot is known when its confirming bar closed
    tci = int(F.tc[i])
    out: list[float] = []
    for s in range(int(np.searchsorted(known, tci, side="right")) - 1, -1, -1):
        if tci - int(b.t[sw.idx[s]]) > max_age_ms:
            break
        if sw.kind[s] != kind:
            continue
        p = float(sw.price[s])
        j = int(sw.swept[s])                      # first higher-timeframe bar beyond the pivot
        if j < len(b):
            jo = int(b.t[j])
            if jo + tf_ms <= tci:
                continue                          # swept by a bar that has closed
            if jo < tci:                          # the sweeping bar is still forming at bar i: use 5m data only
                a = int(np.searchsorted(F.t, jo, side="left"))
                seg = F.h[a:i + 1] if kind == 1 else F.l[a:i + 1]
                if seg.size and ((kind == 1 and seg.max() > p) or (kind == -1 and seg.min() < p)):
                    continue
        out.append(p)
        if len(out) >= max_n:
            break
    return out


def _mk_pool(grp: list[tuple[float, str]], kind: int) -> Pool:
    parts: dict[str, int] = defaultdict(int)
    for _, src in grp:
        parts[src] += 1
    price = max(p for p, _ in grp) if kind == 1 else min(p for p, _ in grp)
    return Pool(float(price), float(sum(V2_POOL_W[s] for _, s in grp)), kind, dict(parts))


def v2_pools(F: Features, i: int, kind: int, min_w: float = 0.0) -> list[Pool]:
    """Liquidity pools on one side (kind +1: highs, -1: lows) still untouched at the close of bar i, strongest
    first. Sources: unswept 1h / 15m pivots (3 days), unswept 5m pivots (8 h), prior day, Asia session and prior
    week high / low. Levels within 0.2 x ATR(15m) are one pool; two or more pivots = equal highs / lows."""
    key = ("pools", i, kind)
    c = _v2(F)
    if key not in c:
        cands: list[tuple[float, str]] = []
        if np.isfinite(F.atr[i]) and F.atr[i] > 0:
            for htf, tf, src in ((F.h1, HOUR, "1h"), (F.h15, MIN15, "15m")):
                cands += [(p, src) for p in v2_htf_pivots(F, htf, tf, i, kind)]
            cands += [(p, "5m") for _, p in F.swings_known(i, kind, lookback=96, unswept=True)[:8]]
            pwh, pwl, wtdh, wtdl = v2_week(F)
            run_d = F.day_high[i] if kind == 1 else F.day_low[i]
            run_w = wtdh[i] if kind == 1 else wtdl[i]
            for arr, src, run in (((F.pdh, "pd", run_d), (F.asia_high, "asia", run_d), (pwh, "pw", run_w)) if kind == 1
                                  else ((F.pdl, "pd", run_d), (F.asia_low, "asia", run_d), (pwl, "pw", run_w))):
                v = arr[i]
                if np.isfinite(v) and kind * (run - v) <= 0:       # not traded through yet today / this week
                    cands.append((float(v), src))
        tol = 0.2 * v2_a15(F, i)
        cands.sort(key=lambda x: x[0])
        pools: list[Pool] = []
        grp: list[tuple[float, str]] = []
        for p, src in cands:
            if grp and p - grp[0][0] > tol:
                pools.append(_mk_pool(grp, kind))
                grp = []
            grp.append((p, src))
        if grp:
            pools.append(_mk_pool(grp, kind))
        pools.sort(key=lambda x: (-x.weight, kind * x.price))
        c[key] = pools
    return [p for p in c[key] if p.weight >= min_w]


def v2_micro(F: Features) -> Swings:
    """5m micro pivots (2 bars left, 1 bar right): the internal structure a micro BOS breaks."""
    c = _v2(F)
    if "micro" not in c:
        c["micro"] = find_swings(F.h, F.l, 2, 1)
    return c["micro"]


def v2_micro_level(F: Features, d: int, lo_idx: int, ext_idx: int) -> float:
    """The level a 5m close must clear for a micro BOS after an extreme at ext_idx: for a long the last micro
    lower-high printed before the extreme (for a short the last micro higher-low). Fallback: the extreme of the
    6 bars before ext_idx. Every pivot used is confirmed by bar ext_idx."""
    ms = v2_micro(F)
    kind = 1 if d > 0 else -1
    for s in range(int(np.searchsorted(ms.idx, ext_idx, side="left")) - 1, -1, -1):
        if ms.idx[s] < lo_idx:
            break
        if ms.kind[s] == kind and ms.conf[s] <= ext_idx:
            return float(ms.price[s])
    a = max(0, ext_idx - 6)
    seg = F.h[a:ext_idx] if d > 0 else F.l[a:ext_idx]
    return float(seg.max() if d > 0 else seg.min()) if seg.size else math.nan


def v2_range_pos(F: Features, i: int, price: float) -> float:
    """Position of a price inside the 24 h 15m dealing range (0 = low, 1 = high); NaN while unknown."""
    h = v2_h15(F)
    hi, lo = h["rhi"][i], h["rlo"][i]
    if not (np.isfinite(hi) and np.isfinite(lo) and hi > lo):
        return math.nan
    return float((price - lo) / (hi - lo))


def v2_of_reversal(F: Features, d: int, e: int, r: int, k: int, ext_idx: int) -> tuple[list[str], list[str]]:
    """Order-flow confirmations of a reversal (sweep bars e..r, extreme bar ext_idx, BOS bar k). Real data only:
    kline taker volume (delta / CVD), Binance 5m open interest, order-book depth. Unknown inputs never count."""
    conf: list[str] = []
    missing: list[str] = []
    if F.vz[e:r + 1].max() >= 1.0:
        conf.append("hacim anomalisi")
    if d * F.dr[e] <= -0.05 and (F.clv[e] if d > 0 else 1 - F.clv[e]) >= 0.5:
        conf.append("absorpsiyon (agresif " + ("satış" if d > 0 else "alım") + " karşılandı)")
    prev = [x for x in F.swings_known(ext_idx, -1 if d > 0 else 1, lookback=96) if x[0] < ext_idx - 2]
    if prev:
        si, sp = prev[0]
        ext = F.l[ext_idx] if d > 0 else F.h[ext_idx]
        if d * (sp - ext) > 0 and d * (F.cvd[ext_idx] - F.cvd[si]) > 0:
            conf.append("CVD uyumsuzluğu")
    if d * F.dr[k] >= 0.05:
        conf.append("BOS mumunda agresif " + ("alım" if d > 0 else "satış"))
    o0, o1 = F.oi[max(e - 1, 0)], F.oi[k]
    if np.isfinite(o0) and np.isfinite(o1):
        if o1 < o0 * 0.999:
            conf.append("OI düştü (stop / likidasyon boşalması)")
    else:
        missing.append("open interest")
    im = F.imb1[k]                                  # ±1 % depth: present in every archive year and live
    if np.isfinite(im):
        if d * im >= 0.05:
            conf.append("defter dengesizliği (±%1) " + ("alış" if d > 0 else "satış") + " yönünde")
    else:
        missing.append("order book depth")
    return conf, missing


def v2_of_continuation(F: Features, d: int, i: int, base0: int) -> tuple[list[str], list[str]]:
    """Order-flow confirmations of a breakout (besides the required volume and taker delta of bar i)."""
    conf: list[str] = []
    missing: list[str] = []
    if d * (F.cvd[i - 1] - F.cvd[base0]) > 0:
        conf.append("CVD tabanda " + ("yükseliyor" if d > 0 else "düşüyor") + " (birikim)")
    oc = F.oi_chg3[i]
    if np.isfinite(oc):
        if oc >= 0.001:
            conf.append("OI artıyor (yeni pozisyon)")
    else:
        missing.append("open interest")
    im = F.imb1[i]
    if np.isfinite(im):
        if d * im >= 0.05:
            conf.append("defter dengesizliği (±%1) " + ("alış" if d > 0 else "satış") + " yönünde")
    else:
        missing.append("order book depth")
    return conf, missing


class LiqSweepMSS(Detector):
    """Engine A. A liquidity pool (>= 1.5 weight) is swept on 5m by 0.05-1.5 ATR, a 5m close comes back inside
    within 2 bars (at most one close outside), then within 9 bars of the sweep a 5m close breaks the last micro
    lower-high (micro BOS) without losing the reclaimed level. >= 2 order-flow confirmations. Longs only when
    the swept level is in the lower half of the 24 h 15m range (shorts: upper half). LIMIT at the 50 % retrace
    of the reversal leg, never beyond the reclaimed level; stop beyond the sweep extreme."""
    name, family, v2 = "lq_sweep_mss", "reversal", True
    expiry_bars = 12
    RECLAIM_BARS = 2
    BOS_BARS = 9
    MIN_OF = 2

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:
        out: list[Setup] = []
        idxs = _valid_idx(F, idxs)
        if idxs.size == 0:
            return out
        want = set(idxs.tolist())
        c = _v2(F)
        if "lo12" not in c:
            c["lo12"] = shift(rolling_min(F.l, 12), 1)
            c["hi12"] = shift(rolling_max(F.h, 12), 1)
        lo12, hi12 = c["lo12"], c["hi12"]
        last = int(idxs.max())
        for e in range(max(110, int(idxs.min()) - self.BOS_BARS), last + 1):
            if not F.complete[e]:
                continue
            for d in (1, -1):
                if (d > 0 and not F.l[e] < lo12[e]) or (d < 0 and not F.h[e] > hi12[e]):
                    continue
                s = self.follow(F, d, e, last, want)
                if s is not None:
                    out.append(s)
        return out

    def follow(self, F: Features, d: int, e: int, last: int, want: set[int]) -> Setup | None:
        a = float(F.atr[e])
        if not (np.isfinite(a) and a > 0):
            return None
        kind = -1 if d > 0 else 1
        ext0 = F.l[e] if d > 0 else F.h[e]
        pool = None
        for p in v2_pools(F, e - 1, kind, V2_MIN_POOL_W):      # known BEFORE the sweep bar, strongest first
            if 0.05 * a <= d * (p.price - ext0) <= 1.5 * a and d * (F.c[e - 1] - p.price) > 0:
                pool = p
                break
        if pool is None:
            return None
        P = pool.price
        r, outside = -1, 0
        for k in range(e, min(e + self.RECLAIM_BARS, last) + 1):
            if d * (F.c[k] - P) > 0.02 * a:
                r = k
                break
            outside += 1
        if r < 0 or outside > 1:
            return None
        seg = F.l[e:r + 1] if d > 0 else F.h[e:r + 1]
        ext_idx = e + int(np.argmin(seg) if d > 0 else np.argmax(seg))
        E = float(seg.min() if d > 0 else seg.max())
        if d * (P - E) > 1.5 * a:
            return None
        lvl = v2_micro_level(F, d, e - 12, e)
        if not np.isfinite(lvl) or d * (lvl - P) <= 0 or d * (lvl - E) > 4.0 * a:
            return None
        for k in range(r, min(e + self.BOS_BARS, last) + 1):
            if k > r and d * (F.c[k] - P) <= 0:
                return None                                  # the reclaim was lost before the BOS
            ek = F.l[k] if d > 0 else F.h[k]
            if d * (E - ek) > 0:
                E, ext_idx = float(ek), k
                if d * (P - E) > 1.5 * a:
                    return None
            if d * (F.c[k] - lvl) > 0:
                if k not in want:
                    return None                              # BOS outside the requested bars (seen elsewhere)
                return self.build(F, d, e, r, k, ext_idx, E, P, lvl, pool)
        return None

    def build(self, F: Features, d: int, e: int, r: int, k: int, ext_idx: int, E: float, P: float, lvl: float,
              pool: Pool) -> Setup | None:
        a = float(F.atr[k])
        pos = v2_range_pos(F, k, P)
        if np.isfinite(pos) and (pos > 0.5 if d > 0 else pos < 0.5):
            return None                                      # longs only in the discount, shorts in the premium
        conf, missing = v2_of_reversal(F, d, e, r, k, ext_idx)
        if len(conf) < self.MIN_OF:
            return None
        seg = F.h[e:k + 1] if d > 0 else F.l[e:k + 1]
        H = float(seg.max() if d > 0 else seg.min())
        leg = d * (H - E)
        if leg <= 0:
            return None
        ideal = E + d * 0.5 * leg
        if d * (ideal - P) < 0.02 * a:
            ideal = P + d * 0.02 * a                         # never deeper than the reclaimed level
        z = (E + d * 0.382 * leg, E + d * 0.618 * leg, ideal)
        depth = d * (P - E) / a
        q = 0.4 * clamp(1 - abs(depth - 0.5), 0, 1) + 0.3 * {0: 1.0, 1: 0.7}.get(r - e, 0.4) \
            + 0.3 * clamp(F.body[k] / a, 0, 1)
        hints = [(p.price, "karşı likidite: " + p.label) for p in v2_pools(F, k, -pool.kind, 1.0)[:6]]
        rng_far = v2_h15(F)["rhi" if d > 0 else "rlo"][k]
        if np.isfinite(rng_far):
            hints.append((float(rng_far), "15m 24s range " + ("tepesi" if d > 0 else "dibi")))
        return self.make(F, d, k, (min(z), max(z)), ideal, E, P - d * 0.5 * a, hints, q,
                         f"LİKİDİTE SÜPÜRME + RECLAIM + MİKRO BOS ({pool.label})",
                         [f"{pool.label} {depth:.2f} ATR süpürüldü, {r - e} bar sonra geri alındı",
                          f"mikro BOS: 5m kapanış son mikro {'alçalan tepenin üstünde' if d > 0 else 'yükselen dibin altında'}",
                          "order flow: " + ", ".join(conf)],
                         pool=pool.label, pool_w=round(pool.weight, 2), touches=pool.touches, n_of=len(conf),
                         of=conf, of_max=6, of_missing=missing, level=P, ext=E, bos=lvl,
                         ctx=(1 - pos if d > 0 else pos) if np.isfinite(pos) else None,
                         tp1_cap_r=V2_TP1_CAP_R, tp1_fixed_r=V2_TP1_FIXED_R, v2_targets=True)


class TrendBreakRetest(Detector):
    """Engine B. 15m trend (EMA20/50 direction + 15m structure + efficiency >= 0.20, 1h not opposite, price within
    2.5 ATR15 of the 15m EMA20). A quiet 24-bar 5m base (1-4 ATR high, ATR6/ATR48 <= 1 before the break) is broken
    by a displacement close (>= 0.1 ATR beyond, body >= 0.5 ATR, close in the outer 35 %, range <= 3.5 ATR,
    volume z 1-5, taker delta >= 8 % in the trade direction). Fake-breakout controls: rejection wick <= 35 %,
    BTC not impulsing against, open interest not falling, no >= 1.5 weight opposing pool within 1 ATR15 ahead.
    >= 1 extra order-flow confirmation. LIMIT on the retest of the broken edge."""
    name, family, v2 = "tr_break_retest", "continuation", True
    expiry_bars = 8
    BASE = 24
    MIN_OF = 1

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:
        out: list[Setup] = []
        idxs = _valid_idx(F, idxs, warm=150)
        if idxs.size == 0:
            return out
        c = _v2(F)
        if "bh24" not in c:
            c["bh24"] = shift(rolling_max(F.h, self.BASE), 1)
            c["bl24"] = shift(rolling_min(F.l, self.BASE), 1)
        bh_all, bl_all = c["bh24"], c["bl24"]
        h15 = v2_h15(F)
        for i in idxs:
            i = int(i)
            a = float(F.atr[i])
            bh, bl = bh_all[i], bl_all[i]
            if not (np.isfinite(bh) and np.isfinite(bl)) or not (1.0 * a <= bh - bl <= 4.0 * a):
                continue
            for d in (1, -1):
                s = self.check(F, d, i, a, float(bh), float(bl), h15)
                if s is not None:
                    out.append(s)
        return out

    def check(self, F: Features, d: int, i: int, a: float, bh: float, bl: float, h15: dict[str, np.ndarray]) -> Setup | None:
        edge = bh if d > 0 else bl
        if d * (F.c[i] - edge) < 0.10 * a or F.body[i] < 0.5 * a or d * (F.c[i] - F.o[i]) <= 0:
            return None
        if (F.clv[i] if d > 0 else 1 - F.clv[i]) < 0.65 or F.rng[i] > 3.5 * a:
            return None
        if not (1.0 <= F.vz[i] <= 5.0) or d * F.dr[i] < 0.08:
            return None
        if not (h15["dir"][i] == d and F.h15_trend[i] == d and h15["er"][i] >= 0.20) or F.h1_dir[i] == -d:
            return None
        a15 = v2_a15(F, i)
        if np.isfinite(h15["e20"][i]) and d * (F.c[i] - h15["e20"][i]) > 2.5 * a15:
            return None
        wick = (F.h[i] - max(F.o[i], F.c[i])) if d > 0 else (min(F.o[i], F.c[i]) - F.l[i])
        if wick > 0.35 * F.rng[i]:
            return None
        if F.symbol != "BTCUSDT" and np.isfinite(F.btc_ret3[i]) and d * F.btc_ret3[i] < -1.0:
            return None
        if np.isfinite(F.oi_chg3[i]) and F.oi_chg3[i] < 0:
            return None
        if np.isfinite(F.exp_ratio[i - 1]) and F.exp_ratio[i - 1] > 1.0:
            return None
        ahead = [p for p in v2_pools(F, i, 1 if d > 0 else -1, V2_MIN_POOL_W) if d * (p.price - F.c[i]) > 0]
        room = min((d * (p.price - F.c[i]) for p in ahead), default=math.inf)
        if room < 1.0 * a15:
            return None
        conf, missing = v2_of_continuation(F, d, i, i - self.BASE)
        if len(conf) < self.MIN_OF:
            return None
        height = bh - bl
        seg = F.l[i - 6:i + 1] if d > 0 else F.h[i - 6:i + 1]
        anchor = float(seg.min() if d > 0 else seg.max())
        q = 0.35 + 0.25 * clamp(F.body[i] / a / 1.5, 0, 1) + 0.2 * clamp((F.vz[i] - 1) / 2, 0, 1) \
            + 0.2 * clamp(d * F.dr[i] / 0.3, 0, 1)
        hints = [(edge + d * height, "ölçülen hareket (taban yüksekliği)")]
        hints += [(p.price, "likidite: " + p.label)
                  for p in sorted(v2_pools(F, i, 1 if d > 0 else -1, 1.0), key=lambda p: d * (p.price - F.c[i]))[:6]
                  if d * (p.price - F.c[i]) > 0]
        req = [f"hacim z {F.vz[i]:+.1f}", f"taker delta %{d * F.dr[i] * 100:.0f} " + ("alım" if d > 0 else "satış")]
        return self.make(F, d, i, (edge - d * 0.15 * a, edge + d * 0.25 * a), edge + d * 0.05 * a, anchor,
                         edge - d * 0.3 * a, hints, q,
                         "15m TREND + 5m " + ("KIRILIM + RETEST" if d > 0 else "AŞAĞI KIRILIM + RETEST"),
                         [f"15m trend {'yukarı' if d > 0 else 'aşağı'} (verimlilik {h15['er'][i]:.2f}), "
                          f"24 barlık taban {height / a:.1f} ATR",
                          f"kırılım: {abs(F.c[i] - edge) / a:.2f} ATR ötede kapanış, {', '.join(req)}",
                          "order flow: " + ", ".join(conf),
                          f"önündeki ilk güçlü likidite {room / a15:.1f} ATR(15m) uzakta" if math.isfinite(room)
                          else "önünde güçlü likidite yok"],
                         n_of=len(conf) + 2, of=req + conf, of_max=5, of_missing=missing,
                         room=(room / a15) if math.isfinite(room) else 3.0, edge=edge, height=height,
                         ctx=clamp(float(h15["er"][i]) / 0.5, 0, 1),
                         tp1_cap_r=V2_TP1_CAP_R, tp1_fixed_r=V2_TP1_FIXED_R, v2_targets=True)


def v2_zigzag(sw: Swings, s: int, depth: int = 40) -> list[tuple[int, float, int]]:
    """Alternating pivots up to and including pivot s (same-kind runs keep the extreme). Oldest first."""
    pts: list[tuple[int, float, int]] = []
    for q in range(max(0, s - depth), s + 1):
        ix, p, kd = int(sw.idx[q]), float(sw.price[q]), int(sw.kind[q])
        if pts and pts[-1][2] == kd:
            if (kd == 1 and p >= pts[-1][1]) or (kd == -1 and p <= pts[-1][1]):
                pts[-1] = (ix, p, kd)
            continue
        pts.append((ix, p, kd))
    return pts


class HarmonicPRZ15(Detector):
    """Engine C (helper engine). When a 15m pivot C is confirmed, the 15m zigzag is tested for a Bat
    (B 0.382-0.50 XA, C 0.382-0.886 AB, PRZ = 0.86-0.91 XA ∩ 1.618-2.618 BC) or an AB=CD (C 0.382-0.886 AB,
    PRZ = 1.0-1.272 AB ∩ 1.13-2.24 BC). Price must reach the PRZ on 5m within 8 h without breaking C, must not
    run more than 0.5 ATR15 through it (Bat: never beyond X); a 5m micro BOS within 12 bars of the extreme
    confirms the turn (>= 1 order-flow confirmation). LIMIT at the 50 % retrace of the turn, stop beyond D."""
    name, family, v2 = "h15_prz", "reversal", True
    expiry_bars = 12
    ARRIVE_BARS = 96
    BOS_BARS = 12
    MIN_OF = 1

    def detect(self, F: Features, idxs: np.ndarray) -> list[Setup]:
        out: list[Setup] = []
        idxs = _valid_idx(F, idxs, warm=150)
        H = F.h15
        if idxs.size == 0 or H is None or len(H.swings) < 5:
            return out
        want = set(idxs.tolist())
        known5 = _v2(F).get("known5_15")
        if known5 is None:
            known5 = _v2(F)["known5_15"] = F.htf_swing_conf5(H, MIN15)
        last = int(idxs.max())
        lo_k = int(idxs.min()) - self.ARRIVE_BARS - 2 * self.BOS_BARS
        for s in np.flatnonzero((known5 >= lo_k) & (known5 <= last)):
            for pat in self.patterns(F, H, int(s)):
                st = self.follow(F, pat, int(known5[s]), last, want)
                if st is not None:
                    out.append(st)
                    break
        return out

    def patterns(self, F: Features, H: HTF, s: int) -> list[dict[str, Any]]:
        sw = H.swings
        pts = v2_zigzag(sw, s)
        if not pts or pts[-1][0] != int(sw.idx[s]) or pts[-1][2] != int(sw.kind[s]):
            return []                                        # pivot s did not become a new zigzag point
        a15 = float(H.atr[int(sw.idx[s])])
        if not (np.isfinite(a15) and a15 > 0):
            return []
        C = pts[-1]
        d = C[2]                                             # C is a high -> D will be a low -> long
        out: list[dict[str, Any]] = []
        if len(pts) >= 4:                                     # Bat: X A B C
            X, A, B, _ = pts[-4:]
            xa = d * (A[1] - X[1])
            ab = d * (A[1] - B[1])
            bc = d * (C[1] - B[1])
            if xa >= 3 * a15 and ab > 0 and bc > 0 and C[0] - X[0] <= 200:
                rb, rc = ab / xa, bc / ab
                if 0.362 <= rb <= 0.52 and 0.382 <= rc <= 0.886:
                    p1 = sorted((A[1] - d * 0.91 * xa, A[1] - d * 0.86 * xa))
                    p2 = sorted((C[1] - d * 2.618 * bc, C[1] - d * 1.618 * bc))
                    lo, hi = max(p1[0], p2[0]), min(p1[1], p2[1])
                    if lo < hi and hi - lo <= 2.5 * a15:
                        out.append({"name": "bat", "d": d, "X": X[1], "A": A[1], "B": B[1], "C": C[1], "c_idx": C[0],
                                    "near": hi if d > 0 else lo, "far": lo if d > 0 else hi, "a15": a15,
                                    "ratios": {"B/XA": round(rb, 3), "C/AB": round(rc, 3)}})
        if len(pts) >= 3:                                     # AB=CD: A B C
            A, B, _ = pts[-3:]
            ab = d * (A[1] - B[1])
            bc = d * (C[1] - B[1])
            if ab >= 2 * a15 and bc > 0 and C[0] - A[0] <= 120:
                rc = bc / ab
                if 0.382 <= rc <= 0.886:
                    p1 = sorted((C[1] - d * 1.272 * ab, C[1] - d * 1.0 * ab))
                    p2 = sorted((C[1] - d * 2.24 * bc, C[1] - d * 1.13 * bc))
                    lo, hi = max(p1[0], p2[0]), min(p1[1], p2[1])
                    if lo < hi and hi - lo <= 2.5 * a15:
                        out.append({"name": "abcd", "d": d, "X": math.nan, "A": A[1], "B": B[1], "C": C[1],
                                    "c_idx": C[0], "near": hi if d > 0 else lo, "far": lo if d > 0 else hi,
                                    "a15": a15, "ratios": {"C/AB": round(rc, 3)}})
        return out

    def follow(self, F: Features, pat: dict[str, Any], k_known: int, last: int, want: set[int]) -> Setup | None:
        d, near, far, Cp, a15 = pat["d"], pat["near"], pat["far"], pat["C"], pat["a15"]
        c5 = int(np.searchsorted(F.t, int(F.h15.bars.t[pat["c_idx"]]) + MIN15, side="left"))   # first 5m bar after C
        stop_k = min(k_known + self.ARRIVE_BARS + self.BOS_BARS, last)
        arrived = -1
        E, ext_idx, lvl = math.nan, -1, math.nan
        for k in range(c5, stop_k + 1):
            fav, adv = (F.h[k], F.l[k]) if d > 0 else (F.l[k], F.h[k])
            if arrived < 0:
                if d * (fav - Cp) > 0:
                    return None                              # C was exceeded: not the pattern's C
                if d * (adv - near) > 0:
                    if k >= k_known + self.ARRIVE_BARS:
                        return None                          # the PRZ was not reached in time
                    continue
                arrived = k
            if np.isnan(E) or d * (E - adv) > 0:
                E, ext_idx = float(adv), k
                if d * (far - E) > 0.5 * a15 or (np.isfinite(pat["X"]) and d * (pat["X"] - E) >= 0):
                    return None                              # ran through the PRZ (or beyond X): failed
                lvl = v2_micro_level(F, d, max(c5, arrived - 24), ext_idx)
            if k - ext_idx > self.BOS_BARS:
                continue                                     # no turn yet; a new extreme restarts the clock
            if np.isfinite(lvl) and d * (F.c[k] - lvl) > 0:
                if k < k_known or k not in want:
                    return None
                return self.build(F, pat, k, ext_idx, E, lvl, arrived)
        return None

    def build(self, F: Features, pat: dict[str, Any], k: int, ext_idx: int, E: float, lvl: float,
              arrived: int) -> Setup | None:
        d = pat["d"]
        a = float(F.atr[k])
        conf, missing = v2_of_reversal(F, d, ext_idx, ext_idx, k, ext_idx)
        if len(conf) < self.MIN_OF:
            return None
        seg = F.h[ext_idx:k + 1] if d > 0 else F.l[ext_idx:k + 1]
        Hx = float(seg.max() if d > 0 else seg.min())
        leg = d * (Hx - E)
        if leg <= 0:
            return None
        ideal = E + d * min(0.5 * leg, d * (pat["near"] - E))   # limit inside the PRZ, never above its near edge
        if d * (ideal - E) < 0.1 * a:
            return None
        z = (E + 0.5 * (ideal - E), ideal + d * 0.1 * a, ideal)
        ad = d * (pat["A"] - E)
        hints = [(E + d * 0.382 * ad, "0.382 AD"), (E + d * 0.618 * ad, "0.618 AD"), (pat["C"], "C noktası")]
        hints += [(p.price, "karşı likidite: " + p.label) for p in v2_pools(F, k, d, 1.0)[:4]]
        lo, hi = sorted((pat["near"], pat["far"]))
        pools = [p for p in v2_pools(F, max(arrived - 1, 0), -d, 1.0) if lo - 0.2 * pat["a15"] <= p.price <= hi + 0.2 * pat["a15"]]
        pw = max((p.weight for p in pools), default=0.0)
        pos = v2_range_pos(F, k, E)
        width = (hi - lo) / pat["a15"]
        q = 0.5 + 0.3 * clamp(1 - width / 2.5, 0, 1) + 0.2 * clamp(F.body[k] / a, 0, 1)
        nm = "BAT" if pat["name"] == "bat" else "AB=CD"
        return self.make(F, d, k, (min(z), max(z)), ideal, E, E, hints, q, f"15m {nm} PRZ + 5m MİKRO BOS",
                         [f"15m {nm}: " + ", ".join(f"{kk} {vv:.3f}" for kk, vv in pat["ratios"].items())
                          + f"; PRZ {lo:.6g} – {hi:.6g}",
                          "PRZ içinde likidite: " + (pools[0].label if pools else "yok"),
                          "5m mikro BOS ile dönüş teyidi", "order flow: " + ", ".join(conf)],
                         pattern=pat["name"], prz=[lo, hi], pool_w=round(2.0 + pw, 2), n_of=len(conf), of=conf,
                         of_max=6, of_missing=missing, bos=lvl,
                         ctx=(1 - pos if d > 0 else pos) if np.isfinite(pos) else None,
                         tp1_cap_r=V2_TP1_CAP_R, tp1_fixed_r=V2_TP1_FIXED_R, v2_targets=True)


def _btc_component(F: Features, i: int, d: int) -> float | None:
    """BTC context score in 0..1 (None when BTC data is missing)."""
    if F.symbol == "BTCUSDT":
        return REGIME_FIT["continuation"].get(int(F.regime[i]) * d, 0.5) * 0.5 + 0.5
    if np.isfinite(F.btc_ret3[i]):
        b = {2: 1.0, 1: 0.9, 0: 0.7, -1: 0.45, -2: 0.25}.get(int(F.btc_regime[i]) * d, 0.6)
        if d * F.btc_ret3[i] < -1.5:
            b = min(b, 0.2)   # BTC is impulsing against the trade right now
        return b
    return None


def score_v2(F: Features, plan: Plan, max_cost_r: float) -> Plan:
    """Confluence score of a v2 setup, 0-100, fixed weights (pre-registered): liquidity level, pattern,
    order flow, 15m context, trade geometry (realistic TP1, low cost) and BTC."""
    st, i, d = plan.setup, plan.setup.i, plan.setup.direction
    m = st.meta
    comp: dict[str, float] = {}
    missing = list(m.get("of_missing", []))
    if st.strategy == "tr_break_retest":
        comp["level"] = clamp(float(m.get("room", 0.0)) / 3.0, 0, 1)
    else:
        comp["level"] = clamp(float(m.get("pool_w", 0.0)) / 4.0, 0, 1)
    comp["pattern"] = st.quality
    comp["orderflow"] = clamp(float(m.get("n_of", 0)) / max(float(m.get("of_max", 6)), 1.0), 0, 1)
    ctx = m.get("ctx")
    comp["context"] = MISSING_VALUE if ctx is None or not math.isfinite(ctx) else clamp(float(ctx), 0, 1)
    t1 = plan.tp_net_r[0]
    g = 1.0 if 1.0 <= t1 <= 2.0 else (clamp(t1, 0, 1) if t1 < 1.0 else clamp(1 - (t1 - 2.0) / 2.0, 0.2, 1))
    comp["geometry"] = 0.6 * g + 0.4 * clamp(1 - plan.cost_r / max_cost_r, 0, 1)
    b = _btc_component(F, i, d)
    if b is None:
        comp["btc"] = MISSING_VALUE
        missing.append("BTC context")
    else:
        comp["btc"] = b
    plan.components = comp
    plan.missing = missing
    plan.score = round(100.0 * sum(V2_WEIGHTS[k] * comp[k] for k in V2_WEIGHTS), 1)
    plan.grade = "A" if plan.score >= 75 else "B" if plan.score >= 62 else "C" if plan.score >= 50 else "D"
    return plan


DETECTORS: dict[str, Detector] = {d.name: d for d in (
    SweepReclaim(), FailedBreak(), BreakoutRetest(), CompressionExpansion(), FlagPennant(), DoubleTopBottom(),
    HeadShoulders(), FVGRetest(), SupplyDemand(), HarmonicBat(), HarmonicABCD(), HarmonicGartley(),
    HarmonicButterflyCrab(), LiquidationFlush(), HTFPullback(), LiqSweepMSS(), TrendBreakRetest(), HarmonicPRZ15())}
STRATEGY_NAMES = list(DETECTORS)


# =================================================================================================
# Trade planner: limit entry, structural stop, liquidity targets, net R/R after costs
# =================================================================================================

@dataclass
class Plan:
    setup: Setup
    entry: float
    zone_lo: float
    zone_hi: float
    stop: float
    risk: float                  # |entry - stop| in price
    risk_net: float              # what a full stop really costs (fees + slippage included): this is 1 R
    targets: list[tuple[float, str]]
    tp_net_r: list[float]
    alloc: list[float]
    cost_r: float                # fees + slippage of a stopped trade, in R
    be_price: float              # stop after TP1 (covers fees)
    arm_dist: float
    runaway: float
    deadline: int                # ms: an unfilled limit expires at this time
    max_hold_ms: int
    invalidation: float
    tick: float
    spread_bps: float
    atr: float
    regime: int
    vol_state: int
    maker: float
    taker: float
    slip_stop: float
    slip_mkt: float
    tt: float                    # trade-through distance needed for a limit fill
    score: float = 0.0
    grade: str = ""
    components: dict[str, float] = field(default_factory=dict)
    missing: list[str] = field(default_factory=list)
    detect_close: float = float("nan")

    @property
    def d(self) -> int:
        return self.setup.direction


def _merge_levels(levels: list[tuple[float, str]], d: int, entry: float, merge: float) -> list[tuple[float, str]]:
    lv = sorted([(p, t) for p, t in levels if np.isfinite(p) and d * (p - entry) > 0], key=lambda x: d * (x[0] - entry))
    out: list[tuple[float, str]] = []
    for p, t in lv:
        if out and abs(p - out[-1][0]) <= merge:
            if t not in out[-1][1]:
                out[-1] = (out[-1][0], out[-1][1] + " + " + t)
            continue
        out.append((p, t))
    return out


def target_levels(F: Features, i: int, d: int, entry: float, hints: list[tuple[float, str]],
                  only_hints: bool = False) -> list[tuple[float, str]]:
    """Resting liquidity in the trade direction, known at bar i. v2 setups pass their own liquidity-map targets
    (pools of weight >= 1 and pattern targets) and nothing else is added (no VWAP bands / minor 5m swings)."""
    if only_hints:
        return [(float(p), t) for p, t in hints]
    kind = 1 if d > 0 else -1
    lv: list[tuple[float, str]] = [(p, "5m swing " + ("high" if d > 0 else "low"))
                                   for _, p in F.swings_known(i, kind, lookback=288, unswept=True)]
    lv += F.htf_levels(i, kind)
    for arr, nm in ((F.pdh, "prior-day high"), (F.asia_high, "Asia high"), (F.day_high, "day high")) if d > 0 else \
            ((F.pdl, "prior-day low"), (F.asia_low, "Asia low"), (F.day_low, "day low")):
        if np.isfinite(arr[i]):
            lv.append((float(arr[i]), nm))
    vw, sd = F.vwap[i], F.vwap_sd[i]
    if np.isfinite(vw):
        lv.append((float(vw), "session VWAP"))
        if np.isfinite(sd) and sd > 0:
            lv += [(float(vw + d * sd), "VWAP " + ("+" if d > 0 else "-") + "1σ"),
                   (float(vw + d * 2 * sd), "VWAP " + ("+" if d > 0 else "-") + "2σ")]
    lv += [(float(p), t) for p, t in hints]
    return lv


class TradePlanner:
    def __init__(self, s: Settings):
        self.p, self.cost = s.plan, s.costs

    def plan(self, F: Features, st: Setup, spread_bps: float | None = None) -> tuple[Plan | None, str]:
        P, C = self.p, self.cost
        i, d = st.i, st.direction
        a = float(F.atr[i])
        tick = F.tick
        spread_bps = C.backtest_spread_bps if spread_bps is None else spread_bps
        price = float(F.c[i])
        spread = price * spread_bps / 1e4
        entry = round_tick(st.ideal, tick)
        slip_stop, slip_mkt = C.stop_slippage_bps / 1e4, C.market_slippage_bps / 1e4
        buffer = max(P.stop_buffer_atr * a, P.stop_spread_mult * spread, 2 * tick) + price * slip_stop
        stop = st.stop_anchor - d * buffer
        if d * (entry - stop) < P.min_stop_atr * a:          # noise floor: a stop inside 0.5 ATR is a coin flip
            stop = entry - d * P.min_stop_atr * a
        stop = round_tick(stop, tick, "down" if d > 0 else "up")
        risk = d * (entry - stop)
        if risk <= 0:
            return None, "invalid stop"
        if risk > P.max_stop_atr * a:
            return None, "stop too wide"
        xp = stop * (1 - d * slip_stop)
        risk_net = d * (entry - xp) + entry * C.maker_fee + xp * C.taker_fee
        cost_r = (entry * C.maker_fee + xp * C.taker_fee + abs(stop - xp)) / risk_net
        if cost_r > P.max_cost_r:
            return None, "costs too high for this stop"
        front = max(P.target_front_atr * a, 2 * spread, tick)
        levels = _merge_levels(target_levels(F, i, d, entry, st.hints, bool(st.meta.get("v2_targets"))), d, entry,
                               P.level_merge_atr * a)
        tps: list[tuple[float, str]] = []
        last = entry
        for p, lab in levels:
            tp = round_tick(p - d * front, tick)
            dist = d * (tp - entry)
            if dist < P.min_target_r * risk:
                continue
            if tps and d * (tp - last) < P.min_tp_gap_r * risk:
                continue
            tps.append((tp, lab))
            last = tp
            if len(tps) == 3:
                break
        if not tps:
            return None, "no liquidity target"
        tp_net = [(d * (tp - entry) - entry * C.maker_fee - tp * C.maker_fee) / risk_net for tp, _ in tps]
        if tp_net[0] < P.min_tp1_net_r:
            return None, "TP1 too close for the stop (net R/R)"
        cap = float(st.meta.get("tp1_cap_r") or 0.0)
        if cap > 0 and tp_net[0] > cap:
            # the first resting liquidity is far away: take a partial profit at a realistic fixed distance first
            fx = float(st.meta.get("tp1_fixed_r", 1.2))
            mk = C.maker_fee
            tp_fx = round_tick((entry * (1 + d * mk) + d * fx * risk_net) / (1 - d * mk), tick, "down" if d > 0 else "up")
            tps = [(tp_fx, f"kısmi kâr {fx:.1f}R (ilk likidite {tp_net[0]:.1f}R uzakta)")] + tps[:2]
            tp_net = [(d * (tp - entry) - entry * C.maker_fee - tp * C.maker_fee) / risk_net for tp, _ in tps]
        alloc = {1: [1.0], 2: [0.6, 0.4], 3: [0.5, 0.3, 0.2]}[len(tps)]
        be = entry * (1 + d * (C.maker_fee + C.taker_fee + 2 * slip_stop))
        tp1 = tps[0][0]
        plan = Plan(st, entry, st.zone_lo, st.zone_hi, stop, risk, risk_net, tps, tp_net, alloc, cost_r,
                    round_tick(be, tick, "up" if d > 0 else "down"), P.arm_distance_atr * a,
                    entry + d * P.runaway_frac * abs(tp1 - entry), st.t + st.expiry_bars * MIN5, P.max_hold_min * MIN1,
                    st.invalidation, tick, spread_bps, a, int(F.regime[i]), int(F.vol_state[i]),
                    C.maker_fee, C.taker_fee, slip_stop, slip_mkt, entry * C.trade_through_bps / 1e4)
        plan.detect_close = price
        return plan, "ok"


# --------------------------------------------------------------------------------- scoring

# Hypotheses, fixed before testing; keyed by regime * direction (+2 = strong trend in the trade direction)
REGIME_FIT = {
    "continuation": {2: 1.0, 1: 0.8, 0: 0.4, -1: 0.15, -2: 0.05},
    "reversal": {2: 0.8, 1: 0.8, 0: 1.0, -1: 0.5, -2: 0.2},
}
SCORE_WEIGHTS = {"regime": 0.18, "structure": 0.20, "delta": 0.08, "oi": 0.06, "depth": 0.04, "entry": 0.10,
                 "cost": 0.10, "target": 0.14, "btc": 0.10}
MISSING_VALUE = 0.4   # an absent input is scored slightly below neutral, so missing data lowers confidence


def score_plan(F: Features, plan: Plan, max_cost_r: float) -> Plan:
    st, i, d = plan.setup, plan.setup.i, plan.setup.direction
    if getattr(DETECTORS.get(st.strategy), "v2", False):
        return score_v2(F, plan, max_cost_r)
    fam = DETECTORS[st.strategy].family if st.strategy in DETECTORS else "reversal"
    comp: dict[str, float] = {}
    missing: list[str] = []
    comp["regime"] = REGIME_FIT[fam].get(int(F.regime[i]) * d, 0.5)
    comp["structure"] = st.quality
    x = F.flow6[i] if fam == "continuation" else F.dr[i]
    comp["delta"] = clamp(0.5 + 2.5 * d * x, 0, 1)
    if np.isfinite(F.oi_chg3[i]):
        o = F.oi_chg3[i] / 0.01
        comp["oi"] = clamp(0.5 + (o if fam == "continuation" else -o), 0, 1)
    else:
        comp["oi"] = MISSING_VALUE
        missing.append("open interest")
    if np.isfinite(F.imb02[i]):
        comp["depth"] = clamp(0.5 + d * F.imb02[i], 0, 1)
    else:
        comp["depth"] = MISSING_VALUE
        missing.append("order book depth")
    dist = d * (F.c[i] - plan.entry) / max(plan.atr, 1e-12)
    e = clamp(1 - (dist - 0.2) / 2.0, 0.2, 1.0)
    if fam == "continuation" and np.isfinite(F.extension[i]) and d * F.extension[i] > 2.5:
        e *= 0.5   # late, over-extended move
    comp["entry"] = e
    comp["cost"] = clamp(1 - plan.cost_r / max_cost_r, 0, 1)
    comp["target"] = 0.7 * clamp(plan.tp_net_r[0] / 2.0, 0, 1) + 0.3 * (1.0 if len(plan.targets) >= 2 else 0.0)
    if F.symbol == "BTCUSDT":
        comp["btc"] = REGIME_FIT["continuation"].get(int(F.regime[i]) * d, 0.5) * 0.5 + 0.5
    elif np.isfinite(F.btc_ret3[i]):
        b = {2: 1.0, 1: 0.9, 0: 0.7, -1: 0.45, -2: 0.25}.get(int(F.btc_regime[i]) * d, 0.6)
        if d * F.btc_ret3[i] < -1.5:
            b = min(b, 0.2)   # BTC is impulsing against the trade right now
        comp["btc"] = b
    else:
        comp["btc"] = MISSING_VALUE
        missing.append("BTC context")
    plan.components = comp
    plan.missing = missing
    plan.score = round(100.0 * sum(SCORE_WEIGHTS[k] * comp[k] for k in SCORE_WEIGHTS), 1)
    plan.grade = "A" if plan.score >= 75 else "B" if plan.score >= 62 else "C" if plan.score >= 50 else "D"
    return plan


# --------------------------------------------------------------------------------- approvals
# Written by `python stp5m.py research --write-approvals` from the out-of-sample result. Do not edit by
# hand. A strategy/direction that is not listed here has NOT passed the pre-registered test and is never
# sent to Telegram as a tradable signal (unless telegram.send_unapproved is switched on by the user).
APPROVALS_PERIOD = '2026-08-01 .. 2026-12-01'
APPROVALS_NOTE = 'pre-registered dev 2026-03-01..2026-08-01 / holdout 2026-08-01..2026-12-01 test; 0 strategy/direction pair(s) passed'
APPROVED: dict[str, dict[str, Any]] = {}
STRATEGY_EVIDENCE: dict[str, dict[str, Any]] = {'breakout_retest:LONG': {'approved': False,
                          'avg_r': -0.1465,
                          'ci': [-0.265, -0.0251],
                          'fails': ['no regime with >= 30 dev fills and positive mean R'],
                          'filtered': False,
                          'n': 392,
                          'win': 0.4031},
 'breakout_retest:SHORT': {'approved': False,
                           'avg_r': -0.2101,
                           'ci': [-0.329, -0.082],
                           'fails': ['no regime with >= 30 dev fills and positive mean R'],
                           'filtered': False,
                           'n': 328,
                           'win': 0.3811},
 'compression_expansion:LONG': {'approved': False,
                                'avg_r': -0.2004,
                                'ci': [-0.4771, 0.1071],
                                'fails': ['no regime with >= 30 dev fills and positive mean R'],
                                'filtered': False,
                                'n': 62,
                                'win': 0.3548},
 'compression_expansion:SHORT': {'approved': False,
                                 'avg_r': 0.0102,
                                 'ci': [-0.409, 0.4346],
                                 'fails': ['no regime with >= 30 dev fills and positive mean R'],
                                 'filtered': False,
                                 'n': 34,
                                 'win': 0.4706},
 'double_top_bottom:LONG': {'approved': False,
                            'avg_r': -0.0192,
                            'ci': [-0.2198, 0.1917],
                            'fails': ['no score threshold with >= 60 dev fills and positive mean R'],
                            'filtered': False,
                            'n': 81,
                            'win': 0.5432},
 'double_top_bottom:SHORT': {'approved': False,
                             'avg_r': -0.0411,
                             'ci': [-0.2664, 0.1929],
                             'fails': ['no regime with >= 30 dev fills and positive mean R'],
                             'filtered': False,
                             'n': 66,
                             'win': 0.5303},
 'failed_break:LONG': {'approved': False,
                       'avg_r': -0.1592,
                       'ci': [-0.2377, -0.0734],
                       'fails': ['no regime with >= 30 dev fills and positive mean R'],
                       'filtered': False,
                       'n': 1246,
                       'win': 0.3411},
 'failed_break:SHORT': {'approved': False,
                        'avg_r': -0.073,
                        'ci': [-0.1518, 0.0054],
                        'fails': ['no regime with >= 30 dev fills and positive mean R'],
                        'filtered': False,
                        'n': 1184,
                        'win': 0.3868},
 'flag_pennant:LONG': {'approved': False,
                       'avg_r': -0.2625,
                       'ci': [-0.4994, 0.0096],
                       'fails': ['only 75 out-of-sample fills (< 100)',
                                 'out-of-sample mean -0.262R <= 0',
                                 '95% CI includes zero',
                                 'first half -0.261R',
                                 'second half -0.265R',
                                 'walk-forward OOS -0.192R'],
                       'filtered': True,
                       'n': 75,
                       'win': 0.32},
 'flag_pennant:SHORT': {'approved': False,
                        'avg_r': -0.1198,
                        'ci': [-0.2147, -0.0257],
                        'fails': ['no regime with >= 30 dev fills and positive mean R'],
                        'filtered': False,
                        'n': 533,
                        'win': 0.4165},
 'fvg_retest:LONG': {'approved': False,
                     'avg_r': -0.1264,
                     'ci': [-0.2167, -0.0314],
                     'fails': ['no regime with >= 30 dev fills and positive mean R'],
                     'filtered': False,
                     'n': 1305,
                     'win': 0.3103},
 'fvg_retest:SHORT': {'approved': False,
                      'avg_r': -0.1229,
                      'ci': [-0.342, 0.1373],
                      'fails': ['out-of-sample mean -0.123R <= 0',
                                '95% CI includes zero',
                                'first half -0.127R',
                                'second half -0.111R',
                                'walk-forward OOS -0.153R'],
                      'filtered': True,
                      'n': 225,
                      'win': 0.2711},
 'harmonic_abcd:LONG': {'approved': False,
                        'avg_r': -0.1867,
                        'ci': [-0.4511, 0.0814],
                        'fails': ['only 80 out-of-sample fills (< 100)',
                                  'out-of-sample mean -0.187R <= 0',
                                  '95% CI includes zero',
                                  'first half -0.212R',
                                  'second half -0.152R',
                                  'walk-forward OOS -0.072R'],
                        'filtered': True,
                        'n': 80,
                        'win': 0.3625},
 'harmonic_abcd:SHORT': {'approved': False,
                         'avg_r': -0.1777,
                         'ci': [-0.3716, 0.0249],
                         'fails': ['no regime with >= 30 dev fills and positive mean R'],
                         'filtered': False,
                         'n': 109,
                         'win': 0.3853},
 'harmonic_bat:LONG': {'approved': False,
                       'avg_r': -0.4155,
                       'ci': [-1.0016, 0.5284],
                       'fails': ['no regime with >= 30 dev fills and positive mean R'],
                       'filtered': False,
                       'n': 10,
                       'win': 0.2},
 'harmonic_bat:SHORT': {'approved': False,
                        'avg_r': -0.6868,
                        'ci': None,
                        'fails': ['no regime with >= 30 dev fills and positive mean R'],
                        'filtered': False,
                        'n': 5,
                        'win': 0.2},
 'harmonic_butterfly_crab:LONG': {'approved': False,
                                  'avg_r': -0.6569,
                                  'ci': [-1.0, -0.1684],
                                  'fails': ['no regime with >= 30 dev fills and positive mean R'],
                                  'filtered': False,
                                  'n': 13,
                                  'win': 0.1538},
 'harmonic_butterfly_crab:SHORT': {'approved': False,
                                   'avg_r': -1.0,
                                   'ci': None,
                                   'fails': ['no regime with >= 30 dev fills and positive mean R'],
                                   'filtered': False,
                                   'n': 2,
                                   'win': 0.0},
 'harmonic_gartley:LONG': {'approved': False,
                           'avg_r': -0.4581,
                           'ci': None,
                           'fails': ['no regime with >= 30 dev fills and positive mean R'],
                           'filtered': False,
                           'n': 9,
                           'win': 0.3333},
 'harmonic_gartley:SHORT': {'approved': False,
                            'avg_r': -0.5165,
                            'ci': [-1.0033, 0.0477],
                            'fails': ['no regime with >= 30 dev fills and positive mean R'],
                            'filtered': False,
                            'n': 12,
                            'win': 0.25},
 'head_shoulders:LONG': {'approved': False,
                         'avg_r': 0.0049,
                         'ci': [-0.2875, 0.3347],
                         'fails': ['no regime with >= 30 dev fills and positive mean R'],
                         'filtered': False,
                         'n': 81,
                         'win': 0.4074},
 'head_shoulders:SHORT': {'approved': False,
                          'avg_r': 0.1377,
                          'ci': [-0.2499, 0.5413],
                          'fails': ['no regime with >= 30 dev fills and positive mean R'],
                          'filtered': False,
                          'n': 42,
                          'win': 0.5238},
 'htf_pullback:LONG': {'approved': False,
                       'avg_r': -0.0483,
                       'ci': [-0.4213, 0.3241],
                       'fails': ['no regime with >= 30 dev fills and positive mean R'],
                       'filtered': False,
                       'n': 31,
                       'win': 0.4194},
 'htf_pullback:SHORT': {'approved': False,
                        'avg_r': -0.0276,
                        'ci': [-0.3622, 0.4066],
                        'fails': ['no regime with >= 30 dev fills and positive mean R'],
                        'filtered': False,
                        'n': 28,
                        'win': 0.5},
 'liquidation_flush:LONG': {'approved': False,
                            'avg_r': -0.1611,
                            'ci': [-0.5312, 0.2504],
                            'fails': ['only 43 out-of-sample fills (< 100)',
                                      'out-of-sample mean -0.161R <= 0',
                                      '95% CI includes zero',
                                      'first half -0.059R',
                                      'second half -0.279R',
                                      'walk-forward OOS -0.185R'],
                            'filtered': True,
                            'n': 43,
                            'win': 0.3721},
 'liquidation_flush:SHORT': {'approved': False,
                             'avg_r': -0.4009,
                             'ci': [-0.657, -0.0884],
                             'fails': ['no regime with >= 30 dev fills and positive mean R'],
                             'filtered': False,
                             'n': 65,
                             'win': 0.2615},
 'supply_demand:LONG': {'approved': False,
                        'avg_r': -0.0827,
                        'ci': [-0.3599, 0.2287],
                        'fails': ['no score threshold with >= 60 dev fills and positive mean R'],
                        'filtered': False,
                        'n': 135,
                        'win': 0.2296},
 'supply_demand:SHORT': {'approved': False,
                         'avg_r': -0.1307,
                         'ci': [-0.4909, 0.2623],
                         'fails': ['no regime with >= 30 dev fills and positive mean R'],
                         'filtered': False,
                         'n': 66,
                         'win': 0.2576},
 'sweep_reclaim:LONG': {'approved': False,
                        'avg_r': -0.2207,
                        'ci': [-0.2724, -0.1643],
                        'fails': ['no regime with >= 30 dev fills and positive mean R'],
                        'filtered': False,
                        'n': 6238,
                        'win': 0.2278},
 'sweep_reclaim:SHORT': {'approved': False,
                         'avg_r': -0.1579,
                         'ci': [-0.2101, -0.0978],
                         'fails': ['no regime with >= 30 dev fills and positive mean R'],
                         'filtered': False,
                         'n': 5249,
                         'win': 0.2425}}


def approval_for(strategy: str, d: int, regime: int, score: float, symbol: str = "",
                 sc: "Scorecard | None" = None) -> tuple[bool, str]:
    key = f"{strategy}:{'LONG' if d > 0 else 'SHORT'}"
    if strategy in V2_NAMES:
        a = V2_APPROVED.get(key)
        if not a:
            ev = V2_EVIDENCE.get(key)
            if ev:
                return False, f"rejected by the pre-registered holdout test ({V2_PERIOD}: n={ev['n']}, " \
                              f"mean {fnum(ev['avg_r'], 3)}R)"
            return False, "not approved (no out-of-sample evidence)"
        if score < float(a.get("min_score", 0)):
            return False, f"score {score:.0f} below the approved minimum {a['min_score']:.0f}"
        if a.get("ev_min") is not None:
            est = (sc or v2_scorecard()).estimate(strategy, d, REGIMES.get(regime, "RANGE"), symbol)
            if est["ev"] < float(a["ev_min"]):
                return False, f"estimated EV {est['ev']:+.2f}R below the approved minimum {a['ev_min']:+.2f}R"
        return True, "approved"
    a = APPROVED.get(key)
    if not a:
        return False, "not approved (no out-of-sample evidence)"
    if a.get("regimes") and REGIMES.get(regime, "RANGE") not in a["regimes"]:
        return False, f"regime {REGIMES.get(regime)} not in the approved set"
    if score < float(a.get("min_score", 0)):
        return False, f"score {score:.0f} below the approved minimum {a['min_score']:.0f}"
    return True, "approved"


# ------------------------------------------------------------------- v2 quality control (scorecard)
SC_K = 30.0          # shrinkage strength (in trades) of every cell toward its parent cell


class Scorecard:
    """Measured history of a setup: its strategy/direction, the market regime and the coin itself.
    Cells hold [filled trades, sum of net R, wins]. Each level is shrunk toward its parent (empirical Bayes,
    k = 30 trades): all v2 trades -> strategy/direction -> + regime -> + coin. A coin with 3 trades therefore
    moves the estimate only a little; the estimate is the expected net R per FILLED trade."""

    def __init__(self, cells: dict[str, Any] | None = None):
        self.cells: dict[str, list[float]] = {k: [float(x) for x in v] for k, v in (cells or {}).items()}

    @staticmethod
    def keys(strategy: str, d: int, regime: str, symbol: str) -> tuple[str, str, str, str]:
        sd = f"{strategy}:{'LONG' if d > 0 else 'SHORT'}"
        return "ALL", sd, f"{sd}|{regime}", f"{sd}|@{symbol}"

    def add(self, strategy: str, d: int, regime: str, symbol: str, r: float) -> None:
        for k in self.keys(strategy, d, regime, symbol):
            c = self.cells.setdefault(k, [0.0, 0.0, 0.0])
            c[0] += 1.0
            c[1] += float(r)
            c[2] += 1.0 if r > 0 else 0.0

    @classmethod
    def from_records(cls, recs: Iterable[dict[str, Any]], until: int | None = None) -> "Scorecard":
        """Only trades that were filled AND closed before `until` (their outcome was known by then)."""
        sc = cls()
        for x in recs:
            if not (x["filled"] and x["final_state"] == "CLOSED"):
                continue
            if until is not None and int(x["exit_t"] or 0) >= until:
                continue
            sc.add(x["strategy"], int(x["dir"]), x["regime"], x["symbol"], float(x["r"]))
        return sc

    def cell(self, k: str) -> tuple[float, float, float]:
        c = self.cells.get(k)
        return (0.0, 0.0, 0.0) if c is None else (c[0], c[1], c[2])

    def estimate(self, strategy: str, d: int, regime: str, symbol: str, k: float = SC_K) -> dict[str, Any]:
        kg, ks, kr, ky = self.keys(strategy, d, regime, symbol)
        n0, s0, _ = self.cell(kg)
        mu0 = s0 / n0 if n0 else 0.0
        out: dict[str, Any] = {}
        prior = mu0
        for nm, key in (("setup", ks), ("regime", kr), ("coin", ky)):
            n, sm, w = self.cell(key)
            prior = (sm + k * prior) / (n + k)
            out[nm] = {"n": int(n), "avg_r": sm / n if n else None, "win": w / n if n else None}
        out["ev"] = prior
        return out


_V2_SC: list[Scorecard] = []


def v2_scorecard() -> Scorecard:
    """The scorecard written by the last confluence research run (embedded below)."""
    if not _V2_SC:
        _V2_SC.append(Scorecard(V2_SCORECARD))
    return _V2_SC[0]


# >>> v2 evidence: written by `python stp5m.py confluence --write-approvals`; do not edit by hand
V2_PERIOD = '2025-07-01 .. 2026-01-01'
V2_NOTE = 'pre-registered dev 2026-03-01..2026-12-01 (walk-forward from 2026-06-01) / holdout 2025-07-01..2026-01-01; 0 engine/direction pair(s) passed'
V2_APPROVED: dict[str, dict[str, Any]] = {}
V2_EVIDENCE: dict[str, dict[str, Any]] = {'h15_prz:LONG': {'approved': False,
                  'avg_r': 0.01,
                  'ci': [-0.3164, 0.3164],
                  'fails': ['no score / EV threshold with >= 60 walk-forward fills and a positive mean R'],
                  'filtered': False,
                  'n': 60,
                  'win': 0.4333},
 'h15_prz:SHORT': {'approved': False,
                   'avg_r': -0.4192,
                   'ci': [-0.7936, -0.0958],
                   'fails': ['no score / EV threshold with >= 60 walk-forward fills and a positive mean R'],
                   'filtered': False,
                   'n': 26,
                   'win': 0.3077},
 'lq_sweep_mss:LONG': {'approved': False,
                       'avg_r': -0.1739,
                       'ci': [-0.441, 0.1159],
                       'fails': ['only 75 holdout fills (< 100)',
                                 'holdout mean -0.174R <= 0',
                                 '95% CI includes zero',
                                 'first half -0.214R',
                                 'second half -0.131R'],
                       'filtered': True,
                       'n': 75,
                       'win': 0.3867},
 'lq_sweep_mss:SHORT': {'approved': False,
                        'avg_r': -0.0214,
                        'ci': [-0.191, 0.166],
                        'fails': ['holdout mean -0.021R <= 0', '95% CI includes zero', 'first half -0.149R'],
                        'filtered': True,
                        'n': 256,
                        'win': 0.4023},
 'tr_break_retest:LONG': {'approved': False,
                          'avg_r': -0.3345,
                          'ci': [-0.6097, -0.0551],
                          'fails': ['no score / EV threshold with >= 60 walk-forward fills and a positive '
                                    'mean R'],
                          'filtered': False,
                          'n': 59,
                          'win': 0.322},
 'tr_break_retest:SHORT': {'approved': False,
                           'avg_r': -0.0248,
                           'ci': [-0.2906, 0.2366],
                           'fails': ['no score / EV threshold with >= 60 walk-forward fills and a positive '
                                     'mean R'],
                           'filtered': False,
                           'n': 88,
                           'win': 0.4545}}
V2_SCORECARD: dict[str, list[float]] = {'ALL': [2497, -219.5142, 1010],
 'h15_prz:LONG': [167, 4.9465, 77],
 'h15_prz:LONG|@1000CATUSDT': [1, 0.6074, 1],
 'h15_prz:LONG|@1000PEPEUSDT': [2, -2.0, 0],
 'h15_prz:LONG|@AAVEUSDT': [1, 1.6274, 1],
 'h15_prz:LONG|@ACEUSDT': [1, 1.0862, 1],
 'h15_prz:LONG|@ACTUSDT': [1, 1.4921, 1],
 'h15_prz:LONG|@ADAUSDT': [2, -0.48, 1],
 'h15_prz:LONG|@AGTUSDT': [3, 1.4051, 2],
 'h15_prz:LONG|@AI16ZUSDT': [1, 1.495, 1],
 'h15_prz:LONG|@AIAUSDT': [1, -0.97, 0],
 'h15_prz:LONG|@AKEUSDT': [2, -0.397, 1],
 'h15_prz:LONG|@ALICEUSDT': [1, 0.7527, 1],
 'h15_prz:LONG|@ALLOUSDT': [1, 2.4557, 1],
 'h15_prz:LONG|@ARBUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@ARCUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@ARPAUSDT': [1, 2.2404, 1],
 'h15_prz:LONG|@ASTERUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@AVNTUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@BABYUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@BANKUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@BASUSDT': [1, 2.9963, 1],
 'h15_prz:LONG|@BCHUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@BLESSUSDT': [1, -1.0015, 0],
 'h15_prz:LONG|@BLUAIUSDT': [1, 1.9452, 1],
 'h15_prz:LONG|@BRUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@BTWUSDT': [1, 0.946, 1],
 'h15_prz:LONG|@CELRUSDT': [2, 1.2915, 2],
 'h15_prz:LONG|@COAIUSDT': [2, 1.9674, 1],
 'h15_prz:LONG|@COSUSDT': [1, 2.125, 1],
 'h15_prz:LONG|@COTIUSDT': [1, -0.9897, 0],
 'h15_prz:LONG|@CTSIUSDT': [1, -0.9567, 0],
 'h15_prz:LONG|@CUSDT': [1, 2.1772, 1],
 'h15_prz:LONG|@CVCUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@DASHUSDT': [1, 0.6071, 1],
 'h15_prz:LONG|@DEXEUSDT': [1, 0.7393, 1],
 'h15_prz:LONG|@DOGEUSDT': [5, -1.7661, 1],
 'h15_prz:LONG|@DOTUSDT': [1, 0.7068, 1],
 'h15_prz:LONG|@ENAUSDT': [7, -3.3489, 2],
 'h15_prz:LONG|@ENJUSDT': [1, 2.5651, 1],
 'h15_prz:LONG|@ERAUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@ESPORTSUSDT': [1, 0.5665, 1],
 'h15_prz:LONG|@ETHUSDT': [2, 1.3311, 2],
 'h15_prz:LONG|@EVAAUSDT': [1, 1.9846, 1],
 'h15_prz:LONG|@FARTCOINUSDT': [4, -4.0032, 0],
 'h15_prz:LONG|@FHEUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@FILUSDT': [2, -2.0, 0],
 'h15_prz:LONG|@GENIUSUSDT': [1, 2.9565, 1],
 'h15_prz:LONG|@GTCUSDT': [2, 0.6091, 1],
 'h15_prz:LONG|@HIFIUSDT': [1, 2.2112, 1],
 'h15_prz:LONG|@HIGHUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@HOMEUSDT': [2, -0.1067, 1],
 'h15_prz:LONG|@HUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@HYPEUSDT': [8, -2.988, 3],
 'h15_prz:LONG|@ICPUSDT': [1, -1.0117, 0],
 'h15_prz:LONG|@INITUSDT': [2, -2.0, 0],
 'h15_prz:LONG|@INJUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@INUSDT': [2, -0.386, 1],
 'h15_prz:LONG|@IPUSDT': [1, 0.6142, 1],
 'h15_prz:LONG|@IRYSUSDT': [1, 3.023, 1],
 'h15_prz:LONG|@JTOUSDT': [1, 2.2767, 1],
 'h15_prz:LONG|@KERNELUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@LABUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@LTCUSDT': [3, -0.1771, 1],
 'h15_prz:LONG|@MAGMAUSDT': [1, 0.8613, 1],
 'h15_prz:LONG|@MMTUSDT': [1, 0.605, 1],
 'h15_prz:LONG|@NEARUSDT': [5, -3.3946, 1],
 'h15_prz:LONG|@NMRUSDT': [1, 1.8489, 1],
 'h15_prz:LONG|@ONDOUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@ONEUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@PIPPINUSDT': [5, 4.2446, 4],
 'h15_prz:LONG|@PLAYUSDT': [2, 1.9111, 2],
 'h15_prz:LONG|@PUMPUSDT': [3, 0.5783, 2],
 'h15_prz:LONG|@RIVERUSDT': [2, -2.0, 0],
 'h15_prz:LONG|@SEIUSDT': [1, 0.496, 1],
 'h15_prz:LONG|@SIGNUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@SIRENUSDT': [1, -1.0002, 0],
 'h15_prz:LONG|@SKLUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@SOONUSDT': [1, 0.5192, 1],
 'h15_prz:LONG|@SPKUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@STGUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@SUIUSDT': [3, 3.1254, 3],
 'h15_prz:LONG|@SXTUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@TAOUSDT': [6, -3.0587, 1],
 'h15_prz:LONG|@TONUSDT': [1, 0.5095, 1],
 'h15_prz:LONG|@TRUMPUSDT': [2, -0.092, 1],
 'h15_prz:LONG|@TRUTHUSDT': [1, 0.6084, 1],
 'h15_prz:LONG|@TUSDT': [3, -0.972, 1],
 'h15_prz:LONG|@UBUSDT': [1, 0.6059, 1],
 'h15_prz:LONG|@VVVUSDT': [1, 0.5841, 1],
 'h15_prz:LONG|@WIFUSDT': [2, 1.3106, 1],
 'h15_prz:LONG|@WLFIUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@XPINUSDT': [1, 1.221, 1],
 'h15_prz:LONG|@XRPUSDT': [4, -0.898, 2],
 'h15_prz:LONG|@ZBTUSDT': [1, 0.6065, 1],
 'h15_prz:LONG|@ZECUSDT': [10, -0.1041, 4],
 'h15_prz:LONG|@ZENUSDT': [1, -1.0, 0],
 'h15_prz:LONG|@ZEREBROUSDT': [2, -0.3889, 1],
 'h15_prz:LONG|RANGE': [75, -13.901, 30],
 'h15_prz:LONG|STRONG_DOWNTREND': [26, 9.0753, 14],
 'h15_prz:LONG|STRONG_UPTREND': [3, 0.2404, 1],
 'h15_prz:LONG|WEAK_DOWNTREND': [25, 5.5348, 14],
 'h15_prz:LONG|WEAK_UPTREND': [38, 3.997, 18],
 'h15_prz:SHORT': [79, -30.8601, 24],
 'h15_prz:SHORT|@0GUSDT': [1, -1.1059, 0],
 'h15_prz:SHORT|@1000PEPEUSDT': [8, -0.6931, 3],
 'h15_prz:SHORT|@ADAUSDT': [3, 0.5775, 2],
 'h15_prz:SHORT|@ARCUSDT': [1, 0.9632, 1],
 'h15_prz:SHORT|@AVAXUSDT': [3, -0.4186, 1],
 'h15_prz:SHORT|@BASUSDT': [1, -1.0, 0],
 'h15_prz:SHORT|@BNBUSDT': [2, -2.0, 0],
 'h15_prz:SHORT|@BTCUSDT': [1, 0.4488, 1],
 'h15_prz:SHORT|@BTWUSDT': [1, -1.0, 0],
 'h15_prz:SHORT|@DEXEUSDT': [1, -1.0, 0],
 'h15_prz:SHORT|@DOGEUSDT': [6, -4.5573, 1],
 'h15_prz:SHORT|@ENAUSDT': [4, -2.3839, 1],
 'h15_prz:SHORT|@ETHUSDT': [2, 1.425, 2],
 'h15_prz:SHORT|@GIGGLEUSDT': [2, -2.0, 0],
 'h15_prz:SHORT|@GUAUSDT': [1, -0.991, 0],
 'h15_prz:SHORT|@HUSDT': [1, -1.0226, 0],
 'h15_prz:SHORT|@HYPEUSDT': [9, -3.4558, 3],
 'h15_prz:SHORT|@JCTUSDT': [1, 1.426, 1],
 'h15_prz:SHORT|@JELLYJELLYUSDT': [1, -1.0, 0],
 'h15_prz:SHORT|@MAGICUSDT': [1, -1.0001, 0],
 'h15_prz:SHORT|@NEARUSDT': [1, -1.0, 0],
 'h15_prz:SHORT|@PIPPINUSDT': [1, -1.0, 0],
 'h15_prz:SHORT|@PUMPUSDT': [2, 0.3706, 1],
 'h15_prz:SHORT|@QUSDT': [1, -1.0, 0],
 'h15_prz:SHORT|@RIVERUSDT': [2, -1.9246, 0],
 'h15_prz:SHORT|@SAHARAUSDT': [1, 0.8217, 1],
 'h15_prz:SHORT|@SOLUSDT': [5, -2.1341, 1],
 'h15_prz:SHORT|@SUIUSDT': [3, -3.0, 0],
 'h15_prz:SHORT|@TAOUSDT': [1, -1.0, 0],
 'h15_prz:SHORT|@TRUMPUSDT': [1, -0.9984, 0],
 'h15_prz:SHORT|@UBUSDT': [1, -1.0, 0],
 'h15_prz:SHORT|@UNIUSDT': [1, 0.9743, 1],
 'h15_prz:SHORT|@USELESSUSDT': [1, -1.0, 0],
 'h15_prz:SHORT|@VELVETUSDT': [1, 0.6125, 1],
 'h15_prz:SHORT|@WLDUSDT': [2, -0.2668, 1],
 'h15_prz:SHORT|@XANUSDT': [1, -1.0, 0],
 'h15_prz:SHORT|@XRPUSDT': [2, 0.3139, 1],
 'h15_prz:SHORT|@ZECUSDT': [1, 1.1584, 1],
 'h15_prz:SHORT|@币安人生USDT': [1, -1.0, 0],
 'h15_prz:SHORT|RANGE': [33, -5.4005, 13],
 'h15_prz:SHORT|STRONG_DOWNTREND': [2, -2.0, 0],
 'h15_prz:SHORT|STRONG_UPTREND': [19, -10.7768, 4],
 'h15_prz:SHORT|WEAK_DOWNTREND': [10, -6.6203, 2],
 'h15_prz:SHORT|WEAK_UPTREND': [15, -6.0625, 5],
 'lq_sweep_mss:LONG': [1191, -158.9171, 465],
 'lq_sweep_mss:LONG|@0GUSDT': [1, -0.8112, 0],
 'lq_sweep_mss:LONG|@1000BONKUSDT': [4, -4.0, 0],
 'lq_sweep_mss:LONG|@1000CATUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@1000LUNCUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@1000PEPEUSDT': [53, -23.8336, 15],
 'lq_sweep_mss:LONG|@1000XECUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@4USDT': [1, -1.0017, 0],
 'lq_sweep_mss:LONG|@AAVEUSDT': [10, -0.734, 3],
 'lq_sweep_mss:LONG|@ACEUSDT': [3, 2.6299, 2],
 'lq_sweep_mss:LONG|@ACTUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@ADAUSDT': [58, -11.001, 20],
 'lq_sweep_mss:LONG|@AGLDUSDT': [2, -2.0, 0],
 'lq_sweep_mss:LONG|@AGTUSDT': [3, 1.8254, 2],
 'lq_sweep_mss:LONG|@AI16ZUSDT': [1, 0.6099, 1],
 'lq_sweep_mss:LONG|@AIAUSDT': [5, 0.4771, 2],
 'lq_sweep_mss:LONG|@AIGENSYNUSDT': [1, -0.9207, 0],
 'lq_sweep_mss:LONG|@AINUSDT': [3, -0.8254, 1],
 'lq_sweep_mss:LONG|@AKEUSDT': [11, 4.2451, 6],
 'lq_sweep_mss:LONG|@ALCHUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@ALICEUSDT': [1, 0.6417, 1],
 'lq_sweep_mss:LONG|@ALPINEUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@APRUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@ARBUSDT': [8, -2.4086, 3],
 'lq_sweep_mss:LONG|@ARIAUSDT': [1, 2.497, 1],
 'lq_sweep_mss:LONG|@ARPAUSDT': [1, 1.7829, 1],
 'lq_sweep_mss:LONG|@ASTERUSDT': [6, -1.7493, 2],
 'lq_sweep_mss:LONG|@AVAXUSDT': [10, -6.7462, 2],
 'lq_sweep_mss:LONG|@AVNTUSDT': [3, 2.0971, 3],
 'lq_sweep_mss:LONG|@AXSUSDT': [2, 5.6318, 2],
 'lq_sweep_mss:LONG|@BABYUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@BAKEUSDT': [1, 0.6934, 1],
 'lq_sweep_mss:LONG|@BANANAS31USDT': [3, 2.508, 2],
 'lq_sweep_mss:LONG|@BANKUSDT': [6, -0.843, 3],
 'lq_sweep_mss:LONG|@BANUSDT': [1, 1.2464, 1],
 'lq_sweep_mss:LONG|@BARDUSDT': [1, -0.8808, 0],
 'lq_sweep_mss:LONG|@BASEDUSDT': [1, 0.8092, 1],
 'lq_sweep_mss:LONG|@BASUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@BCHUSDT': [6, -0.6892, 3],
 'lq_sweep_mss:LONG|@BEAMXUSDT': [2, 2.0003, 2],
 'lq_sweep_mss:LONG|@BEATUSDT': [9, -1.3516, 4],
 'lq_sweep_mss:LONG|@BELUSDT': [1, 0.6235, 1],
 'lq_sweep_mss:LONG|@BICOUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@BIOUSDT': [1, 0.6142, 1],
 'lq_sweep_mss:LONG|@BIRBUSDT': [2, 0.3729, 1],
 'lq_sweep_mss:LONG|@BLESSUSDT': [1, -1.0036, 0],
 'lq_sweep_mss:LONG|@BLUAIUSDT': [1, 0.6067, 1],
 'lq_sweep_mss:LONG|@BLURUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@BMTUSDT': [1, -0.9969, 0],
 'lq_sweep_mss:LONG|@BNBUSDT': [16, -2.6562, 7],
 'lq_sweep_mss:LONG|@BOMEUSDT': [3, 2.8828, 2],
 'lq_sweep_mss:LONG|@BRUSDT': [1, 2.3503, 1],
 'lq_sweep_mss:LONG|@BSBUSDT': [3, 1.6674, 2],
 'lq_sweep_mss:LONG|@BTCUSDT': [9, -1.8732, 3],
 'lq_sweep_mss:LONG|@BTRUSDT': [2, -0.5611, 1],
 'lq_sweep_mss:LONG|@BTWUSDT': [2, 0.2026, 1],
 'lq_sweep_mss:LONG|@CHIPUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@COAIUSDT': [2, -1.9621, 0],
 'lq_sweep_mss:LONG|@COSUSDT': [1, 4.2294, 1],
 'lq_sweep_mss:LONG|@COTIUSDT': [3, -0.5867, 1],
 'lq_sweep_mss:LONG|@COWUSDT': [1, -0.7945, 0],
 'lq_sweep_mss:LONG|@CRVUSDT': [1, 2.3875, 1],
 'lq_sweep_mss:LONG|@CTSIUSDT': [2, 0.4431, 1],
 'lq_sweep_mss:LONG|@CUSDT': [2, -2.0, 0],
 'lq_sweep_mss:LONG|@CYSUSDT': [3, 0.7634, 2],
 'lq_sweep_mss:LONG|@DASHUSDT': [4, -2.5431, 1],
 'lq_sweep_mss:LONG|@DEGOUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@DEXEUSDT': [3, -2.7017, 0],
 'lq_sweep_mss:LONG|@DODOXUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@DOGEUSDT': [38, -6.1745, 13],
 'lq_sweep_mss:LONG|@DOGSUSDT': [2, 4.5946, 2],
 'lq_sweep_mss:LONG|@DOODUSDT': [3, -2.9868, 0],
 'lq_sweep_mss:LONG|@DOTUSDT': [1, 2.7535, 1],
 'lq_sweep_mss:LONG|@DUSDT': [2, 0.3449, 1],
 'lq_sweep_mss:LONG|@DYMUSDT': [2, -0.2015, 1],
 'lq_sweep_mss:LONG|@EDENUSDT': [2, 1.2553, 2],
 'lq_sweep_mss:LONG|@ELSAUSDT': [2, -2.0, 0],
 'lq_sweep_mss:LONG|@ENAUSDT': [51, 8.5837, 28],
 'lq_sweep_mss:LONG|@ENJUSDT': [1, -0.9906, 0],
 'lq_sweep_mss:LONG|@ENSOUSDT': [1, -0.9231, 0],
 'lq_sweep_mss:LONG|@ESPORTSUSDT': [6, -3.8932, 1],
 'lq_sweep_mss:LONG|@ESPUSDT': [1, -0.8516, 0],
 'lq_sweep_mss:LONG|@ETHUSDT': [37, -1.6855, 16],
 'lq_sweep_mss:LONG|@EVAAUSDT': [3, -0.1361, 1],
 'lq_sweep_mss:LONG|@FARTCOINUSDT': [10, 3.5036, 6],
 'lq_sweep_mss:LONG|@FFUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@FHEUSDT': [3, 0.0008, 1],
 'lq_sweep_mss:LONG|@FIDAUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@FILUSDT': [6, 3.0011, 4],
 'lq_sweep_mss:LONG|@FIOUSDT': [1, 0.6054, 1],
 'lq_sweep_mss:LONG|@FISUSDT': [1, 0.6143, 1],
 'lq_sweep_mss:LONG|@FLOCKUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@FOLKSUSDT': [4, -3.8746, 0],
 'lq_sweep_mss:LONG|@FORMUSDT': [1, 0.6127, 1],
 'lq_sweep_mss:LONG|@FUSDT': [2, -0.2223, 1],
 'lq_sweep_mss:LONG|@GIGGLEUSDT': [4, -2.3985, 1],
 'lq_sweep_mss:LONG|@GTCUSDT': [1, 0.607, 1],
 'lq_sweep_mss:LONG|@GWEIUSDT': [2, -0.3779, 1],
 'lq_sweep_mss:LONG|@HBARUSDT': [1, 0.8107, 1],
 'lq_sweep_mss:LONG|@HEIUSDT': [2, -2.0, 0],
 'lq_sweep_mss:LONG|@HEMIUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@HIFIUSDT': [4, 4.7034, 2],
 'lq_sweep_mss:LONG|@HIGHUSDT': [1, 0.6021, 1],
 'lq_sweep_mss:LONG|@HIVEUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@HMSTRUSDT': [2, -0.3612, 1],
 'lq_sweep_mss:LONG|@HOLOUSDT': [1, -1.0008, 0],
 'lq_sweep_mss:LONG|@HUSDT': [2, -0.4051, 1],
 'lq_sweep_mss:LONG|@HYPERUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@HYPEUSDT': [47, -16.6962, 16],
 'lq_sweep_mss:LONG|@ICNTUSDT': [3, -3.0, 0],
 'lq_sweep_mss:LONG|@ICPUSDT': [2, -2.0113, 0],
 'lq_sweep_mss:LONG|@IDOLUSDT': [4, 7.9162, 2],
 'lq_sweep_mss:LONG|@INITUSDT': [1, 1.5465, 1],
 'lq_sweep_mss:LONG|@INJUSDT': [3, -1.2188, 1],
 'lq_sweep_mss:LONG|@INUSDT': [1, 0.6054, 1],
 'lq_sweep_mss:LONG|@IOSTUSDT': [2, -1.9854, 0],
 'lq_sweep_mss:LONG|@IPUSDT': [2, -0.3767, 1],
 'lq_sweep_mss:LONG|@JCTUSDT': [4, -2.4142, 1],
 'lq_sweep_mss:LONG|@JELLYJELLYUSDT': [4, 3.1311, 3],
 'lq_sweep_mss:LONG|@JTOUSDT': [1, 1.8365, 1],
 'lq_sweep_mss:LONG|@KAIAUSDT': [1, -0.9552, 0],
 'lq_sweep_mss:LONG|@KAITOUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@KAVAUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@KNCUSDT': [1, -0.7983, 0],
 'lq_sweep_mss:LONG|@LABUSDT': [16, -0.3359, 8],
 'lq_sweep_mss:LONG|@LIGHTUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@LINEAUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@LINKUSDT': [22, -8.2335, 7],
 'lq_sweep_mss:LONG|@LISTAUSDT': [1, 0.6433, 1],
 'lq_sweep_mss:LONG|@LITUSDT': [2, -0.0976, 1],
 'lq_sweep_mss:LONG|@LRCUSDT': [2, 0.0306, 1],
 'lq_sweep_mss:LONG|@LSKUSDT': [2, -1.8147, 0],
 'lq_sweep_mss:LONG|@LTCUSDT': [7, -3.7615, 2],
 'lq_sweep_mss:LONG|@LUMIAUSDT': [1, 0.8813, 1],
 'lq_sweep_mss:LONG|@LYNUSDT': [2, 0.8297, 1],
 'lq_sweep_mss:LONG|@MAGICUSDT': [1, 0.5735, 1],
 'lq_sweep_mss:LONG|@MAGMAUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@MANTRAUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@MEMEFIUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@MERLUSDT': [1, -0.9924, 0],
 'lq_sweep_mss:LONG|@MMTUSDT': [2, -2.0, 0],
 'lq_sweep_mss:LONG|@MONUSDT': [3, -1.3954, 1],
 'lq_sweep_mss:LONG|@MOODENGUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@MOVEUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@MOVRUSDT': [4, -2.3871, 1],
 'lq_sweep_mss:LONG|@MYXUSDT': [9, -3.7744, 3],
 'lq_sweep_mss:LONG|@NEARUSDT': [28, -8.5849, 9],
 'lq_sweep_mss:LONG|@NEIROUSDT': [2, 1.0969, 2],
 'lq_sweep_mss:LONG|@NILUSDT': [3, -1.3956, 1],
 'lq_sweep_mss:LONG|@NOMUSDT': [3, 0.8082, 2],
 'lq_sweep_mss:LONG|@OMNIUSDT': [2, 1.9207, 1],
 'lq_sweep_mss:LONG|@ONDOUSDT': [4, -0.9175, 1],
 'lq_sweep_mss:LONG|@ONEUSDT': [4, -0.4475, 1],
 'lq_sweep_mss:LONG|@ONGUSDT': [1, -0.9364, 0],
 'lq_sweep_mss:LONG|@ONTUSDT': [1, -0.9303, 0],
 'lq_sweep_mss:LONG|@ONUSDT': [3, -1.3875, 1],
 'lq_sweep_mss:LONG|@ORCAUSDT': [3, -1.0424, 1],
 'lq_sweep_mss:LONG|@ORDERUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@ORDIUSDT': [2, 0.5386, 1],
 'lq_sweep_mss:LONG|@PARTIUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@PENGUUSDT': [7, 0.5327, 4],
 'lq_sweep_mss:LONG|@PHAUSDT': [2, -1.9482, 0],
 'lq_sweep_mss:LONG|@PIEVERSEUSDT': [3, -0.1957, 1],
 'lq_sweep_mss:LONG|@PIPPINUSDT': [6, 1.0607, 3],
 'lq_sweep_mss:LONG|@PLAYUSDT': [3, 0.1871, 1],
 'lq_sweep_mss:LONG|@PORTALUSDT': [2, 2.5914, 2],
 'lq_sweep_mss:LONG|@POWERUSDT': [4, -2.3399, 1],
 'lq_sweep_mss:LONG|@PROMPTUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@PROMUSDT': [4, -0.1306, 2],
 'lq_sweep_mss:LONG|@PUMPBTCUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@PUMPUSDT': [27, -1.1018, 11],
 'lq_sweep_mss:LONG|@PYTHUSDT': [1, 0.6023, 1],
 'lq_sweep_mss:LONG|@QNTUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@QUSDT': [3, -2.9919, 0],
 'lq_sweep_mss:LONG|@RAVEUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@RAYSOLUSDT': [1, 3.5262, 1],
 'lq_sweep_mss:LONG|@RDNTUSDT': [1, -0.991, 0],
 'lq_sweep_mss:LONG|@RIVERUSDT': [8, 5.6829, 6],
 'lq_sweep_mss:LONG|@RLCUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@ROBOUSDT': [1, 2.0318, 1],
 'lq_sweep_mss:LONG|@RPLUSDT': [1, 1.8259, 1],
 'lq_sweep_mss:LONG|@RSRUSDT': [2, -2.0, 0],
 'lq_sweep_mss:LONG|@RVVUSDT': [1, 0.6749, 1],
 'lq_sweep_mss:LONG|@SAGAUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@SAHARAUSDT': [1, -0.9622, 0],
 'lq_sweep_mss:LONG|@SANDUSDT': [2, -2.0, 0],
 'lq_sweep_mss:LONG|@SIGNUSDT': [3, -3.0013, 0],
 'lq_sweep_mss:LONG|@SIRENUSDT': [5, 0.5851, 2],
 'lq_sweep_mss:LONG|@SKLUSDT': [2, 1.2389, 2],
 'lq_sweep_mss:LONG|@SKRUSDT': [2, -1.869, 0],
 'lq_sweep_mss:LONG|@SKYAIUSDT': [2, -0.394, 1],
 'lq_sweep_mss:LONG|@SLERFUSDT': [1, -1.0017, 0],
 'lq_sweep_mss:LONG|@SOLUSDT': [48, -13.1497, 15],
 'lq_sweep_mss:LONG|@SOONUSDT': [2, -0.4762, 1],
 'lq_sweep_mss:LONG|@SPKUSDT': [3, 6.2348, 3],
 'lq_sweep_mss:LONG|@SQDUSDT': [4, -0.0585, 2],
 'lq_sweep_mss:LONG|@SSVUSDT': [1, -0.9973, 0],
 'lq_sweep_mss:LONG|@STABLEUSDT': [2, -0.4455, 1],
 'lq_sweep_mss:LONG|@STGUSDT': [4, 3.6112, 2],
 'lq_sweep_mss:LONG|@STORJUSDT': [2, -1.9067, 0],
 'lq_sweep_mss:LONG|@STOUSDT': [2, -2.0, 0],
 'lq_sweep_mss:LONG|@STRKUSDT': [2, -0.1494, 1],
 'lq_sweep_mss:LONG|@SUIUSDT': [49, 1.3012, 22],
 'lq_sweep_mss:LONG|@SUPERUSDT': [1, -0.8815, 0],
 'lq_sweep_mss:LONG|@SWARMSUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@SYNUSDT': [6, -2.7288, 2],
 'lq_sweep_mss:LONG|@TACUSDT': [2, -2.0, 0],
 'lq_sweep_mss:LONG|@TAGUSDT': [2, 1.5689, 1],
 'lq_sweep_mss:LONG|@TAIKOUSDT': [3, -1.1004, 1],
 'lq_sweep_mss:LONG|@TAOUSDT': [14, 0.6575, 6],
 'lq_sweep_mss:LONG|@TIAUSDT': [2, 0.0712, 1],
 'lq_sweep_mss:LONG|@TLMUSDT': [1, -0.9015, 0],
 'lq_sweep_mss:LONG|@TNSRUSDT': [3, 1.0284, 1],
 'lq_sweep_mss:LONG|@TONUSDT': [6, 5.3045, 5],
 'lq_sweep_mss:LONG|@TRADOORUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@TRUMPUSDT': [8, -0.1956, 4],
 'lq_sweep_mss:LONG|@TRUTHUSDT': [3, 0.2092, 2],
 'lq_sweep_mss:LONG|@TRXUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@TSTUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@TURBOUSDT': [3, -2.8542, 0],
 'lq_sweep_mss:LONG|@TUSDT': [3, -0.376, 1],
 'lq_sweep_mss:LONG|@TUTUSDT': [4, -0.7951, 2],
 'lq_sweep_mss:LONG|@UAIUSDT': [4, 0.8078, 3],
 'lq_sweep_mss:LONG|@UBUSDT': [1, 1.5998, 1],
 'lq_sweep_mss:LONG|@UNIUSDT': [14, 1.8526, 7],
 'lq_sweep_mss:LONG|@USELESSUSDT': [1, -1.0042, 0],
 'lq_sweep_mss:LONG|@USUSDT': [1, 1.9446, 1],
 'lq_sweep_mss:LONG|@VANRYUSDT': [2, 3.6225, 2],
 'lq_sweep_mss:LONG|@VELVETUSDT': [7, -0.7351, 3],
 'lq_sweep_mss:LONG|@VICUSDT': [2, -0.3357, 1],
 'lq_sweep_mss:LONG|@VINEUSDT': [3, -1.3871, 1],
 'lq_sweep_mss:LONG|@VIRTUALUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@VTHOUSDT': [1, 1.1141, 1],
 'lq_sweep_mss:LONG|@VVVUSDT': [2, -0.3827, 1],
 'lq_sweep_mss:LONG|@WALUSDT': [1, -0.7317, 0],
 'lq_sweep_mss:LONG|@WIFUSDT': [7, -3.8165, 2],
 'lq_sweep_mss:LONG|@WLDUSDT': [21, -4.9305, 8],
 'lq_sweep_mss:LONG|@WLFIUSDT': [3, 0.2209, 2],
 'lq_sweep_mss:LONG|@XANUSDT': [2, 3.5054, 2],
 'lq_sweep_mss:LONG|@XLMUSDT': [4, -0.7566, 2],
 'lq_sweep_mss:LONG|@XPINUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@XPLUSDT': [6, 1.5379, 3],
 'lq_sweep_mss:LONG|@XRPUSDT': [38, -20.3607, 9],
 'lq_sweep_mss:LONG|@ZBTUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@ZECUSDT': [50, -2.1202, 22],
 'lq_sweep_mss:LONG|@ZENUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@ZEREBROUSDT': [1, -1.0012, 0],
 'lq_sweep_mss:LONG|@ZKJUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@ZKPUSDT': [1, -1.0, 0],
 'lq_sweep_mss:LONG|@ZROUSDT': [1, -1.0026, 0],
 'lq_sweep_mss:LONG|@币安人生USDT': [5, -1.7856, 2],
 'lq_sweep_mss:LONG|@牛来USDT': [1, 0.7123, 1],
 'lq_sweep_mss:LONG|@龙虾USDT': [1, -1.0092, 0],
 'lq_sweep_mss:LONG|RANGE': [492, -115.7867, 176],
 'lq_sweep_mss:LONG|STRONG_DOWNTREND': [238, -6.3795, 106],
 'lq_sweep_mss:LONG|STRONG_UPTREND': [8, -3.6164, 2],
 'lq_sweep_mss:LONG|WEAK_DOWNTREND': [276, -34.8773, 105],
 'lq_sweep_mss:LONG|WEAK_UPTREND': [177, 1.7429, 76],
 'lq_sweep_mss:SHORT': [786, -13.8938, 324],
 'lq_sweep_mss:SHORT|@0GUSDT': [2, -1.2335, 0],
 'lq_sweep_mss:SHORT|@1000000BOBUSDT': [2, -0.3949, 1],
 'lq_sweep_mss:SHORT|@1000BONKUSDT': [4, -3.9928, 0],
 'lq_sweep_mss:SHORT|@1000FLOKIUSDT': [2, 5.252, 2],
 'lq_sweep_mss:SHORT|@1000LUNCUSDT': [1, 2.0592, 1],
 'lq_sweep_mss:SHORT|@1000PEPEUSDT': [42, -8.0457, 13],
 'lq_sweep_mss:SHORT|@AAVEUSDT': [3, 3.9038, 3],
 'lq_sweep_mss:SHORT|@ACTUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@ADAUSDT': [32, 11.3958, 16],
 'lq_sweep_mss:SHORT|@AGTUSDT': [2, 2.3366, 1],
 'lq_sweep_mss:SHORT|@AIGENSYNUSDT': [1, 0.9629, 1],
 'lq_sweep_mss:SHORT|@AINUSDT': [2, -0.3334, 1],
 'lq_sweep_mss:SHORT|@AIOTUSDT': [2, 1.3568, 1],
 'lq_sweep_mss:SHORT|@AKEUSDT': [5, -3.3824, 1],
 'lq_sweep_mss:SHORT|@ALPINEUSDT': [1, 0.9013, 1],
 'lq_sweep_mss:SHORT|@API3USDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@ARBUSDT': [4, 0.6082, 2],
 'lq_sweep_mss:SHORT|@ARIAUSDT': [1, 0.6544, 1],
 'lq_sweep_mss:SHORT|@ASRUSDT': [1, 0.6038, 1],
 'lq_sweep_mss:SHORT|@ASTERUSDT': [11, 3.3677, 6],
 'lq_sweep_mss:SHORT|@ATUSDT': [1, -0.9976, 0],
 'lq_sweep_mss:SHORT|@AVAAIUSDT': [1, 1.9177, 1],
 'lq_sweep_mss:SHORT|@AVAXUSDT': [9, -2.7456, 2],
 'lq_sweep_mss:SHORT|@AVNTUSDT': [2, -0.4769, 1],
 'lq_sweep_mss:SHORT|@BANANAS31USDT': [2, -1.966, 0],
 'lq_sweep_mss:SHORT|@BANKUSDT': [6, -1.0703, 2],
 'lq_sweep_mss:SHORT|@BASUSDT': [2, -2.0, 0],
 'lq_sweep_mss:SHORT|@BCHUSDT': [3, 1.7592, 2],
 'lq_sweep_mss:SHORT|@BEATUSDT': [12, 8.9378, 6],
 'lq_sweep_mss:SHORT|@BICOUSDT': [1, -1.0185, 0],
 'lq_sweep_mss:SHORT|@BIOUSDT': [2, -2.0335, 0],
 'lq_sweep_mss:SHORT|@BLESSUSDT': [5, 0.2826, 3],
 'lq_sweep_mss:SHORT|@BNBUSDT': [16, 7.1269, 9],
 'lq_sweep_mss:SHORT|@BRUSDT': [4, 3.5397, 3],
 'lq_sweep_mss:SHORT|@BSBUSDT': [4, -3.9669, 0],
 'lq_sweep_mss:SHORT|@BTCUSDT': [12, 2.3112, 6],
 'lq_sweep_mss:SHORT|@BTRUSDT': [4, 0.7876, 3],
 'lq_sweep_mss:SHORT|@BTWUSDT': [3, 0.9644, 2],
 'lq_sweep_mss:SHORT|@BULLAUSDT': [2, 1.8084, 1],
 'lq_sweep_mss:SHORT|@BUSDT': [3, -2.9931, 0],
 'lq_sweep_mss:SHORT|@CAPUSDT': [2, -0.0716, 1],
 'lq_sweep_mss:SHORT|@CFXUSDT': [1, 2.1341, 1],
 'lq_sweep_mss:SHORT|@COAIUSDT': [3, -1.1606, 1],
 'lq_sweep_mss:SHORT|@CYSUSDT': [2, -1.9959, 0],
 'lq_sweep_mss:SHORT|@DOGEUSDT': [28, 0.727, 12],
 'lq_sweep_mss:SHORT|@DUSDT': [1, 2.5152, 1],
 'lq_sweep_mss:SHORT|@EDGEUSDT': [1, -0.9987, 0],
 'lq_sweep_mss:SHORT|@ENAUSDT': [20, 3.7542, 10],
 'lq_sweep_mss:SHORT|@ENJUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@EPICUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@ESPORTSUSDT': [2, -2.0, 0],
 'lq_sweep_mss:SHORT|@ETHUSDT': [26, -6.9189, 7],
 'lq_sweep_mss:SHORT|@EVAAUSDT': [4, 1.9289, 3],
 'lq_sweep_mss:SHORT|@FARTCOINUSDT': [7, -2.1611, 3],
 'lq_sweep_mss:SHORT|@FIDAUSDT': [1, 0.8125, 1],
 'lq_sweep_mss:SHORT|@FILUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@GIGGLEUSDT': [2, 1.8407, 2],
 'lq_sweep_mss:SHORT|@GPSUSDT': [2, -0.3992, 1],
 'lq_sweep_mss:SHORT|@GTCUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@GUAUSDT': [1, 1.1273, 1],
 'lq_sweep_mss:SHORT|@HEIUSDT': [1, 1.806, 1],
 'lq_sweep_mss:SHORT|@HEMIUSDT': [3, 3.2734, 2],
 'lq_sweep_mss:SHORT|@HUSDT': [4, -2.2501, 1],
 'lq_sweep_mss:SHORT|@HYPEUSDT': [32, -3.6484, 13],
 'lq_sweep_mss:SHORT|@ICNTUSDT': [2, -2.0, 0],
 'lq_sweep_mss:SHORT|@ICPUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@INJUSDT': [1, 1.9773, 1],
 'lq_sweep_mss:SHORT|@IPUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@JELLYJELLYUSDT': [2, 1.2738, 1],
 'lq_sweep_mss:SHORT|@KAIAUSDT': [1, 1.0624, 1],
 'lq_sweep_mss:SHORT|@KAITOUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@KITEUSDT': [1, 0.7045, 1],
 'lq_sweep_mss:SHORT|@KOMAUSDT': [1, 0.6071, 1],
 'lq_sweep_mss:SHORT|@LABUSDT': [7, -5.588, 1],
 'lq_sweep_mss:SHORT|@LDOUSDT': [1, 0.6056, 1],
 'lq_sweep_mss:SHORT|@LINKUSDT': [20, -8.0604, 6],
 'lq_sweep_mss:SHORT|@LITUSDT': [2, -0.2886, 1],
 'lq_sweep_mss:SHORT|@LPTUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@LRCUSDT': [1, 0.5745, 1],
 'lq_sweep_mss:SHORT|@LSKUSDT': [1, 2.5716, 1],
 'lq_sweep_mss:SHORT|@LTCUSDT': [3, -3.0, 0],
 'lq_sweep_mss:SHORT|@LUMIAUSDT': [2, 4.4358, 2],
 'lq_sweep_mss:SHORT|@MAGICUSDT': [4, -0.3832, 2],
 'lq_sweep_mss:SHORT|@MAGMAUSDT': [4, 2.0435, 2],
 'lq_sweep_mss:SHORT|@MONUSDT': [1, 2.702, 1],
 'lq_sweep_mss:SHORT|@MOODENGUSDT': [2, -0.39, 1],
 'lq_sweep_mss:SHORT|@MUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@MYXUSDT': [3, -0.1693, 1],
 'lq_sweep_mss:SHORT|@NAORISUSDT': [2, -2.0, 0],
 'lq_sweep_mss:SHORT|@NEARUSDT': [24, 5.3318, 14],
 'lq_sweep_mss:SHORT|@NILUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@NOMUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@OMUSDT': [2, -2.0, 0],
 'lq_sweep_mss:SHORT|@ONEUSDT': [4, -2.3994, 1],
 'lq_sweep_mss:SHORT|@OPNUSDT': [1, 0.4862, 1],
 'lq_sweep_mss:SHORT|@ORDIUSDT': [1, 1.8774, 1],
 'lq_sweep_mss:SHORT|@PARTIUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@PAXGUSDT': [2, -0.3781, 1],
 'lq_sweep_mss:SHORT|@PENGUUSDT': [7, 5.8387, 5],
 'lq_sweep_mss:SHORT|@PHAUSDT': [1, 0.68, 1],
 'lq_sweep_mss:SHORT|@PIEVERSEUSDT': [3, 2.5029, 2],
 'lq_sweep_mss:SHORT|@PIPPINUSDT': [4, -2.2837, 1],
 'lq_sweep_mss:SHORT|@PLAYUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@PROMUSDT': [1, -1.0253, 0],
 'lq_sweep_mss:SHORT|@PUMPUSDT': [13, 0.7039, 6],
 'lq_sweep_mss:SHORT|@QNTUSDT': [3, -3.0, 0],
 'lq_sweep_mss:SHORT|@QUSDT': [1, 0.616, 1],
 'lq_sweep_mss:SHORT|@RAVEUSDT': [5, -3.5783, 1],
 'lq_sweep_mss:SHORT|@RDNTUSDT': [1, 0.6034, 1],
 'lq_sweep_mss:SHORT|@RESOLVUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@REUSDT': [1, 0.8443, 1],
 'lq_sweep_mss:SHORT|@RIVERUSDT': [5, -1.6953, 2],
 'lq_sweep_mss:SHORT|@RLCUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@RVVUSDT': [1, 0.5971, 1],
 'lq_sweep_mss:SHORT|@SAGAUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@SAHARAUSDT': [1, 2.5741, 1],
 'lq_sweep_mss:SHORT|@SANDUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@SAPIENUSDT': [1, -0.9988, 0],
 'lq_sweep_mss:SHORT|@SEIUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@SENTUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@SIGNUSDT': [1, -0.996, 0],
 'lq_sweep_mss:SHORT|@SIRENUSDT': [5, -5.1133, 0],
 'lq_sweep_mss:SHORT|@SKLUSDT': [1, 0.6036, 1],
 'lq_sweep_mss:SHORT|@SKYAIUSDT': [4, -3.9792, 0],
 'lq_sweep_mss:SHORT|@SLXUSDT': [3, -1.3928, 1],
 'lq_sweep_mss:SHORT|@SOLUSDT': [46, -2.7047, 17],
 'lq_sweep_mss:SHORT|@SOMIUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@SOONUSDT': [3, 3.3009, 1],
 'lq_sweep_mss:SHORT|@SPKUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@SUIUSDT': [46, 2.6374, 19],
 'lq_sweep_mss:SHORT|@SYNUSDT': [1, -1.005, 0],
 'lq_sweep_mss:SHORT|@TACUSDT': [2, -0.7404, 1],
 'lq_sweep_mss:SHORT|@TAOUSDT': [8, 2.7072, 4],
 'lq_sweep_mss:SHORT|@TAUSDT': [2, 0.1117, 1],
 'lq_sweep_mss:SHORT|@TONUSDT': [2, 1.0647, 1],
 'lq_sweep_mss:SHORT|@TRADOORUSDT': [2, -2.0, 0],
 'lq_sweep_mss:SHORT|@TRUMPUSDT': [5, 2.0152, 3],
 'lq_sweep_mss:SHORT|@TUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@TWTUSDT': [1, -0.9979, 0],
 'lq_sweep_mss:SHORT|@UAIUSDT': [1, 1.4197, 1],
 'lq_sweep_mss:SHORT|@UNIUSDT': [13, -2.0912, 5],
 'lq_sweep_mss:SHORT|@USELESSUSDT': [2, 0.0936, 1],
 'lq_sweep_mss:SHORT|@VELVETUSDT': [9, -2.0529, 3],
 'lq_sweep_mss:SHORT|@VINEUSDT': [2, -2.0, 0],
 'lq_sweep_mss:SHORT|@VIRTUALUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@WIFUSDT': [6, 3.7336, 4],
 'lq_sweep_mss:SHORT|@WLDUSDT': [18, -3.6049, 7],
 'lq_sweep_mss:SHORT|@WLFIUSDT': [7, 1.3715, 5],
 'lq_sweep_mss:SHORT|@WUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@XLMUSDT': [1, 1.303, 1],
 'lq_sweep_mss:SHORT|@XMRUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@XPINUSDT': [1, 0.7602, 1],
 'lq_sweep_mss:SHORT|@XPLUSDT': [5, -0.3742, 2],
 'lq_sweep_mss:SHORT|@XRPUSDT': [27, 0.9247, 10],
 'lq_sweep_mss:SHORT|@ZECUSDT': [34, -5.3537, 14],
 'lq_sweep_mss:SHORT|@ZORAUSDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@币安人生USDT': [1, -1.0, 0],
 'lq_sweep_mss:SHORT|@龙虾USDT': [1, 0.9877, 1],
 'lq_sweep_mss:SHORT|RANGE': [285, 24.7302, 129],
 'lq_sweep_mss:SHORT|STRONG_DOWNTREND': [1, 1.9494, 1],
 'lq_sweep_mss:SHORT|STRONG_UPTREND': [212, -37.0926, 76],
 'lq_sweep_mss:SHORT|WEAK_DOWNTREND': [65, -26.1666, 17],
 'lq_sweep_mss:SHORT|WEAK_UPTREND': [223, 22.6858, 101],
 'tr_break_retest:LONG': [128, -23.3051, 52],
 'tr_break_retest:LONG|@1000BONKUSDT': [1, 0.4335, 1],
 'tr_break_retest:LONG|@1000PEPEUSDT': [6, -1.911, 2],
 'tr_break_retest:LONG|@1000SHIBUSDT': [1, -1.0, 0],
 'tr_break_retest:LONG|@ADAUSDT': [9, 4.6844, 7],
 'tr_break_retest:LONG|@AGTUSDT': [1, -1.0108, 0],
 'tr_break_retest:LONG|@AKEUSDT': [2, -2.0, 0],
 'tr_break_retest:LONG|@APRUSDT': [1, -1.0, 0],
 'tr_break_retest:LONG|@ARBUSDT': [2, -2.0, 0],
 'tr_break_retest:LONG|@ASTERUSDT': [2, -2.0031, 0],
 'tr_break_retest:LONG|@AVAXUSDT': [1, -1.0, 0],
 'tr_break_retest:LONG|@BASEDUSDT': [1, -1.0, 0],
 'tr_break_retest:LONG|@BCHUSDT': [1, -1.0025, 0],
 'tr_break_retest:LONG|@BEATUSDT': [1, 0.9748, 1],
 'tr_break_retest:LONG|@BIOUSDT': [1, 0.8535, 1],
 'tr_break_retest:LONG|@BMTUSDT': [1, -1.0, 0],
 'tr_break_retest:LONG|@BNBUSDT': [4, 0.5096, 2],
 'tr_break_retest:LONG|@BSBUSDT': [1, 0.7922, 1],
 'tr_break_retest:LONG|@BTCUSDT': [1, -1.0, 0],
 'tr_break_retest:LONG|@CFXUSDT': [1, -1.0, 0],
 'tr_break_retest:LONG|@DOGEUSDT': [5, 0.4582, 3],
 'tr_break_retest:LONG|@EDGEUSDT': [1, 1.6408, 1],
 'tr_break_retest:LONG|@ENAUSDT': [5, -2.7097, 1],
 'tr_break_retest:LONG|@ETHUSDT': [4, -1.7401, 1],
 'tr_break_retest:LONG|@EVAAUSDT': [1, -1.0, 0],
 'tr_break_retest:LONG|@HEMIUSDT': [1, 0.5813, 1],
 'tr_break_retest:LONG|@HUSDT': [1, -1.0, 0],
 'tr_break_retest:LONG|@HYPEUSDT': [5, -2.7803, 1],
 'tr_break_retest:LONG|@IDOLUSDT': [2, -0.4031, 1],
 'tr_break_retest:LONG|@KITEUSDT': [1, -1.0, 0],
 'tr_break_retest:LONG|@LIGHTUSDT': [1, 1.3278, 1],
 'tr_break_retest:LONG|@LINKUSDT': [3, -1.4922, 1],
 'tr_break_retest:LONG|@MYXUSDT': [1, -0.5312, 0],
 'tr_break_retest:LONG|@NEARUSDT': [4, -0.5546, 2],
 'tr_break_retest:LONG|@PIPPINUSDT': [2, 3.17, 2],
 'tr_break_retest:LONG|@PUMPUSDT': [3, 0.6515, 2],
 'tr_break_retest:LONG|@SAHARAUSDT': [1, -0.9114, 0],
 'tr_break_retest:LONG|@SAPIENUSDT': [1, 0.6246, 1],
 'tr_break_retest:LONG|@SNXUSDT': [1, -1.0, 0],
 'tr_break_retest:LONG|@SOLUSDT': [5, -4.9991, 0],
 'tr_break_retest:LONG|@SOONUSDT': [1, 1.2849, 1],
 'tr_break_retest:LONG|@SUIUSDT': [9, -2.2085, 4],
 'tr_break_retest:LONG|@SYNUSDT': [1, 1.782, 1],
 'tr_break_retest:LONG|@TACUSDT': [1, 0.5647, 1],
 'tr_break_retest:LONG|@TAOUSDT': [2, 2.0986, 2],
 'tr_break_retest:LONG|@TNSRUSDT': [1, -0.9533, 0],
 'tr_break_retest:LONG|@TRUMPUSDT': [4, -4.0018, 0],
 'tr_break_retest:LONG|@UNIUSDT': [3, -1.1792, 1],
 'tr_break_retest:LONG|@USELESSUSDT': [1, -1.0, 0],
 'tr_break_retest:LONG|@VELVETUSDT': [2, 2.3237, 2],
 'tr_break_retest:LONG|@VIRTUALUSDT': [1, -0.9986, 0],
 'tr_break_retest:LONG|@WIFUSDT': [2, -0.0733, 1],
 'tr_break_retest:LONG|@XLMUSDT': [1, -1.0, 0],
 'tr_break_retest:LONG|@XRPUSDT': [5, 2.7253, 3],
 'tr_break_retest:LONG|@ZECUSDT': [8, -2.3228, 3],
 'tr_break_retest:LONG|RANGE': [34, -4.3367, 15],
 'tr_break_retest:LONG|STRONG_UPTREND': [51, -3.2062, 24],
 'tr_break_retest:LONG|WEAK_UPTREND': [43, -15.7622, 13],
 'tr_break_retest:SHORT': [146, 2.5155, 68],
 'tr_break_retest:SHORT|@0GUSDT': [1, -1.0478, 0],
 'tr_break_retest:SHORT|@1000BONKUSDT': [1, -0.9962, 0],
 'tr_break_retest:SHORT|@1000LUNCUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@1000PEPEUSDT': [4, 0.9162, 2],
 'tr_break_retest:SHORT|@AAVEUSDT': [2, -2.0, 0],
 'tr_break_retest:SHORT|@ADAUSDT': [7, -3.3972, 2],
 'tr_break_retest:SHORT|@AIAUSDT': [1, 1.7985, 1],
 'tr_break_retest:SHORT|@ALLOUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@ARBUSDT': [1, -0.9978, 0],
 'tr_break_retest:SHORT|@ASTERUSDT': [2, 0.4845, 1],
 'tr_break_retest:SHORT|@AVAXUSDT': [1, 1.0161, 1],
 'tr_break_retest:SHORT|@BEATUSDT': [3, 2.5964, 2],
 'tr_break_retest:SHORT|@BNBUSDT': [3, -1.117, 1],
 'tr_break_retest:SHORT|@BSBUSDT': [1, 2.1179, 1],
 'tr_break_retest:SHORT|@BTCUSDT': [3, -1.206, 1],
 'tr_break_retest:SHORT|@BTRUSDT': [2, -0.4767, 1],
 'tr_break_retest:SHORT|@CFXUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@CHIPUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@COAIUSDT': [1, 1.4706, 1],
 'tr_break_retest:SHORT|@CYSUSDT': [1, 1.8506, 1],
 'tr_break_retest:SHORT|@DOGEUSDT': [5, -1.5395, 2],
 'tr_break_retest:SHORT|@ENAUSDT': [4, -1.7784, 1],
 'tr_break_retest:SHORT|@ESPUSDT': [1, 1.0978, 1],
 'tr_break_retest:SHORT|@ETHUSDT': [6, 2.7963, 3],
 'tr_break_retest:SHORT|@FARTCOINUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@FILUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@FORMUSDT': [1, 1.1324, 1],
 'tr_break_retest:SHORT|@GIGGLEUSDT': [2, 0.0144, 1],
 'tr_break_retest:SHORT|@HUSDT': [1, 1.749, 1],
 'tr_break_retest:SHORT|@HYPEUSDT': [5, 3.142, 3],
 'tr_break_retest:SHORT|@ICPUSDT': [3, 3.3942, 3],
 'tr_break_retest:SHORT|@LABUSDT': [1, -1.0118, 0],
 'tr_break_retest:SHORT|@LINKUSDT': [3, -1.4511, 1],
 'tr_break_retest:SHORT|@LYNUSDT': [1, 0.9229, 1],
 'tr_break_retest:SHORT|@MAVUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@MMTUSDT': [1, 0.4721, 1],
 'tr_break_retest:SHORT|@MVLLUSDT': [1, 1.1514, 1],
 'tr_break_retest:SHORT|@MYXUSDT': [4, -2.4585, 1],
 'tr_break_retest:SHORT|@NEARUSDT': [3, -1.2188, 1],
 'tr_break_retest:SHORT|@ONDOUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@ORCAUSDT': [1, -1.0427, 0],
 'tr_break_retest:SHORT|@PENGUUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@PIEVERSEUSDT': [1, 0.4669, 1],
 'tr_break_retest:SHORT|@PIPPINUSDT': [3, -1.4611, 1],
 'tr_break_retest:SHORT|@PTBUSDT': [2, 4.3406, 2],
 'tr_break_retest:SHORT|@PUMPBTCUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@PUMPUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@RIVERUSDT': [1, 1.1642, 1],
 'tr_break_retest:SHORT|@RVVUSDT': [1, 0.4471, 1],
 'tr_break_retest:SHORT|@SAPIENUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@SLXUSDT': [1, 0.4006, 1],
 'tr_break_retest:SHORT|@SOLUSDT': [5, 3.1315, 4],
 'tr_break_retest:SHORT|@SOMIUSDT': [1, 1.4291, 1],
 'tr_break_retest:SHORT|@STRKUSDT': [2, 0.0495, 1],
 'tr_break_retest:SHORT|@SUIUSDT': [5, -0.5863, 2],
 'tr_break_retest:SHORT|@TONUSDT': [2, 2.0108, 1],
 'tr_break_retest:SHORT|@TREEUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@TRUMPUSDT': [1, 0.6879, 1],
 'tr_break_retest:SHORT|@TRUTHUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@TUTUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@UNIUSDT': [2, -0.4144, 1],
 'tr_break_retest:SHORT|@VINEUSDT': [1, -1.0, 0],
 'tr_break_retest:SHORT|@WIFUSDT': [3, 0.4596, 2],
 'tr_break_retest:SHORT|@XLMUSDT': [1, 2.0747, 1],
 'tr_break_retest:SHORT|@XPLUSDT': [2, 2.1387, 1],
 'tr_break_retest:SHORT|@XRPUSDT': [9, -0.1155, 5],
 'tr_break_retest:SHORT|@ZBTUSDT': [1, 0.4223, 1],
 'tr_break_retest:SHORT|@ZECUSDT': [9, -3.5136, 3],
 'tr_break_retest:SHORT|@ZEREBROUSDT': [1, -1.0008, 0],
 'tr_break_retest:SHORT|RANGE': [47, -13.2837, 16],
 'tr_break_retest:SHORT|STRONG_DOWNTREND': [42, 10.216, 22],
 'tr_break_retest:SHORT|WEAK_DOWNTREND': [57, 5.5832, 30]}
# <<< v2 evidence

# =================================================================================================
# Adaptive quality gate: the live publishing policy. It learns from every closed trade of every detector
# (time-decayed hierarchical scorecard) and decides which setups reach Telegram. The live engine and the
# walk-forward replay (`python stp5m.py adaptive`) use exactly this code.
# =================================================================================================

class AdaptiveScorecard:
    """Scorecard over every detector with exponential forgetting: a trade closed `half_life_days` ago counts
    half as much as one closed now, so the estimate follows the market instead of averaging all history.
    Hierarchy and shrinkage as in Scorecard: all trades -> strategy/direction -> + regime -> + coin.
    Cells: [effective trades, effective sum of net R, effective wins, reference time (ms)]."""

    def __init__(self, half_life_days: float = 90.0, k: float = SC_K, cells: dict[str, Any] | None = None):
        self.h = float(half_life_days) * DAY if half_life_days and half_life_days > 0 else 0.0
        self.k = float(k)
        self.cells: dict[str, list[float]] = {key: [float(x) for x in v] for key, v in (cells or {}).items()}

    keys = staticmethod(Scorecard.keys)

    def _f(self, dt: float) -> float:
        return 1.0 if self.h <= 0 or dt <= 0 else 0.5 ** (dt / self.h)

    def add(self, strategy: str, d: int, regime: str, symbol: str, r: float, t: int) -> None:
        r = float(r)
        for key in self.keys(strategy, d, regime, symbol):
            c = self.cells.get(key)
            if c is None:
                c = self.cells[key] = [0.0, 0.0, 0.0, float(t)]
            if t >= c[3]:
                f = self._f(t - c[3])
                c[0], c[1], c[2], c[3] = c[0] * f, c[1] * f, c[2] * f, float(t)
                w = 1.0
            else:
                w = self._f(c[3] - t)              # reported late: counts as of its own close time
            c[0] += w
            c[1] += w * r
            c[2] += w if r > 0 else 0.0

    def cell(self, key: str, t: int) -> tuple[float, float, float]:
        c = self.cells.get(key)
        if c is None:
            return 0.0, 0.0, 0.0
        f = self._f(t - c[3])
        return c[0] * f, c[1] * f, c[2] * f

    def estimate(self, strategy: str, d: int, regime: str, symbol: str, t: int) -> dict[str, Any]:
        kg, ks, kr, ky = self.keys(strategy, d, regime, symbol)
        n0, s0, _ = self.cell(kg, t)
        prior = s0 / n0 if n0 > 1e-9 else 0.0
        out: dict[str, Any] = {}
        for nm, key in (("setup", ks), ("regime", kr), ("coin", ky)):
            n, sm, w = self.cell(key, t)
            prior = (sm + self.k * prior) / (n + self.k)
            out[nm] = {"n": n, "avg_r": sm / n if n > 1e-9 else None, "win": w / n if n > 1e-9 else None}
        out["ev"] = prior
        return out

    def snapshot(self, t: int, min_n: float = 0.05) -> dict[str, list[float]]:
        """Every cell decayed to time t; cells that faded below min_n effective trades are dropped."""
        out = {}
        for key, c in self.cells.items():
            n, sm, w = self.cell(key, t)
            if n >= min_n or key == "ALL":
                out[key] = [round(n, 4), round(sm, 4), round(w, 4)]
        return out

    @classmethod
    def from_snapshot(cls, snap: dict[str, list[float]], t: int, half_life_days: float,
                      k: float) -> "AdaptiveScorecard":
        return cls(half_life_days, k, {key: [v[0], v[1], v[2], float(t)] for key, v in snap.items()})


class QualityGate:
    """Decides, deterministically, whether a planned setup is sent:
    expected net R per filled trade (AdaptiveScorecard, as of the decision time) >= threshold.
    Threshold = ev_min, raised by the brake while the last `brake_window` closed SENT trades average below a
    brake level (e.g. mean < -0.15R -> +0.05R, mean < -0.30R -> +0.10R); it returns to ev_min by itself once
    those results recover. Grades: A >= grade_a, B >= grade_b, otherwise C."""

    def __init__(self, Q: QualitySettings, sc: AdaptiveScorecard | None = None):
        self.Q = Q
        self.sc = sc if sc is not None else AdaptiveScorecard(Q.half_life_days, Q.shrink_k)
        self.recent: deque[float] = deque(maxlen=max(1, int(Q.brake_window)))
        self.learned = 0

    def learn(self, strategy: str, d: int, regime: str, symbol: str, r: float, t_exit: int) -> None:
        """A closed (filled) shadow trade: every setup the planner accepted is tracked alone, sent or not."""
        self.sc.add(strategy, int(d), regime or "RANGE", symbol, float(r), int(t_exit))
        self.learned += 1

    def sent_closed(self, r: float) -> None:
        """A closed (filled) trade of a signal that was actually sent to Telegram."""
        self.recent.append(float(r))

    def level(self) -> tuple[float, int, float | None]:
        """(current EV threshold, brake step: 0 = normal, mean net R of the recent sent trades)."""
        thr, step = float(self.Q.ev_min), 0
        m = float(np.mean(self.recent)) if self.recent else None
        if self.Q.brake_window > 0 and m is not None and len(self.recent) >= self.Q.brake_window:
            for j, (lim, add) in enumerate(self.Q.brake_levels):
                if m < float(lim):
                    thr, step = float(self.Q.ev_min) + float(add), j + 1
        return thr, step, m

    def grade(self, ev: float) -> str:
        return "A" if ev >= self.Q.grade_a else "B" if ev >= self.Q.grade_b else "C"

    def evaluate(self, strategy: str, d: int, regime: str, symbol: str, t: int) -> dict[str, Any]:
        est = self.sc.estimate(strategy, int(d), regime or "RANGE", symbol, int(t))
        thr, step, m = self.level()
        est.update(ok=bool(est["ev"] >= thr), thr=thr, brake=step, recent_avg_r=m, grade=self.grade(est["ev"]))
        return est


def adaptive_scorecard_embedded(Q: QualitySettings) -> AdaptiveScorecard:
    """The scorecard written by the last `adaptive --write-scorecard` run (compressed below), as of ADAPTIVE_ASOF."""
    snap: dict[str, list[float]] = {}
    if ADAPTIVE_SCORECARD_Z:
        snap = json.loads(zlib.decompress(base64.b64decode("".join(ADAPTIVE_SCORECARD_Z))).decode())
    return AdaptiveScorecard.from_snapshot(snap, ADAPTIVE_ASOF, Q.half_life_days, Q.shrink_k)


POLICIES = ("shadow", "adaptive", "approved", "all")


def gate_meta(q: dict[str, Any]) -> dict[str, Any]:
    """Compact, JSON-safe copy of a gate decision (stored with the setup, shown in the Telegram message)."""
    def c(z: dict[str, Any]) -> dict[str, Any]:
        return {"n": round(float(z["n"]), 1), "avg_r": None if z["avg_r"] is None else round(float(z["avg_r"]), 4),
                "win": None if z["win"] is None else round(float(z["win"]), 4)}
    return {"ev": round(float(q["ev"]), 4), "grade": q["grade"], "thr": round(float(q["thr"]), 4), "brake": int(q["brake"]),
            "ok": bool(q["ok"]), "setup": c(q["setup"]), "regime": c(q["regime"]), "coin": c(q["coin"])}


def select_real(cands: list[tuple[Any, bool, dict[str, Any]]], policy: str,
                send_unapproved: bool) -> list[tuple[Any, bool, dict[str, Any]]]:
    """Which planned setups of one bar may become real (Telegram) signals, best first.
    cands: (plan, research-approved, gate decision)."""
    if policy == "shadow":
        return []
    if policy == "all":
        return sorted(cands, key=lambda c: -c[0].score)
    if policy == "approved":
        return sorted((c for c in cands if c[1] or send_unapproved), key=lambda c: -c[0].score)
    return sorted((c for c in cands if c[1] or c[2]["ok"]), key=lambda c: (not c[1], -c[2]["ev"]))


# >>> adaptive evidence: written by `python stp5m.py adaptive --write-scorecard`; do not edit by hand
ADAPTIVE_ASOF = 1796083200000
ADAPTIVE_EVIDENCE: dict[str, Any] = {'avg_r': -0.1994,
 'ci': [-0.3048, -0.0994],
 'fails': ['mean -0.199R <= 0', '95% CI entirely below zero', '2025-H2 mean -0.272R', '2026 mean -0.177R'],
 'filled': 890,
 'period': '2025-09-01 .. 2026-12-01',
 'positive': False,
 'quality': {'brake_window': 40, 'ev_min': 0.05, 'half_life_days': 90.0, 'shrink_k': 30.0},
 'signals_per_day': 3.65,
 'tp1': 0.2596,
 'win': 0.2596,
 'windows': ['2025-H2', '2026']}
ADAPTIVE_SCORECARD_Z: list[str] = [
    'eNqcvWlvJEmSJfhf+jOD0PuYT+uMYDCYQdKZTsaRubUoVPVkLwbb09XoqQQW2P3xqyJP3E3M6aJGLApIKwNCaOZqesjx3pP/5192',
    'Dw//8t/+d997SdeutnT1Ibocr2P05So3765DrfH/uPqXv//XH3/7v/7x5z//+l9//POP//XP//awf7obhrGH6+ZqufpQ3HXMvV/5',
    'XK99z8Gw+X//N3f37eXT67B1177kYemuXYrxalyyt828c+5m//R1MfYxs7F3lYxTzVPjh29PHxfj6GEcYifjUtLU+Pn2+VaMfbiO',
    'IfqrD+G6u+Kv0nXNqU6tD7vXl9OjY69+PLIUV65wN7V9+XJ/s9jWVOm1+Tpee2r583b5vTGnxIYph6nhbvf99EOvSyh5/GufOr1q',
    'j94epN3Ho1m4Ds3ToMbQ85W/dq75idnP0zuGgnd0NdBs8GOUbbtPu+Nb+usaWxjz9jrEkMbnKL5N3vPu9fSeKadOD+zJ02g2X+zp',
    't7vfLZMn+Eh245rmg3l/d/v08tvT8hN9bTQy2dGF7ia2i1kumR/I1+kDvx6/Qrt23dFqvs4+tqvxY3u1J+nu4f70/cZ7NTwuVP78',
    'k8c9POxPk6W6iM+XC82WGmZf4eH5/ml5oKuJxsP5wIsx1smHf3hd3jN0Xg3B9/lq2D3dP+qnYcPIgS/jzjZ8PiyLIWHL6MXT70tj',
    'Ddp2h5vTLGvNt6sPfmx2NdJyqK1P7JYlG8YT+DXpaTTVJlbLrlhC4zmdetqYmy+vt8uP641GvpWxIPx1jmEyL/X4yw4cveeRTJN3',
    '/L47rvR4XVyrNCS9ZvrurZXJB//+pJ4Y5cCohX/dmOKm4c2yGGiD52F0PvH2F0Od2D2N/71Er3Zs/gK8CYbi+8z062lI5YDJiVdD',
    'aXlmpg6mjp2Bv3qcPevwabHKjZ/mU2vTr36ze7ldzFIrjSdL4yNparY8q/MREgJPGZ+9PVduPn5ZniWPym0+L29ud4/LmVB75CXO',
    '1w2z19P8yoWnVy6R3nS872QY7z8uW1iLnvdXcg7GtIzdT+weHtRvqxUHAj8wxMlCuLnfL3ayzxb+aC2EidVh8QKGv+HJrrjc54Py',
    'cPvyotc4bw3VBXpemThbNw/fDqfHtcQb+piSdMnBTewel7U6fg7/Or5O3/Lp+NPK2LZo+4rXtEGMN+5pMrn2ak8vsfOJWjvNLrqz',
    '7ZZdz5eU2Yq9qTq+vm31crOcdJkfNj46/bDeZzvC63FDr2NR47NlP6ZXJOd38pKvB7VKeVGnyKcx3U3MfpyG0rdxKuZxDo85nYbj',
    'N7H69vCwWwbFdZxXvm98N7UlYPpvHMMfPy+u/xi1wJOx5LmP8fHL/fOy/7uME5+uU6v97n55vRqwF5fO29xw9yaGaqcLrWFZ1/me',
    'pQ7t3nBAOd4kh+dsG/12ow7g4RUEGvXqsT+GPLNc3nGcnbwH+EhmKTnb7NPu5Ysa/4DNoGEk+2Sv+3R7t+xZgY/s6ArvdJMp/On2',
    '560KXHhhhkIPoxvbTDnasVZELbXOJ8mn/af9cmiMuc4vl3jjobuJ4d0p3BlRb8+JA53hnhf6BmlmuHyEItMyOl4BwXn7sF8d2lg2',
    'Oc0P7U+/fVI/zrP7GRxvXXQ3sXtcHKARO4h3Pg8Abz/dPqnZJT8s8cE4dvI2MVyGcoxE4J21sDtT0sShvH3aLZF1iliqkUKBEVmX',
    'XieGvyzPYw8046ipfbLAb5/vVVgccpBIZ76f3B7UrCyF1zhfp0Yvz/vD63IAj42Vp3MIHOcMT9Jec7evX06R3BiUSukGF8eOPLyb',
    '5iZ23x6WA39E3vAvUmcf1J4qt993xx+Yx4SMcZwc45Rr4xv4EfCYdp93h9ePexWqjn/Me2zjLTO2yff7/OVWb7WcDYkZvnazX/Xz',
    '/eJ4eQfHayw4XkI5Tx6nHK8RTsnOPl8Mnx/2HxePXoII3xxZjbg6zwx/LFtmlYUuZ11NkwHdP3x9UfkCnJLDdZjPz7vbp3HeKYe0',
    '8Ezzju1CjLZnc3d/d/ewfImKMfE4K1Of7PB3z+qJWEhb6aW7kz9EWbTMWbRx1M0djTsVU3GgkiNH8Llm+wvc/bi9VyvPkz/pYrnC',
    'jWn2ZXf7abdMsLFiKztdjl29Nkn0fVHPG8PGnl7idE9OE5f5y+3j/TIkbJYwin04irbZ/ed7Fd3KMih1fpJ8ub/7otyiikVQt6we',
    'X5Q7Orwo9lBS5IVeJmf5l70KB7Ijs/EsGkm6s82+Pe6Uv4GDi6/TtzyNok+8m1fKKvkRDEyS0V9+e749KPdSEkrOz5cbmR0/dr3u',
    'I+y4+pDGhjn29TK8lcn+fP9RpTPqCK3ghG1Et/cfn9VJjr2Lr1OjT3s1kSl7FY65L7qz7U7nKsWKBVtXY7eUMj623f5l+WljztN3',
    'zpQhx51td1D+7FjSGJKc54frLx+PD0vDYaMM53C56XiMeZKY++X24eE3/s+yc8HHHBOZMy/O2UfPL6/KD661wHWo8xf9qlPHZXg0',
    'HLqT7ze3WsbSt4rsTttwg7/eHp5u1emI9ILfSBp/vX/VB3Hl7T/y56M70+5hd3P6AtWNfz/2co5txxbbUp7YLWPvXIcrlRH1TIx+',
    'UwtVwr9WUTayN+WHseG9KjOpMOQ0T5w83J8SeYm8e04qtDEjA03lNrHT2dGMjStsRLgPL1/1/ODzBl5U8RPX6+F18WNbRyVj+D8o',
    '2AR7Ej98e1QT0tVAP847hJHjbmL4tAvqGOCoxWMTKpP0wsNvOr2JZFDn8GBa4nnc3T2qrERAfOwlRTcxe3pVznqXBcfXqd3tnarw',
    '9Mjv53i3pLuJnS4ttMSHokNkkCdVxcdTqmw46olzqTVzYo5caNtsrwYzOKlDuY0x2X9X1R1kRceu4BGhhZmdSgPCH+TtocSZ1beb',
    '3WG3zOl8nJx9Y9U9KteEvQTn4WrM3K7H31axMfwg3spdn2Rfnnb7w/1y7DjO6LkAN3tWHni63Z2yNu26dIoFG6UMygiZ2iyn9/S4',
    'DOZYZ+wZ5sqRYJ/450/7R3VWORw6Hrt0njxu//RJZbYL12ITDagfvtSkFrh/UgXgDgcldE5stOJndncnD4w2lQ9kHnjS1F4mZq8q',
    'iKhR/C8OtPLEShVHU0NxtM6n1/7wcdlP8ngG7ydI4vrZF9gfPqmzh0pPY0CxxOtkhQ+ze+UPoXoUOMytEyfjeYTUyrWnPYEhEhs5',
    'yOfdzyW7mhDCoZbUJimi59vx1RRKQArb2WMBTeKr5/vb77eHF+05YLF6x8ddmdo+P59yBjQd+QxK9RjVTQx/Kv9mhFWeR5MHle5s',
    'w+E/6Cwy5zA9b2l0Z9vtD687lVGpSWq/FZn/NLH8oSZN7/iMfJ1+xm+Pz6cUfolIHNQ81kMcnsRk+f36tJwnMWXkTQvN7ZIn3sCv',
    'yxbhOeIPOJp7n5RQDruDKr14x3uKa0hqTQK7w06dQ5F+FOcWN8L/g6pYjjktpeaOGe4nZi/7h+8adsNzO7a5u364/67S8o5SBpTY',
    '5Yg8t9mgPCypDecxJb0D1GeS6Ds8qIJDRt6Ar9OX3N8skUhuKFPEyDUAnyaokpfdl53yjlL1UpSdz8qX3dMnXWvjkeTr3GpsEk/K',
    'Y5StbMTJc7svt6q42igFM4Y0OWAFJr7Ay/3hdtlWUpZvx4V7irxsw6+rTy5lNgYvxYnRb7slddObHCiU1SKPPE7e80H5LA6jEt3G',
    'zvByiuZ9oNojQ55SKpQnjxNMyWoVDI8BUS4D7uhuYqcO2eASYCjs3/pxmk3snr+owKRwXrBthLsvz1/fZrM8b+8uTPb1l1/V3lAB',
    'x4o4KSfHyMvrnYLZZB5/vk5fUQX/kU/WjKkSJyiNl9cTNicMJyPghwEYF3uZLNRv9wrgVsfn+sAJaErMh0lw/fLtSQOdikptTH7a',
    'srZb5PgdUSHd2UY/X9V4MB4H7jrd2FanYDAQfAc4huJ4OGcwoNfdR7UBNa59NXbB6G5idqfwD0CZVt5Ieo9lYnb/da8wVRFJG8x+',
    'NzHbn7IGgcrv45vFEdURpipMkv6vKiCvdJx+kOv0YQ+Pqo4luNCwUSd4fXrRWRRBU23l2l7VTjA82I5JhfjRTdIhIxD/tN8fFGS3',
    'wjYg4zwLQ14PuhCcTvDV+YseFvcpXfdA0Qt5Np72cj/L+1OCWyeKihxVoW898HXZ7eCsOde2bJQ/46Q05DY+3OGnThtzkshzlrrO',
    'TsRXnZJFcjv3jVqnXtYIM5NHcW6SDHz9psK4DseuI4iP3Tb7pmAaTaZjQYrHh8kO/u1G1YSwewR20VqePe3pfjlCHaF4Rugec6W8',
    'np+hf7693Coo1Th+o0B5yCnxDHmd2KrsHsK/fIX/b9p83z0dflOrG4WaCA/d/nLfbx++3y4wuFRiBFoyUfWrtAni6/v94fWbKnxx',
    'ho5TKWG+N3x//bJXgPFGm12gQqefI9p+3H9WPpDn4fQCz8yT8u+Ph+OJ77lKiTxdY+B3nxwgPx4+q3og8KMlM1BkxDr2e/48bbOe',
    '0iB84KMOXGd1np8q2dMrQo+xHubf7+fzvU6VeuyzyJimSajz83n5cNl7vXUFN0mx/jwcN0s/Ro9cw7EeQkoMT3OTQfl996hROhzl',
    'hMDfYlr9+v1GbS61CLinzA+63088Bj/mNKPaA/2uMFwhN0P6/a6Cj7HBRmGL4OiZ5Fh///pR7WU4eVLbyOL/5c/8h/Pjv39v/S9/',
    'pj/+/re//Dni9n9T7ilP7sBTiG4mf6r/Wx9/pJX6x0JWIMTVcAXHoqZLsTf9w+7p7pb3uEAeHEFHaPP2+Sp12lzNXXU4q+Py10/7',
    'H0+vI5D6RGCQcXp2Lv3V7vtVyNdpfOaNP/Dt+WheAs2jwh/Ml8z23naEftzuvq4e38ZS9YwVr/QC4SoSLNeu9/AfWB5fMwgvNACN',
    'oAPj+SNOu7QgXr7sD7xrxuEoFvKmch1ridKlkdKnFwFMbLRiNLnKm7vzOGPrRf9ZzN4ymiqwMw4pirZl/Plh/1VnCmEW2Dl2l8HL',
    'ynrFhwqOY6fQeS3S3dxY86EyhdhcgB1T5aoRun/jxVd8qOZ4+6gAhtOdbZyWbS42TzGUTwCEtInVitM0QteMxK/A2C+GskdLxYpp',
    'Ap/u0dzFT1Zql3OSinOm13W0OlGayCchaEyiyU9VewL7TQzvFKIAZYXAAPaaJpNWV6XHEmU3F7hJdxnSf7I75zSFADJT5EsIU2OV',
    'nulsMEJNzuukOJlyC5WjjJmdQB4Zi5LH5mL4fTRcEZvGN+8Ln43uZpYPKgJMyFWW7MLGVzyjGslhXE2sxtHuWYNlGSXrOWqPF2Ok',
    'k5WCiUeU+1Mwk4dHq8ONqvAUjpFKOu4eYWaoWXCEEPtwQopNn/esvAUvmF5ftsx0qFrhITrZImdWr7eauwAIpO+MGIixzz75950K',
    'R8aE7O8cz4XbFIZz6LGdBTqnQ5+Op+Y2qbmytVP8VAjBVoEQ7HFjZt4stftcYcTXudGaRIVKm5T+p2bqWGsRaZ4Wfdk0U+6vUJqi',
    'SRg6WR1WSUBk89zmK2omVMzIU46vtzkiLzpTyb45qGF0N7FTXCgvQGCHUvzcTbj59FOl9LIwpQX5EmdPPGNS8QKvCdOztzK1XIpJ',
    'uXNdtVeu8qTZAzWXaoQhgWMldh5dnSwDTVMaD/JIA/B1/ikU2yjVJlS2GDesTnSjRvhhni419UDIajf7dSqPlUB15ev8YS83CoKH',
    'MF5AIrHFic+yEIf8ESY1jjyi1qZxm6aWP04ZsHE2cqGykhcR5z9PkYBGtAGmMaM16aie2alsEfI+cWP/+vj55zplNhYd4F9+8qAV',
    'pSd4OGHRC3UuzgxVhS2ijpEc8Ecz5+/jXtXhhwFOV5c35tfHw17N5vHPJRyPGxvSx9cX9ThOgaXAlbLkZ7/u+0dF3crY/QJQlzlM',
    'fCrNIhohP866ZKKkxOrT7lF5fpyOTbUg/p85qSvyUYxC9Oay44iVJnaae+Qjlitf56+pyUcFx9w4SDp8gMnq0YQgIiByODeCSEb3',
    'xNnut2IEBYf02bhuLIZPCiPtA58+wSFHEPxk01R0GxpCSaCVLfdonHkKV8r/2ifmn9LdxO7hRYHqUkeslgEm7pNppug9nJGU43ns',
    'S2ls8a7MLH9R5zN8iGhXqk9WLxqki2PdAb/k4yQ2WbN1aFPKWRUr4mWRj6PxqQrAs4bgT5mqMYRH9nk2PN8edEYMLCbIZ9Qy+x4L',
    'YScQf5sJqSOIopg4xsmovmHsjBC6Y6ri5Cyz5fH5s5pzHKb4hkuZxSmf7z8pRD8HfDHIrtFmZhq926me8EGu0zmwUISI7SFTrnCG',
    'I5Ywe88V+8YJwas10YiZDev+oMh2BcFUxouWma91Rr/xGYUgCACMeTuZO19udgdVl/OUEMkoCtHdxPBWnaQdTj1fp6OqmCqccm8q',
    'ZVDD5OQ+Y50UYZ2Urefda9Sq4yrPcCrBfnSz5y3McCoPRQCHc97YGldslYBF0ULeiAfOyCoVBR4eHLqbGZ7CMUgpBICMQu2TU2ZN',
    'WPGtSHi7+fEWxkoYji5S0S2EK89SLbbhirAy1gD201I2hmXNWIEHtGHxSWEy4A9GXn90NzHTIJUGuDZXzv3lApuY/fJRJ80AaKo2',
    'xvJopQkgoEBHh7F0ZXJYf919X6CntYODUzItWLqbGK4ZHZ1yEQQEcWFj/BdyRiDse6MUPG+AqU+8NMV7yNe5+gwUb+TwIQY/s3zV',
    'aIQGFsIVbiZmivvA/B0+gBDbznx6TX6IECRxyLBSJX1it+IweCw8l1HbKbNoesViSL4j/vMb7rImMXARKUgxaePzaXbAOBIY/TPO',
    '6a2nacRWhBCQk60hz777437/6fZJlTFKFELhViy3ohaMLyBZus0XVcSCkpinVxt/P7qbGK7Zi1zPg6LP7EDQHIHhIksBkANBN5tl',
    'CusfuAwPt44SIoXEuCYj+qRYyifgRd4YFs0QcCVhq42sE+cu1+3EcIX1DwL7yihCjRNsaqkqHAkoIr5OX3TB+nuoBnqgOnE3s1MZ',
    'Gwdipy8FJ/tkdznDxBcvp9BWsk6B4j3l+JjEGzlf3f1sQaxx8cxm5+IxCHhxNmmev+wUpCUC/pi3srNncHrCkQIXKjSrWvvM+Fkj',
    'B6LAFDDFh6M9WVArYHzyeGbaHNf988edhksF4dWFjQP0+bB/fH5dbxgnvk6pfm6psn1A5KUa+uYDtRcZ4Jh1YCNCm43MAiUL4yws',
    'LIrDsc7wJCdzXAPxA/EaP/B1w/lccPjjcBBOJAPxa6mTeXq4/V1lR8QZ3MyYrzHuPqCwmVMER2W2gheUO1XDMuCbacO1Oyh8SiTR',
    'xA9ynVq97BQjrzg45HzdMFtB3B10Np3w/8os4/Byf/ekhW7AfcptIw+9hp1T5Z2HM3DqJ7RZEPDyVUGumuDjPeh8s0B1AayTR4e4',
    'OG3GxRqxToS+hGOiA7s7++xrxHoRxPpWBKcg6/06pc4A+UhsxUbwptnzNPj8RN2Q7FaYHbwrRPiYZCBPSWF7tuW/vO4Pv6hqXH6X',
    'J6MA3oRfA53ZeWygebbzKoR3u+7thOevV3X84lkJ/uXH7vCoctpwYiHP5tvknFiBr6uIytS48RM19NqLbJfvrm5Z7U9ARJeORFWm',
    'H8Y4i3A1rrnEnnAIho39cwVsDiA+Beh20d3E8Byj3KDu41vZWPYabMxwVQDMJOM7mWmv3w6KvjO2JJyBwO2UGf5FQ3PhVMYcNha9',
    'RuZ24ToEDh/TrF6pELbOs+OaSiB1ULqbmD3dvx5ub1dsyQ+4TN9SQXO5fkH4UUaTlrEmZqnFNTSXHNDI8BC3Vdr+9qJiyBHoIOMg',
    'geBkazrD5iY+XjL0HOhuYqnhuWP/rThg+Dp91e9KsiqxVxAz6Ngz114hc+lwTwB4QY4jzX7gd8UXCsie8nX6jhrP6zpSyQ5eT5rl',
    'Pxc8b6P9k1UkEvlngQjjfmaoFHAEpAliyOQtfyqEQeg4ZxNSisNdntgpFHCrXJyrI3Chivg04Fkhel0rx+MBiuWxziwV0TWJ5DAK',
    'x2VWiVCYXkI/UkRXSRKbpLzGsTJJUv2mxnMEDVLL3QoFNKQ3eS9xAOQT+mwvW2C9IUId6APlnOLVcBWmOaMVrNchQVEE1TurVP/+',
    '9RctogOoZSqbHsXve82YxLab+sbxtwkHzihdi8RELDnO/lgN+e9/+bPUkpc/kAPC/Bzm28cJD+zHluppd4yRoAT1KnHe0h6yS4Dg',
    'QnJykYDilRi/gRN2eetPLJjcmKBkOj42U6T8eJdJYvENJLhSPdfzNlFIvjgSNXSynZ1BgvPwtSplxspYx2OyhUy1kmH9r//4n//5',
    'X3/8r//1P/7xH3/94//+z7/9B/2/Y5sDwgIjAizEvhtv3ShrH6d2K2BwpoztB7nia80szzC2lLvNDAEhZR0+i7nYvvUnzhoPsL9e',
    'PZQjwT6c/YWkZr1EGPEd774GzTbA0wKfjymy7zC1VpXCEpF38ZDQGXvR1o/e3T180tTaINTa94z5ChFbuwiN9/YuU1UXgGJWOOF9',
    'p4ZfVcang66TmnSGyJu/9lxGn08/YBYc2FpTc40eTU4QIK6/571XKEvvpSwUsuTTNx+9QCa5TprhLqjs2sz6XNqd0RKpQY8ub1tr',
    'cOJ4KtMqgD3Pm7YaayjyDGNavmddrBGHAoP1p5LT1FSBB3MvIqdT3vOlFJYP4gcrDYSp5QqWN/Yf9jgzh4vJs4s8NdclDNo8SZCU',
    'Uw0VukhTYwXhpSYBgeAQ9NJ0t2WrMHey3bbIa4Lutow1SBOBYH/XaK3gacPTS0g4oEju/ab1CmuGPR4oqeQ2t/pNyNnUWOPOvJTC',
    'WoC4/+YWdKZiLQ1KkHkGgWVurXggBelHYPQTZNZmxitImXdBFE/DexbUCh9WSxb0VAQw028+WqHEKD7lo/mUBZ1bariXExVa954P',
    'tVKOFp2e9p6NZwUVixEaPzH69zxUwbfGYY7QukVknMLWMN0qbnRywgr24rHXrX16DY1CyrG+650XbBQlqVk3NBY+Y8rWQnwDj3LF',
    'Ayoqr+235rSWNXZFlmJ511LU0sbZSXrWlfc4LyvBYR+dYOfde+bkOeqpHwUx37OS7r4p+AtKa9FVRNR9a7TXQCSuBaH2FNAWa26r',
    '4EjNhSMAkrfOtLnRn4GSQEUCOLhuzesVUgjMoObfc0goFA7VTeC4dGB9y+bBdg7FEW28sDQwm1prOdhWQWDn6/Z7a0lYBud8WEA6',
    'G6YaaDPiNTy1tPc89YJY69hEkFnCJbWtX73gYMgLEShY7e95/JluZZAV9Z7vvIZ9dM9wj9Tg/aTNZbGtYTm11rSIDDWRlN17PtYa',
    'l8Ek/uy5ZFo2PQEtjEjYAy58us7jFXrbmtwaMFEcEAx83X5rrZDoRUDrHWZr6AOKrnx9j+n/P5d6JQnoa5YQIL/n25wV+X0U65jf',
    'cz6sBfDwKyPQPXS3Za2L712w2Hx9x5NfbzS6Fdv0AmWami4FFlJ+PUqlsFONWt7M+lettC07T33fzrMSqvMFc4Ov77BVxXUn8FO5',
    'bhufS5/BV+PrO4xVHZpzLdinRcQ25K1tZ13khRcQWnzPxH7Za9lp6d+I0zRvhvOrYm+R7hqluncNmEJkeshCQXTPt7xpqvvmAeRf',
    'OcNVNj2ApXhLulUcXAZkfPJmjkqTp6NDEpev2792rUsVvZdmKe/a71511mQsnyygtPfZ6g5AKOugWU7wfusMfl0LyQkx5l3hkq6x',
    'cq0FqQ+PYlbbPP5V6iPJSKf3jfQ3LacpvaoCmiyFTU9Nyxp14Y7HwJzNBIGDqfWNcoq58J0R1YYeNm2f1MTEBpDftW2t66iMHsyC',
    'IszvMlfVVC8aYT7U9+y2Z3XRJLUnvr7DWpUrexGkSEc7uJC2TrZ10SsIfhztaxmAMzPWta9Q0LyDr9tvvVS/IoWoFcoSlCTLbnN6',
    'vUNrpgJ7BJpjrRu/5FgiCp6kpT134Os9XFXKPs1NL9SIPDu5mf/K8NCv4vVwvPO7/sxSqEnj1HPsricStSABmbDxMd/UijzL6GVS',
    '0mDqbCAsyDv+xvIWnkXI+aeMc4l0SHuavMaiIjM+IzjejXpC+ky1aT+3u1T1CVXAKOxethbD1t/Q9ZPQBcXUcCLPfv0FMZFWwXDo',
    'XCulu03rCw2PRa98uiYuyYPUY58z7kwbetq21mF54t22ihprmmSb3miMeEJRAXcEEa0IBeW5+Ur4w0dp2RFrftcvf9YC40EwMxsB',
    '9hs5D2bWQgsbrlB8x3uvKjm5I2HlPaihs53jktZDLE3Aq62/591X1YkmvYtbeKexem9OpbTOYUXOmx97IcmTOAHBmiJwW9X1Lduz',
    'TD/8+oA0TNp8skodcx8FgLzjRn7wDZmWxDtQUC7vs1xyomOPJyZ0YAYDE5Hq5s60TmpWgd/X8J5HvyFVAgRT43uMz+iRycHl5et7',
    'zHV2MiGaCsm/69GrBGPMAEnz9T3GBk+vhPdaL0WViv7t3BK3TkKTi9Q7MJQkist+c3av04QeieTm3buGe8Wqy4gwas7vsl0ydRx1',
    'dok+3zXaD/cvrypfBnbi8B9Z3bFsn1uPtweFw84AREtPkLx98mjelfRkBgLK5c3x1twkV5JEVuips7ksVzm3QoxqduBYXXrzrXX+',
    'a2wmEYpA4V1rQ3ehQfOa0EG+TG3zJ6tGHOJtg37+Lh/hTRoMmBSkRj2QxfM/oFG7GQSUsSUklpErm6N2lt5JLggT8F0Le52i8UWy',
    'yhuBzkX4vuCw3/ncOX5/brtfZWYBO+5g/Yfets0fNXWrS0Gsv+/Zr7ubh5UCVRQFqvg+80uY/raRt3wD0OdUA1QEWn3Xe6/h6A3w',
    'Kb6+x1jnS0Q0KKR3PvgMzu6KF4kqVC/j9h/Q6yNlgak0dAVtZdOh1LkPjxDeCzE7vMP6SWsMAK7uXX7Xbz/LI+QakXDhWhHdbf6B',
    'Fc6aAw+CBV/hbst6QTITJBGqpw5Sg27bdt3OE3piUWTFNkdtcWYLgrUMThbdbdn+VHyLkDjZ4yGSS3eb1gqm7AMyr6CGQGd1bnxQ',
    'rd3Zgw+xo6/4pq1SBT41Vu6CtymbP/ovf5JCxl/+bH+4f/vLn/1v5V+BrqVsSitarEK0Kt7zES/o9pImk2Ciu3T8Sltf85iMaRS9',
    'RkpehMogNRI+2bC9hNglPSEOgktrpEczK8sboF0CZgudnDJsgYDTWyflm2xMGmEOAC+BUjF1lji+iN3tBH2np3faEDILOo2/8N//',
    '8eff//2Pv/7zH//517//45///Mf/PKJ2W6OmUF36Lvmr1Ai0b1pcyL+0zAMfXC48/lzKsKx3umhUIjqnl9iOB7Rpp1IuHgebB2iF',
    '7maGWo3Ti1yiP8XOtpnGIPUkUCIk9QM3TzVNVY6kUv7fQ4oQdzNDraaaEbw1oAHpbmq5wrh6tIZzCQCAkqZPVWgLD/Uv3xqqQ5Op',
    's06pZOBgAvRqMvod24YfNaw1XC1kmMxKoLah/piiGOD86dA37Vbpm1Cl2ighRHPTX6mmgZxTqBUSEGZmp8G7I2AAASoh3xZnlje7',
    'm9+0+gZeNmwukVWOqXbpkNJPmAbTboWb5epN4Pekm5ndkpaK4yvEhNajCZLTfbYolQgmZ5+LNHMpW6+qIeQOeXsPBjFgyabhmv4m',
    'rRQ6hDcdavu2rfbWEqAeERq7dDcz3et0J7oohixaBdMBOtyqgg24zgmnP93NLF8WLE8Kx2Ivp7BSnP7MV92MoQmY5uSM22Y/lt2O',
    'GKgkht/LFe5mhkpLk2CTkGPwCWp5YTqsGn8cpH6/Nc0/Poz1oVWPAwCtLdS6ZXoGWwZf+kSjs80UXjm2gm6kfPTQ3cxSg0FERbVs',
    'Pu77R5XqhRJnznnrA64Qwk5aTINJPD2t1qKTCeFihihjcn5qqXHFCXIREGWP85NjlRcOx0pkEU31OrXcL9DgWtFjLOe+dXR8+u1R',
    'NzzCl88nVW7L7PaTBpkk1ppI0A5MwOOZlqfsdRwLyZFcDDesirTT9amhUoIUpBUI6L7MFtO5pGOGYGV0Ab3p82xYVcY8MseekM/w',
    'pDvKIpblWwwxytEiJoA2PKaxzrRXoTUi/qhu9mM1eNihJ5ILcJby1A1Y5+d9RI8uVhOZz4Sz3DyaVgZg9lJvs3Vyp5uXZ87d1cp6',
    'zwVBp2moEvpJaGGVF0sCidMy1FDjfNQj8ICw9Da11CddQt9f0uNBbmHm7nzRer5YX44roaFOz49V+p9Kv1QFT4iM5372RYgwgCcC',
    'ETYttfwetLFQJ6G7md3TvQb4AiEDJlcrUydrjQxm/zMiNUd3M8NLuGBRHut161D4urvXnRylNF54A4ttGuEpGT8qNgqi0G0+8U7t',
    'mI0JXxWQ4DaNtr7ev+r2yqi2FSjZhjrbRDTq2SWhMaHtmEtzw990OFEEQpjalgvysJJq9UnytFCbdzVOH3r/pLt/JpHdzYskuG25',
    'qvtUbD2B/YmOJtumqVIeHBsQaqmpb0UiWnjQCQPbLQxs02ytO9iFcLSwBkxDDaYAq8wD50h3E0MNQSduaZCTAFCO1KamZ/Dziv2V',
    'HaCNs+/x9nXdu5xdLpxiU8d3VUMrKDfWIJIoeWp4pl14lFFqYWthnsHd2TMsEK+ku5nldwXT7Rm5l543/eaVEmFHPdoht+7q1JdZ',
    'l/paZDmy0jYPaY2rTx1QxNTD1npeioP+eM6mirRN6nVqqA49SBgmaes3szp8utUIGN42IsixdDcxPdMGzHLQ5s2fqIX6aoziNjNe',
    'x4fphvVWrK8USHSWsrWgz+qX+UidLuiiBOyKbfxTqcH6KAFU3IwQz2T+js10IF0b2+yDrhvZRzRx8WitHaeuwarS2o5qcXzweTd1',
    '+FcaepImcoDul3mO4FfVJRVtlBJ6YbXptrXuMe+gHiURxvR5B93GsiJtw2uSbqZ2uows4KPYGAYU3TTeO2vG3rBU2JMtcep1a3YB',
    'QUngBTNX5wQuNG1XlevipN1KkMrebIx03dofFaEkKk4pz6aQrluHLm2f/bbP/rLiuqGznOcwo8U6HaJVtbp3ka5Gs5E0NVQ7X02c',
    'm0igjo/Av00tdcP0hgJ5W+QRTTutdJdRNeD/zmzO6+lwso7SCVNL1TO9JNG4SFv5pRXJwmWA/oNkxNP0gZpi4YQ35NAaeO76rACo',
    'nXOaKYrw5zSnuSjdkdoy0kylQXArTKeN5kdEyOcmjCrdzQy/aNAoqFxFmtPk2XrUMnldUpplM+dz1v+7pLP+36bd6liHE7Hpu77B',
    'IgiGzi1tk2zTs3bcWIdpc76tm2t7FNFwmX6/F80/yFIiykgrTA3XWn4C/hKHt08NNUsTBJOUw5Y7p/P1GdCQvFkk0t2ysSWNX0WX',
    'Pt/TNBgjxiZiOoiRwjSn9IZNEgBg98wJo7up8YpLIhorZWvOqEbbEbW+FOEBzN70DDTSvTSaSSytEEqbnWyaexJEthVuR5i7KT9u',
    'dc0X+p08SWevupLYk3ItvNzpFP2hJJFqR5NB1pRnWNNsc/q56seXoWuJGDROc6crTImwCBxay+bpu2o4iatQuRg/UvrIz44LjSUR',
    'FGOCI0d3E0MNJEEKMpKsP+mFT4vLv98ebm8OqtbnmL6TImcG6W5mfN5impIPSCn26VPf02a6i7DQFhDgAl6FXEgRWo5bocwRpxIz',
    'iHmMOqpXvlMLk8nsuIBRCRQXIAIL1M3BB8pY5M2/oYg6nuYJlRQadc8q18N1m6ylt52mSYmPE62tjVgu0lRoG/bq6XFMmoq+wm2M',
    'QaFQ+/LpfaQI5T5e0bHoL3f8pC7TyfjJRuNlYkZRNZIiHNxsWf+8VW0zZMBVy0vTVku6JeQTU6l+00xxkRIe4zucI6uMdqmnMTKf',
    'JTCGsVqZz0t9jRvwteO6/a4rVEwRtfAO18HYlt8whyJwECRhCkHY3IxQ7tRleK3gJpJNHoDHDdtnLZIFDyIADp2Sn5ueoU2E3z6p',
    'iL9tdUvhEcgY45q2DNcsoVxxPldo2dY+N131b4RrJXBvI7C61MfURXbkmd/I9dE0NdUwjgRQlYdQb4LG9sRUO4TSR8W1zRFad0HN',
    'rJgWcfZ1azM62q5KVIIe4uvWQzWUHV5rQaMtC6bwprGpP6qFOWgSD49pPrInVEUgLA1Ikp258326aZ73KHWNS8iFmujibma7RiwI',
    '6SB217eGaKVRJpgMvm7YrcAHpeKblJY2H7hCAhz5ZQUpVCtH884elBPDV91H4qgssmm3khZLS6s9yYNNX1aT2UpyMmc5j0UE8rnp',
    'L9rhSVcn5iPdTS3PIAGhQUoA0SzdTa2VoFnp/Ekyjgq6m1rqfo0sa89gOVrjpc73vzdwguADktRHTP7Ua9CAAobo8I4N4bjQpi99',
    '1rYRfZlDmGQLLnZDBAvdCYcsuenrnoEKGMnwYUE0TE0Pu5UMIsJ/BwpZLlOH4+7bk1YDA5a2Tuo5l1opCogm5LK5O6xABaWiZBUR',
    'JYfU/NxWc2YZCBsTn4t0N7XUzQoXlYayObQr4bIq7WICurzlqdt5f1D7Z81oNsnXjUeuuIRvKdGm3bq+nwqnK3LkwmeKIc5tdYG/',
    'SYaaTze6m5qedeqLRPu/hngG3Uxt14X+Il9l65eua+4uS8OwnMK25dOtFjtGBNCAnajzbXspnBO5AYm5CBc95z5d2+sq+LCF+DqE',
    'FefTSNfBm6voU+bq5gH1uLtTpB6gTEpwSMtPn6hl1LoDtBFQbrqbWq7poPAAgY6av6suR/sKURC+bhmqxBeXaj34XtFPP8eqpMz6',
    'nEQipfCb76amqqocnOhMbS5N3d+uemAgShRkwnzP02TVWESdVnCVoc8t79RuEOBeQEM9TA/7LbE201AXlkNBDxooY9Pd1HJdWKaj',
    'gJPQIVcv3W/n5uvackB8FhoS2mHumK9F3kLEjOeSBN1NTXWlt0ZsREWID8FPH3vYHdRJiLYtwbM4Ld3NTbVMm+xivaH763wXO3x6',
    '0nCl4xwE7m0+yucMYGExpG1nYd08LaLqyucT3c0st3qh2Yarsm1oRepnkAeaewur5mQZIBX4nHQ3t9TtyZIISeXNM1+XbUlFHj6q',
    '0pSfWO5XXUG6qJhsHoUvz1/ftCP0IO+n6e55Vkr1aK1zTN2U1OfG2kXBRi/+1EY25G1B9cNSWJ0aqnpqFRmNXPA5N+LutWKdSDG7',
    'urkR6s5hUcjPIkzj2txwJVXHmegIbhLdzU0VjwYqNgCn+zJdYeu2Y2gljGbjMcz3g1VN1Yu8tRch9I2H6iIgWixVhJV0N7NcsawT',
    'jt4a4ZC76TN1Ua846HsQWhvLemp53mor4UyMQAPRAp+ZrxtnlYTmCSKxNJ1HP1Qo4CqYf7EKaG66hS21Lw8cImnSCvxgZqcLWBlN',
    'glJgQUq6m1rqOhQyKClCsdSqmR37L+0edpo8iOJXbpupay1DRz2XroTJc+rAZFsuPZhon+aGgD4gIzLfEjbrUDFhDfFyH/9//scu',
    '9TcC6Hh4ETy5LGrJjHt97DsI/GLO0/LKqU1SG+4ODUUca7Gnq0ZIh9kku1DPqtepRSlejhglkXyy3/4TqqCUxsO5r3JpYw9r1Eth',
    'trgu1LOiEM9Lz0Sx6Wl6ZL/VvRt+Dfx6ag+br3vnDenf/vY//v2P//5X7rV05Fn7UJMwZFonBS1/lVKkkztfslB9kcbPg0w0/NtQ',
    '2VW8YEHFq5u97tsiurohQHw18doyLD8/7L/ea9WVKuB0kF2bbTki1qU6HETRyDXUdkKbPFMV6hJ32aTmp4G2vUjlzVh7sI1V3yZ/',
    '3RunCTuRgfyxLmoYvny5v1FcMIi810Xv/IJZUrJgAAe4zpk62a8umCime5bcDNVdPRHBYynesPq4GEHSnHpmMKHfoeXGRSMl4Qpa',
    'SUDegO4sGwUaLEe1+mwPwVKnjGH8bJI8iWP+05ciIUx2yC6Z3anTJXtHy9U3rtsExwiXi0avp1FAv9h4nVEVyN40uvfldy2CD24v',
    'vNvUgmWlQPwpQV9DCDrO+kjnCo45JOjicZLdNes7KenGwKILcrUHXRdci4g2I5lZrG1gd/9Tn3UtSVt2GQ9z5i2yBdhJx4ZKIlmk',
    'KFytSfSguOMnIKhHMjlaM+Lh/uOtlv4I2N2m47BIIwQK6STbTWxjj03/otFaFUHkeXB0j/Vrma1EKoMg3Dqmhk/W8D19XZUJwZ2L',
    'Jy/qkolCKQz3kB0ncOBjzdbHfb6PynUXJQMv+kXVtDq+WyV2HSmcNKo/RWr3YP2gk7xDGf4cUSkipTJp+2pIklw0+qghCaiFJGm6',
    '7K0luBTaqcklWBuxcTW4N3MRHr4qzWuE7J2LuSWZW4QSgijXNaGEQd3jr2gPc9YL6rof5oEDUCOy9sglk+87FXzUxi82/BvgbFM3',
    'rZSUfwZWJubZrrxgDSrhKcg5jYTpHOeFD9bQfdeq/01aeCG0DtFcFz+X4zawSA3xDurk1LwJCm1WSZmxRD6WMvhRl0yiFuYNS5Qo',
    'mnmXTLReRspYeWlp+XzRRPfG6wjWXZBA2PIdbnZP438v0auDs6O6KAD/nmaWKjxDo+Aj49laggoPkkimiryAUiLJkga08LtspGGF',
    'SG7WkmejcerXlyg2pyXeW2b9oeHdW0a6UZ9AV4/Ey9rMIVRV5Qg0p+SpgzkISmSe8iMk2xi5RXrr1hicjiVq4orwvTjWBh2HmbE5',
    '3Hz6qUsS8dilN01G7nb3+HPdJvGDXGc2r0sXb67Ik3fDS7ZZR9mNrpo5kQ+OfGTE0KyRW+A5Y954xms2uF45O+sL3d+9LuffmAiB',
    'PDwqijOp355294rsV/CUCNEKurOM9oppU44NBCKgCuaTTidToq/KGnIjNmYPLBtbuAYOFaoAMQCNKWmBROSs0VhrvwTQHahCOvnA',
    'D9+0kgq0LyMoFmNvsdbTqpIGQjAfFiFYg/d0c2oKXoJgFVhIvlnO7s1eSacEoRADdVXMXW8FmypciOxoAkh3htGiX5OuW6U5nqjO',
    'Czka69C8Oew/ftw/3I8IVzeZbWdNZi9ang7B8S1pg4ye3ZzxSGtPfllmkVQEY+RuTq1YnsrNCXNP0Wmm43aEabT7jxnYbCs1Hwgt',
    'yaEPZHe7tXYXWZ1IJdUmlNR4RVJ15m9S2K96nSlhGen9ylUaS8MKpm9Om0TwCFO743zS8KeMvfLj6gCtAHoB4Bh7tWxUn6LOjmQC',
    'KpfuDJvPSkRLRqFK5QGs90tGX+6XJ6WCoKlKQ6Rg/SKt8QPPI4Cpklw0bV7Ulod5Wpb+YxctFMAuONFjqCKeY/4g1bawNUwglOfp',
    'zrB52+6UG6mjMhWNPUX1OfXUv13acWe4rZZ781FrUgPcdlL0vPTPV0JFUvjKs9zDuoFqKdCoDai7Ut9ay+zl5AakAmSWL6z8PGyN',
    'gfu0e9QwbgFWId0brP1O4RjHgnN8JHU4rrFaYcVKQQnUHd8hqx1Dsmx+LgmiUgUuXslX87lYD1I5jiZk1A5VmG5MhE/7T/ufChKC',
    'shtsx7EeLasT0jHQ2UwU6j6WxpjfhYQtg2l2EZE5mRGf9g8rRpk0852dEQt8MxKmlru0doDXSzGH7nD/WfWvObYLi3niFarm6r5K',
    '86k6+/dKY8qTm/ZBrqaFkpcau6dntX0gsEoLwbJR7Xg7pCEDxOg6VG8uGn1TiBIhGgXsp8amePvwsgSx3UHMVHg7PVl55AXnmjOh',
    'owMdXMTxDIFoQtZvOkFcqTdFg04RD3WqpVs2L2rVVXh0fLWH+1nDozJo6KBZ0p1hdFiwrJz3pPQvgp2Ivr6XjFbIW9J/beyoikpR',
    'qFZSbRiqKjLm0NhEJsH5AtOlYk4fgdXwg4hl5Rk0Yb3gt4UbP0I2PsSh/lxLtEZCtdVIzBij3SCNEKFQCciYR2eI3hEgNGkxiF2v',
    'eCuE+bySV3EiP+MmJ9Lnz5pFDR+/zUJmjRdODfkDD+1MH6zDdYUU7sRj/iBX+zkr9GJHfqsBYNctR2sROWvXGdnVxnFOrsU0UVp+',
    'WOHDw+gCoDZsHvYflxRcIcorZau4IDfCCW9ZffupuyBi6NIJRX/JZKW9lpp0E4CM1nAGu2Wm8NUjqAR9n/1ab82cbzoDgKKySCJ6',
    'y/m5uyWsgHoQ8BBVSgmWv7mCcI+1FFGCKYU9tHE+WXaP+jgCCR6eN90ZNm8x32sZw0s2r0vvNcfwrTF/sLeOKMF6uW87pTc+9jwS',
    'd0ezpWDlPDWoPCcn+SqOfb2Z/L1Tym8BicXOhb+SjNl69+N28WwjoWUofemlJGDlPL/cnNCflCuXzoqFq1j2Zrzg3amkTE4QPZLL',
    'V9Vb9ULVSWeEzKlxKtfHqijol6w+rxQApM0S6i/WIfPlXunoe0iFeJnm0P6+aKRagceMwj1fzSn05fFFRb7Rd/GF+mRjVZB/yj5i',
    '7ELnilIBz/yi1asqlnuWGcpLB4tLFt+U8FfOnr1Bvk5MTumCUjg1H0esy3lIq95w1uDIyY6CYzlZXo3iEeTKPQL4YaS+FzKBj41F',
    'oXQNgzSlkKv5m3QbpOHkSx83jvbMH6WaH43lF6WwHePkGFO6iU0YMgqXfsng4btKLwhmP8IlDslYrEplsY557fnFsmNB6p4sP21p',
    '254oiIeOZGydN5VgPkodfJUnj0viFlrDtn9RPEtGSpNRn7j596rzg6gUSwOgbmWAFJNk7CKEavlATSLjJC5aOCSdHXTKaaXKGfZm',
    '7jsX5CVTA4/TY+GNs92y3eu+0bEugqje9CF/edXK32BXBzebc191Zb9U9Fjk68zk9BgavcYLr8fCvaKilWr5quqD1QFOIhDXaM4g',
    'xaIJtPRA1gD9tvVqbA3nBJoAPgJkl+nOMLtT8eLwTMgZTAAktmqhSlaEm3IUq+wVEmyW0ZNKBnn0UOKrPeh7tRMn2unHK3KtAfzs',
    'CyZKuZMAR2gpTfqSYwUnK8upcIMiPJXxiaqV+T7T+ZT+PA4dNy1Y08MnNVGjpMNimxyTZ6qgXZrg+ZmFZib5evw0YP9FqwaiJETr',
    'CAwiexglcfIoWqU0rR5K1aDAGyRfJ+/3utQTm4igITAIIRm7woOCDvgC3STQFFyxXHytT8rzmUcOpchsVS4XdVIP/BL7JLQUsrXs',
    'Hr496s2kOeEpu8lmsuZx5S5qyhBI75YXuFC4PGXnvGjPNUgAGEZr/laT83KEydDMccU0e1yAF4WU0YZvE1lrPFglO9I93Sm0GVgW',
    'cWFZGDZaK7VEKHHFmcl3rb7QoNoGjPCINI1P+3h7p5vmAfnke5o96PbxVreVele+gIy0FCK/VUtBqLSWkeqfOGIJYa7NFvoiFEsB',
    'BKRX+GpbPKgIVvqxudZmzzgFlLSZsupluG6Ud0rXwXJRNXsvoM1dcrwlhGiVo881aH2GLyO1AvPof9x/v12zTz4sLBTT5HDKkjtq',
    '+UjRK7Wa8RNI5OO3Ee3tlpRGikgS89V+lu6TKCQVXuQ0LobJIowbx5lfWOCGr/ZTlCbucP5E6E+QgMZjnnb7w/2LFlCTii/HlCFY',
    'pXxFeazDB2TJnkKklErxRy6m2f1hr8n/roO16kDOtFAubKfOTKBwpEphGq0OzXyk2EZQn619fGFkEmaclTF8Z1ffNauItOJj8hlW',
    '4QOV4oyj7OnEEfTAQaNfM9Auxujt79TGn9DUDkRcE9Owf3zSMpzxWM+vIh9pWamAFEU36bmQLZ9m/3Ryaiqp/zJwNTrPQCRvOVwL',
    'G5VrPwwBqKQ8TFnCaj7qTq0MwucFqhIzp8SZNgr+nKRbqASLNRfLSFW9+YCIKHI1E8W1f77TyKoCzmlG3yvrMc8aJXzMgKDRvAWZ',
    'Vq1fKfch8Dx0q0rJiv61OrTk5mnv6n2yqyj2LiVMoEiSeB+qZtVba0nT9uDlWAKBzATIPu9+3mmiG1xWNEMKVkL2mQ6M04fqaFbJ',
    'YPrxvslCQGtucayANZaAHrYWMu2MVdyvMyWfElW0yS0iLUjLUPGJMwF9eHl40iaglJKVkFzLVI8jpiMNF6dJbaVRTeE5gpEi+5E3',
    'jb5pf8ULl9KXybH2vH9QR04AozuEipy7BQh/3j9/3L3OxP8vGh1edw+nr+xFBHv4fAX9cqJl90PP+ArmGo5RE/tKBO5nDY8Xfw9o',
    'K9LMsu1OQU1tEM303N2vWQ7FsFGuS0SN0TfQ65MF1n5+VT2+nRSc3azgTMzyG91zoaLq6oAyGhFhsg2P496ux0k1xqKRkNZVvTYB',
    'mc+/qTOeG1uzP4YUk/GpFq1yQnjDD6FUOCMxrDzRr0tejg416vEJl3GsYuMoUDx5qhvnAJBy5KRKN42+646NUFwowOM7y9s57H5b',
    'iNiB6sBobxCZlOCSFQVc4tRHQX0kq65yuP24U/BKOnORWJlt7lquPeYiwpFgwUYLq3a4Hb/quyL5RiSD+Qg2kdEHJbfYM86dNFnx',
    'iyA8A0z5ER7HjrnzaUWBOqJVMKWpU1k4io1csnpYyJuFpIrI4+NmnDYu57BXasUpwYkF0NvELxyUJmuBdHOIMmjW/D4oSnRpQIrw',
    '1Rw3pXBAiS/wYGIUHQhrlb/svuxU+E00S4EHoBeVteUpDf0gTcmDbkp+0WSco0+6EZSI5oABYizAF6UP5aCS6qQdk7WhvNzqZSTS',
    '0Hy1300J+xNyDkmchiZVls39nRKs9w1Ud2n1Yo63kpNIp+M2RmYo5pqMRaSVJFoRZmwt0yzyoiFBnXcd+q9lN8l36D4DhcRoG3h8',
    '/HIhWM780mOASNARFSmoG5TQrV/09PMNdMqjjhGt/NKyqUauKgEfQM1RPEUE1h6+akkwfD5UjDzoCMmbD1NhQBQ2sqcOn4x4t36W',
    '7kXQyzF176X/nDWCSkOjJyHlJQaaUm7UMPpVdy2E/B4EWIY3YS3bl++Lx4zGHrH6OZnqTKcjIv0coQ0+Nppimd2poBWBSmscwIfS',
    'TKP94RddJEhSJJh4OFoKpKLHyXDcGPZWzI+7iIBk2oyPlT1yOnK3DsBFASTm605Mqg9lhK1jk6D5Z+K1X77pSm8QFpKHHIKLlq/3',
    'opUSOb5rHT3pzV3ix+7wqLReG/wvvtrD91NHyKiexTg5oBdyaxnLPHbCj9NYRNZJumyjG0OkJEl/hoaVaO38r7s7xRfsEiywZJXv',
    'Fo32dXf/VXWS8BJUz+bPSivleFw4KcvUbL7dfmHqkLjoh0xyB0wZMSHUr7s1LpW2oQalYqsisfS34AbKPAoZZ2Y08YWv90v9sKUq',
    'XjiHGCNyNdbeIuDC50VCexp+y1KtjJHSbqGWH/yklKRga1FNXtXOOk4XNK8ElSiYb3fWC2MsH8gFSaeIZJktYYwfhwaJF49gwVHd',
    'dqxZa6Wv22d4oa4hiWEOxeGbCn468nQe7Zpis05p3TjjWCQHR8x6tVXDjCAdQSIElr11WCzgj4y+pIVkigmoZMGbFmmdMs5+Akwk',
    '2lc5WrJsFkJUuBZVg+i4PGPTgr8pwlbm/GSinIU/Sn5cMnlS+3AiV3q8W6SX8wQrtqbQWn6HMFtOIESsAu+SlSM566cBEkeUyoT5',
    'sMV5KIVjzZIEHWztKVrgJ15HoDOTJHCsYHPVf2McS3wc0eel4Cd1y1H5rqqCSXQrEsgzJr7w+0pqvQCr5Yr0KOyW0eH1204FqJAW',
    'gzyesSV/f/2yVyJAUuqMs3LY0kmECKq8uktkwQ8C2F+2+bF7UHsXkj1wa1KyMhw/dj+ftXAUnCAPyW8rC631l0IQcVyH0mO16AVn',
    'LU6OEvOTYfuhQmeXRTm9RXRTM5bsIvAUG9EFKEInFcvC8g7dlHf48XCqjGbyhxmKSMSjQGlp6yep+jWg+MhulGbl8ZYOKp5oqvHq',
    'pF5Zm7XOF+2pcSRLrp9q0IHAvcYw/NSVHGzdCR1s6M6w0VqRoSRU74U8YeFtlwYtFFVgjwwZimVWimeRxIpM8SVvNRKvmnQ4QrN4',
    'Oj9ff9ddYUVIf+barRS0vHjfRxZotr7qb6pGzpAR7tEt+Q1jRfy+00LKqNv6Wdl20eiiPBzowCWxX5fNaHuR52qFVFEoBqawbLhr',
    'oVOmNlt2usEkEmkNWW5vWehmNhRcFYggICWSojcNlVM4wkp0FGwzysm69w1C51TmFjqoypIgnJELfv/6rL1o8JQ3LJToqvDpoELq',
    'zJTs73uVe8pFGNSAiyRrBf2uKsI9oxNnnxYRfj/8VNUl7PNBQBzm9rsh0BaowU1EdC8C9pbX/5c/S/DjL7U/3L/95c/+t/KvUGqj',
    'v9qKVshtopA7yaJdkHojoRw+7X3O7ESb4kQXRN4anXgg9hIGIhBE6PJefNR3S5k2nTEjUidEywiZCwEHjV3oUrOiECAh/SEUAv/n',
    'q9pI9LbM/sAirdbTdae0JlV/ib48zi3njCP+jaxbKHWse6o8jV/R41janXqWGfmIM1G3EOmoogWXCYA+/kolFvlbRMGxR9E4T3lA',
    'x6FaAxotjH3hGh0031ooYTeKiCQEc1EUqbNh9EbbTfBDAVmQ0GOYWJ5pux0xqiiwXaK2KNuVulukx40dL6ENdJ4ZKnG3PIaQtvMy',
    'gvwxUIF6tqTZCyttNyqPFNFQuIyQUXZraTeRogvHZrNvE90X2z4RfYnLJLVWlMLfei5imJZAI7DjUjvLp+QcLJOVLlxOCBsipW+I',
    '7pGsV1yE4cqYbWNhRVJyoksob3OpJyMtDJfkx3BG0Jnjv1aGS0Lovoyhe9PDKpA8AUEPCqVI+vBdcnqLTzqa3X7fa5g/ZLmA4LFm',
    '1iINlwiFSjzR6Om/KSfzORq8CficUEpiaubYrUXeSE+J868JEPJ+QdjwZPm0qG3VxG3HWJjDXYCQv+2sNX4Q90onRSpghuzBWEm9',
    'uQ42E3p50p1ltki9dcLxjA3yurIwBWXzvWmmhNtYcx9HWfPTqbEotxGe0KO9FCOHJh/sTLnt1LUB2LAczcX1oBuGAo6Xlg4lF03W',
    'cm9S6HPItbtuDsZK7y02QCCxjUd7ajxrPIC000Hi6e3xdLJRkm8S6jkgP1yo2bQ6LDmXcbAQxpu6SY+zyjXzRx2UpEzixEmidDHB',
    'xL35fgq4XRIInaGjRXxz5vstom8J+XUOQ0C1sKfg4VktZeFMuopCq7c3Gi0+XVCZzuD39mgbvaqCc/LIyxbkHby3x+NVcwbCKY80',
    'NnfzZ337+Hq/P0PucvoFbrK5/hf1t0ZFm04ZETphMyWHzBdcyb8lpHgK0LvV9CNOYm6cA+ZTi6/2yloJs3Ww3hJOSWcexWtpNul+',
    'IujyGGyrtTQb5dElB5UrVDhKsW2/no7WsXaRfqeKGS2ZnG0zvf6RuomXqzAnk8MnTVyF8Bl7VONwsX/bmdIa1G+wT9XUbDNFCeCo',
    'TmRZxvKy5vwinEY+CbKTrgKLW6I1DbUMGrM1hbQ5GwqlgjbO7pq5mSw1xcjEWTcnoYbMBXSN4evkSYsKGotVS18mOpWz6W6vVdBY',
    'qEmah0+f9PCgRo/lISAXWbo9jZQEWgxetOKRBPPV/E6LBlogzCvt0FQ2IxRnMyeSFqan6kVhDd9MrbyJ3G3u1StFM1LHOu3V3AfY',
    'NFuYBeQtICSPUDXz3fxpT0uxIFUXGd5TScsrR/sNz3o7duntOP1cC7O7EYyIQZsOYndmYLOoho152qMkMxztFb44c+RPtQXCssXC',
    '2niN6PGl2QtYkadTE1+m1elcX1TDxgHuIjSaR/TDSVJzUSnVsEwZOl6/ngjrhDEt0bQ7JevkhJOuocHycj/ePhyWacsA2RCkB1iy',
    '9uePn5eAuTc4nXy1x0HLhtEJj34l0D+25t1KNawl6bnpIHSXzKP748M4PlTpH1NJrpM3XOTGqIk2n1EB8OZcszl+i3xYpCYo2Gih',
    'stiCGTte0AL7sPTRNY0UBRt6fyQezRf7Ay/6YUwFQp8iRjaM1zW/sJbXFfh+mnkWi4KY56QJzaMSpX+BOQpKRIzJsrwz83ZEN6bV',
    'IhsZCEw/VlRwaDpgbkdKDowKElwSTJ4VcF2r1lRa6YGVjKQHt2dg1X/zYYskGCMhuRbNQj4kYmP9Lq0J5gqAEKWBkGWmO9aqYGML',
    'A5AwtdlUPxcFIzAJt94YB3/IJdlmirskPEPhvwfn7FdUwmAeLI1jeyQz1v+03yucVenSR7Gn6c/SqtBS3Yh1OhK/ffqpmx9WIIZj',
    'ndo86mwMHhOO7TqtFaUEwmiOO7TcBA4lBHNSrDXCPCrGtQvY3fxUWiXMNydpATfbXVYqYUdpPkCgWjA9GKUSlkgyNxIix5MOfPCU',
    'XTZ/l9IJy8mDJ5CL9EDLptXLipeGyBZoW/N3HZaf1bJQYzKjoGIx49O17BfjHDInEzPk1s2jW8t+VRnGWnKZveGi+0WdGBj+GUol',
    'uqfrZjpB6341Egoh/VMWY/YpmUZK+KuSRG+n79XIcRy+XS7WKXIm/RWg5cL+N2/X1XvT9FbLI+Gckyg6mwGxkv/ypYhOL5A9ZmpV',
    'K4DleNydeG4Ec3Na9wrOTTrhTrfPcwkwMB35OjN6WADIaWy5hTsbkkytNx3OtaBXrnAv+Dp5ktbzclKqOybqLJuVoFdEh/vhRQdQ',
    '6ZJpdtDcxSYSAcjXmemzz6umxUGk3nHSZXMoFIu8C4t8ehq8UQGLaC0VwYmO1nxdyYBRAQDCVB7U2WAWkdaSXgGC1IwdxJ1lplS9',
    'EjhF2bHkRm/Z2p0WVS8qwiKOG7sgo3yjmSBd6XpBoATgnhEBJtNmKTSR9iOlLBEdRGuPUbpejJQDmLj32fz7srv9pAhnnfdpuU6s',
    'blQnWBGh66gLJ3P2LVJgiXjb4JN3jgB9SN60UlpgqUV2cD3r/ztv+o9aC8x7gcCLUEfO1pm6UgNzXTrx9j7bXkao9Lx/q5mQpktk',
    'LQdWRUyttjxzf75od65lTnoRc4fxFi6ZVlpFjOg44/MGgO3DBVz/m57hnlI2UDrpYZZEWOmISb+9CO3Wbp7aX04RRa9AB6XKJZFo',
    '1//WUmIBHnsoUP5zZqJIaYnFTjAAnumBWl2MI3lsFNbEXYmJxYR9vaJjXjMdrUVPzKM/D3fW5ch7/DTrt2lFMZJKkSqKpzz2CBuT',
    'aaZmU8WxzY/KMVobu9IIy8ODETEfQpUScSGbVkpntkfhLHNmwNw1lUTYOKRwaIskXTQ9n3utcuWlgXNHwxlz9J51vBN1gHBBCuht',
    'x3mKZ31CXOtnC3gRCvOkHzRGPKNfZKeso/WV3iiFsUMMCFSuAMuaBalF9osOAaZuDH+T69jFXP1axotkuCu0CivLI7VquqsrHS+S',
    'K+LC95G0W00rLeRFcmYf5GqPpNLjojcCdZSvE5tFjovacwKVVNF3xnQTlLgWJb1ZLSzC36Q7w0rpaxFdV7rQlUDrMdupEoUrjDg/',
    'IrqvjW2xmzZnGlsAtcxCLK2wlXIQKRSe8NS/wLJaudHSlFVYyyPQzaaZltoaJ7ZAdJFQiHFit2htdUqMEuC2Uu4j1WqOoBLbIl8L',
    'hBi+TsbjXqk+Ng9AeRN5b/MTr9S2ABaMafqYl4VNRTt7pL4A6Jtl/hwFqe/HJu3o3FvNdO9aa4uiS2jqpNniOBPbQrfxCBs/+Uq6',
    'hx8Kwr575NvMyE+rbUVKJ7BXQY47Hw7dNlOuQhB9QLBPizdTMufaWYjGhifNEnn2VFoLaI1vhMAMZ6s1jI+3D7snPfouCo59w2wl',
    'hwVCbUDYGMxk4koPK1QnhFfgf7IJoXhcRfg8m2KC4mTzptG9IhC6UgQnXWabtJbS8hHZfLS/cc08sBY1rXrdCnoTZeo9QgU20wfX',
    'clpJFABdD2hcYg/gmaBWQPYxBN57fTVhfUoea/iCDdiLFuDbBdPRWOtjEb4zoOswV7C9mV1VYkgJ0tOhwqlp5sG16F1RLCgKYQy8',
    'GjPDetCZ4JUv0h4RWJkLUtxHu0XwKqdxqqIISHqC1H2gmmijtXJVCnx+14wuoHZh7+mzSto5lq8mLNQV7iyjtUpkBlIdzuGkXqkV',
    'r7zsiw1UScpkWlaaKZHZb+IIhVJvptfwpJSlikcJdkyR2RLbK3Z9KRCK5OvE5GFd2UMluqI6Zc3ctVJWFZpEndYQtU5WQjpLcm4X',
    'eH5Hm0Uoi/DTUCCu1OCcjmYzK7MoZVWaApSmC+QDRSqs2kZ3SsGqejV2PZo+rtbKOmI7WenE52I/aYkUChJokYTauWup+aCVWJao',
    '2NQ8iy+0VlZHBBPRQDUHEz+xEsuq3qFHMG+ELVfbSgtflRqQl4F6nFl+3es0rJc07CzRpKWyhJNCMPqKHmpmTXkllRUaepvCa/fJ',
    'BGhpraxIoBD0Fw5Yt910BbVaVpclVZtDLwszRXWml1WG/5QJfuaINhBJ/8W2XAlmeW6KTuUExhvE7mxDrZglJeLkxMmzR3ORzCL6',
    'OlNiIxHzWP7VttKaWcMfkXaQbTaDz5SsEoHqiBNQAvcmN7PAayWr6Bta+XBmrDsTKvOsHKiI3EJqqDU1exQPSp0QLgolgQPUB8yg',
    'WqtS+YiKSsF+WMzEzrkwlShWEuMAWhl1Yrh0Gy/svTbUwts4kc3jbqVN5UR6mK/2R1u0qTJVLRPENWjLztlE9Py6KEs0zN8A/dPh',
    '61kjvxKnShHiVNEzLrI405NfyVMdc60RjLVL8gBHs7VmFHVkgdM7xaUsolGeYJcyfhKkmJvwuWpU5kiy+izUPfsd1UyE9HmE+Io3',
    'feVFO4qT4QApu4Roypy+Wj1qbI4NYhG1gqxhFjG0fJTzXnLjvOOMH2k+bBGQoqQwd0lq0EDIzQxsDt+/K/8O6kQ+u5n/tNKDKh1f',
    'OBfU04IZDZ0JQtUAFpKH6OoIdZpp+LR0CnaCpXSZO/9E+zw7U4WKcJQDJFGHo2MtmJXIU3Qy/A1xUTZrwFroKaDRFDcEY5+gOfMt',
    'tdbTiCxFoSdvpNjWak+9etYsdTWw0Gkxq5la7skf4S1ZVM1MYMci+ETEf+k33DnUTt1MWWjRp0p6hThpxy6cLjI3j2Yn0Sci2bBg',
    'QxquJc1mbzqzWvTJVQnqZxXkRfHJF8qjMHnIQ84/2Q7mSvFJNG1chIpm9ebbLYpPnAlNAHtDSDmYAYSSfBLFOnLsWxKBdfMbK82n',
    'EJskN6VTr2mkNJ9SQjM7+MLmFFyrN6VUJf8lsC57Nin9piRpwHiEq2VzDNcCTmC2B2kRmZ39lqrZswc1r+ciSGdzNBYVp0TyhQg/',
    'uBIwlrL5vRYVp0YtYAhW3npg6uEko/Ki+39VBH0O6PJoHn4vSvAgsxhFDry+qgkv0HpMpXKX2QriUanmwbdw0cgFih3dGxhFPPlY',
    'iyoToVkhTA7h1xTMRy2yTFQk8yxkS00Ihi/bzF3+XJZJAjdgx+zXWwszYb8Q/7JOXnC/gJhyFbZ7HyfEcMiymfh6XWVEg8jOI7dk',
    '2tyr9iS0HkXPCHeWkdZZytLhFm0Lq+ktK50lKkAxHzIjSVFscK8WWmoJ+doYoHTp7HE/k1riFkFMjICMczXt7nW9G+CCiFz2ZDjW',
    'Ck3VUwYmUpI9Up/PmZ3WmkV3nBHRgk5lsjdedaelBJwQFAdKMLNya80l1mdadJqcabSgfBt6iIBaksxzf9FcigTNgngCo3WpK71l',
    '9ON1LcrzYRHnMUwWnSbiN7CSfOZ2ZcMlscbgpNMUCXkDXcNCW9qllhtHm6f718PtrYbPCgxxWrVa9J0SuYI8Do1iId8ImW6dWGt9',
    'J8/Yu0hzifGmYeaVnys8gQ6ATd7MfX1TuzshzEn1A20kbEiSlngKRMMQMQrmvvZq4ndWKk+FwRkMS+rMIfbFXMwrnacObeAkJUpv',
    'bjcrpSepvDrkppxZnTtXevISSUEOzi4FKrUnLxlYTx0rZ4H5IvcUiS3Hor08g0lk2bDRck+QYmexeYh3mOfCmeCTqMkmP+MgaL0n',
    'VzEKHVgmG8Ko1ZtSBX0oeH5OvqDxc7Q66TclD9neDz5fUzLVs4OSTbvPi1bbiCm4cXzhrcamr/5UvMYoOfk4z8lrMabOWFgCLTPd',
    'YawWa/4tckzUh5tkIYgXeoUby+bpN53RENHDaY1BizEFL6TQ0JGgMBE/ixxToKAH2xO1o+rDp7GGbiWt5DKaf7lcZwAyLaxEohii',
    'zDybeUpXic54QYyita1po6SVYuNiUwBhppsbxKKsVDops7EiVaMzO2SCtmbTToNbwIz3kFMPpslaIYl2WAgy0o1ltNJIwtDxdTIM',
    'SiSJZIHgbQao25lZRSV75IUY5tA8bsTtlqd0pnsExyxD0sHZKTGtfJQqwA98tX/UpooR0GfNswtkrscLqkPktXJaeXji7I3a0d0F',
    '2aFMo4XJSdpxnhK3xrc86Q6RWpDjvouZosIxD2oeR6j10heUhzxRWyshbAshAq4yM4Tb1F7J/7hOnbUJDpfGDBxrasz9S/q9sH+j',
    'PTTcEKqY0sE9Ik6Kcksh+aCJuXp4yQR8pl8fKI1H+3shWDJZ//vf/s+//ucf//Eff/uPf7JwEY1W7LKlZaaX0G+uVGislwxWykPZ',
    'ReSMUDCTMuNbkze6Q17YUZS8BwdpYqm0gwhZA/yt64DGww+6bKi0g3xHppDkU6iOwnjNiamSDiJUO/cxDfxfL1oPl+1W0kER7QsC',
    '6GZ0ZxsuwkGs2ywECF4vUXqgvjVMaucKsnOF08719t8r1SAqKJ1gKOSbO2c8ZNEM4mAVySAe/eEZecPmxFBp4zkCoCBKcCRMpGV0',
    '9/DpTaKWr/YPulNYaxbt44v97xUsaWwMnIEXkJu3fv5awYd1P7GfhjYbakU8apXdJWkinFqOlo1mAzakWaAhQ3emkeotAGRh9SFN',
    'Xu3rAhTIlPX9QBJ1Hkq6xZiju4ePqiZWnASPbjbYDw+aiYqWFEAXRW8+Zq3Z4+DbY5ewFt5aRScFwfotQNgLJms5HJzdBUIkOVsT',
    '9Fk3CiqEtZfCcZUu7hdstMRCAFk9sYpwCvB9LtkoVe5IZU5u8szec6vWLqLlaSTt6AuABdVbv0ip03DVHCWciE7p3hrv1zede/hq',
    'j/aiMENBGNj3KXWuBVRzLmiFGRKslr4Ks6n9U4vaQ1qiQ/9q3F22OdOKkWplSc1+zLlQDPe04qxSd6hGWceSkonhLjcAzbmAMizA',
    'bxettEpME5WY6RsePilCU5PZAJyX/RitERMhoO/RdaVak/VG7QvDVekiJVzQVcGwUVIvVOxm1brKq08SmxdtlpTXWG4yUxk12ESW',
    '4oLVottCr8fxg7SzoDvLSJW8E8Aaw9Pgn5RbsozUg4L0TK18gFuPWWmMZ6qAUM0vcmmne2sclB5KSFAFVrDmCwZPSz6ue3Rerp3z',
    'wq0aS+9mqQ+6BFTYeAaPWjGH+uVGdwEU1TRIPAZrA1pwHZVw8RlUbG7p5aUj2iUjFfOz/syJ65ia/aQfSzNXcqwipQgi6yU6a0Eo',
    'TRNGqnLqg2uyR8mVS0YL5BTp8OgjJE28YbISJ+ke0qzM/uo+WiY/dbt4tJJOwN4Ha+4odRL619LNHsl6Y/YoiRHGR0FKDAXmZDkL',
    'H/cv2gZyyGjSGFOybBTIrVbkH52DDkUxTqJtTZILNjoML9Jqt0z+/W+LQD/lOXg3xFTowZhsSrqDzlG0moHqTvbBmNYr5Y6IruUl',
    'MnGQ7iyjn8o9LwX9OlOZuKbn+hsVxyTk71K13m4R4PD1muQeOSQf5x3J2jXT6EVz0YDbdguv+5LJmSIGZ0QDGkZaw62Kf9IRO0+f',
    'oeUwXJW3ahOLtRRGgZBXDA39LC3nTylh0HmDyBUEGTsKONPBKKKDMZmhi6AFZysqnyPkiWTigibL6Bfd77ahdWCU2W3YqGRULFEa',
    'gPqJQ7bWpCAB38RvVx1KutU6gbQmRWygdfDVftSpyNeua+CK9nBoqWYfWzImziJI4U6du2Lxk9NUqVGUsR0E/jXeQROzV2MinGlR',
    'UEUWtWn2mqM1FbQOhRfxLt/qxNNeiVDAJW28/9KdYaI0KHwEmtvHNBnpczEJAFkcWjuYNouWRIAISqGZSpGUdcZpKQnaOFlNIxZ2',
    'lunOsFrpQhCZD/nZKJ3VTDOtC+El7e6AMbVSFp8VEgBY5wTZlJSNmbCSaqCthHEbiNNSjsZivXtWFUTGXQ2nBfRwK4t1p+qUwYuQ',
    '/+RUUFk9rgkhcYo7w2IRTWC4McsRQEOiO2f8/pVqAqWQGAiGJIe0oLlgtIgmOCAUiT7OW2JJ2RiAL+rtkkfOxjkE0SE0y+hRdaUu',
    'aEMqNbwkvUcuWL1VMmAGQFSKMResVlIGLNtIMwFtxM181BctUpg9QF21iCiBNRYKjos8fkLAHpK19yjOfyC9IwegcaoMnhZl8rdm',
    'C3ef9Y8Rqrow2U0Ubz+RwCDBCTNtjIT/N0yeNHLsWI2bubFq6xXtTkiARSsGvN+//lSkLC8pv9nRoNjwFB9wtjg6rul2MwBa6PAk',
    'BwwgMp5SqzVJ35DhKU0KJVfpJC8lyQume82xBKbAq04vFywU5zFUsPxCnZ1Bmjnv0cAWrczBdq6GL//19vB0u1RZK5Z5QB+/Hqy8',
    'wIqcHgXMGnucOCULM72SikBGLwIWgY/WYzQtHZmoOEtErejlIoiAReqbdZisyeVRWgZHj57BsVlWmls+nFkJnHAYx2JafVUFNrSR',
    'ayTeThkYY00s5G0Hl4eJzpxaclY0rNnbNUH2Jxeon4mIwgWjFXu7kCzHB7naI74ib7tSwXsFEqVYkYPmbnsR4Boew+Q5mrhNoXdl',
    'zFVEJcGbNnqSelE89LOIY81QzugaBsalMWqPKjNESc8PuNhP2GtNK2CePSRYvVVteNS96B08TAe6izM9TMUUplwQ+KMlTLaQNUmY',
    'hK0zY334OrFafk6TRlFxsmE/fld5vp6r6CTUyW64MIrpxAF0xEOU3KVkDJpiBvsILaAPheB0dNR5K7LX9NmShdaaZ0lfzZ310vvZ',
    'K1zLWwtl4DIcA77aBgs3lbgsQCPwnCne2msWYiofi+hw2GKYPWVBlHuCADE0ZVbT0ozUJGmg5PNksDRPNAdQDHKoEx9CkUS5niUN',
    '5wGKrM0y+nSradDspMTIqJSarYL5ilnqnex/hRE33owyNbOUse0postIb8aZu6aWuhylQ8bs46x4pclhS08KOHTBRJFKiRYaIZrL',
    'Cy036xQ4I4cmuAQfEhH/oU1gLZ0VOXTM0wawgOdSb5NORZfMNDU0FICBgsgWGzYLL5SFZOBUimttfKcVwZNipo7SQgQ+zMrYaH4n',
    'k4lEuhAcWyuRQkzNZwUylGaPuc5+lGZ3BpHi8KCGSv+jC0ZnNE1XReZZ0N3FNjvlbTJJ6RCm2zNCPjtramiGpq9VGrXjPM3NeNSv',
    'mrYemSic0MGnRCvU+PXknbvAGxBxFyhrUaxxWDEtA5EQaPeqs234jGUZxEEIUwfhoGp1XhS7Spz9+xW90ndkSp1Hd3Fjh9CUR4qE',
    'pfNcgqK5C8ZQL5RH2hw5EE6uYqu00j0rwmMSeb7EHkwzyzqH5wctRdClojHxLTRD0sm56nKf7HhnTEdXRGWmzNKRiuXoiX6P0wL9',
    'HJKVYD3jOI6Yic9i6Hp4s3KwIh36gFyHR0naej1FOCT5FoycLIeek/WCim9Yqgx3nQ23Zg2S1ydqG8lDN7kbE2hhDVI2KUg10aHr',
    'mDVZFQlwnBaJt5LYOKPQkxV2rVdFzuiEh6grW1u4YgCyzgH0DmqZrFfF/sMuz7sp5OTMPV/T+FwWWc3cJ3vJGY0vZGnV7NAfyppB',
    'r+pMh9S+y0gqFXMM1gw+nK4jXAU7zMqVvah8QhRaHKI0n02Tw6IX5LmoSuJ1vDPUZBU7F/ael2bX9InciFWoLGKdES8/dodHDSKR',
    'RncOnajM8dMt3jrkU3jHb9UZ805z6noF67rXPFmzZzQ3IP74OjHZK4QBcgO9I4OcrMTkq6oIuI5uMny1H6NWQ/BS5vOzEtw5dcwH',
    'gZSBAWpaLd5C4oAb+BkSIr2OxfxBKwZYqIh0Qu1p+igt9lOkR9jEy10IY1ywBXyxt8laXVhcrFXMEXhAhrpYJ+vCyGKsiAdmZBbm',
    'frvRDasblIbRu9zKxS28Kk/c7prFhyEF8GIBRc9YVfRWHci1PJmhSu+6ROBe+WoaaGIUhVIO/aM5ZInRWm0rWlSkd4LGIZROirNy',
    'XmvKERci5Wq/oHIwcgTYja+mxXmreIHUzcCVuud7lL73UfW9v2Bxv9IjPwrlAc9bjW+6kIaIIkscB6LVkwZ/oEC0Wlaf71Ub1MiE',
    'Qc8hqfVyurUmr06+mj9G84sa1ARqRp9V06X4qei0IvzucYjkaKVu1t3e4WXXnCf7xhm5qJ6Tiy5Y6O7wPnQRIcBDklWg+Kkc3ww0',
    'fJDOAb4YyYiFj+RJ7sRV5Agz4eJbtXyQc0KS5Ahm6Oc1HwkAk9YhrmxlCX+/0bDSLiDe2VMWahG1hJHiyQjvxzzzp4a2l8yedK1O',
    'mDhu8k3XLJwIVyJWJFeTFaRuMGqID4vTvoLl7i1k7wVWDAum8s9FdqIkow585MT4TBpynBWOY7sjLYNCJ+BFowuEmNq59xKTSrgT',
    'Tujj3DWmzBtCTBr/OKCRWOPezdxB8/Kae8OGqWWMDeFgPEcmhR/dDXDyGRmmUZaSMqEdid2IRirnpsc23NlVynCMUcqVQN3jWa6N',
    'regtRPm8DTdTKiu0h7i59YUw1+rC7SMYWg6NbcfZ1CamKzpMDOykx8bZyFDe1v0u99IO/iRg2ilXTp1aw+yFz3ppd3ShYm+C7iaW',
    'mtkSUXYlpQngXixDxVThNprossrZzHgha/qmvTU10gOFNCNZOJzDYFmdyCo0tyvzxqjPDDWzaa2ZZnfaneBGn9VVbpF7oVh5oYm0',
    'h8c3YiB2/C5AJi43kSYKCuDPfL2wa71pIU0akJ63x9KZURt7LKaVamCQSRWTs+8Nwiyl2mYrIR2K0BK8TPNJSwdpTw2HMqesayRF',
    '+GJ+44VV4ikTjOpoFdFU02rVn9kBljwcVKS+grfMVKdlD6fZNyHk2COx4paISr0T3kKozTRbQNcZdNwGZYd0AaTxptcygbuhGkVy',
    'bqy2UM0JpXS7Q4LTHVKcziUt2dE76iW897RarE1nTS/p0RdBkjMbNNrDfkYwYSAw4FvR/E3fdyrPlPBpfeUEQ7oA83jb/DiK4Cx1',
    'iuJglySQTDOVS2ZmISe1UBMP5jsqekpoSIcmyC1fgOIbXYm5NQiqmw1uZXHVtv26bFLFAeXJQpL5AiTlbYdhap6DTN3YASBF1kwr',
    'zR4phSdHhzBhsk9Q3WFYMgYQ00nmp14oJxT6MmbBs/ZJ79GaiufdhVFPDv1yPfltf+F4pH8SSYHa2pkzSlFOyOUCarMF9i9TeFuy',
    'utgsmAR/vND4Ob9zVPy4aKlqB82B9VQgB1HNk0jzVQKaFHonrTaLOTOWjsHEZ2QKXEBhqCb7Uau0QE0NRwpXDNNkIB++qRXdEjLH',
    'fJ18Mt1lOKK/tSvCf0rmGz6+nitwNyAi6M4yOhFrCrXUbRCQ4Ua0cTKEGr/nUQN1gr6o9iZwuP2uVbGAQDISweetiQOOYhYTg6yQ',
    'dZwsHB4SBuQp1Etj8mrP5i9SfYlTbMwnDSJkZPqUui9xSSLIBvCstz2GhcQzHkVqCLSrkZd+XWIzv5Ni8ZAkUWfMdgBgt7Rmbp66',
    '7cSRjoLOQNl6wY+7pXXRWPKMaoX0WXDmr1q4PBSVo086Sn812E9acXkgsNDAHZv4Cys6jzAJh/8DKSxzj9Z8nmM5vJQizeJMo9fV',
    'owB84BeMF5C0J6sfWk6soG8yr8TkrS+1pgF5cIYLoF8XSlmX2gyPwBz47YBdyX6W7jYBygzaZ11I9L/p/uvBOmeoCfPUUzStFIeI',
    '8IkUVDrPyfEazbhpxSGqDQmr3NF+KHbbTLGIWhLwWJx6hLr3bwJDu2NvjrVZTsKaRVRJyZnOcI5Ao7nDnNGIUG0Lzs12P9WNl3UH',
    'PXiPfvqTFPcoHVs2gt9yCVt9tFIbM2zGtc0es6IfFRH0vFy7f9tTl0voVRqq8LFmzlXVH5f2Ic7DNqAbux17KzpRJcUeaGwOT+aK',
    'upGYRr8ouR4AKQt+E3XQMK1Uc1zfpP9xu4xNedMcl3UQIwd+vC/TnWV01hvXs4IBqUSxOxeL6WwuRCR/IgzyR2O0sTXPVX9cPt6p',
    '01HwmdhIKZrx0oqOVMFE5+tkNBY+Ur5uGfTeRISFQDLC1ud6Q0jqIC1E6R7fkzU7VpykWKRjdZl9Mc0wCpB7D4At0Z1ltOpyG/B2',
    'AHLRnWm14KqKA/YGsJ3czSetaUaie5vR6NHZRj/UODhpOO+mNitmkpeqjY+XeVMX+9Ue5cAADEr2OGgN2i4SVTjnnTdXyXn/2QDA',
    'AV/tN1xRmgjydII3g6gVrUWiWU0NfWQDIu/ugjX/znvWSveR2eapqVBUhfiAy8RA9apN2C+HN4xwIJm/ZvkthDrmgimnpahzk2Wj',
    '+862CBBAQAl4uBVWrLhqIpvpGCB3ndt8hwuk7DddZCkIEx301OGnmz9L94MVyZuS2Q1JrpsveH+n8XnYLZEK8NXMIHy5/661JFEP',
    'h65hsLOjaxpVQTfDAB2kcoFt8ra7K+XCGzxNrqMXO6HyRXkIEO4ecQejSs3YUnGvjqXNynEO6ZVaNus+ra6Ix1Nn01wxtnweP51W',
    'fWLtBSrb2z6jatJK+hvSFTJcLr++adFKrhFH2QEi9yF367RXTK8IFg3h/ACT8c0aP9VslbwX+KYtTBewJoiVIqiCkucmqkMwonKf',
    'UG8wZ8P9/kXrTyFBgaLe8Jusj6tbrQp1AGByZ3sGiluWKAw9HjfQlbL2c9VrdfjaQvyDpkIrZobiAr0sJYHMiJppN7PYa7rYEWhT',
    'Z+eH5osxOQh6IwUajDEE006RkNF3LqN5WjJrb6rPKsWXhd31HvIsKlA9U1nyV0hCpc9s9kpdM/Yi/nBGsc7MlC3MtEboJlg11kzv',
    'xczaPCghzwDXOwMKEJvpIbzpmVomFOELTVNdFmBYnpusO84lpENdBCyqmr6BIqglRkFQnEhKiiREWU2jVefTwppmOfGuSXemmTri',
    'KhcZQwPAuZqx1UKGC8eWzJ7iMnR0sIw0KZtahXLjObC7gpngPaPDtST0+TA7DdZ8uBiAdwFk2fdindyaEJecSDwEaY5l/awzThyA',
    '8hGxdqlhYvao49MKJiZninqu1l74eHuniqhdWrv2NDuvznuSjlmL/qKIurM33/F21cAr666kF9DBl7qSHlXypFNgcbaVlnsAlqc2',
    'aUpqTd6F9ReoJ2M+yuZQttf+YBqvGaEqG+LUiT7vE+oadPZcAi/Lm8f+ijMY0CxZ/Hy6s610qyUnYO4+CzQfFUIB9Q8ok8Zgeqor',
    'Qp/wB5xjvIH35nGsGX2dly4JV/U+RrBcwjFf6Nk5JmyH/Ca7ud38VuuenUE+MV/tkVg6dlJJCL0jfBVxOnPaagJhKmB2OeS/fDGr',
    'tWsSochVt9lcUixCKkQiaZbBXinm2b3wCCNtZCzm2iopfhM82zS6U4rxDOYOEdS9yS9asQlxZAWos/sc7PdToo2MBumMS+ym/3jW',
    '3hKJwOZnjoWmLXqhLfowjQtWvMWWkXVIHZj7npNp9mmVHkcxkhO8I4azftKa6leiFDGzVDWqNXhL/0hSj4Oyv0P1frha1tc9owhG',
    'UgqtJBzhOjdZMI+5c4ZgQCIrojuw/ZYrhmApVeK5qS+oKIIEikYsl9CkawRN5m9bswSj9C6IHjorvZh2miYYK8ql6McUcpiYqUYu',
    'DnmV5qZnwoonGGMWjrK4TmZEpyh/fnwlVjEkxW5e0tn+2gt/j3xqVAxZx7B0M7j9dXHSBFmbQZy0D0fVYZFbKrLPzltncaaPtmL9',
    'eRDDKYt6BbC1afWb4ixRgADlw0Kfmu4sO4W0aNL0vDnMwuhtqzXXCRzsFMW9M62W3+WRG2VONsvO2Ea/q0QnwqsM7bxo7jhrrmEr',
    'kJZFbm94veazVHvFkgExwiZailm0OTzoFt+cVEaPPmt9HPZPKkUQwDdw0JilO8tMwbRjAAAqTsNh1Y6RycogTXI2pjgzTXfGUWSW',
    'KjzBgBa8pt0Z41CkxxMy2dmbhqtGh1JhRD8cb6YgNeuQWxUh/gaFuSTrPNasw+HZNZkWUFkq3bQ6qGoeTnE59syxX5EVc4JATk5+',
    'avSwlO9zBrYN/dijmepUq56ZC9zJanhCmXop2snYVbtC14Uq0PusgLBqVugyB42x8JDnEs0h170KU/Ci64tkXTczTqtehaCtxsod',
    'puyazRlj0RVkZfg6+Vmvt7ePusMEOG3oj5rNGEsTHUP10lE8TB+kSpRdiNa99qnJYdEuqZ2HfASLhTPt9pxYCIuVilfDt6gEuic8',
    'bA4mfFm3AeQVRV4FVEOTudVqvmLnkILKFcK1LtajFsoiwbcQeLeQkFIwKzZLH0BqQwVyE5MDGTPvTSsty43emi4ViaSjabXwHbvQ',
    'wEm/gNAMZjnldcXt5rnggNaNzrRRNc3oOS0gauvRm/HVugsgjh2A5+xSytIE0EFAniIlD86b6cytmgAW6R1YorDJzeStpnH26EX6',
    'kL250M0Pdc7kbAKuBkDIhplqMieRyjycfmppHa6rua1TsUfrWUjKI0/j4TMGaEHgxNeZkRYphzxQbVP4oeaAlsCrsB01sM08mG7m',
    'N3YJ0RyMkBg2kVILONIzCQncE/aVkplVUVxQcYfD9PBYiKCNVNaBLiCpbTqmzLj2DROUtMM/yHXyMN1bzxVJxpT/j7I37bHjSrIE',
    '/xBJ3H35NsFFVIhLMCOCIiUUkMisyuoqTHZXdy4z6MH8+HGzY++5Xfdr93EgQC4XnoVvd7Hl2DmxL21UAaZAAcQtkw9j/2ivqKVk',
    'L7LVZlJg6CAlpXbe3QgLyAuZOal2Xb3tc4bErzCEtHoo1XQaiYeGm3wL6qc5moBF3XjaweeMJNMWIlg23xQZ5w+2lehG0iQ+SBS2',
    'l26uzKqTlKRmaefN1ORZtpjP29hI1Uqq9LR5yBYzdNbdoS6DkRW7MJ1ZRqo9lHZp/jXHHrWY+6juD+2VK/DRQaHRzALunZvkInLJ',
    'IDZO83ZfrdG3t26WzW2DhCmRl0RqS7XuTmm8sa49+I2rW8141VTZWeX4xUtWCibNpM1BCKbZZ00tw28PTWmum8jc3989vnv9qEhf',
    'JHAW9Hq1M5VHqTeGPmQ4f81886MsGly5VJfAuxtNnBTko0iSeyjLvzPp4YweY4Uq09RPbYHQrk2ctUqBPnjIJdRAfLjG887aOCsR',
    '8GX6pp4YwmNkgOPSfu+mzJ36cTLDCqgXnBT8gtVyeOrjbKyIsN07KS9sfmqorDy9sN6vvN0kwQnZY9oiPtJj8yiJ/F//7Y9/+8s/',
    '/vL3q56ZjxRSNd5xctn8rO1Gk2PG9fPvVQcnAfQIEB0ojEVPLTzGo8Wpf7MWUbsA6N0LmHBmNzRvsswv7Mo1AzOzUo2bqRGULVBD',
    'a2CFQ9LLqOZ9qrZNolRFb2OMAVIr2bzPQces5kspQMI5y2pv9SQgOyq8UHXOefpwaW/XRD95C6yssHmd01tTbaEEg4D8iQ+R1YWT',
    'n76GvSl0WyubF0gg2LNDNUy+q+wVYl/vd2KS0++vUMWQiBKVY2viwya+5dKmJu9+VbV0YVJyiknpZLCro3EzAZ7DpYXBxVnpr6qn',
    'NvdtrWgsLrJN3unnuFPxSUbrffK8W2QRUz5bnNXRxIfIxbyzayKtonOLgLjbayMUWyzzL6KbUpN03jfA66RdemKiRGwKiFLSDlQ9',
    '//67YiBgf+Hl7jdMLa4R6rZVZqJOfVle1dCJITtKj8jJ5qCjJv7Mzj5wNrh/805V5bjRTfATHui2s8nH3X2MmTvkeKSwemGYm4y6',
    'aw1fDwvaNonnzzI01QZ/kc5CAUu6ak9GqqU2F0nARKly9/ms1w213oNoXzBaOc+f59pMm4ijEx+f0VJb1DIfLntnGycyC5GGxUiR',
    'Tvdu/vxDGy1yPGgRtn5/nV/b6tWoeykj1d+SsUqoMN6D/nMbXuji9IbF3nKbKc6Axo9nUgLzQZ51YrsInbo9f7++eb5XqQIH7/VC',
    '+Jjm333oz60OBDR8tC6zt+ZWqtBRW3gMJNwkdC1nA1W3zdIk65B3877Mx5Zqye1S/08BPJ4tT5/kdVDMBLVuq1au7PDS2dQg6s54',
    '5OP5jYVepw/y+u61JhWVtunszS8yath1YfJVeeGzwdhU7AGx59IJhlcLht2HPQ4hinJqM2ACGWcMLi1el7NQAqAQX2ueW1z7jxN1',
    'A0dKjm8uo7efZm89pt0NC1GvkDTyoRlGitMlUKneg/v4Ippzsrgu3WkLUVD7bZnJh1KYjq6x67g4lg5zvG01Fw2L550rulT69kSH',
    'QAHC5rnP3/DecVwoLQMl2EZKvq/mo35sNubuHmnyMV+xbjLm8f7SXca9YaAgHp09tFoCOoXnb3foLSb1U8oTRHq7WdRPTyYqy9Qp',
    'bdEoSs2EAMh1Pn4/av40DwhT7pxWbqknw0YH+ZCC6MV+VZ9UOo9cbXK5gUztbu6r7K3EngvUbJO3vY3ybK7NbR5ea6KpiEUOdF5z',
    '925oPS6Ry7EFQkwlzrde1XdMyQr26VMOkJ7J89VO01gg80wcz2ipno/fp72RutCAD6gZbxuWm/v0e8uxRz8zrRCJejfjNrHc/H09',
    '73gy75wgk6VNwLjKt/0qnXh9tsDXU5aHtJ7K/FlUs3EiEATpDDbWGQyiDX82uZaKZEAGXyH8nKYf5c1YGqlC5WZP3r0rObBoHbOE',
    'pJ3y9vT7ox4hg5f3JqDz77+rOdWIbzWQJgJhEOdLlupeJm8WCrfRdIJV27K/gIlcYQ8wdj+3ULyC3METoMWZ599NdStvyw5gob2y',
    'OpFv871w6B/eAhekk6K9MLxRbgC//Ix8eOjz5e3Nr6rcBhheKuya5PnUe/PbawX96dQeQCza/OG61LLONrs6G0sSUIKf1dOoIjOz',
    'eHv3acRBvNzxEPPfP/2sWAV4IYxEe8IMUtNXO7Qx99BRYeQFK5R5KuHtO60WHIQ/LvRs3tagnAiCBCcNzGm+UA0tzyEBRgRIv5vO',
    '1FFqsXRcJKMNwLrI3iIdKulMV2TKt3C8kxZANoyeNOATPAoRvNvBMFHy3KjKuu5MH0v1U9PiIZmyAo2abjy9glG2C4UqQKjJGFuP',
    '97rfDHAj1Yl5+r0q0IGEp9ZmLiNvf3urhC9ZC1eOpoHGtgKPILLveZ6oUEKRxEdTIPiNrrnW5xbvVYIqyE5BNVAvLFgni72tOxDz',
    'CDEaJ880GHQ2Nbn2dKfCI29bcDv54ZSjSq2XudEvKjwQbapQzSEydHPHImzVHRX1VKfr9N7NHYiKislDvK+mWzk2cld09PNnZ0+x',
    '+PmCoru4M+/ktMyZuTPVvp2IVY+TZ5kSG9tMDHP/Ym/eZr6BBCwk5O4FUnEy2Zu3PVUUo+fg1pP2mRNu/aPNoXM7ELUsqIYvmLc4',
    'HTSHvu1+lc82XoFSkhRAjsLjnH6s0BAFokMRGh1xnnVX3d3k3iMNVhyA2cl48oPsJLrtbK9k7wXv1P4YKTtXKvpdWzVu60F3A6Dc',
    'gFg1zROgunmc6H8wGLdIjQO9ZNl8U1gEEWcs3lzlfvr4VSWkpfvPOQHATefV2GtehYgBBRQjTTF0mkcniokQnXJtPuiVACYQUYLK',
    'i/NBOLSKE4G3iHRxn5af+/rvP2khLF5J0Tsyn+l7UzmFW3xTjffblOfljrGhnFt8Xu6tPlOLa/QRiUiRSfdCq0InNP0ce0e5Jw0E',
    'hvmhHb+7eTLr/VetzgUorIde7PymVDkUukzNXKhV2/nm9BXiUwkXseUt5phOjUG4k4gzMvhnezcvM8h2ui5CrD2Yy8jP+rZ8F0kK',
    'x0644IjOJp8UH3oGtZjwLSfDK9Mt7S2jV4290uTa9Fv8fK9BCNJO4yR1OY8dhw741tqFP57DuvlWODayV/ox90L0Fzib2uwhfdr2',
    'QEGK5MzLTwl1bvO886AkoK1ozwk0BacGXzWMgME1oRY0Lc49lJ/3eJ41QIlyOCCUml9h6HePXoIK1J62JShaRpcHoXoVbYOF0qT9',
    'Bcl/xLm7pbrdI3reaKHmD1O7M0z2tq0K2jrfOLca89xzUp3ujbrPCmcw0chLmIq5jUpHMqYyQZpncx+n3/FeYfldFdx2TWb4qRrp',
    'MykOk2tKEAvmTp9/+XvlAW5rD7tN2zHZl9BSZ02IripwhPOH0C30zUMrtGZ7LzwKs0rG3psLo2q3DxWtjq6BU6caL1Y328fKPnxP',
    'nLvNrkxf1N5p30luLb6o1MhCFYuap8vppMm+eTRZpVxA4z5fWXSHfc7gr+wVFGTziPLD3aCm6UW1x35luiM/UH4NrFaFg+kmHMBn',
    'I7WqNrShh8IhqG/RuDHdjd/R4AS6+NbnOcxBJZY1Y6Bhm+1y1Yf3CpvUeFUtQPQbwdKh4R95tXbRWZvf1t7vT/SxdfvyvfLUIqDM',
    'zGJv9Q8Ei6b3FYlErr4oVBs0bLTmEARtmjM/49jin7yoIlZz+ur+fiYSZdQwiu3blJyavPtVXWP3noKZdxkZAbqX94riZpnXkEaR',
    'Wy+9LSITEuclYMUgEIiHNQFtzZyWcZ5Y1fwB7BhJex+glHmepdPsAT0AKcNH6/kfNci1CMjVDsQ00UBCDqxRUshfqXROFs8KcRpB',
    'EB8LNKXT3EIxDFDeAb5dl771kOY2mmCgSDoZFaGQ5xmhnV3AY2PgXgphE5pHJZpbIL5KFX08XnZsNw+sNbNAJFi0ZHrYpy9zh/vT',
    '3WeFKYwISaMNzKDfq46rXvEpe7U/5ae7XzX/e+wipufqwkJLN/qjduPp95obgfXI0CXJ+dOY5yYjNYIX1gcXQPSZ5xs3ESMor9gJ',
    '559DZduFeeg70CmEIEJ6aCd0tRs2ikwhxEtXoP2W7z+rho5eJeywl71PH3WolUU52C43K6FlL68rQ8SB+haMEan14oTr8UKINU/m',
    'HwkXovg4wsZhOPcD2UKMqOnz0XqYnWeBdNE6dRvF5hAVtOnMH9WZOWnZEQODbT3M38CePW7ocUj8QCQ7Pv39qM4sNJTZTujvVA4k',
    'uAhEpgM1lbHsfb57eLxXZHJZ/K6AftDpaFTUDyURbxUkVQK9Mt+pRu/nZvePD++eNfZLeuqK7YexkRZWa9I7ZaZHR4aJjG7dnk1v',
    '+kAuAbWy3NEsPk/DfVYUi0QfwBDMns3ZpXWsW5LOaFEPyvMB9lm1lbOivQMDiA3meHivmvk91tXtxUJn2E3H48Onz/e6Rxlrq0cR',
    'cl4y0frawsl22bnDHPWkmC4S0ZQy9XRHA3Dxcy9k57lghlzUpwnTsHnshsGOYfbYfhJgPLXPqxQPqpM+YbzXhLb4OvfuFbmF51KA',
    'HI2PPjJbFCHQsH/9WcUnoBFIEWDqNK/XKlKLROjUBJQFgxxDND6G0uIORLjBsYkT7ZB5JkOxYNDIQkGKk1+sRDP/HipJDZgbH42H',
    '1xrcROwABxJTvMz33kGCO2DHTYlXry3Umk4QzcsRoLj5EmldhnLMH34n5SBKE3RXJKgc5XkS40DI0UjVGjTcjRNMbZ5nGOg46qtE',
    '3EKRut4j8ea2YhjtZByc7bp4UxnMstNZP5Bx+AjBA5T7s/HmNudYU0A1aBEBIJvn5Y0vD1/e3OkmRREIyTaGfKD7yJRn4tftuLWF',
    'OkTmRt80Y0IMoI/gBE3z8+jgy6MmGeYXAC6hi7rp2WBQEPdYL5xD+Swb73mnBtkWpexYApC6vTzlN6phonwXn6rIIFZzf/zy/FrV',
    'G0Vxs9hlvaNE+eaAwdlL3q9s9iwj07dHwvhvC02hnXL+ygZ98gbvK4CXvs+nwE5uUgl3jACM+qHo0KYv7A/XBTA0eNKBYilK5c9d',
    '/SOzCRh3OfooRoL5UXdcABLfAvPq+T4HUh84TRyBn17K0XjHj28HNR0oJoVq1+U1/0nIojcrvRChz29Lk58Q2IjRtBlqTjHPoX/q',
    'ddWEOl1Ndm7y8doZ6Qm1gjnfIKNc5x0tmvOEmqCd9HWA5afN4Zs748nmVHhOMyVKyLM03/zpFd1JquIcVxsfrLTYeQqy7xUDoMHG',
    'dx8IUkqVr4JEeQhpPiJ1n3rjpEmEihKdTS1Uk2so2I9Ddua6quhU/FXsqgEaHfw8VBnIVDz44HhE8jJhYVeU4nuk+iljGWqw0wEH',
    '7pUQ4Sg5aGWQJOXUSlFGO/hKDmmtbYWZDpenn9993Cfk5iAyvLQWO0c1kLtwJYqx+sV+y4rYJZM6I6czk+N2m244x5rWpXspN1ch',
    'em9zCwVv61DBCSAgzM54XYrSJVO1tVBunhAWOdf56/q4oxlrgYbxFhgjMppjl58+f9ei5sg4gJCyzr2KfYkMBBuojE6ojbmat+B1',
    'PsA0+0t00ivrgj3AduqXCMYxghWHKjnE+dNr4pcSRO3Vd/Sez6MvzfqSiuDPczOzWlrVPjRQjEEHzdd5Avjp6dedQyQGxgj3YCNe',
    'D5wyDfe/eTjITvo8N9opZSixwz54hvrMFlnMx/Dze4Vfipdck4cSsWHy8PiLAo5mAY7mxdOovLxnEH1AfipJZ//ZYmeg4dQf4zqd',
    'p+6ZOs9j7/Qz1M1Gxb5ExIqREGIlzcEWT1pmoLoLws9eV77qOq/r4OzIYIWYwzOeVNCCDR56Y8WoKT19u3v8pKRKK4MHQ3dVBsDU',
    '6LsmygZk3yHGS2n+5NdMdiEMGpcIHdM+unneaOfOCdvmCOH6UDghvfkgdW6yj60cPPokHYdh0QDYPN/df3hQDCQQlynBXrkVzw75',
    'dKyzi6Np8HCN7nLGZK9EMUPJh/karPLqHArwKEEiL8zRJppex0msWs315Fn11XXie3iZiPnC9NM0p04h2np6R8mOzRSdjkegTe8o',
    'RwgjzvHIO5dOop5QJH4KB8NlPqSORDqpSuKkVNDR9rmVyt1vozWJkpr9MIp2x2/vSZSVHa3DXPsphtXAulOlErG4yvOO+t68IR5X',
    'uaEly+is34xUuyP7NAUN5HQ2t1DcawUQVT5at6X5eYQKNUsvj5E1ev76qHxhaGKFfCknzp9DuYHI2boOLz3OWwk0A1CPjrPpDXjj',
    '1OZoob2PKdKGhsUBRerk55vC110rNrJijWcAD/PVzZeTr5/vnx/fqSCo4MPz0XjFO2VQ7CRbmYjGbHPU8wvP+OTpfB8ZgzKB/RlW',
    '55lCN0dvWD3rnoosbjOqXXM6ha9PahWGtvH2vhuSrNMXrfmCaCfsFGcxp/JO+3Oy0VxBjTiy+Wl6ZenV1uZbnWYKKv5Cr9aBTJvD',
    'SH7VXdvRRRFphpSdN67y+PxVsf7E6ERNDIofab5FKk4iimo8r4EFrQybjzS3ucZq1IeeGnK0vI5X0R87mmg+IkYSv7wiiqej7dsb',
    'tSpJ6lhIJ+a/VzDoKCSydilRUx11F6SnBEnDMvefd56juL0fbpRsRImfX3TKmc0feic5Sq9Y3I36wyE3XeYh6jeFSBNmMm8n2DUh',
    'Usbzeo+uqDh3o3Y2pESpX9bzLtRf+arMF5edCYnSlUG6ghjA1ufpq++ff1OuIDQeC5JE83T09z1HzEK8YDSGonyYpyF3rqVAGShI',
    '23QWXEh9nvHamZYCtdxSWTsTYHwLG7c4e/qyfvvpXoVMJXMnEe8Qvc6ffWBmag01G5A21rl38Ptr5aISsxx3MKBaVedZyJ3KqdZX',
    'jYl7KiXktwVsW4uM2psmcopUPuUYs5i+1JHDicGnmXDRHHL4ebBx4G8Sncpq1+h//6BW+o4PyUfz979o9khR2gDQIszX0t8/fNGU',
    'jlEgI9G+hMqQicSaB2bCWEN/f9AUvaAzcpK7KvMix0hZBXRVqrYr/LviLHSC/+Cj8fsb/FaRSHABC3fMsVVTnf8Z0pn6l3+2v7h/',
    '/5d/9j+Vf93+z/ba6U+2otEVTdAVzb6jbTj/GeZKOov3tC0e5axtmmduJiRbhTr0uDOoknvb3bQ8fyHYSkSwRQSUL7sXUoBIcIjp',
    'IJ7Qa22OGKeVXrzczApVsUomHzDZ5orjKmVqUgjsjvdtdc7UETxFMZ+4tYIvJFbTiRcqEoiwkpsxzT8cmLVCYAxLom2qU+9cpQax',
    'o4PCpFzcppTJqWV8mAuk3JxeJN9Y0mxioei1KDfNMpg1cbQc3TEGEIszvdYllSwCY84V0/Cnjw8f7s8YC8+CHs4fg01lqZi5SA8U',
    'KdhQ0PB+HPTKTnNzUQKf/F1PHebk6m1PG497mbJV7FxEktAxQCMXV5Jtpsi5yIPnRNC2VIOd67gPKjtNz1XFc0NVt/Qyf8KkWDXY',
    'FXfos3P56PGJwcDQta2G8Hv5w1Xv/NzmzTul6r1tuISADdQ5v3k/3TBRbpzLgtWbgVAuBjtFV4O0OUWKTIvDhfz5kFKkW2jTRpFt',
    'Vsy/WjyrvBvLXxANALMZ5Dj/Nhqe3ZF2CqI9Z3yWCe1WkCxiWNzb/Z6zYtQlkf91StzE2oz3fK+bRQL/8dZAylF6smwUKvIid81J',
    'u81pNmyuSaiYqBpH1YPNCwz0dcoJuHgxGri0pCHQOUCPYzdetibHKg7cOp7IjolB0ljFjvRYWE+8QzvWCThwsRr5sRp249Cjtz/R',
    'Z1Xh8CKtVJG8TsF4d190lZJ9+gLidWd8VM2ndelmKnExcL7sEMHC1HNp8/E5v5+iMz7Olc0lX8jdGpHPExrAG29ZIaNZ2ZllADvw',
    '4dFYO/b0V0TfV6RiI6EXg7HB3Cly9oC81BSbdP35F1VALHAlK+TsvTU/FQsXCZuzgF/g9p/N2TdsdAk8QPgGsu3WUnuk4QJBmBOA',
    '/ylxfTEbiLhSjCAg52oVnVlG3/fn4Q050UJIvUPRWjw1HVdJl/7/DFSX8RIUHVcGOcvmS4ONa36VkVwLEpepml9zoNbqTggGBCaa',
    'k3GNkV6rSkpv1qV+tTjyazkkciI0XGPs1qUUwVYSBCMR3ASSG+qWjdbcROgNZI91d497pbo7Zs/xIGxMsVgX0RxbvkG+yHMQnq3Z',
    'qTm2akXUVgGpTyEaJs+auR6N4X2xs++sXKQK5KDeyHnQ7RUY13j7XRNEc+uQv0BSjdE8UnklsFbSwbwvxeSVCGjCJV6mEYpEZJcN',
    'K5X/8qIb6mcYgovBTv5FXOFdtlsGDvkWgmGk+b9IAmJzVMhpZSJa6lwyzBSOIHWQuqee8+LuHpQsNrIJBRtgbsb6rIjAEphaGTHM',
    'Jayaq/FJNeE8s7Mz5WMBRXZsxqU+ahZ9ERzKUJlIJ7TtbvSo0lBZ5OKdYGTmC5smBQtEUEelPKKIJRI1w+SzosVqzPsZqfZJlA/W',
    'YqgZvlJBYpeP5gfaCb5Yorsh65EWS9vuC+TGU6dw5BKzNdsUvddmQR+kNcdZ9FNn78VEddgzgIo6zVMDE60xpJ93aC+a08MFp2s8',
    'x87utcXozBaZqdvcM3uc4Tppeq8tTvboe8hEveKb9VF0aRm1Rs5iJG+8sAO/FwCn0nVbWzZsvoxcVFTUSdD3MiLQN+8+PmrSAFox',
    'RPo6n/iXLzaaGayx9AHJwL/AmWHyXTNQB6b1AzlYse5Ms4OFitCmI+++uZJzd2jgCGvoS3Bg8tzCUOPeFEtYxJh3nBwO3og5FE9Y',
    'hAbV9lSVi0ElGxP5jfa2UM1Ebj91w+DXN6rFFyoiDXIT2QiIBxqvWLjnnmIgTl/4+WvWRF4Ozb1OZEUtn1NxeRHjJ7odabdlvMz8',
    'lSkyL4Y0SsTVwOZVLaMrO1eh5mvgYakXhGrU8yVgZNuKwh4Vp/RRV5OdbCvS5+F4fXsU/6K+6t26jiLbSkjjRpRrgovVsNFsWxB9',
    '3d7yHLF6tXl4q2MbnjMEP6XMhXVrqgmbEzYJg6BkY9qcGLeSUG7Zns1bnXoBsx48qGBcYqTd8pJZ9/barHm3xPmBSrY70feJheLd',
    'CuSWok/DOTTDGM6Wot4iwK4T4XkwYibLRmEUapdmwW6H9Iqti/rXClHmFobQ92xEQTtbV2yUo0isuECd3p583NYMq1903oUbOzrH',
    'qc0Zu8bA2JWB6Gd5AWo3TPOV5t2Xe93ALGFdSXYErTm+ekBvcQIavkYjqTHyfBVy6ODROV5sNrtg2WldBlDCFW+7M4rqi3D9gfNA',
    'kUXXYvHzsGan+qIUeE3ohgqSgDVeteL6qqRTyeFA2Fz0F4kivKnRgeyLkKIYpJ4ANQzfmI+Fge2roW+Yj9ZrGOi+JOqqCy9QM36l',
    'ItyXpdgr7cD4lTh/1uBoZ2+sfzuBV9m+ewaBDKPco6+GhUKtB3x9Ppp3pei76Buyp9ypVsR6I8kyUvxdLkkCTbjy03zMjIRcBUyL',
    'yNbGE+HZ1eZRdxwK6CoK71A1LqSBc8CjIqe8zaC5H/D+HUF2dNQt0H2e0yEartBA5kVQHWmQiKgsFGMi7ARdnkiwOYZs8Lrm32gk',
    '6ApQJp7yjV4Mnt8o3CTI0GPkNtvujHSlJujyyTGQzMeF56D5uSAcw/qY+DSGI/heAeKcMGdy55mR2FE8XVz0x9aceKFJ3jA6EXWJ',
    'OA16e3s1ohRF1hUoPSUbaAMIbz5wNF8XHsg7xoj4VINh8WlHulRyHBmExgzqxn39tOMeSgFzYxZ5imjdl+br8sJbmEBMUIwC2UDY',
    'lWNA1yLUc6vhdPx8rxrWkhMS1SyeoBFC/qw9wQaUY8eF0omj92qjaL46xdtECk+ZO2t47iRfxABciBi7UFM8IdjCfOEYaL66B/lJ',
    'h0SVcZGdpR9sOly6tAq7B5KvnKQcAqK9YBQHFctXZBqmwPXVREE3iVgZa7Si+eJEIBJpogVnLU2a6CsnwTCxa+sMd0MRfXmuxXLe',
    'wTV+4bFU4+Z0URFJGgGoz9+zYu6iphqsAxn9cdUq3e3cXZECbuROmBguNyNJpeBV7J/RuokqsTHRFHsXlAn5xmJbPMqBvouXv8CT',
    'gM4MG7XbojKCNiE6m1t80T2emP44RGMqK84v8rI8Faq2JZMTdM54wzvpl6cVXcZzaqyO2ercqZkSf4n0BoSIfTUqN788qBIkKA4d',
    '+hfPbCAXk5EsrInv2KfqG2Kj2b8IKYyv2nJH8dfIimr6r+yzIOw4oGiG33Gg/6rSmrfwUg/sX9EVyVcuTA7sX2zQVq7tQP+V0fIH',
    'odiQrVem6b9SCwlEeeCnN9ynnQDMt+3tsg7ktqMR+iFZ6cePyoVu6G/wfKhW2WbkAGvwzVxvSEC2+UDTPGCFWiYJ/HmRJJhbzGnA',
    'Am7RcDkOTGCojF3uLRgZyAMVmDQJd5QVY4+W0Ydr+VLAqYnoGLddsRjRhyYDI7+JkE6MRXiBM8NIEWu0BMp+dgqr5Q/s/F6ZyJZY',
    'FYoYziiNYeQgNMFX96B7bUI1HYzajab4otQre7ix2BPnyO8lvEsdZbJipOE/KmHx4sDj2QLU9rIB3BopvjIF0i8ZJc8ZglJNq+uk',
    'y5QXa3J/nB4wUncjyVcRJ6esnJwDaVcr4kZisBrpPs3b5bMQnWVv74sDcVdE/TKDyoDODJuRucvJhdz6QiNvl4CaHDpanJX1GYi7',
    'tguI0SKHN9B2JZFIz9LlaaQtdmatelkPWghoLctz/1ATa4WL8hXcHe+tUXCg1goV8F0f4VFnYzdVXFkN1Knbvl8Z1LJ9K8NmIMsK',
    '6HflrpOIdc7YHBUVt6ymPgmBhPFQI1+WKDrluvhCmjArAQeUOq/Z4dRfKDYHyqySpOUC3FkXCduz2c6aVYPgLgL13JAMCOc4m2F3',
    'os0C0HqRaRpZswCh8Ggs8FZ2ZuTB8hmdIaIHZlzmmp2iQhDIqoVqq1mgKM2F5TPqWr64xbMoJqwsF0ngByjeeGcPqne/YAlJhRNu',
    'dDY32WmqCMPKXdKN9knCbhqTYaepytsoFpA4s0k7K928E1WFV5WQp5Rk47zeuSX7avKsqER4MHdUBGrtlsmuf4htznvBrs53koF+',
    'Kgoi8EJkaXxJxT8VqHsFYRLYOa3ijOafoj58B8ImPE2JppGSPgInTuZcVrJqwZpRikHQUYjm7KVgYJQqHV6y93B+23wpGCmlQgRL',
    '8OZag0/G8F00pxRTV3ExgN23aOVZDqxSJOMAmix+49sYbYY7NvBKtc29dh543M4QdG84MZpZ6qLHRnHtIt8y8EpF0TzJEa36fb7o',
    'fHn4+JsWGq6yCS2yjmdiqSTEUmlho5ilkuT2qBlRkN/dsNLUUqVxXVjImVM3EK+bkQo2BO3QELMbNzewUVVRqF9sWkc2qixZfgF/',
    'WzBBxUeVmdKW14XCuOztu0bLSCf4chZmi7z4QIqSKsCrLKLubRT7jqRUQnjo4P66mJtptstERZabpipvJsh0s+r3O8uUJ/HZRiQP',
    'nQCW+cxbcDG5Th9fgaqILgVGVc1nj2KZYgVHJgtMfoF6ViRTBNoRYhNZtLsRNRx4pnIrIuaYsBUZhcWBaypXlNOCuKfJqGA/vntz',
    'p7wrQqIQLRBcJaurRJNUdckOZZ5GZyXAq4kiqSLeBtyegx5A9Ab441EJmYGjqKNry8TmPr77XXm/XspEMlCtm1PsVhWI6RiLUM0Z',
    'NzawW+XArEuZeI54w5jPOs1u5VjAOBKZDsSNjOhW81t5Uvx9KUdzyI0EV9Ak6yJ9a1hofquE2mUvUElP1gv4ouCc6FiVHraSjBrm',
    'o+KaiKR0/lKO5qNoRiz0sju09btsrIYDKVbKTMvHnP3eRqMcSLFi5MxLLqCF7Ea6RpFiJeria0wA6CtzlZk2Ay/WFmQDXoIMbrGs',
    'BgFA/HibqF5M5zaKGYtxTF5gI/bbHqixusQJ0EnfvGDjdSt2rLS5RnAtA9po8nwW7ORYHigBmv9onQ/GlrCzY5H0HDr0A8jrs7XF',
    'aXqsdBHcyzmgw8eIuXeGLKII4qpSI++SxE0M31czZHnRdYlVGLKMD7qv7oXKRAw2JK70tt2ZkSIflk9/SXjnvPieA6lW4iU9ChLG',
    'wnIoXi1WxQXxO8IS74yAfiDWSt0z90QWFQ4rn6iZtapnJGCpXlo1jOsocq0IZWOuTTAJ33zJ2dm1HMRqCWrH36hbufsDwdbmGcQX',
    'V1HM6JtltTNs0TBjhxrgfjoxbN7vmzw+aE2g6DZQMyPBVkApe1vWbBD9TrBF5R5Uvhq0yn0uxiQYKLa4YY+gg7SK8uZmDJ0ry1Yk',
    'lCrFP43CmPiiv0qWyc5GV7hdqULUoRiOx5kCC/2RddHitTNgSe8VFfFBn23k1Pf2w0o+K3uGIcXOFFhGnmEnwSK8XWGodWzMKuGN',
    'bsKdBIsg4J3hIpsfwTtpdM2w0SxY0aeL0Kf9/AMNFtclI9Vkuee9mLf2sCPIfWYVtcJlgmxF8yr5vPmckmmAzEZ088mpqbCih5Mb',
    'BaY7N1AdcSUAy9U8RzopG6nknRHLSzXNYyksFl5k4MQKqA45kNJtIdl8YD4rFvFUoyBNOXfSqtFCNLJibf6J52sADp+sauSBFQtS',
    'VHFK8XW1ULRYrD9EyG4K9TKJTmTLaIcPUrJVUDO9rEJrTXPl8PguCLzf2NcG3qqAcjEfzccZWKu8Z/rKgM44OjOM9l59kEUmEMFF',
    '67a+7opijYpWFBmkyrUrI+nx/E15aaDs9aJiVQ1ct6a66p0SwBQQMKovRaNeceW6CptrIqqApGDOII25xc5bVYgdB6TFhOzf5nMw',
    'PKGRt4rkaLl/xNMgjSQ/XQwzzUIt+SXxOotRUlLMVQwW2YYlZcFxNrXQzFWslMo9Ydii6WxupKmr8qvqmMdlW2+4x8XIEWjmqiAb',
    'bqpQAzG29YG5ygvIwIHqzoVoGY3cVdtCDT459ow2K+OZft2Jn2vilOHmg/Lb6EZV9tvd9wFDAj9yUXXQRFSclGKgBTwII1Gvuai8',
    'dO750u2V/ZuKwEvArrbtuAkUXPPJM/BRtUg9mJmUTvzmRvdsIFsUIRU1NrGabXXc7hur4RFqRiohpLKXJ01I1UEGUyUR3owBoxmp',
    'OkivY66Z6c6NGGrnpAo0kLPgH+lhvIEbG0ipCnfrbEsNUJ1G4KloqTh0At8o8gIlV8NmLx75i4R14R7sZiWzFTEVx3edMX3RU8LP',
    'e6NK89udEo3zIkvtxBPKbb6q/aYKxDGgbTeGZA/+gc6KRgj8zWT7W5rOitOw1EbH4UC1HmWnsypUUCZXuFFTdCPdne1NR8NKk5I3',
    'mWQJ9I0GRmvktKJbYnRORqcrnRlmA6kV/7g0Hg90NrfRlFAOAHp/SRwbUNWRE0qw95B4nr/sGyRPJO6Rwi59VLPxXqbUTNvHy+AC',
    'XKT5J8xMrJAITXki7CR0b52+1ys5UyYUDbO7khAcoYaz47bQmdWEnWlbiElhkO62EFXXtoeSGNW8wneiZwquUQ87Mx9BbL2w7N30',
    'nk8ETb5U1oV8GTIlM/2LnLe1Yt5fcmRoqukVcw5s7kVo6UXvTIW0Wf6Hz3/8n3/7f5jXiZaSSvfDkEWSlvON2kXS4Xcn1iIG84gU',
    '1VXzerRQpD4MumP8eW/gHeLw+PD7N+90opQddfBLcMR+/PFA5cO/5n9HVCQOv36rljNBxPNxet/vFWde89LfyTi72Y2MUBpRbLkW',
    '5w8/VuFiTVjAAwQTu+MM8uH3H+/VSyHNN061g+Gjnr7mwFPD6vMMlBWd18Tu0eH3WlYyCwV97saL2TlNHDRNeFmTJGM+/15TeWxB',
    'Shat4Tz96wPHhu8NH6m3ZPxacX3B0Up+/ktF95M7eC5yb/MPpAkBWNYKPkm9knYcf/5Vs6KAL76B/S8hljkY6N5pyPvwcfrHn78p',
    '2RUO3XMFFbQr57c9NmaDKDsC05UBejj8/kHduoPavauQwUm+TH6viiWcWycNPtQoJz9WWILNTUcqpV3ldg+/fn7Sb1FENHswfq08',
    'bIbpRGgbpn4e32NPNNgZ+Tj7w6p7mNJEVyjHC5ydf/+gGkED2NJZ0Y9duMnPleMuUTheO52dfr63c3q8E46KOLvKAcvx179oiVDO',
    '32ZoocU++bnyH+JFqHk+08aeyuufDS5GucjZREOvhEYySapisvCrJkd+05wGqRCgbecXc2hvZG5dWdHbfGnRbYdbsHgJGuv8x/cf',
    'tdoRkiauzsfioQkuAAS1eTq84obJoHmvYvgOlWSwVNbQz+v50F/kZTni4+xufh6IPFzAfsgBFZ2df793yVDiFgV0pOSRwR9/rhtd',
    'thELZK/r88mkuk8oTwcQBB/nv1ap9wSIGx/nP9ZIbg6ZwV3N7WOH3+4dGuSiZor8Qosgk87nSapbH4JLMpdf4OT065OueBDMbpiP',
    'rR29T1sbxhYfpz8e4B39Um2vV6XJ8eca2cz9a/xmUNH3CAoOBp+UC9V5DQ0QvI598vcVGJNF2YK0EyFnef69QgcyTYbQKhgb74Nm',
    'JBcCzriLnI4/HgBaKBy9uIj7hlTPzqvCWXFmJQN1Ct5zf753BZNhMjncTgZYqKTzEqYhC+TSYaLycfYAurTLfUlZROvm69dezGI+',
    '0yC8pvM3udeKOJiGJisvvhE0vIefqxJOTJc1IM1f/F674JSLfNKIkTZZqof0ODjmGF4MPyA6P7NQm0dAn1JEWX7ilKh0APBiCeyK',
    'FcoP44+/vta9t3F3pQMqj+Ovf1UACR9QBMNqEyaO9J5mYfrqJuxOvJW5cN4G9kwGt9hDEyRCbWYygPcsBuWkLqOLMbBANhx/rpnK',
    'hKsx5/noOnJxJw98whZBQi29nh73ElxvEXHMAAZW4kkvWzh+nh2ToLowkJAq/464F7cZVgyrPaIlgBqAGZhWs5jjFEGTKERk7pNe',
    'GHDv6tRmv0wD5yYtP3xvffRBLpzGRIbuI/P0s3ZRJYLDcPzhKW6m9CP7cjGw25/bECWceGephwqzpTmAsYehOuHADOjtCgLDRTfD',
    '8fc7MSNtyk1EI8CACD24g4Xm5PNN0JPNHyOXEwnZVF/h+Gtd1oheZJ0w8fPs59+0yhykRdzJmztTAtEKKNT0tQfj57tPz8D/rHof',
    'XSqTd7n76UT8j1K7D7yd9jjM/BN3COvnCDwJ3zim8+8HxgTKhgBnnVIy3ufOSsCyg1AhjKeg/tCOTf2KAnqopwDp3FYdCLPN5S6m',
    'mKHOgno2+EWlaWrh4skW8zDIsMyGmW7qYrUujuz5OL0h5ZSw9mcSDVDjWQ+Ow4WAn49zA+0IQF4ZSc+U6mTejm5AZJ4KWqi9cfsD',
    'Os5dho0XVoQQJqNfo1dDuQipMy8I4fcmBl8VG0TLHU2mp5zdCZ3AHLJwZ2MyJtdX7c4GcWdPYfupVMrzlcdM42ofnU1+P1RJCY2G',
    '2+Hj9ApDFZI7o9GGiwgozL7YN0XVjVISbzElhHL+sa4/USMJckM9z+9mdwm4MSRKqykf6uRD7Xs85ZDY5emI5Ons/Psb+XnGiAjR',
    'lJuPv+s2ztqmEeW3bb0g7bF2ns2z5DgF6lwn5+PsIqd9nOBOEexHlfkpCUJ8MjuLFZAGKYZ7LsiD1DQ3268VqQ+S6RYj4HxFMjN/',
    '+tt//6//8Z//+sc//flf/+2SCadcfc+UMyd1g22VapGEE9P09xPJgeAwz6H1S7NmYamUA3jSgAkGokKFUS2WpfImNqeD6rmRAmuU',
    'NuPqmko5gII87Mt8lA83sUtKQEU0J/u+PUwM7jQsv0ZhkfJMjhSd+TZ19r/WKHPrSvAzNXm7Q5a8w1aRQqSy8yUKnFlpdv7thtBa',
    'CtlGF6wXf3fvy+9ag5J3GOdF/CqaZiqzFbBCOlFEliB+anUi6sdr3C7IS5SEQjPTD3u/kxe5NscteRkMcFOjocwQGiBmQfhyTCNd',
    'agDRrsBE6MyyOlHVv9wp6y0bVXXyHZrlfqexmZsosnrfpBW27iWCqY1SUUwci22BIQeVyZxWO2E9kS2idR/VogpI79xoqLoIE9jq',
    '1jQwzYtkqq9rG8UmHyAMRjt/xeDjnpCpme4Tg1ABUHrZtDhQw580JQyjfWMvTEsnAgQZrfuGkcKDO3TzeReXr0EXoYLQHviCWjm6',
    'q2ZmY30pI8pIeY8ypjaPbzU4qSvKUttGE5cj8ObjwuTAQy5N9XH1ujUPOaVuwEBZW/dro2dN+A6qhMZkhz6HYprpnqdelKC7eaWd',
    'jpwI1DJUJuOe4ZraaDZy5t8DaHVvv56bPeiBh/aqur65x9cqhcxDoEUEMbmaA0hTi7+S/uCSKpJUwbT6qpbHirATXQXVmn97sB2I',
    'B4e1Imvi5hwfrV3w9cNr3R3PLzriAO3AqZHWs03IhfkdfDM1eXqtWxGY7Ryw0m2BsDZbnRDIlyx5kHKc+Rqe1fINxdgGnhc6M42+',
    '7RQikWmmfaqN2dKjtYfpoAcFyITdr3drxd/prB2wrjuj/eZzWBdSjNYcknDIFMCSJCHBzEoXdrcdGYUD0as038RAai1iFcTBxB/Z',
    'vEFFabkNiCpMg6tF8lZFdmby25Pi9XYEFN6GA3/g5KxV6EBTDfepLNc7RVNNaQqoaFASkKAfpounEkyEfMaSklA6iqlbw3UoHifJ',
    'pTus/A2Q1LnZwAgNBE7rq4VyrDujtMJH20TxIlPqyIlYJmSCXDWtdO4si+ef6+qd79mz8irWK46HWiK6eR1VLEyIqwOQMdVH00Zx',
    'Fnvghn1bDdRj3bvlLlxGXAYKaGSeWip0/zbJoWLGKeueszX/VBE8UIiViAqQt9rczVX8VAoPFTpWQP5QQcmyHEriPM2D5FCL6bcq',
    'Nt5rUUl0IujMtPqoOoDjZWUp2D8tI82W66VZjo/2FxvJci8FfqwUrpg79SG/mqEY4QtjflI2F7+xks/N3RGsLAS4s4wUAWwsQLpA',
    'RckDUjg12hldKXctIqN1uWgOhK6MYOYX38FQYlqpC+UEkkk+rkxUK2TqgAWkXlZfatvXvqhlLIvCKgiosrnAHPENCDTcMtAY+El9',
    'kIRvKGFpsyuI8rcJSA0WqfzNTBThKAERONhihUzqmjAjfQ2p8A5pOtk/7a1DEYFmlEYdBBlDd9byouAY4VVNYDBrgCZvUUAxzVQd',
    'R3j5UNOOlonit9w8axZVc46loOnMMtKwi4qdg4/2R/pwp5npErcRJYpVcWZbqUvFhmJ6bMtQQ7NU+ovKGvzfZnq+it2RPCpeVAQf',
    'RGeGleJ3JLk4ZmXoaDpJ3ptGOnGBPFiKq5c3cDUSHIarLH01kUYKRVcwwXsXYrtum33QrwGAQfQXm6P1wKKYUfDm4+oGVaAPZ8WD',
    'FpTOLKOnD4r2SviBUrvwOFtWA8uhK/kiZ7BKY338TVeehJtt9ZF0MYxyuyjTBrDpkEi8Zac59ERhwNVLodF6ph0OlMhRBt1cAOVR',
    'NP0qTaR34cyHD+LtuObIpOeIOYDTm0nYSe3L/arj4yz1jbx8jSoDC+88QqHXNND8SlmaX6QEjO7pmZUqRXZCUAWoW2XuBO3WW9fc',
    'bixd+lKO9u3t7G50e0mBAzykCGdGCo3FCvAM23JVYO3ZtNpT+U4EcxP2ThEgm1spVrCLnFjIoOMwM8MDIyNWosYtVD6b64TiU3Oo',
    'gqJPZ+XiKGo01mARafG+tFH9kAldugH9kOYLH+nUNncX6hgQZHLZGuCaHo1VuIDhFN4c050/cJ0RHDkCx4l0VTHj5KEkzihQNsBH',
    '3tyeYNpptrPkLqDtukq+DTi8CPAgN9he2Y3mVl8HGtGWNPeoZaT5y0jQCP5vRoSd7MhIU5hJVxUXsFZbz4FezEGpy4G5iM4Wdnuo',
    'SOEve42AbxdnTRWFSiiAjb2MpJLmmZ7OnGF/0Mqq4F6Mjf3HEsyK4+PQxZMEhlp4XJKfa5opni2Bwu2QOOs9HhmzpC4qkCbbaiRw',
    'EZ4YNEZn+8k0LggYOT6uLvS7ikkz2EQ8enKyNVF2AiwkDRCXrzMIGkdCxBJdmAi4vmwXo3YOLFIt4AWgCOlHNiOXgdMqN8AA8toX',
    '1ORRDvl2fyWPsiaWoo9iHosgvDcvcGZaDRAZd4mZi1vNfkUgRckXYMR8XVqM9FElgF8DFehi1suOZFBcTE8QLKYzy0wTQgUQvPkE',
    'pzWYtesRN9wDfP0AQYRk+ls7K5QIjbBDw7PEnMBPqk7bG3/iEhp6+MwksuaFYgIhZCpcWg2mnRcqUNYFYQV7dNQfYRlpGFSA+9ic',
    'BFnmZqfYlALrcJNeAwmchIsq99RK0Skx3Ru/82UteeBGql5SL37lYxz4h0TFN/hlIuVpCGb57wdh7Qhm/UJxEBE6Svp4IO9QzHVi',
    'x5FlKSCSympgfi3bF9QCUUmEfNNqMd9hD1QRBowSk6lW64F2giDCSl0wm4xhT82skzyPgqkFJYJaVt91h8dFckDAKxQ5R9S9udPs',
    'PDmsitSgkxZXo0ER5ZDzIZRkfgnVeX7QTesYn9KiHcyy2ciUw2wvCDNTWm2FGtlPZcfErksCC63QEht2Cv7qsbx6CEZ5aIbNzXT1',
    'Go2TVTVOzkwU+U1wDmUCZPOcswa56oWISDrEuEw67Fw2fvPAuAwY0S3aihlWaTabLaKUfrS+mui6z7RUKSDWtNrRFDgzofs6BuS0',
    'pft6ZnPFaBaacJ0meQDf7RYIW/PvhNQEz2dHLwadGYYj10wRDtcie69lpFGegbIFl7CP8X3mXf6qkMUpga4todvQvNTzz8o3ordQ',
    'GjpqrUXlwADjhKmI9/VkTsJvykf0EfI0LgLXUsxJsWNXM1GrIoWyheekFN9Nz0OxtAhZN7wBkJaY9anvag1rBcFUc+hzD2bGfmA5',
    'caCg9x5LUzNLqt8V/2nrSBwUdD7bWS/dgdMlO8kuKalTGzYjZYn0wYay8iwPpCXIGPJxYfNa98FH2WiWCdodDEwKYVD+9dRrma/k',
    'CVMrTYAqwLLe8/JCuvuHaHFoZshxYfbhjXYPKxycsvLzRgKSLGxPC1/gAk9urINTqdXGEwAyEnmCVX+YgJSJ4aIw/I0G0HZlT3g4',
    'K5F3wiv7su3tneoY1EPRyaUwdrcTZjkGOBRpcy+JcidTD15eGCuUNBV+qdOjk3x7IVsfJg996UfyvhLTYWLwcqf2zBSp067NLf7f',
    '/8Pp/Gu9hPXzoaJ6mQbEs/cSTEhvT3BtZTtgnl1Jku00/MF5A1W4Cp85zwLq20sJK9sB9Fx7lxp3Rj+9t0w17hkQH3DYW78f2E5C',
    'L9L5sX6hI+hZgF4dwdxkTT11hwVqMWKm9AZtu1k8d7F6r1px8AYtAOnF4l73EaFGKyJBLQbbSjnwDv0mweW+vpLCqMQG9DcfV0aa',
    'ezM2sEChDDhD61ysNGw5eyEDqKifgtpqbjcAl8lteCnH1S0q5GCOHiKnvNPSmW2lKptg35Lj6lIK7stFogSMOfro7GvtkFoiygUO',
    'G2FGycW0+v6k4eJA9QGgN0t5XHsIPwz0Qah2oy4VJyXyq9nn7Z+n6HXfFooJiB7C4oq6+FiitJXH5WB8ffekOPgj+G2yUOmbRopl',
    'JgYvZSYj43Sx2fG12wYhqiYVPTEhV/up7jV2Ih85e6YmAxrVB+EpdayOHbr9WBqPGkViIaxfn6IVqFlCtWyEapN+US/d/7749XU0',
    '2w1ErjMIkmwTBUad8KHObRTKh4f6y+uQX9h8U5p5XIIuSM6UFM0dRMNKheS35+W9vfnpvXLCwBBUuKRMZ6bVSPwjO3hZLy8HQh8U',
    'XmMzCq8XI8W90RKYJ1vsy+3+7bv3ugNRxkJcj4WhybcmpHL4uDLaEZgk3hovTJrM9Gi/vs3sSVOEAN/uUllf60Hlo3ENXxsaYbu5',
    'zg6Iys3tRJaER1KcYRomLckCpmHAnWdyatPqAHisAbQLoA+LxXZINksVEmF/A2Iq1mIuY7oPuiRRAa7g+wr2LjIAJYNDJ2EA0sp8',
    '/2fOICnIOszk3M2HO5AHiaNc4/Jy91rEUHBqPixtNJyQQlZkDLiGk6q5aBxhfg3Zu97S0ncacH4dZJB8XNl8elIQ+20UIlz2bfnm',
    'B+HyJK1BSwPVnuGFMo4/bij2PjXA75ghkjROAyX2SbbLMhv0voVWw5XlTNba3TRswWKZ1s+k6Y166vA1PQRebZdz5DkqO7sJnVlG',
    'uuO+BXTftNCXzzRRlw6CRfEYia5Uc7U5QuqENr2tN5SDjLPvzAIeBI9ojvcT4xLan7zV/jRTZ/ZwjgMI16fltrNCMysDsbtZUO/M',
    '3dwiNIivpypsLQz9q90ejQNULoN1XTDxdGaa6W5CGcMtLKe/Rr05QCBdXm7LR8TbDaTSSdeXg5AoMdPyU33S/NZNgHKAKdg2n56V',
    'jB7ywTFygSX5an4nDV5zBdjyAOxfcd22+lVrGOChkPMvi31Lo8qE9sP7SzRtjkAtgUrhLe92pbXCHb125uOz2oECNBPCeoscYWXC',
    'd4S69Aw8MJMNJZ4BxkyDBM+ZK9vADRYC9v4Q2tJ738FoxFFUOSrm49JG08Siq4mPC5sDBKtxTBxygtikNz/VCYPlZf8iCWsrkz8n',
    'Jtk2VWBYIKrR7TTVgKhK0roANHOwQ2qFO2I6wSq0gsv3r1BHVDWPvPMxXwTBTOy4RqkHvgpF2j94bm6TzJwuA+4oC4dVznm5rmnx',
    'PI+IuKDfudg75qMOHQJoUyM+djbnl0b1XCqFa8dh5IYhniz2qqG/3uwrHaAsmMt8XFxsBIrkxCjtXDAuqjPfxQjg8Ki8e0T8dGba',
    'ffyu/Ums8+xObq6HOWM0iKOScgyDnHh25mSn8JSQFtEOiRj7cmBoeSuHFvjNlRK0sjkGNe9ejk64nfESix0halCGl9bxzV1YBqMD',
    'JiN6rFAgYNu2GPt7fd0VFzpJfHEqGLtK7OaqobklMsDAGZotW4BojkQNs/Ad752Pi+fahZiYsAWaZ632tc2D8gzBuSdKYdl+pmeV',
    'rS4NeQM+rq6kippRgCN8XNnowSdbl7iGwZ5YGi/BUCBJpXGUTG69afj1WRFQyYbi1y/9q05zIWVVwjpltRf+E+l/Rm6mYQx7c/ba',
    'dKZogrObXV2uhQeipliEbQOLYYmmrzsUykUp+JK68vZmouRMtlWd4/AcOORo2d7Qh0q5a0WabctySCnObrEoNyy+KxUtB+BgAIS9',
    'lm4ugt8/abYS2YQd6PK9uTQd6vF4fx7JjGRXCXRBPsnsBVlpsEM1pTxCSn8I5RvrtmXbExpr5fKFa1h6Jpods0tL1zYaMreCdfMG',
    'x4I0v/EWAaWsyXwXN2m3svDn+CTIhVbtv3USuLhKIG0TFrdipqYu9fHYSR2XCm1p2wepEZXqB8laKScV8gbpGcpkeN9IxC6VvjbX',
    'EhfUdrxdvrwq1MhftgXErANPJC5e1VZZdZTVufg0rqwVuxd9btaf7YRs8nmLtkdkzp//9I8Lu1cjMuTISHmq5lB5ffwwl99OtC4a',
    'tW1cGUnobG6o67mdBIBeyvEweJXFB30VJDP4aFqoqpGQQLLoIkgJx2G7Gw1NutmjnZqP5nVUSo0ySDBp4byw7yYjG2MW5sl83qx2',
    'kz9oRdQAOKUL9u9HL9rnS/bHttB8yCUgA8lH02LEKLoiJbaSF48+MCFyBjxhU6OzuYnmB+zCRNlTsR/+StdHHcVQzmwVosB+Oupn',
    'Uz1Q7wuwb4Bzm6P5PFU3v0VKgJH9nVTjwlQhaGhFwPLSsFMfrS4olrQNF0AGkuckbj4QuV1/PJmlXnxFD5LFXoNhqeVgAqjcEvr7',
    'jtGKNtL0YFEkR+IZBa5MBkqaCuc31doXJgPlS3BSb3Rn503ZbEGvbmiDKiIgh4fNQxsdqj2hgnS/xsWVDrzogN3z0bYZuo4KKPD4',
    'aJtoJkzwZ0RM2M0XNZ5nnxvbIi10xg7Jkz4fbbPJwdU1yVKea/cnU81NffE7akYWJSXjspNpFd2lm7CBJLEsTPVFq8Pd8vF4t//8',
    'xz/+8rd//+v//uO//u1Pf77sgp7xU4k26y26JFBbKy3csJuwWNdLBrjze+qllJt/5MeoJKemA3gpwL+q8ZwUnhurPTZm6aXK54bP',
    'qbGu/7ssPEKTYH5qrBiFGDsFiG0BkOq29UBdXS4yLeXHnvpAa0Ji4fClz2weU/th/2drJq71u/D42l5rXfB+se8bty8+eBJZdu08',
    '27Vn1jpTXHpn55KPP2J8SONy8UFK6P7HvvqoNsEghFBFh+P2Vz9wSMtO44BD2u7h9jw7qktAv0TkLg78t/M/oDo3Y8ngNmtoSh0L',
    'HFPzgUMaiRuHtmk6u22uW1+403TvOL398pUaT4nwp/n4I7YHuD8mXE4/OOG+qTp8dVmYy9uP3faYa7j06OXyY3NVJwN6R8c9H3/E',
    'WEHNKaEFhxLcZ+nmYLvsu3l7ywRgSwRC5rg13l4jpoTSNaMFtRePLllff/DvDA4n9dgSg0UDNV9tN+9mwjjdnBN2TWbiirGWH/or',
    'g2gFJA+zE1Dl4g9ctSW224aStOfGqOyW79LyhzdnSe6+3hr/Z+Qpiwah+Hp7x5mAIF0RYtISf/DiY2DrJUjxtf2gufK1A7YbPv6Q',
    '8Y6YojUOheog3Xa5xR/4A7qrLQutcQ4/+OJGMgUv0ItzbX1ufYiJoYIWAscZdHb7L+gFf/tgQp2D+ln8gaGnY2wnvfQuSqzXb9tr',
    'h983SYGiVb7V2/d/WYTYReBtKoJgqIebtvMo4P//O5yEBFnQCzmlH30TpzWIkzoScyOuCD/4V8Y4Ab0W1Z17Lf7bn/72j7/+5X9f',
    'AwRG33FplzpoI6V8kvX7eVtHssiQzqZDTBFk1ePj0nRotkhYnwII/ulsYfjmuwaXNgy0KrBK225CLrs5VHlCLnuwUw3dnAZLGKB0',
    'ZluNIjRYRBqi2ZBWZs+qXMkjL67fo8YcloRFk49Lq5/vta9SgBqMCGtGpMjBTiVdKioVVRCmi5cxSMhImqxO0mSj1UjZJjom6da4',
    'GvFKwi41wR6PVp/uPiu2sugYo4BEKZ3YhkOU4wAI9OHSaLN4kwN+JoODLUUuktCZbXgKbqT7iiU0cbYwHrI/0jCfJg3zo9mA5AhO',
    'VI+dv/EtDpJ6FdtR78BAj5XW0fIU/yCz19GEOxY2DpZH/gqw/3d8yjFPerBUO2iqXl6Nv/Fqhqo/8/68ZAgaePfL6npqpMYg5EvB',
    '3XinunYdHNJ3fFxbqU76mTDz3Ep3rHshnOTj0kp7AqlLOhfKlPZ3u+z/JMkGcawO7YoeFuN5Gn100YooIlDkc7/1B1QlbNss8Xpa',
    'ZQ0If+gyHcwne72Qe7fEUVg+wHzP1jriKdVJibWj6z5PH33vFwUKcYvYKqGxCD8Sqmkx1rZiQVzER+N7Trr0iJ9ZofxjT31hOcQD',
    'Dv1sEhDPPZJZY1CQtoJzAflo9aQrOKKdB2Le7v3CUDe5JGkHSYuZOIk4gvCthwB11JRWFzwJMhc0WcVybrI6mmql5R64/asgL0ln',
    'C8uf7t//rIAoHX3vfFxf8ufXao8rQThggu2HnhH9NJ148c6gwKezhaXWte0esVz37dZAHfbUUgQ2U/Ktd3rUlJOg20+C7oPlHxSs',
    'D+OGj2ujQ7BXopBfRH/D8ICaQ1DBx7WdzuYFiSOCu/n9tLBaAH+BsCTQ2cJQ7wABfX0h35i9+wbQiCyXyodQ2azdLYbKNPaLUHkN',
    'UGALt8212lhKWBgrYoR+4EwZ7WcF1ghMTmrsuvcDzfLEXu8+2RXWYg1CY4dl8i9/+rc//v0//uuff/23v/zt71c0RABa+GXZwtPg',
    'iVNhiy3q/PeTWM0L91jiBZmYzFemTz/fawkVzokyZAVnlqneclL23MB2AQJ622qQBWsSgkdCAxGTgmn2/lm1kxeWU/P1BU5MI5Uv',
    'cy2I/wb+0Yi62tzsIPAV5T75KEN9bvh5x1RJeqFVzrBVoGamVh8UjWsSIai2F1OmNnufPL03B4ROuXF7qkZeaxURt50SdGqjeuSL',
    'BySBE6Yd+jBzG12Uw9IunL6SrZtb3Q/dPNLgtPejTo2GvvrtBYAWUKTAmz0ytO8CIBhq3jXbQ1DrWzncF3BpksmaG6kCu0+y+6S6',
    '/LqHxnh2sTvYoaIISk/NdpfMy5j114pideabV/pOlNJN2MWBWfLJvty97hKRDhtA0gW1PbVSkNRIM58JMlxgt7g7ZOCnhp906xy6',
    'NlsI6xf5WesbofHFc8mBzkwr7Ww20TFrOyHc1Ob5jVbBadC6Z7q1GKptNXhfDHUBcS6d2VbflHMqEbuSdJjafP348U5TTIMRTnmI',
    'MystjFRq577NwH3OdGZaDS3s4owKkfDmPWfbbuhi5xeeC3sXdGaa6T52BGiccmnmhQZRIBANCPlarNkc74MmUPN8DZ8980G40hZm',
    'T8uwfmr0eP+TIsiTHpYtzF5ajRI/JUDNNqDDxpz+e6wTgdpg6FrjJnhvr/IniFIB/2gGWUtptqVS4AG9XgeDR0n2oB+CoxjZE29o',
    'EqEzy+zUWs6UCuwOYI8o5tKt28Sjx5SGnHDIxXy495oqTugRwnJqDropRXqpiltvfAfhFEa+RrCeesktzM122AYopoN0bztzkaJY',
    '71HrTaH5kDOoQillme3eUKdGm833BUtC8vY0G1q4I5Q+HZyo2Kv53vdENNFF+BeFcKfMjNicOToO/cqdr5Ih2NWjOWPO/covr33L',
    '5hfTbcfbqGM3LwBuSAhC2+w3/fZFVCy4vRtzajUkBKRF3/fLy0y2nfI8hJyidA8BwmS+kL1jmVrFeFKmCOiz+cE+DtAtL3wPfvkO',
    'P929V8O+CE0kH1dWqv+4kazfSzru2NCpzVEEowvSxV1EoM2XMdQNeuJUowP5Xun2qvh5+GQBDvO276FZtJjTc+gMLlFAAXH5HncI',
    'FqczEaikdsNGtds5ztj1zL5idraH8/BFK5BUkberywXxy896acP6dNE6tIfuIdOTOmZK8lBxKfbW8uXho9YUIZbcl3Jc3eWgRBAy',
    'X4a4liGEaX7nobt3+73gjtv6lejiTvWcQIiowZeWzWuNmgJZWs1WF9qzXsUhzd35wejMsjmIEHCWNHYHiUU7zD6JEIAAjI+LOxxT',
    'bNv0ikoz2Ad7HxsLT7JMOcEi2JkHXXUizE8XHU1ZuaPpZequ2+g8+medXw6qoVAlQkzAqZCQmmk19s9e+u6Wi+LQBiukDF5QDLHb',
    'L1HXxKokjKtKGE+Nvu4v0Pd8aeQU4JXpCeju1Ai3o2YQvkU7mtUZ0S5Fu1gaEmHmYBxhjVkko3JehkdDs6m0lfmAcVHM5ebE6R15',
    'hm1OAFQynX2TQ5tqxBVjdssY+MBNLcyuRVQhTCuFjRCZj7VDureoEseEtIxBVsjZlxlaTT3t/7w783FxsYEs2mHdSG69buwpb+6a',
    'BZ0fPnBJtj+vmZUzQCUu8zeO3ptfSrdkegdXQ6TGk50bHXqOYga6id307LO5zhw4jyGzxMfF29CNnF5kRbySFZnaqEbOQrkA7vGl',
    'LIK56F5T/52IyrdxVLfImfr7aLExE9qz2m+mXGB/kTb3PNXNu8+2O3rK/HcakYXijy1UpAZKn81t6Zz2p/6ozL37YYs6EyMQV8aq',
    '7FtJ9ooTBCTZVl71MMsUXoq+mTGs1PXBCiVhe9Y6y9zPKIKhVY3e+Jk/YPH8enHu4X94IYM3bccqA2gtY+U/sS3NbWk7lBliFWpu',
    'Y4E98fxmX1GzB47Gz/Lpc7JfTkAHsF20hdVQzoCaX1Jq9XMj1avW0ObZIuNSmu/2q7xTjmqlNZkiXca71TrLj82IeBtR1V7J1OnM',
    'tlMVhl4RIqQcAzAQ1bbTbLwVHlYIHGyl3hfX04UGyeRXM5N/RTe/UU4kIjsRi/MhLL7bSK3rgZPTolRzsyE8bsJkt/7aQ16+EkyC',
    'Ilx2xqtA2Od2GivhU5LSxvoGde46BDh1XgreMdtjS2evQwTXbYhWXD3hUfVB6JNDW0/OY74WfZ3sWdCZbTeIzDOxybY8M4QgO/vB',
    'ju1a7MGI3m329qx5q+pKsaFRB7tjbD7YZhrmGeBbRHSWtWrPmbcToLlvy/d4TNsKZiD4tZVK24bK/KGZllNK0Re/MPtFpwtQE721',
    'DB9zvVj4q3PQnF8sIQP5aAPcI/YbV9No/SaDMQsBnFs82p4i9rQAIJPtb4ziM/mowChcdaJ3ao+tg1A79DaqBmvOze615JdofeE+',
    'VzPgp49fv+sZEHYKLToz7d5/USAoYecGDo3ObDOF1MIr4ePqZR7Bx2CLBYf4YkUYUuBEro3AJq+/nOL0Rt4wA2QeprWpM3IpEF4h',
    'gScNef22+NRKo5vWK67gpiASWAtvZEBIFygPVCXlMDc6c35e5B8K0lKl2Lf6y8OwnoDQFBpLIpU3NRupQl0BwDOgqbR0e3yNYtqi',
    'N8LH1TPqhHisULluYP0MwR6VY4paWHxqs8qfJ05N8lvZG+yAHhfn7Depk9SbGTZhCES6sNhzjoSckA5EbsCVYrsKI8Y9SQEprR9u',
    'wNQBxrVFmfyMNdpvcuC87MKd3C1owpnykjsRhRwyrr/1SCk5oeU2rN5rlxxIY+AScusLsxO6w+VuwzsuZlqu2OFy27CXLrPF5Q6S',
    'xaJ6fSNyGBWISQgVGafob5h9f69dSWmdSOvXP5Jmeig9OYD2fVsERYekeuhymwX5mRJXpoeuOYDeRJA12HNnyHWXC8Ecr+9pEWIq',
    'vGZE4apKP7xpcux94BWyFRQ2vf1ox+aHJOQcaT11BgHYCh7GWtZT4CDLKugBH/INq6NcqiQG8NUWL39MkkdEUVs0xk69X+wBR27K',
    'FvcqgF/F3UN3YxbBMzP/N4PLOjgYAqrK9uI6EfFkgAp7sb70heGjpmROkh2+sXzpvsskQp4B4VFZJAd02tt3oevsN3xmnfWOqDU4',
    'oVhZuXhDywm4PaN3kE6u9lw7prB5tXy5r5oLQz25XccG53rOt8yUQ8OANn8Btjg7+BiaXNCiF0GnR2e22WfNxoXyI+NThI1wanQg',
    'TUyFqzYRgzLFaltq+sPA+HRGtSZWLV3k/3RmOqQGsWFFhzA3UlwEFVSkMSF/l7z9Jgdmwhiz9Lzm9dfWon8JS3jtCRAte0HY08yJ',
    'V/wrzQPBBJu9dGnRuwQ+jQp8Jp2ZZjcZA11xF16Z5eNeSY4igfiInNOTAEHZogt7Bs5S3YxOBEqhkVLctpG1W39gTzq3bXURVpLE',
    '4nab+2g+/SnbnWmGMCSzkwY1oaxjWFqrdHekftv+IhPI6gXJ+iEs+se///F//vOvf/3zn/71/7wA3GMmid1IAPdGREc+EUAwzH49',
    'JrpF0tEpScezwZkhEDnIJDkqWX3PhkPmuAhYF1nBGOcPc0wcS99l3vurJxYqa1zBDiq6LBXl5ImJhrIDZOCqQJZBlDizUeli0QL0',
    'pYXFjX04FfK3yLirQv7ERieJU++gb2W3jc4MI42lrpnLSMJZmqXf+Gw0wqKF7SnmvhgJQ+aVCFshPi3YmmRdaKDN3VasKETxcXEl',
    'na514QLDQUbIG19INcP5JMyoKS8+0JCn7YA8QPYC8JaZheK89ZxqqpVTi3Q2t3nz8KSywdLuCpB8Nyx00CoE42nxXd7efTqn+Pqe',
    'MJhY6CxuBW03H20LncCNGTB4ZAN9NJ787W+fNM+P+KKLB9mzsFzuBqddETZs42UN0kqxS/UaBTjB6U6MNP61NcYKpMJpKzqbG01y',
    'm9jDwHvlhFxyYviTJppRpRjjNRzozHx1snaupoyWOQod7NL1wjngLRtFlRqxIyMfE833/fP9e5VQlsYXrxpfJiY6IZkcCJyhK0dn',
    'htFvqjhahC7DJ/AFS5bpbKXwruQecQbfZX4bdGYZKdcPNR4hzDAeSPO9Ne+lnYmvsvmc1TI6YE8Fu76noyY2A4zRO8xtF6D3kK1l',
    '6tPd+3uNB3Uie+MWiyExOzyqjlmpZnSlIDkxevfx7rPeTGl635zmn7Q3iGgTtUJprTtbqDwZFXcDA2JiWoy5AcgpNB+Af9LZ3OYk',
    '8MLAqqQEXiY2CvyZKzppdWJ/ZqHycAg0NHnTzGDoDRfKmcVXOai6FLkIWgosm0Nrb5A1x7fFnQ3sf9S2gRFdF08/Aj29lOdUCuZs',
    'MuqPIHEZRFKkGauUUhIhYLjAvKHEEi3XeMy6BKGODn61FAygywZdj+1NQwTH2uAPCRchM0hu4eWO2ZZtGHQZBisblTJpXqC/nN65',
    '0N2dbfbUB/WtRCDPHML8GI1JMCYimkOYyUfz5rTYwxaXVqDcoQdt+eBDLqHyjzuaZOnMsDnqNqA02CHAQGeWnYbUl0uqNi7mkOJj',
    'RJHBgxgqJmMc/Hr3+fE3xW3CxccIRgw6M6wOyRFRk0k5L/y3X3/9Vc06NPx51fB3tvimxcmKJOLL6hp77oV2bOReSnKLlUoj+0KB',
    '88ZH20Kh+jb3TigW4mLF0U32BT5uFOmDHoNlo1iOsmi55LpadG9mPkLKmEXgW9vOpn/oTPBIEgUorNL8yFRYnY+MY5N8oI1l+wqZ',
    'gjT/onFl9mh5JWJsxCfWGNdHblN8Jdokpx/P6BcFJT2PHqfwLuTCCwPQikjQzYx0EC2iAVGJBsxMvtxHFQ+hSOxbySuboR05Q+nO',
    '+fnqeoH5BLUYVSFfmcdQU9pHFyRYCX1l83kv7DZ0BFOx9AWXaaNlpBpofQSzREW1KKTuDatRWpiaiKmhE7m/0K0vNHRyulqFjS1i',
    'LTu7qCfEjUdf6jbAM4TVBeI8NfpFxx5JYo/VV3r3+elBR8doV/So1Vk2Kqbsl63Ws+fRRFV4ZjU0VSIPvMURRbLChtX7u493erRW',
    'Ga2rZxoIY3rD92VSWlbEs76vDluyaNLjVWyudLaMjsV3QffN9/azbuRcdG9m8/X13ePdB8VsymF1hluUBIY1MRyCg4xBkeHmtGoN',
    'v6GG3hFZezCZXIiwJlZj51BA8Fsa4vJg3eCBx6bJ7ltX036Qwiupg6ODv1lJ5lw8lyoxn5L4o9aA373YAAlHkoxJJCnsajEvphpR',
    'AtX9OEBHMrVZk2Qkc0NqPYa42jdGjm2kDy+KdpbJ6JAigdjCak7plgvfPcGjY2eRTzozjDTzTwcLUnb8MHRmGGmxqCLEJptDT5eq',
    '0VtLn3ZjtuHqBVSX0XYcTCsdaFzkb+dJUbOG0om+jDH7lSiKI6ex59ZnwH+n1HrEGtioVQGMX3/9z//1z//8tz/94z//63/88d//',
    '+s+//8eVlLWGzcMhlzalzW/ZHjTHzU/g9XNupGoaHgHrS68DV8tqAt9Hon1XVFmZKgcoixJHJOYIJt+BJMbK/ADgBxETeMzp7Ib1',
    '93cDvhsJXHfFDVmmaa8gVnC0eg5oOkB+ltmxB6AplefV5YZiDhjmugCquFpg2+kOUlku4zVYMc3eayIusPhnwFbobGm5t01Vx9XR',
    '4Hjyp8pZXdNQKzFG9INl1HoERGpbflYfg9+KRwM7sK623YMib+qZI3Tf2e/0mWujC1OtpoWmjJRuzZPdBa+vHCGPtnG+eexMqLf8',
    'igOtkgfDuiQgAvLLtumX+886vECGpN681S+PahEHPRofb5hdeZkisU5HrtjC9w9l+THGdokYLtSfwLmF5dcYcHWyC+R061aVlHwu',
    'wvi1U1UtzL6vpMEsu9d3r1WGDxjiCAbqsjT7vP3zFL0m6Bedh1pvXvPzDi9N3OAhx1t2T1oTWTKlvqZbL2ekegLqpnleTCv4LkxL',
    'TfZUHfBWfLxxxfuPHzU7ARCc4Qpfs+2UKyTCqny8YaYyYPQq0RcaMxK1aTlMNVNUCo53twi4tlvN/teP735VrcMY4N3dHOCqituY',
    'mQ7cQJsP0VZWT69VwIsySQb5lge5mmmp0nwNeeh0+fYcX9uGim4qsqPdpA9gudfsNeRAIShDMX2n7jPn49JwZJ1Cgd+BRKe09UMq',
    'hAQwoPgQyAdZVm8+bjNRrW8NAP0CfH+D6LppPPYz8Za4hQXACrTVoqo4MVu6qHoAuOpWD/nmt9f6ZiPzpufIpaUWl+v4SGwrpATC',
    'sbUw04X3gMU0e74edYQsDVX3VQIsF33Qm5O8utG3794/DGiCl1dQwdJKq2s1kCe0W+vp24e3D4p0ISGRFlPJNw0VVoApN1n/DI5G',
    '9H1tqvm9nBCou1urhm4UQ/XBp3jT6Le36vk8Spd8vGX3SVe9ANp35dZoefdWBWMpQZwtpX7Li3738Wmf9iWjOY0IOHG2srzm2AJF',
    'zEK4zPCgvnT4dZ5ti9uk5Ah1rLo0VCXkmuG513zTcx9b4mhrymjH5XRCRSlkYaw7oaO0Qt+85jXJRyyyiG/5eMPsqwIYZGG36aD/',
    'amG1YQwddY3KV9t35CAjlLZaSk/Ak9SyQKIcADht9X50W13swj8hXJtlFdz8dK/FQ4OT7hR3a6Drhrzmgfds3t1yin76+PDmg6rT',
    'Yd3g4w3Dh48fFMYqdoFw3Fy/x1Y+gTWmfmthfP94pwqKATDI5tEZvxoBuwZJIPAQF1v4uL7eyCsOyk0gBuhkZfhOZejSRe2T7zdw',
    'h7VtqIFBWBdvrYpDt+Kl6OASfOEY69J0aB1xQrztbn2IA9kfZzkDcvwhL2NT1fssRP18vHG53wYFH7Aze45nGjr/Lcv7NwrDUYX1',
    'iI/rK96/+aLQPwHMcUKb4lcfUOGgImGNCienXLv1EQcolAMejI3obGW393MGVFmBvgR1aFqb/rKv+4LzivFmRKsbqYLIQKDZKCxd',
    'r/tH5ettW5PwKYRbY23vPPWgo6Y6KZO40tnK8Nx9GjpeUOg3g+FfVBMpWFUFQh3qauYfNIGwW7SbkfCBixEJPnBf0dnKcsijcgdK',
    'ciDd6Xk1E1W7K1VvMPdbgbZZ76s3u9ezwubnA6+VEVC1teH953d3muhaVM9vpoyHdlknuEyXsLWtU0V7zyw3xWN17O3W3nYsvyW5',
    '1ZvO7d77SmsVCOUre3DNL3MaGjxInpiUP1Eaa8v9TTNKeqqPJXTlsXeUul9fVuEPN9ePUS1yXD/pp7tfdZpJAsZbRu8eP65grKad',
    'or/cQg2RHxXejOUA+KQwX6hSuB+pUqhSKgX9ziMbdtObGsupnAYFn20H4/zS8/ukX01Hg1gGOHj5/XUPdMHuJotIWtmpCm5+lQmH',
    '/JL0JdiyldVM/nygZhW6vl0DxzbcP/92pxx6O1DHxbi8our5Kq2I9G259Tk+DzyVoalGb1/86uWoSjVpQlTOiTEfLNV1l4aqZyeD',
    'LaTldsvL0XDT6ESQcUcp22ZKiQaMJpWTYrUsXSPNaZqkN8wV0S9bzSfVYU4FtxKYPI09gZaX7uahx1y4Bmu+5RyNuNoouTu0i9PZ',
    'yvTnE8G0A5xMCKZNw1HFjkmc4SLdzm8cML115zhE23haX3jsOL8IBN66poYEb5sy655EXo7pbGU5EMcGIUkJ9Wben1IHdzvLNeeb',
    'cLhlt0ORPSHSEuN7uH3Ktx7WpirTyBPr1sU0UW3Lgnuuwj27zIkp0EkikVjUz1ymnshSVyvAH1S0WSXarLfudOjj9+2iB3/L6p1u',
    'wgONSLpZmBig3VSRfinHW2YaUFMCnKItJBbd+FWGaucNoDAD7maE8N4Wt6xc3MeH1w9afSSJ+sitafj4q/ZPpIUj3wzFDmQFGd0l',
    'HHTS2dJSYYdqcMLxgTKKW43rkbBgm0JYKDpK6EtUwgie70D2CNN0cstNXHP7FheFsj/eGgUael88slN8vGH25YOmdPNC6XZrgD89',
    '373+qPmpmiDC223LR1XPREOJRH611NVGpRFWmcsSfLw1q1Qeldk05HjD6Lva9hF+1wZ4UVxubRrR1Qo0Kdve32aZPd8p3jrouUZQ',
    'cW8zKi4NNZExHL4Ybzp8GkUGSRMRe0e3gW2me2JEm+BmOeJZsQmUJCIUKd8a0QNv8naTIOVjPzqu4/2BesKjCgmtouCX6ZADC7IH',
    '2Uv09daopurns4ZMS+B1swyyGSp47baUFVGgL7cNdQOM0MrddA9GSVfe/gJouOhsZag6VBooEIRRq+UlfOmrpjgXSSFRIootr77G',
    '19cKUYn+6iCkF2210e/gxUAiRjznfYBot1sWFMf2mEBN86yrl2u89WK/qnXGeQaL14x9dLU7HZteuMc9YLDS2cpUd76EV6LMWgSx',
    '0ZZ5pgPLNSdtOzanZbDw6/PPSn9ayDryTtZh2qldP8C/8OhYpLOF4bc7VWByWSAl+dZ8HBi5KTQhxozANaa1L/vt48AyCA4yJ0j8',
    'GFam3+8UmDch9SIa7jmv9oyBbaVIYcll6e9fXvLzb5rxhldUh+gbqvam4RctTSM0ukU6t93yZlXLkWuCfwc54o2c32/qzZYkAjDp',
    '5tJ64CBP4hbfLE3uEOFMLEBMPNIqwyB6XnqMv797fPf6UUOZAgi1XLi1Kv/+oEq+qYOJmo9ru5v9Utlju3XuUnf2yz9XQ/7zv/xz',
    'C4iywh4UQWTexCz8yz/7v/ftRlqpf1HdLA0NkPUW1PVCV1PIc6UVPzBfTnrh6zb/VkW6GWdNehVp86ckWPRE096X1Z6zOGsnkNc2',
    'qxqBoMIL7wnVv7iJM2w7bC485eEKsS4RiXpdbSOHzrOUtrWVShyZ2JXzC18I/jE1v7SfVcLCk/MYaF3fFp/AwJiF0ZHKhp0lB9Qm',
    'mF9MwxPye4tPkMovCz/ZYm53Dc2Rm9PL1fhkZOUm1OitQ1cEfRopGxmZq6USoIFKeIjIIEA817ZUhfwMcc5YuIMn+bK+5oip7pCj',
    'A1VxNzzLK8G68p2FD3CFi57QubcIKrQWF7XgU6fgNvpY85lAvBVQtdyWpopiPRFu7KUcb11Sq6xmB6YSOLJm0DRjTE/SU7UImqZ9',
    'il2qSPW22cAhgD4BARBGA+W407SfoLxSvcrp5oUHLK8vsqLDmY65+aWthuU6CEryo25B8/LdjoxD21U4DQ1NKTpb2irmoesmjxgj',
    'rwfR6z2XWGXP3jxxln/ObTk7NQS1JzD+8PHWy1WAUG5iA8a2LsLTq+XO+nJJCueb1xulSEX6sYDFPRltEnN2+xOp8cLwm5qavLqH',
    'ygc6W1o+P93rvjGgAnO+OcdGMCg+R/K3X+oghOo9Ci4uiqzH+maHJtpAagYsQY0lqLjlOjvgCkNAtoGPN25Yt+D6jLxbTbLEh/U1',
    'NUBQeO+hOuDLelYf2e9jDkJQHm5+GQ3Zcy0IhoKlEb1brmIKe5deVZbokeONS55Jn4IwBCE5ujYeAXRNAHS3R/0BCpdl9eP9IVue',
    '3MX2gIbjRdp3SP7F9TQ9Mk8J8LbCsXFuOYYHBipReubjjYcdUVxCt8jHW4Za7i6I3N3NTXtUYGWG4pdXpuKblmq5zaL5LqLly1Gv',
    'gVxOJCwCerzzekMamPIbFSmpP5JNW81lbar5efkbRnCv0tnScgdJ+VepNW6k4uONVzQDO4FKy6N5wPuydM1H4JIoad2cpQfpWRar',
    'fSnHG6YaRARUVskVzRxrL0NtvbHIGlZur2EjpVco0sUhgovJr201/Kijo86BYviWe/Lx/knlsntGNqLnenOaabb/bXHnsdBCvPlR',
    'RuiS7zzyBBYinOW27W9DGQokWe7mJUfis1Lxhkot6QcsBzHcGCEjBUW7uNxcBraDIt1HfLx1Ua2UKg1uYERxJS4X6oMsrribq17O',
    'i6HGoeQiwlzlpt3IcwYellxvD4KB7axKZ029HbFoWEgQnBUfb9lp3YEmHQjZoT22h+WMHkAa2Ib87V3ohNDonmXxuFEGZ2tzBdIg',
    'AgVk3DLDF9KNBWEkYIsoSfPx1k2PmIlAoOJA6V5av/o6XDlo7iIJn+rt2TmwZ6DvBQ2vqS9f0YBIEAKS5Ngn8qUu/dSRO056Q0q5',
    'easjwqCKKqYL0qZfl/c7cncI6oaPN656ENVtXPlh4D5DsJaDd6y/R1FQ5eOtqw7SujxREpJKyyXoSSnLJxaJkOOty6n6e0SDT4gB',
    'yI11FutUgi9I+4M78obpg35GbJwJPnFOcW2qRXojIGrZR9FHWG5jmoEvBFE6aMDS3divdVm9OPgzfLzxege2FGnd4uMtu4Nmr0jI',
    '59uGB/kC4S5K4EHxFn7zYj1UZ5Ht8/22o3mgD0TKzreb3v+gYoA+/RgCBv06rtIEMUn4sgOUVPx6FBwqnr5Jo+FtB+FA9dcEVuNQ',
    'Dkxp7aFqdpogJCF8vHFVXdbbRkCWkXDTR9CFMpZwR5h8VVE1DX/THFhOVBmlzWX5TbS6QZLIsQf4bm6dZj6WvHznaSnU3D0tt5Wb',
    'xStfJHYpN4OXq6ovoVgzBO97eFG3ACSuPu9c7CALHXEvjpyQVnu8/TcU2WB7xS0YPhIw1TPEsKy2gZnCrw+d9YFLSiyZEJax8VH3',
    'gKAPBKsuFCRQ5Ql0XH/9X3/8+//9l7/8zz/+97///Sp8sN1uZrbR1F5RKcUHbowps98fNX6ld2Pv9j0bUKnn9YOOuRrq/3xcmh3K',
    'S1HKS7vDPDfThSVS6CAHPRFZD2kluwSo0tx0oAQSVZ24q+pMrJJW+JAm7bh4LkUDRBEg6MIjT5gt9GiGkS53NajhQCsoB1csmwGC',
    'XgSCvniUvcDlCfoLDEvbbMgR98V4bUNxq0jNu6ia98xE1SSYs0sCt1aR2JiY3GscJ6hhJK+GVOnM5P27z9oD2KbQReVtcW/XOCJQ',
    'Gyuarx2v980l61LXslnZFr9OUz4RLXWkzJb1fT6++VlzeAOKVfYa3czkXg0E0oYEV2HblSJnVoP2MRCXNe+Iy4nF4w6hqgl59IJ3',
    'XoN1FV3G85DAiL1BD6Jb7+Dxy53GzWVsHiKLZF1p4AsCWXgAbWOwxuhe8duCSYeMRkODC+kdWFaq4OcR33uQhvtsDtTvTyPsxHNP',
    'E1LPhs1AELQ5bkkcuMUwnVQU5QuJCKs4YlPLD9cRHpOwB6ZAd+pL9KaVSofjs+L90Zll86gpJURTQ3WUz0xG+iFRU8hg9rI+1Gal',
    'XoPwXJW9DW1ioeZeF8qhBMX5IDR5E6N3d5++K/c1U5NDCo5Qe3RmWqmmV2mUiVEEHKxh9FplYkMHhLwxAI7ODBtNpBSatMe2unrf',
    'mguJCzle9Ejg8sws1OLgxQNIHuG1j9bjDNXk5IS3w/vFVv76o44z+D0zZxaYTF03rR4VMBJ4Oj7aF9LsTFXCoJ1ndWbxec93t3yl',
    'kWd+UeG6mxjtJRrmDuEtHwj9zetOhtGjqmA1yF+FpurhExMlt14aT53QGHuVBMIxsVFcxzWAkKNK1bVl60KKvKlX8IMKBjVBkHxq',
    '9G1/CQ4siBG0AUEajs9Gb36+/zICQV9eAaHGJzrU2XEh16pfmRxFhnICw1PolsWzIoe4sPNJQ1Lr3rJS5fh0gQ6k1Z0NZXgw7ILM',
    'qRprleZ/kmJ2y4sF8Y2qVYWCiJ5BCS1Zy/vAvxQBvwk1ekWsMDEauJeitAzH1Vo9QAJcxYzupSx2xxPrUhTWpbiyuaIHGvUGxxdE',
    '1bpFnnGLhkMyjfSyxrDdDv4zZ9s87BT/WXRYcox+dW/PunbOnwegNTozbLT3D88AJCvZ8pIGSiZEWdzRE1w1VoCRjSmz4xZaQa9U',
    'MYb/QMXUOWCQo/n8CmQRiOMrbpE9Mwf07Q6tyww05xeaP7cYASOqgpoAcG9Z8IGQXJ4bKlwOLhVDXnjyOwjDMz0qwVQrKUkkYt22',
    'LrPjL7ZtR6iEvOetjcpWc6sT+CKimQ1dGL5b29UouAWKplIWz6QpkrxoEoG5XTrXJiYjtgO093y0r6J7zvGKO7pCujUSftJODpgQ',
    'akTbsLF6HlmUIC7DR/vGBshIIEgDhDhWD6N2KLhEpDnJ7ns2XtkBXdJFJyaghS72bDzSe4WP2yJUuAMv8N+GxTeFRZGFOgUB0Rje',
    'oYavNOkra6qvbGIxMB45d8kcglirWUaDfhpCMocADVzrU6NRW1ukw/zim/786Un5OKhfBWFFK5az8vODlp8Mwoi1q1PNTBQrGeB5',
    'zPa2zWljcmoWJaqS0u5bNld0m258aqwFikJpi+gR1y9mtAbcJA9sW/I7+G9ioSmTErFNFxKYqqDZMz7MiM7pTFgaG5qLimnzy95u',
    'FYogRdn37K4aC8H9w5Oifa6gfVZtDROLL1oHIAhUBJ0ywbjKTnIUqV2fs7jbGhXh7hsfdIb5AWR22+E9KmzGZBjYjbDVx4qt2Fk2',
    'HwbO7YqEbEl5sQd/0KzJDSLgrS8MdlBQ2qPR4Mmvcs1yjj4euEguzP5+4e0pRA9xAiYG14judAz2lQYsD6eC4L9Vy0CFiRcZgBAg',
    'pWb54R8ftRAp2rpA/euKNbY1y1EJYEdRNcSJgVrbgyiheXQouGZtCB+/ftJjABomBbTLFybciZXOp0oCCLofMRhj7YgKCtLCFRYO',
    '720hxZmRpiNyWUI+RdYyMVFMRKgp+qGmOLHQDEQVaFSHHm9nZo4+PeitpwBnGUoMq+tc8VBh+5iVF+sG/RwiITOsNPtHQ7rbY+hU',
    'K22kpV+2WIcq6y8TcYZQ3Sm3bGz1O/mPf1V7lhaTBmIk61Ia9FI4w+IhxxS9dXsDdY/zcJNiD9AwjcmyeqeZ5piOxEHo3cz3aphV',
    'FgqFVFf+wcOQIE7CmZtWBhqgDrQtytDecvgOFD08ZoLjaLHkaj3K41sNvclClphXudeB0SeKzikAh8SxMjf6skUXykvs0vLYV9Hc',
    'SAHkhXg/AF7mirGMaGBZlL045lVe7wQqA06Z8k7iwllu7IH0J8Mt3ayK0MYYZgNvT+K1KoBxMkSrdjSgyGhL5S5wQd3SmWWmiXd8',
    '7FJ3488WoxULKdzZFkOK9DoByCiTbW0VCnNWCQfDWzipZpCGhVUQ+oOaG9tALYIKXoyLnWknkPY0UQkvswIjyU7HysDHhclvg9go',
    'uVhEW8QrPp0ZZm/1RE/hAgha7GAa/EatFZxTq0ipOSsNu/Pq/Og7G/h0EmS+thCCw7vkjCXlUbVxxyAtXYCrBWcMnMcnJR7Mwa0c',
    '7VvTlD0VoXqWKqI10ga+niIMj3w0L/N09/Pd492YHmP/p4aVkZK2jSINGcNq6X66V8rGEtVth9VFBiRiA91gKkHWeyOn9vRBfZyC',
    'okdgpEQsVtHj6cOjSqojMdTjymUckY6ks8d+TMSuarkXCq4YKeW0vbZKnLqV9KyKlR4blHrDRa64YmqHbFkpiKM0yMnWWqzE+tMf',
    '3mq1VV7jBTvVizXinn7VKoAIJFtYjOsDgtJHYXsAloOYXi2794o8gaNoUUPdXGHrhQ+KxSkiGFjH4Bqm6UmB56UcFxaaXEmKcx6h',
    'QHVWaLPjMjuhjaiDbHOAqdG+WZCMp6+6bcgJDmiVKH36dvf4SZVlmjxPWz7PbzuGY9tBmPLJibJct2o5mkupJCd0Q6uM306i5Klh',
    'lLbtzQdMAH97y+b+g0LRggswoIeOziyrh2tKwVe02RMuh4IVy5t9vt/dxtjB0YHwobRofFJNuRSlYB/DCm81si35eOkDE3SudW/K',
    'D46NeXU9iZqx9qF1byeIbBZavbzYhjU1U6AWf7jPjHYI3dqHR3qliFSCh8ZsqN20+q5x5yiittU2NAJ3uwB3+yLGff76qDb8zWNL',
    'AkhdfSPlAAshJLAl28qVLROt5YZQKAJZ0lI0vqqmbCoe0q0pQwDXmg9fX6sXwO83OgEgWBN1xxAnyvWxJ9JaYZaeaqyjJwFzNMNk',
    '3xdfR0mRl8qMltu9cc68WiW0EaVciA6T3jq7ZSVZGeMDJVO66HMmlrfwzTJTbVrNpUsplYuPlv//6ygJByR0RCHddH9H+qbEqdkC',
    '7EY24ZSauylGrPEOrR9mrK9pmy7IpLCqHny711Uq2YjBtuyyNU53SHcj8SgmSnaeGVpyyabRT4qQrHghGMDaU4MRSO4ocMpdMBis',
    '8tqznRgW1yWYQCLo0/FIzuViPZHmZUpoNM5gcreynzvMvG/+dWdpgy0cpndw4Sc/G/3+WqdmpXOyrgrxO7bcZxJJC2Bf3OKTQkCm',
    'YlkdmZQAidv22MUy9/sHzcEn7QGL0Ol3dYVU8wX2s3iam4j1LkFoQktOjLFYf2nKtJSFBbkCe1It4xPNEiWI/7/Kzq05jiS50n+I',
    'pMX98gg20U1MgwQEgt1k26zJZqSR2dpKazKt5mEf9r9vHD9RFZ5AelB6UQ1k9M6qzMgIvxz/PM5EcbO3tItM3ock3f7jqWcoFfKb',
    'hBjVOA1ORPKlv2MNseVxosSx31t15Ffq+IAQiEQoaR0q2dgNXqniK5hxHZNpy/iyIxYYv2Icr8W2XlfNMq0VUvg6otY3QaD4r/bI',
    'C0hp7FDUjHmcZGPxdTlq0um/P2jivZv47XK+bSn+0UtR/Oxraj8w+/n+4dc7neamxJaJsPxarGPjmujVxIkgKWljqSX1aOkNiTWW',
    'jMhvbDiW7WHobZmjEyh1wl+W1UG6zjczGmHCKzhT5ayssZf3DMF/7tW6J0uHLls5c4L0yGMwjV7KyqPjsByW+PCXaamyv/1Sf5Yj',
    'seTXMv6rlRL/RIq4ArlTw3sxr3VVpAfkm0TKH0hjiicv3JXF9F7VHMiTbdHLrLNs3hCt/O5ZMhaFBWz8ZVnpTrnKtFDiO1Od+asO',
    '0u9KsXyuHPrXo2l24ETNqd/nlaSFiNLpERbuGhVx+Ms2WwLhTLGhJ/GhbFbUQWceLvx+ShXra6fMhEr5FObMoPNw4Iwn1XhUjcBI',
    'KPMnTtPV6overeZ2da4pvJgolbUvUsL1dFD9SSvFa2JVwDhXGRKEnJZHRcu68wft8xyBkNy5gv5q8qA79PxE7+4sVAwRobyaWzbm',
    'FxVr8S2tcESgX8ihlVEy3ZnPVo8riXAYY5RICpGbZaN0v22S1ZuacXJmci0cx/Gic1KsZyanZvM6z+rLsWTumuSKesmmzVL9li6K',
    'i3E5uQnF2viOo1qduMA9ZDq33lw+ShpFKk13aXcPfrp5XLuyqwzxJX9RrW3yoC32YWoUEpMeyVk3QTOx2mwtaqnu3qCDKBXDTTGk',
    'aeziqNNW68Ydmi4i+3AoIWnRMLn9oKaNjp2KGaaQdnvkEmWW4VR54oMTmp6yb8U0+pNO0TJdVPrurXsJu8qRfdXZSHC/4lwNF7cR',
    '4d6j1LnMXeSgsOwoMiKnMLyWgFq/ZfVKYSmcIFkS4aJMs0yPAkj2zU59t/1maA1kzmRHyKd9N17IBlPiYF+2wqVUrI1IT3dsnZlH',
    'TwVcSqazeRAbJso6S6rbL/hV3YjJqCtSyguxW3deyw2Tl3CipkaCZIqm0Sc9Y2EmDVitTd1ZL/1Hpcm5rFspYYSTwsdr2JUXqR26',
    'K4avk+GTWUYHkV6VYWXz0757RzSWm93mbmui3sQKFy85uQXV2llPJGqus5CemY1P5pb0Qm8mD4odUNV6TC/G6HFzZdoff1lWDxr7',
    'zFHigSFObN2yWlI1j/iQskAO7HDeNFqyM6i2nZgFnmq992yaPSsNCD0VwDgpgrHuhtaEZUjcEM9ydlJN5jdUr6EPcQ663jq+L1Rh',
    'VcCAnbS9cpL5PmVGVU8GxYilKGY2NwqtDUNiIOPmlSB6hBCztZy0COsaAbd9APzp4eHDrVL4uMaOC9+ntsP8bXpezZRBbw/twwS3',
    'RpGX61M0am0vn28enu50G+PMAZe82zW1dgtzUSQed8g0QqgRrXuhB7eFmSsLRrLshHl1hoY7MVkaLLSR58jcn4R6LUZrpWtolZ+t',
    'AIXo/2BuFi+mkckSj2QD4i/D6ihecnl2jubt0328+faL0thNQmlOnLZmRmsv5p5FCQojX5DQzcPqOPOMjixHkF44d2dGR+GTbCzk',
    'yzLj45JpeNA9xchaPYHgPppe3UH45Kdo1xui3VMCVqBaM8WtK6iESIAnpKlIFxVKNf3uf1DnKZEq89O+0D+o3LPUOai7wx+GxUGM',
    '1CYINrP90naHXwqLZA9jAxX+sqxuNaOqMuskHyVb+8sLGFfkMwrFsz/UfEcOkqTZHCuf9s07Cn8YQ3DAn7PPquOkLtdndqzvXsVX',
    '0p/IU5RKwhCTaXdki6XJFtst1y+3B63nbL7KbpflPUiGfJg0m1Db1uYgGipUfLSWdnf8xdywORmvp/2VFLKszxmVyXMdOTNZpSRA',
    'YZzUUaQ/rpbh0/Yeq2mlTuwk7kun7jM220gpgHxjtkU+N79JaVIqBu6h9aDjo3YzZXBghMwYJ/S8e7IHsUiZCPkitzvV2kwrrWSW',
    '6WCFyUEXbButl/HsH5BbELp14/Qgq0Tya2DlesR71oN9qa8IgfpD+dzciSe9J88grwi10dt1AT0mbU7LinW3IR+QY8zDjh8W5zBe',
    'y+iqFBje0AykUpYqEIQ6ltVBKzCp+ePeNw4qtcwORfwovjzRxtTzFrPacahhRw5JadQVdnNb1jVsdNNQKdpFkttNv+8wpigGCi1S',
    'ntgLw+ibGtbbZyN9b223teh6dC1EiwSRWpRUrBN0laQzZk9I21REyByymZ5Q9eUwbjmbrRIqMZj3YpYs/gvosTjRY3HnfluVWCoj',
    'JM2Jv86tL8XY2iEtGnEWGs3RwNeBlzF+8UktVnYetuAw3DJj6le12BzR6oOiPNbBeKR+bJvBSme8xpT14YQJOexdBbCwjOeW/cZY',
    'Xbmh8DsWRmBIEDo07Ljw//n7v//7v/7ff/znv/3bX/73P18gZT4mND2gswv1PQC86zjfyum/Pyuv1pkTCW5Oo9iZHuqkodTLVD7e',
    'XUnmWaaqUBoX6JLzo0rwfWP6gj02Gxyu5/6Z2aG8Wqlpqle+76nFT9p3nCqJco38zk0O1dg0q7FpZ/JB84PpNLaFtjo1+UUzy6mH',
    'dJWAK2HRnBpp5lRyUauZGK2cW70EgzGCCJwqhr9MS9UUMiP0vCL0cxOtz2fZLK0plqcmv64llAPHqvOO9JCtxXdzf/+gels7cta1',
    'yOrJ7JI6tfp890nrwcLU9ITt033Us42nW7b9QYfRQOyZU5HeqcnT+2NgLop+KsbtB6vKw5SXcH7MLC5bL9/N15+e73RGqaTLfOG2',
    '+4p6jFAFQEtGf4S9zWGG0Kyi1ry1+ab1z2Xe77K74e+jei0mDza13TM9KSb72mcjRd8bquFEQIC8FZzf3kaDweqMpaqrW5sjGWym',
    'GPa/SXUgdb6tpW/f1kPx2UnJaAl4Tw103bk6DsipbvtA3x/cy8Y+/Fa2l9GIquDmOJ22e4P0EKbEtjxHGbgn9+LUSNWQ08zjpLo9',
    'g1YNOUDELQMT5XNnoif0kpm5/ee/K+eqznJX3T7H41Sn6GdLzPZsfL8bqHtmsErHIkbh8Vu2y/inn1UTSPeTpR7j1kRtM7Mlqq6W',
    'qFOTAy/LEcgTeci5Yj38F2XtPNMV2xfmMJOqdmIruieLRJChp1bHsVJ19inX7c3+Tc26zoUjZHPZLZyfvr9XOa8e2XctnzsjRcIC',
    'yhV+nLw3rXjrBykWlh8egXQ0OJYHQY2xrBbZSoj6YZL1d19PKQJwtk1tkeztrWXz+z3d/awGpswJvGFN4D01+v5BQbR8mJLasHtK',
    'Y4/WORvPQIhN65KAOTX6vGpAXjTvHabXiVSnNgdVAFTyVeJ7+dx8P41qqoShyufGRLWC9Oa4w3OguOtmMHD7VbXxVa5w+dxcaKkP',
    'IDarUgtLcpTUFiyf9JX6wJXZV1W2T/fAd5rHadmepxrw5MqcnHnFO51avOA7zalq2yekxQ2O4c8lK8LRnqdG91+/aS71FHP53XM9',
    'AptGhMgzcu+GjMjhTvWFhCkFkM+N1VF9UQP97DyLg9Ya0uKLlNnynrbb8S9PN6rLxeXidehqGSn4Ywa97u383Jh8/axfcwGQufmW',
    'myarfi3RQvESduIvw2TJO6RUXtk+yx78FkwjJe+QDve37trpbtkceVISaxVmTH01o88jHapQtEIW+mzLO7V6UAim2AVWU+I24Pqo',
    'tcbsxXJb3+/leLY6Z4BtfSYlVoHwkhi7zmk2MZnPVUtPfJ7dtlON7q0ne6fn4fqZcfe7b6flKt2xVU4+NyYa3lQmX3ubt1Aj2+DJ',
    'xfomj2dDuQqHSZ1ZLeATKFdRehtKa7tfc6KlmQfrpEv1al7tgHuabE+3TSj8enP3vJIDvspE+57I6G5mOK3HyEX0t3LgxuZCeg6c',
    'a1Q4OjaKFeesFXT/4UEnpSc+se0e7XGI26WPeG9xwD3N0T69bB18rdXxdBt7ZybGmb6Wluq44v4rqYQXU96iY4Gf5OZSzRv3XUO5',
    'Lw2AabcUtODGU1/xVpLzu9V6ACt5P1uwt7HUp1udzmNY0DhFswVrQ100pgCKrrjeWbQcnfMrTo0WKEkcdoaHpD/4aoYgn76+v3m6',
    '+VUJckX3PLZIohF9MQ2VHIikekKZkvmcDiPqZpLes50lmueYkvak8e+StOiFRCmbb5Y7eJD2uBnGuu0q/6wKPMOXm0OLtj6xVgNF',
    'PzehWHdrXHGccB5T4sVRGYHTzM+tbv+7h/nCOMnCplSuEPVvuhqa5BT67KpuYf+DlNCQaYzYtomM4zw+msjnxuRAf0JjU0RbocAR',
    's/1rjnKo2UW6fTwvoEyORBDv3G43eaEX6hz8Q9FGKKYL9AJ5FKZCOKStf6KJR0i7z9pKcbuFCpXRo0q59jmTq2+j2KM2qdPHT33r',
    '4z8+q4z1nFzkytYLeNRsgszVJlsx2oSdFVQd5UzcwMM+d/J0++Xh/jcNwZ1a0LBbe0fJUJtDCmNga7EzV99BMkSG0fbLHWhEfPXk',
    '0zZ5JfzhibRaBM+NHu9udZg8PcKtzcfho6nRO0yJy+fG6CjhmcOCSbvL1lNdCB8Z5cgaSW+7M/YFwwcFdozKlJgc+jbL7KrgCe/S',
    '9J3QqSzQbrNC+eXh8aPiaCDRPQ7pfVHh1axBtnG78gMrzbwJfqKWZuXWNLoibCL2STSyp55xRxKxKqdWX++U0n7WO6psX5n89lOr',
    '76qPE8yoCL0C8lX4yzDSiiG52+uuO9NkHWRSi3Dbf6zqjMyBhSwese/Wi/p8AIDOmeEt7fZTTYiZm9x+j3spK3Ll0iC93bePsiIv',
    'oxXm59ZIAVWG0zMJoHsTrVWcKaC0fSzqGgFDqN7Oz42JHrQ4AWUpbEMpLXiS/q231z4u02QdQMB2MsO0vWFaIOWKZ4+ltHCFEC0v',
    '/cU8xeIkaUhYcYzJ2kA0rSRdRu64bYbut7un56/KUXBzQs2UlBbLB9boER/iZYbibs/WIiw3W6rcaqk6NblfCLlQibZwU7BKnf+Z',
    '1Yu5kGHOhdwdQt/UO5dnEnV87u6cFmBdOop92L5xh8GTZQ5r4sGdzWTE94OeLM5hO3F3ammISCssKozIcPdwlsqrjSOK70Ln5l7Y',
    'MnNudbjTc+kwkZxtI40emRyjt/K5u3mnQrA0h9XKp2l7kYHl8E5m6voEIW1609+VamWGT1RgCQybcRdHrNg9rK2f+EoENiwcW/29',
    'ILhGTGq8w68EYGGcrg1S9/5ufOUq4sNeNsZqRCXYocWLSqWAGufOQvwLkKNC94FytEd3LnRjBRMwyrnBOe0icw50t0Rc57iL+C4B',
    'CdHQtC1ps3ryMryCUEQ0d8tUjzBBIOFknVpEieDLLD8bjvMZGsLPfNsUT9lGv6qIeu7DtYetiRr5lYjQTT/4ZgdQQ2YSbLyqiapW',
    '0+yAXYh5VkSt8sVr6oJAyZkN5N7dT6RPp9gFkpx85cdZcHPlIKhhfcPF4viNbATXJySEmRHc3r/D0LjhJSZ2CUkq3jlzAWqkQZz+',
    'rHzuLnWnpFaVCfzWJfzCX6bZcTqbF9JZonAMf5l2SpbiGu+em4NVNu+IGp4meRyCYaMRH10pCre/6TRV5UwNuYs+23dRiWDYUlLZ',
    'FhHsxfRetVrGwrZTOW4DJ6MbRqpIk3hYyOfuNymSgpdkOZIFdfuCHBQkESmklmVR1Gh+txfz0wo1sG66XtnceZU+Ab3zROOEQn5Z',
    'bpbZAUDg54vvf/DiH8QGlS1DM3yzbdYoqbHtNWnaLZX1qhNljMEgiJO2JZ+7qz0rWQimoYbh60j7S472AlRCADAHqamTz82lXusA',
    'Om8+VbRzOMG56WHoRp8gyt77duN4MSQpTWoZpxMSC3hqd4QDlAlaLdunpukApST2qUuldThX3bL6+FU1g3cZ6o3Gm+1O/bJ0OgF8',
    'P7RZWJjOdHguHKXRm/mOqWk50q2VJ1Nwdy2NmZhYvOCMfMqmcb+UOSW1ba92aIzH3BKgCJzfrotjba4QDeCoIUzBXITHFvLSJ4G3',
    'u+0XPAzwiHWSceM8hUyrVTOSPiIKUFvcniaHKs6EbHtXtzaHIk5F6Qf9KUV8k3E/ze1Ql2RK5s4mn5tr6VJJbi3IyAtiplszb7sq',
    'MMiwR1ZYUttuvC/HS1DeVK0k9HmT9lbBe96QPIcpTEqej7YneegUzpGvvnxurnbo4Y1SyReG5vZeHLPk0oy8mpJNq2NraJyrKbq6',
    'N9KJ5Zm/rnNKVDZdtWOeuJGTkik0SD6Yb4lq9QSage9W5/zdGsxbrynsLvdZ/+7bpfGSqd7kKiVTEtFysg1VM37hmMbZz5ZtmwdN',
    'SJIWiSzr0Gf7RVEZZuQ83cx9um2wtRLMqN0yV9jZodO8N3+VTuZO4XrPbXsHn/X0RehV0bgozjz+Mq00mX9qi4OL27fkmP+c4h3n',
    't/fhkAAt3C7kc2OzkpNQx9NTM0u/p72b0vpCobCL2zPrRU4zTsG8fO7MXiQo0fFKJ75sb8ch29gmSNdK1b7q+Iwgqkj9haO3Yojm',
    'Wv9vpRtfNWKin4W74Pjcep9HNDBlobnPWZvmt1uJvfiuRxFghCb9st13M8Q4SbaBvB8JpaJ4L5oRyiXfFuCqQU0Hkl8sb8rwDIu1',
    'qZ0k3CpGz4KgC4YUOd3mFvwq5+aF/lcxtDFngd5gRLdh/brvElIAzDQODIGB+Kx5Z62uXEd8miBs67Wjaz9zJ5d2zf/42z/961/+',
    '579dui6L75LfH29eaMN/qcAWpgB3jlvKKyPFwkVDrizTNE4qV2XqH9MCJ1ZIuknP5qHri7EmvR6/tVXNngFD7Bp1IiK1yWxDt0x/',
    'Uio37yd1p1GkY9yaMxBvukxbq2myVvzGVuUmM6SFnVm47mWCvNuZHlC8EQ+zYREmP3bGmCHL2lk/3SzNvOeMmLeZcb1Qq3Z36svN',
    's+5Em8NYKH7ywmw1LT/erTgiQzUOb4xt/G5jt1piMwpTURD8QuKvSRBgZ4Zp/b7hG0UswIjqO/Il2fp9qpPWS+W4SK7ZlYkrssyu',
    '7bSxvGsdTjfekxpAjvahmWaK9o/h53g5WEEmhPvcaLFlqy+Zswp5wnvzSteUdG5I62VsOWWsMLR6tyyIwVO729+Uk+SZrWyOnbXV',
    'MvrlekYVSDhkc8ySRegET5xbXW5GjvROIWgJqEWAMJLNe3/nyx+qrzRPFXFbyLFzs0WKdtFNhBDHO5TgTatDjj7LGEFswJUjKUve',
    'fM+LVaqEX78Nw6678KaOc449Dad2SynerxXGVIcXmUQmZNst8KXvxG4hU4gI2XXT6tt73SHEJ57mFMBgfsnFmR4/qjXsZFF+5jhi',
    'vDR/W5b3KiceersMJgmbPeHm/u76wmVEg3gCuc5ktTPX5eqNxp2XozNh4iDuZE72Pbl/vFNzJPvsKK7Bz3y8aaeyaT5deqolhRya',
    'aaV6sdESQA80y4OInGxybqaVQ7NrL6muvTMbla+K6MuX01Ii1kyE1LnVXdQQR5b9K1lrwdxJrs3fCQlnaEYKaCweW2QixObU7lqW',
    'GFurSFnGQdXGAnnTpc/ANFvtqNGzFtSYMUy52lbXXSE0SLYk2shwQdq7yQM4Nfv1uhpd8kwmk6Mc7Nv49KiSmZGJZPncPLAvh3wQ',
    '87nSCDM75E5tVg0uFCC3OUQDycyCI85c9qqdgY0Fw1dlY6czn/KLHvocyKBKM8EYbEtV88O2yCxyJ0AoZtvqeuc9avRwYgR6EOru',
    'Ut/W/Lqxg46F3y61q5qbeUNWpXA4Wj3NcUgiZ281mG/mtXE/4QWR49BF6avKxVm/7H1Y0MTmOaZJYpo8K89nNlGTfZmASivXdWax',
    'qpg4TKIEE5ETmLI3d8T3unqcpgwyssLdmzetjnCBjGLG1OkDfPMuxq2ljiwje2QiI8uN3ZXN2scTlhgGQ8YgOw+AjmfbUiWhpRnA',
    's2s+2jflijMY0ZXHqhrLa5zTRRzVZpotosHY2dpsBfOFuHf7Zq6m13xJrxF4Gc1NeKEQwEVDNrSBIyBJtu6tI3pVrTsgupEzP0W0',
    'AdK3ZfXhm8KPhantJoQjmy/0+9ubT5eXc4TmESVh7KJ97FWx2T9MFcpdRt/d+JLYsvsbcbKyfb376/ofv0XyAOPMlftYi3lHFu5h',
    'nBNOOsoRZ4zI4g0m6diXu/vlWR3vI+yGmA3+cZQRtJ3jIc5NrxLksUyybySZi9p3xKvmnbm6gV7IB5kDdTtGoxRfbbMl9qhQ9UkE',
    '71FiGnazmH1mp/JuWdg9HYtsbArjBZc59sm0XEqChgSOx0nfOR80kZ1p2K3aigzjlWmPwmx39oL5pJzqJAO2RsgmqHEMtPHmU7jq',
    'FjwOQjoWANMAd9/NrUElNEqYQ6s9a53FzC4osUNi/jdgrpO02Xr7Pi61w3hyvWAAYeLQHdScvHl4PD389NPD/V31SQ9/nOHU3OK7',
    'uYs9rfgyS4uAL++6xG7gxFtWV4nFCBYCQNbjq6bxJjTwtsxnsBqVJVirQh5D9Fx6N1/Zq8hibCt0izNaGOplfPq50UVl0bC2opDR',
    'xKcJCYI1814q7kjGKDVIL8s47tHMH7FezCsqqiYUAggtQZEN45GbuZWf9HEcM+uYYU4+js02e7yG6a0KcCGNMGOsEm8mEn66vX94',
    'xQa6gN+jefeH2XpJS6JrDA8Z3rm5qBYlZWwEoUuOSj5th2ZpXMbaxzDrYRKjuAstZuusUqCUhIEPVaiDOTXRQZpR70/3w7+4Otfj',
    '+U5UjjQeANpgJjuUrKbgcJzTK+vshrPNvqiZl4WgC9EjumaeAIrNMg4ckU+CrNi7qFDsS/2+6GOI//EFkyQ1W7Nv5NODKruEQmFW',
    '9XTXTMf1pyel1C5s/ZW4XIjs1u6h8DEF89nm/OWMIyo3M6e1ag1uNkY6x1JcMV3XRZ1BWNiJMKfyuJh5MM2dGbthxkgKpGhjK+O4',
    'SNk8LhZ7JkYUI4WP2AEZ9pIoNMw+3HxafbPSUkLXLnvbYvFq8ruxBTA0FCFuC2Zy/8PtLyu31C4UcrTNctb8uc1hulWfWvRt7leB',
    'cSIGuUmclpFBgUtiLsIPKrVHVn/EZi0ZXBfMe/Hw4eHbCiYLdbtjqUvslXwx7a6StYxsEnbfccSM5SGpjRFfB9vyywryuK8Vds82',
    'l+3rqR24UJgUJg6Zk6TOrR6uwQkqMShsJkxmwC6QnHkCfnhQLFupDIPKEzmzI5tXU5yhALBk5KDHqRmw9pwPa+hOp0li3gvzpSyb',
    'RSeC48bpG4uKdWrxSX21mXdJou7IdoRx++GquYA0P0r+Fl4Z3uVYbLOlg1wdl7XKmNkaezbtvq5CVutS5p3SP1/NpPbt/ZerYnBs',
    'VNWLDx1SkwmIdo5IqSFjH2eJlJWHm1RBoR1fNpl2f7puiyHLnEUHgLMgwc1b8vnLg9LkSNY2MHQdz9l6PW8f71RGT1oqkB0lYozT',
    'wk/Nrv2hWPZCr0iYYIRuvR7NZX8UembP+AwhQhxuGFKP3jw5F1sKu5STspz8PsAjknlXrhLR6KmTe9uRuUQPh7f3usWXwhERMuFX',
    'BT/PJfsRKGWpk5o7J/IihY69q5mZnxfyUkmmJIkpU0vwHUs1/c2fdbuYn1GQY+Gwmd7+FVDlFxWERLERdptf86OaORJYE5qwrlya',
    'tcYUp6pBlyK/qxUZi+SDeQJo3Sy2LqbsO1xAZ5rcrxNevJCKAbwRMfKci31upoX9EzZQFjng1EQVa+McbRLzLKabP0mJeodn0GSg',
    'MZKeucmk17gx/F0VPcJkJnNwSzQjmAO4K2Y2tXXOG7HL7xrdFTEhccrgpRN1PHbzNj48fVJyUVoRiulMF/BnxboKbbYw+858lplH',
    'WQKfOm0CiSm+mmf1AS4GNHeTONARSJWyuX4PfDEQsquXY364mmjKGluy9b788kkzUgl9kE97YS0qWcMzElB7607yuMl8ZJpMhroC',
    'YVlB3JcczNLdEouHJtPZpCzfwYXLmNFl2l0F4wnbhWhkurBAxhFifsfrk4YmiDOOU5VyS9zc/LUljj1N3rNW2YCevXmp3xfbLIH2',
    'IFPoaxO3LHdTp/Dx5vbDVXAWAYBkmRCpIdM7+PheqZCztEWj6UHg+tGZlYiFXwsJlSCPkylh5pNc2Da7AthCRvAzuZHDr8aGYp4w',
    'H39+VoGnrI9WpDQTbMfn493PSyWYPOmMWST0F9LpqdWV94a0k6eWgqTf1k3Zxse7x8cHzWifE205XNPbZno00BzXmMouANJoOeRN',
    'eLKMWCsyMWHtVR9XjBBQJZUnzF2x2DbXbGOoeF7MaSNbOS5dzN1KgewqFBQyIEkmUIyTyVr3qiUDmYwuCZfkspyZyf5d6wt6NuvE',
    'WvuIBrMpg9CNHPhKnbMh0vQgTH9MNXNUZF+7eH/ZI7Hcx6MwxVlqbuP4mlF+Gk5pJ8PInelFLIAe0D6VW7CfD808X1TvSEG9o2Jl',
    'FCh0PEJl8wi8UyUn6R9BLojzPO3MyZ2Gx3Syd31kO3kw/eG7z1d8WonIMFJT5fHUfXlXnfnsFuxv3PokbR2ozgQMvh1uZzLNruWq',
    'mFnKTBgVMVwCU51z9/BFq2yQOEHZokhmPzSzDHf38LzCzzIbaIUQl3y3jRTPksLaQOZqsPMTd48aM0AkN4n4wUygKpBhkCYatk5n',
    'mTs91qJ1LYUydMjwxAurY+z5osW0buOrHqMMt5syTCFwBTNS+9OD2h1Za81O9tQYivUDFwUxI3qR2nrmGJQ5ceXMSo0hLe8uvO7I',
    '2Zap2kaLnoibIg5BR58mxjCb7/XCJ1ZI52QN58ADrZs/7NelbEDOr0LdOSJ6OatrNQUsv94+fb5WNKHuCBLD5CRP3DVz/f/6yzW9',
    'USCQrKJSYFtjq6Y4TU1nRSqUM/XibEUxf9vnn9R0BmIEWRgOdiJFTXSFtrJzovXYIDHUy5mnk+pccw0d6E10RxjAPjzJGJtpd92M',
    'G6NNSDLfCNXbvtZ3NXdCBnS/vc4BGruW5fFo8GXr7JBjCBSiuYfc3+p+I9fDhNwwEWiXS+8PwWqd49Qo+mp2nuH+7vOtAka6PinE',
    'nFFY7d+2ugAx46dLrFpK8FDqmJkCTenE1p9laJcErp1VctvyWV2OM8sa4gXxVc1fp9hwgd0Rfk5isH/Z02pT7HUO9SMIa7zX5pWu',
    'VNAoHU1zlBFmH42zsVqv5xrhi/oBF9YIg6S9p5ilYD3Ft3OaGKJB1BGkCmGaLQxpAmtyKk7F4ereVLQtDilkVeh7RdSKfhakOs1c',
    'm+74HPeiJfQFoUKVcfbajqdmmMYEYlURHw31XNQvbBXGp5vPzwo1H+cgjepIqDWzIrBb+UQZgFmwLc/BtL2a1Y9PN78pyNbMBPhG',
    'GFwrGzM9pmniEdl3a7qEn25/uVHSoDmFlYMGvV1b/HR7f/NZfck0WcmBrTRjZ7Ev+OlWAYByoD42zWbuYB6pMFQkx0k7mVN+ozfv',
    'yuLQTnGmSMjIMY72M1Bj+XzporZPUjwdYYD14n26U7qzmOgsyKcdtX2602zmMqvxE/Qaza93r2CBkds5nZJNE8nqe67A8CG9l8hZ',
    'CEhpWbvkGpwdQbIpszcOazibx9txcjbq9xP4yk09mBHRp4ffVja2JCZUapI02Hhe0TZ7WnJthzYlKWYI/HRs5qbdAekLDQyVeD4F',
    'HB7OVvB9WnII6DNxR5Owfszj5tNvSpRVEcxjyyuyFMchYH7F70ulEDDsT1TGkJegnmy9Z4fZ4GjAZ/OHJxAm2FJjPR68je8JPePb',
    'iHLE2KMTMs/mlvf59u7pQY++8MyqOGLxnRkYiaHqG2aWNVGK4Xw3zX4/tJUy8BCbYNYAP/+s+Klhul1VGmWrM/Mxn5UnhJpJnc3X',
    'HJTazXzYQiuPteWA1YDGhHkSn8yodPXyp5lihTMpqZnkzLN4EZa96BQ8j2KkFWMzY8WHa1d5w/HS3rSxlSSZf+tMl1dBKAJdXjer',
    'yuaKfPj0WXGaqp8HxoQ8mEeNouqGOcV2jmQyv9uiRgdE9VNw2dzYXUVZYdrdLjFikAm9IbIltUHv6U27X5ZarDWB+aPrPQFGXryZ',
    'NVr8aAQZnAWXL/18wf6Wa58LgpTBRcaxC7mTWWR/ePxlyT2Gn4r9KsvIIW9nmRZ7uqAgzJysk1XYbBGpokMEEUI3ik4xXzWawaHG',
    'Q3iZbizSI6gNZJJCsu3u1KKPyDgnpO5w1bHHmrdRCV2DHBa1i+qxd/NajzdPzwt+mZA/g+TOy1FRsxkPPd58U5NMJrghq8FiZzaK',
    'rd3edSepqRKQFxzxrHXvHz8uNUuQAgHU4eSmJ/Moe7xDfPjlsvoLciqS+pStTXSZLpnlhQNvIyJSozB6LH9MqY223bfbVZXAgAl0',
    'p3tRjQFVaZmNyFkp1EqUfKR040G5Y3/NEeAo3MFljmLk0ZTNFqvHBz1biCW8yI9girKGkSK/5EQqUue4m2iWrx8fHnVrsaCwxIWU',
    'DTabW/gBjj72BXSpoHg19tgybk2y7RYe3SMLEUUD4lsrItAK9u/7feXJg6vSVFf2xeXHp8WQbuyHSTGxDc9sizuw2D0nIQjXRsSC',
    'oANuDFfVPAcsLxFtFzTwVftdfVoO6Nj8W5Vqg5zYOLXME3uh3KG6Y0NqSpWNeGYpFciZAwaOoyuio19hHlUaVeMbFN74mgm5wrFD',
    'oPshm6bflYMmhyPjDlHoWkaLH58yNKeMZD2kuUj5mQv6Hy4HaoE6y/MRoNvFI7lvJhifbp5uddMV39UWpPHHll0pFk/IaK+tqD6G',
    'LDN5XDD7d55uvi9uTUWmnPkx4GJlWZvf84Pi6jdiIDktaDxy0+j2p5t7TcmphGPGtnl5nlTbT50K29REJ4SvaVopHl9381f57XUU',
    '9T+hl0ZeUDiR2174p1uVWqe/GlvmHI1uG/2xbkObzPZMFn013a2nKwhFkoRFkt2ZfebVdCM1cikW1Ci9tB1kbpJj/zdX1XU0AUqd',
    'DtUytFYMd7ehR9G89/dLr+nqnE0/zw/L5OH9w9pVo0R6vYoDFEzx39PD5+vpi8VKsWyTzg/8ZZk9riV4kYLJlFhkn80w++nLk5LQ',
    'eCmPBqJhSrOvdWVrS6ab44O86C6DM0PzLze/LIEVuF3MEDoZcVjMfN1hzsN40IHV0eH9ICNfbRnTl5vPH5Yekv4udJEi/wtmEHoY',
    'EQEJLzsqZrY7mc/ti3o3fYpT+0SoZDKLbV8OyugsqaXYmVi3m9n1SAoveroiO2LObNAyf9sijgG2XNldJeyZsYmbRos4lpAaRA9x',
    'RZ05jTcmJ3PX//Lraq+LRCAHtlX4bvrxawZGf9cLGW8kM3QTI6DhZpCbYGlA0zGe+HCbrVX85f726Wc1VW+K5mVMkq+mI/Ll/ptS',
    'xGRpGSsOOoThXJhr8bOir8Lrl2YFTs80f9X1CEvQtUHw5zuqDSBRj/ir23br9XSzpVQ+7Z3qy8PS67BASTBkZXOoaXUNXtHw5ZBL',
    'REN/EnxTtRvw1CCR8WoGoM7fwsmJgg+P5qn05XEN+BgnRaQGRCTz9pf8h8XMCmWOH+W8yrGCTasvvy2HpUgJChVVj3LGJiw/MOzQ',
    'kkZsK/sPYjRlEl+eb28/KW64ZC1H6Cpu43hnzBtyRd917DKNmtWI1yXbSSw9XSWgl4g0/SSdOjWYhagFzRuvP+RtKBNLWxtGCNpW',
    'V0JCgrYI52AEjmTcTFAd7JtyBefVAE4N+7crVB1B4Bjmw9NqzTkn0icmEqO9OX7V1Nc01fouCCrR29mAL2sjjqlSKpulwWpEeOZv',
    '+/3m6ZNi1BWSn+Vz85p+WxmmJB1F4V3FmA+sMXsDv5bmolS92X3TKxye8fCtnXhNqxl3uwshBI1B47GPD7t5WE2sgc8OHBJ0RTDK',
    'pg/4fHP368M6LBod4hE2yfZqkz6eV/Njg1JH8iMMK3rcfMWHVYcVAFsHFAAYCDOfdRgc2WdZxxF/YsoZF5AxotruOcQo0r0yX5g1',
    'kgdsr47v18byeyNqPvM3XQeE+CyoDQ5hE9C3XSR+/nx1ABvyiPQ1fZL6WDHTIQsZCcFroVQ+C1+r2yKm4xggKZlINSjKLNLQzX3n',
    '+elWZXrIYcdAEukQNB3258VziYD1UvFaqCpKpr+ppw5lrGAsqixAjDfjc/gW3rZUWMwyZ/ww0+dtmfIwu0bwDboIUQF3uZvJTl6u',
    'qUVSw+zk9iT6j+YqefqmRtTzdMpqnuuZyReV1SbEPQEFA9/bMvn69H6Vf2qS0y8zQCi2jvd5rfouGReI75J09JvB3IKKpg6SSBWw',
    'VnEVZY+0WRyq0pTmbGQ3B4Y6cxNYkIKIZVtEDR2hhh4LpZpZoetQpiD9voWn9FiQgKCYocFin7Yg6i05/iRzPPzAGM0w/AhADR17',
    'fafs0jeRVXSzcjdWsFK2ZKYYOgdjONNGOcTSZTKcuugy0Sfmlb4dIOG+soUXFEE5p82C5m83n59Uxng8aslWRhCAIiQBpqEGvGbJ',
    '2MsDdJj3Kh0F5su2BldlaEQiu0PbnEaeTStFDkuJN3M8jLpvWzsSZTGseU5iihJNhmb2pP/2/PFBua1Yz6L/k76dbpIY1qws4eIQ',
    'F+dIHmh2C+vvN6r9LDie2RVsOoCOzef3+803xZZ1UwLbJU00vDTT7KfDvLF+LV5BDmMiFX6/VWz4TDCazxx1ZDdgLjZv4E78Vo45',
    'EtvN5KgaBhZmivltwspG1FDHNtNsy59VJ0gFKhVnAPCCiIfMtPHvK0mXeL6lTpKDKbhaMGA4F/jnKBB4cS+CLYVZ88eQYxNEKnhF',
    '8sqN0NI0+7TyS53lq85MQK9mCuDb5+9aLTW71bj0TVnvt0eVNWuUzk8EM0Z1mlb36743TnnHa512UehiIyPxKEBl6Koxx9hL6du8',
    '2vMfGvlMEDMDWGd3GH6/ub/RyHwpXCRBiHlvxkDf3yvxGOcnNM5TtfvE1yQ3INQo2oiBvU+m/uKPG9XNURPnQ7ggQYm3O4QWLFqG',
    'nSVBDCX4dlE8E8vsSoP1HYdMRb08cQBhhqLYDJXXKLjIlnnsOpULJJqH8ItZcAUMdqmpSffxCJ7thok/bpXOsAeZ6wYkYOcaM6/4',
    'q+JhZ/oKrRK9F22jP61tzsvch1glg567WTn649dHPXmEA19i3R31f/y6LlN5nkUi3KPNBfzj4WmtkCTlcqg3POFVpuTsj6fVxtQQ',
    '9OP2VcmQJrtu98fTyrQlEj6kfGf/pj//Pf/N+fF//9r6n/+e/vbXv/z57zX7f1nPvMjoIwD8pLc6JfNl+PPfh9s//lvtb+5f/vz3',
    '/pfyT+P/U0vGf7eV5Xq3RAU7oX42D3R8k5D/yv/GNdHTxBeEk5xFPpDNXPYJJT2hw9szpnEY2Nmx1RlLZHHSA4YJItBL+F8Q040n',
    'IrOtzy1PYOljIYJJihUN4BPGSw6nYWxlltf1ipheEg66LHkg5LmxgkpDy7Dx/V9R08ceDV09ijdEeI2T2YMlatUSX00sHP/aZQRO',
    'oWdof4dr5cZBetbleRlcmMemPfwGyChqQ3UG7+fYD961sxatCbh3i34UwM/E4vdBNN/uJP2oBhe+YKhzRJKbbvXJk1amB4S6z5y3',
    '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',
]
# <<< adaptive evidence


# =================================================================================================
# Flow engine: order flow + positioning + depth -> next-hour direction (pre-registered and measured)
#   rules:  reports/flow_research/preregistration.md (committed before the holdout was evaluated)
#   result: reports/flow_research/report.md (holdout 2025-07..12 + 2026-09..11: mean -0.028R, no evidence)
# The feature code is a line-by-line port of tools/flow_research/panel.py (the research panel) and the
# trade rules of tools/flow_research/sim.py; tests/test_stp5m_flow.py checks that both give the same numbers.
# =================================================================================================

def _fl_log(x: np.ndarray) -> np.ndarray:
    """log with non-positive values as missing (NaN), never -inf (an OI of 0 or an empty 15 min must not break
    every later rolling window: the 2026-12-07 fix, same as tools/flow_research/panel.slog)."""
    x = np.asarray(x, float)
    with np.errstate(invalid="ignore"):
        return np.log(np.where(x > 0, x, np.nan))


def _fl_roll_sum(x: np.ndarray, n: int) -> np.ndarray:
    c = np.concatenate([[0.0], np.cumsum(np.where(np.isfinite(x), x, 0.0))])
    out = np.full(x.size, np.nan)
    if x.size >= n:
        out[n - 1:] = c[n:] - c[:-n]
    return out


def _fl_mean_prior(x: np.ndarray, n: int) -> np.ndarray:
    """mean of x[i-n .. i-1] (the current bar is excluded)."""
    s = _fl_roll_sum(x, n)
    out = np.full(x.size, np.nan)
    if x.size > n:
        out[n:] = s[n - 1:-1] / n
    return out


def _fl_std_prior(x: np.ndarray, n: int) -> np.ndarray:
    m = _fl_mean_prior(x, n)
    m2 = _fl_mean_prior(x * x, n)
    return np.sqrt(np.maximum(m2 - m * m, 0))


def _fl_rolling_max(x: np.ndarray, n: int) -> np.ndarray:
    from numpy.lib.stride_tricks import sliding_window_view
    out = np.full(x.size, np.nan)
    if x.size >= n:
        out[n - 1:] = sliding_window_view(x, n).max(axis=1)
    return out


def _fl_lag(x: np.ndarray, k: int) -> np.ndarray:
    out = np.full(x.size, np.nan)
    if x.size > k:
        out[k:] = x[:-k]
    return out


def flow_grid(b: Bars, a: int, e: int) -> dict[str, np.ndarray]:
    """5m bars on a regular grid [a, e). Missing or incomplete buckets stay NaN (never filled)."""
    t = np.arange(a - a % MIN5, e, MIN5, dtype=np.int64)
    out: dict[str, np.ndarray] = {"t": t}
    if t.size == 0:
        for f in ("o", "h", "l", "c", "v", "qv", "n", "tbv", "tbq"):
            out[f] = np.zeros(0)
        return out
    idx = np.searchsorted(t, b.t)
    ok = (idx < t.size) & (t[np.minimum(idx, t.size - 1)] == b.t) & b.complete
    for f in ("o", "h", "l", "c", "v", "qv", "n", "tbv", "tbq"):
        arr = np.full(t.size, np.nan)
        arr[idx[ok]] = getattr(b, f)[ok]
        out[f] = arr
    return out


def flow_base_features(g: dict[str, np.ndarray]) -> dict[str, np.ndarray]:
    c, h, l, qv, n, tbq = g["c"], g["h"], g["l"], g["qv"], g["n"], g["tbq"]
    pc = _fl_lag(c, 1)
    with np.errstate(invalid="ignore", divide="ignore"):
        tr = np.nanmax(np.vstack([h - l, np.abs(h - pc), np.abs(l - pc)]), axis=0) if c.size else np.zeros(0)
        trp = tr / c
        atr = _fl_mean_prior(trp, 48) * 0.5 + _fl_mean_prior(trp, 288) * 0.5   # blend: recent + daily
        lc = np.log(c)
        F: dict[str, np.ndarray] = {"atr": atr}
        for k in (1, 3, 12, 48):
            r = lc - _fl_lag(lc, k)
            F[f"r{k}"] = r
            F[f"rn{k}"] = r / (atr * math.sqrt(k))
        d = 2 * tbq - qv
        for k in (1, 3, 12):
            F[f"dl{k}"] = _fl_roll_sum(d, k) / _fl_roll_sum(qv, k)
        cvd12 = _fl_roll_sum(d, 12)
        F["cvdz12"] = cvd12 / (_fl_std_prior(d, 864) * math.sqrt(12))
        lqv = np.log(np.where(qv > 0, qv, np.nan))
        F["volz"] = (lqv - _fl_mean_prior(lqv, 288)) / _fl_std_prior(lqv, 288)
        vol3 = _fl_log(_fl_roll_sum(qv, 3))
        F["volz3"] = (vol3 - _fl_mean_prior(vol3, 288)) / _fl_std_prior(vol3, 288)
        ats = np.log(np.where(n > 0, qv / n, np.nan))
        F["atsz"] = (ats - _fl_mean_prior(ats, 288)) / _fl_std_prior(ats, 288)
        vw = _fl_roll_sum(qv, 288) / _fl_roll_sum(g["v"], 288)
        F["vwap"] = vw
        F["vwapd"] = (c / vw - 1) / atr
        hh = _fl_rolling_max(np.nan_to_num(h, nan=-np.inf), 288)
        ll = -_fl_rolling_max(-np.nan_to_num(l, nan=np.inf), 288)
        F["hh288"], F["ll288"] = hh, ll
        F["rpos"] = (c - ll) / (hh - ll)
        F["absorb"] = F["volz"] - np.abs(F["rn1"])
        rng = h - l
        F["uwick"] = (h - np.maximum(g["o"], c)) / np.where(rng > 0, rng, np.nan)
        F["lwick"] = (np.minimum(g["o"], c) - l) / np.where(rng > 0, rng, np.nan)
    return F


def flow_ext_features(t_close: np.ndarray, met: np.ndarray, dep: tuple[np.ndarray, ...] | None,
                      fu: tuple[np.ndarray, np.ndarray] | None, delay_ms: int) -> dict[str, np.ndarray]:
    """met rows: stamp, OI, OI value, top-trader account L/S, top-trader position L/S, global account L/S, taker L/S.
    A row stamped T is used only from T + delay_ms (15 min: the archive's global account ratio still moves with
    the price 5-9 minutes after its stamp, see tools/flow_research/leak1m.py)."""
    F: dict[str, np.ndarray] = {}
    with np.errstate(invalid="ignore", divide="ignore"):
        if met.shape[0]:
            kt = met[:, 0].astype(np.int64) + int(delay_ms)

            def al(col: int, shift: int = 0) -> np.ndarray:
                return align_known(t_close - shift, kt, met[:, col], max_age_ms=20 * MIN1)
            oi = _fl_log(al(1))
            for k, nm in ((3, "doi3"), (12, "doi12"), (48, "doi48")):
                F[nm] = oi - _fl_log(al(1, k * MIN5))
            sd = _fl_std_prior(F["doi3"], 864)
            F["doiz3"] = F["doi3"] / sd
            F["doiz12"] = F["doi12"] / (sd * 2)
            for col, nm in ((3, "topacc"), (4, "toppos"), (5, "glacc")):
                x = _fl_log(al(col))
                F[nm + "_z"] = (x - _fl_mean_prior(x, 864)) / _fl_std_prior(x, 864)
                F[nm + "_d12"] = x - _fl_log(al(col, 12 * MIN5))
            F["smart"] = F["toppos_z"] - F["glacc_z"]
        if dep is not None and dep[0].size:
            imb1 = align_known(t_close, dep[0], dep[2], max_age_ms=3 * MIN1)
            F["dimb"] = imb1
            F["dimb_m12"] = _fl_roll_sum(imb1, 12) / 12
            F["dimb_d12"] = imb1 - _fl_lag(imb1, 12)
        if fu is not None and fu[0].size:
            F["fund"] = align_known(t_close, fu[0], fu[1])
    return F


def flow_btc_features(F: dict[str, np.ndarray], g: dict[str, np.ndarray], bg: dict[str, np.ndarray]) -> None:
    with np.errstate(invalid="ignore", divide="ignore"):
        bl = np.log(bg["c"])
        al_ = np.log(g["c"])
        br1, ar1 = bl - _fl_lag(bl, 1), al_ - _fl_lag(al_, 1)
        cov = _fl_mean_prior(br1 * ar1, 864) - _fl_mean_prior(br1, 864) * _fl_mean_prior(ar1, 864)
        var = _fl_mean_prior(br1 * br1, 864) - _fl_mean_prior(br1, 864) ** 2
        beta = cov / var
        F["beta"] = beta
        for k in (1, 3, 12):
            br = bl - _fl_lag(bl, k)
            F[f"btc_r{k}"] = br / (F["atr"] * math.sqrt(k))
            F[f"resid{k}"] = (F[f"r{k}"] - beta * br) / (F["atr"] * math.sqrt(k))
        bd = 2 * bg["tbq"] - bg["qv"]
        F["btc_dl3"] = _fl_roll_sum(bd, 3) / _fl_roll_sum(bg["qv"], 3)


def flow_features(g: dict[str, np.ndarray], met: np.ndarray, dep: tuple[np.ndarray, ...] | None,
                  fu: tuple[np.ndarray, np.ndarray] | None, bg: dict[str, np.ndarray] | None,
                  delay_ms: int = 15 * MIN1) -> dict[str, np.ndarray]:
    """Every flow feature for every bar of the grid g (known at that bar's close)."""
    F = flow_base_features(g)
    F.update(flow_ext_features(g["t"] + MIN5, met, dep, fu, delay_ms))
    if bg is not None:
        flow_btc_features(F, g, bg)
    return F


def flow_design(F: dict[str, np.ndarray], names: list[str], i: int | slice = slice(None)) -> np.ndarray:
    """Model inputs (same derived terms as tools/flow_research/flowlab.design). Missing inputs stay NaN."""
    def g(k: str) -> np.ndarray:
        v = F.get(k)
        n = F["atr"][i].size if isinstance(i, slice) else 1
        return np.full(n, np.nan) if v is None else np.atleast_1d(np.asarray(v[i], dtype=np.float64))
    sgn = np.sign
    cols = []
    with np.errstate(invalid="ignore", divide="ignore"):
        for k in names:
            if k == "fund":
                cols.append(g("fund") * 1e4)
            elif k == "latr":
                cols.append(np.log(g("atr")))
            elif k == "fd3":
                cols.append(g("rn3") * (sgn(g("rn3")) == sgn(g("dl3"))))
            elif k == "liq3":
                cols.append(g("rn3") * (g("doiz3") < -1))
            elif k == "build3":
                cols.append(g("rn3") * (g("doiz3") > 1))
            elif k == "rn3v":
                cols.append(g("rn3") * np.maximum(g("volz3"), 0))
            elif k == "dimb_rn3":
                cols.append(g("dimb") * np.abs(g("rn3")))
            else:
                cols.append(g(k))
    return np.column_stack(cols)


# >>> flow model: ridge fitted on the dev period 2026-03-01..2026-08-31 (tools/flow_research/devfinal.py);
# the holdout result in FLOW_EVIDENCE was measured with exactly these numbers. Do not edit by hand.
FLOW_MODEL: dict[str, Any] = json.loads((
    '{"names":["rn1","rn3","rn12","rn48","dl1","dl3","dl12","cvdz12","volz","volz3","atsz","vwapd","rpos","ab'
    'sorb","uwick","lwick","btc_r1","btc_r3","btc_r12","resid1","resid3","resid12","btc_dl3","beta","dimb","d'
    'imb_m12","dimb_d12","doiz3","doiz12","topacc_z","toppos_z","glacc_z","topacc_d12","toppos_d12","glacc_d1'
    '2","smart","fund","latr","fd3","liq3","build3","rn3v","dimb_rn3"],"lo":[-2.248376727104187,-2.1753335237'
    '50305,-1.997305941581726,-1.6766506671905517,-0.6077202081680297,-0.4415077981352806,-0.2819335348904133'
    ',-4.481279182434082,-2.538093203306198,-2.5460919511318205,-2.885359191894531,-14.69144296169281,0.00977'
    '731608785689,-2.801821357011795,0.0,0.0,-1.4717626404762267,-1.4243075346946716,-1.339105451107025,-1.85'
    '19309186935424,-1.7773639488220214,-1.6440655612945556,-0.46363890171051025,-1.1669056057929992,-0.49879'
    '272148013115,-0.31650322079658505,-0.6207594731450081,-3.9420565605163573,-4.141666221618652,-3.53106567'
    '85964967,-3.3551745295524595,-3.4776527106761934,-0.12121381312608719,-0.07797266207635403,-0.1166708845'
    '6451893,-4.922766699790954,-101.89389809966087,-7.4030671056012824,-2.150243711471558,-1.254458916187286'
    '3,-1.0288353323936463,-4.846926967347424,-0.4237805020584491],"hi":[2.308051347732543,2.2720762014388964'
    ',2.113250422477717,1.7903927206993089,0.599865420162677,0.42429867431521345,0.259349808245897,4.86154308'
    '3190903,3.120528525114056,3.1545156097412077,2.9142970621585804,14.379245977401748,0.9830447745323196,2.'
    '0428925037384005,0.8888888955116272,0.8921568393707275,1.50945823192597,1.5314837622642516,1.46312976837'
    '15834,1.8899190664291394,1.8561845755577122,1.771091771125795,0.45443207025527954,2.542616839408876,0.48'
    '75965747237197,0.3469147086143483,0.6209032329916967,3.7880613803863574,4.363294124603299,3.425024933815'
    '001,3.3209802472591394,3.439044911861429,0.136360147744417,0.07994018204510212,0.13232082918286442,4.789'
    '16825294494,13.619799865409732,-2.865390457723259,2.2383735179900963,1.131114268302913,1.147457909584032'
    '3,5.117367945382797,0.4730246331840859],"mu":[-0.0015967405048677693,-0.0027300581703926376,-0.006626478'
    '186183591,-0.01942880696466346,-0.00250099309397505,-0.005278884232433104,-0.0075462779471581354,-0.0444'
    '4664093363618,-0.16294138782571366,-0.18023560695527646,-0.10595179695716951,-0.7457259324943464,0.45490'
    '977282507816,-0.631921626569759,0.2711547430140631,0.2773353719193898,0.00011420925109149614,0.000852996'
    '2661360616,0.0019140802369072318,-0.0019890509896573383,-0.0037438968486638723,-0.008493464530335651,0.0'
    '012030883781206359,0.9773139514224608,0.046508565396506184,0.04609342095788596,0.00024877858105552787,-0'
    '.016375304625375283,-0.03179939803413019,0.017896057188825927,-0.023426407954956912,0.01802107014439507,'
    '0.0007415939994799679,0.0004884604534656041,0.00045456174835807297,-0.04058194555682137,-2.1403029240329'
    '29,-5.217263662679394,-0.005343558023898147,-0.0036775907212178776,0.0020902232449657395,0.0040970116097'
    '13745,0.020892481022500502],"sd":[0.6299177686172505,0.6285746501137197,0.6136285166424473,0.58533616392'
    '62554,0.21950493732131482,0.15167568653418534,0.09226702523281397,1.1130002977309794,1.0581377112995571,'
    '1.0764894634556506,1.0548430466405547,5.671746524044468,0.27895544448289555,0.9162792212766929,0.2181367'
    '0182707265,0.2193162588284827,0.33347627499324073,0.3341153259246939,0.3287319994282053,0.51008460931515'
    '44,0.5046405940172012,0.49289636015040067,0.1776025036028631,0.6065211534089094,0.1463991493792097,0.100'
    '13953012631928,0.17068408396301715,0.8486239731658071,1.0308688721071557,1.3540234725252203,1.3454558040'
    '68166,1.3683566310931388,0.027997538416374902,0.018725754138779444,0.02844242268647687,1.810722339491482'
    '6,11.555437335257544,1.049249781903502,0.5928964664186407,0.18199453769007082,0.16273250647665852,0.8282'
    '432705581051,0.09301538235941743],"w":[0.00013131211580282267,-0.006558205906867951,-0.00510433381828001'
    '06,-0.03990462146775777,0.0016968550741064295,-0.011478825675360255,-0.01674166395132941,0.0153321782737'
    '66437,0.0037654817366162617,0.012438584065758308,0.003778077985023757,-0.03242674610167238,0.07850893211'
    '400636,-0.0007557230392173343,0.009135706922227338,-0.01352482040471121,0.0032836224650686354,0.00565522'
    '4681697446,-0.011197373507558471,-0.006290319085214492,-0.004112802449855184,-0.005310275609790127,-0.00'
    '1711488400818875,-0.0024962661992463855,0.013663754776409477,0.01259348730059281,-0.0014859274865764386,'
    '-0.0066330591639163815,-0.011629785361443205,0.008940034989405871,-0.07931576298434535,0.086826587880311'
    '22,0.0276852156868945,-0.01748428188800904,-0.04543413632643072,0.10933308857285326,0.0293009939335598,-'
    '0.013531574216549824,-0.013764725890269329,0.0028855028955152365,0.0048014181308939086,0.001233523346499'
    '5734,-0.006355276849577059],"b":-0.021590455051323718,"rows_per_day":3519.4285714285716,"q_levels":[0.9,'
    '0.901,0.902,0.903,0.904,0.905,0.906,0.907,0.908,0.909,0.91,0.911,0.912,0.913,0.914,0.915,0.916,0.917,0.9'
    '18,0.919,0.92,0.921,0.922,0.923,0.924,0.925,0.926,0.927,0.928,0.929,0.93,0.931,0.932,0.933,0.934,0.935,0'
    '.936,0.937,0.938,0.939,0.94,0.941,0.942,0.943,0.944,0.945,0.946,0.947,0.948,0.949,0.95,0.951,0.952,0.953'
    ',0.954,0.955,0.956,0.957,0.958,0.959,0.96,0.961,0.962,0.963,0.964,0.965,0.966,0.967,0.968,0.969,0.97,0.9'
    '71,0.972,0.973,0.974,0.975,0.976,0.977,0.978,0.979,0.98,0.981,0.982,0.983,0.984,0.985,0.986,0.987,0.988,'
    '0.989,0.99,0.991,0.992,0.993,0.994,0.995,0.996,0.997,0.998,0.999],"q_values":[0.1386283527314461,0.13901'
    '015904636124,0.1395340495299248,0.13997347285417364,0.14027151385869907,0.14089760540011187,0.1413732248'
    '6205947,0.1419094201069781,0.14232539077519923,0.1426565891313159,0.1430470864743456,0.1435270494511793,'
    '0.14389657055132252,0.14435799299255916,0.1448633251741575,0.14529916026801437,0.14573309007694343,0.146'
    '1180353624443,0.14677623689555594,0.14724390101614537,0.14780688623346608,0.14824153771569284,0.14878399'
    '804757836,0.14921007925583657,0.14997244610866906,0.15062357834465173,0.15104360863646282,0.151582555927'
    '811,0.1522817789927096,0.1527755303428554,0.15319782792806103,0.1536328007980442,0.15414540002722849,0.1'
    '5464946282189862,0.1551544955717448,0.15561527566906663,0.15623963545473693,0.15687056841950592,0.157428'
    '80397615405,0.15789384974084072,0.15877307340577834,0.15951462154819943,0.16009450921703314,0.1607102929'
    '7500822,0.16139650016823984,0.16182344447599825,0.16226421100567207,0.1633088596771307,0.164299057649707'
    '1,0.16506054389048438,0.16569280493266314,0.16675258887092648,0.16742519973814074,0.16804114301939987,0.'
    '16902656071135694,0.1702463163782591,0.1713453534088159,0.17240378056314346,0.1733499442319895,0.1741384'
    '142077259,0.1749785321990235,0.17587031427807795,0.17674806797911805,0.17803581861390022,0.1795679673364'
    '1833,0.1804606273784081,0.1820030539131736,0.18321051987952255,0.1842470087951357,0.1856090023835283,0.1'
    '8672961890810594,0.18798564260776449,0.1893111539447482,0.19121471092023787,0.19296086911292712,0.194596'
    '61202780498,0.19669112932534175,0.19849776308513203,0.20021126531494504,0.2021803113657966,0.20380287637'
    '393024,0.20571270814610482,0.2081720995637484,0.21181559596965413,0.21572699807141021,0.2191123640283341'
    '2,0.22311939451466697,0.2299377435609105,0.23395592558275777,0.23886551068959322,0.24599842780804582,0.2'
    '512477121014839,0.25942209668078486,0.26914749738469296,0.27972935532425536,0.29450512601476525,0.312289'
    '25067914637,0.3344750418956856,0.36916836849932494,0.4169873145411631]}'))
FLOW_EVIDENCE: dict[str, Any] = {
    "positive": False,
    "period": "2025-07-01..2025-12-31 + 2026-09-01..2026-11-30 (model fitted on 2026-03..08 only)",
    # as recorded on the pre-registered run (results.json). Its holdout panels had the log(0) bug: volz3 broken on 39%
    # of the 2025-H2 rows, doiz3/doiz12 on 49% (2025-H2) and 33% (2026) of the rows.
    "preregistered": {"per_day_raw": 120, "trades": 7255, "signals_per_day": 26.4, "win": 0.475, "avg_r": -0.028,
                      "ci": [-0.050, -0.006], "h1_avg_r": -0.023, "h2_avg_r": -0.038},
    # same model and rules on the rebuilt (fixed) panels: results_fixed.json. A post-hoc correction.
    "corrected_rule": {"per_day_raw": 120, "trades": 7247, "signals_per_day": 26.4, "win": 0.473, "avg_r": -0.032,
                       "ci": [-0.057, -0.008], "h1_avg_r": -0.030, "h2_avg_r": -0.038},
    "live_rate": {"per_day_raw": 160, "trades": 9389, "signals_per_day": 34.1, "win": 0.476, "avg_r": -0.022,
                  "ci": [-0.044, -0.001], "h1_avg_r": -0.017, "h2_avg_r": -0.033,
                  # independent check of this exact model on 2025-01..06, a period no 5m model here had used
                  # (reports/combo_research/report.md): 34.9 signals/day, win 46.9%
                  "h0_avg_r": -0.040, "h0_ci": [-0.068, -0.009],
                  # second independent check, 2024-07..12 (reports/levels_research/report.md): 48.8 signals/day, win 45.5%
                  "y24_avg_r": -0.059, "y24_ci": [-0.085, -0.033]},
    "gross_avg_r": {"h1": 0.030, "h2": 0.014, "pooled": 0.025, "ci": [0.002, 0.047]},   # live rate, all costs = 0
    "fails": ["pooled mean -0.022R <= 0 (after costs)", "95% CI entirely below zero", "2025-H2 mean -0.017R",
              "2026-09..11 mean -0.033R", "independent 2025-01..06: -0.040R, 95% CI [-0.068, -0.009]",
              "independent 2024-07..12: -0.059R, 95% CI [-0.085, -0.033]"],
    # other exits for the same signals (tools/flow_research/exits.py, results_exits.json), keyed "stop_atr|target_x|
    # hold_bars", both holdouts pooled. Run after the holdout had been seen; none beat the default exit in dev, H1 and H2.
    "exits": {
        "3.0|1.0|24": {"trades": 9938, "signals_per_day": 36.1, "win": 0.509, "avg_r": -0.020, "ci": [-0.039, -0.001],
                       "h1_avg_r": -0.018, "h2_avg_r": -0.023},
        "3.0|0.75|24": {"trades": 10545, "signals_per_day": 38.3, "win": 0.551, "avg_r": -0.016, "ci": [-0.032, 0.000],
                        "h1_avg_r": -0.014, "h2_avg_r": -0.020},
        "3.0|0.5|24": {"trades": 11831, "signals_per_day": 43.0, "win": 0.635, "avg_r": -0.015, "ci": [-0.028, -0.001],
                       "h1_avg_r": -0.014, "h2_avg_r": -0.017, "h0_avg_r": -0.032, "h0_ci": [-0.049, -0.014],
                       "y24_avg_r": -0.049, "y24_ci": [-0.065, -0.033]},
        "3.0|0.33|24": {"trades": 13760, "signals_per_day": 50.0, "win": 0.721, "avg_r": -0.022, "ci": [-0.032, -0.011],
                        "h1_avg_r": -0.022, "h2_avg_r": -0.021},
        "3.0|0.25|24": {"trades": 15436, "signals_per_day": 56.1, "win": 0.773, "avg_r": -0.023, "ci": [-0.032, -0.014],
                        "h1_avg_r": -0.022, "h2_avg_r": -0.025},
        "2.0|1.0|24": {"trades": 12480, "signals_per_day": 45.4, "win": 0.511, "avg_r": -0.027, "ci": [-0.045, -0.008],
                       "h1_avg_r": -0.025, "h2_avg_r": -0.031},
        "2.0|0.75|24": {"trades": 13642, "signals_per_day": 49.6, "win": 0.573, "avg_r": -0.026, "ci": [-0.041, -0.011],
                        "h1_avg_r": -0.024, "h2_avg_r": -0.031},
        "2.0|0.5|24": {"trades": 15813, "signals_per_day": 57.5, "win": 0.663, "avg_r": -0.032, "ci": [-0.044, -0.021],
                       "h1_avg_r": -0.030, "h2_avg_r": -0.036},
        "3.0|0.5|12": {"trades": 13292, "signals_per_day": 48.3, "win": 0.584, "avg_r": -0.022, "ci": [-0.032, -0.010],
                       "h1_avg_r": -0.020, "h2_avg_r": -0.024},
    },
}
# <<< flow model


def flow_predict(x: np.ndarray, model: dict[str, Any] | None = None) -> np.ndarray:
    """Expected move over the next hour in ATR units (positive = up). x: rows of flow_design."""
    m = model or FLOW_MODEL
    lo, hi, mu, sd, w = (np.asarray(m[k], dtype=np.float64) for k in ("lo", "hi", "mu", "sd", "w"))
    with np.errstate(invalid="ignore"):
        z = np.nan_to_num((np.clip(np.atleast_2d(x), lo, hi) - mu) / sd)
    return z @ w + float(m["b"])


FLOW_LABELS: dict[str, tuple[str, str]] = {
    "rn1": ("Son 5 dk fiyat hareketi", "sig"), "rn3": ("Son 15 dk fiyat hareketi", "sig"),
    "rn12": ("Son 1 saat fiyat hareketi", "sig"), "rn48": ("Son 4 saat fiyat hareketi", "sig"),
    "dl1": ("Taker alış-satış farkı (5 dk)", "pct"), "dl3": ("Taker alış-satış farkı (15 dk)", "pct"),
    "dl12": ("Taker alış-satış farkı (1 saat)", "pct"), "cvdz12": ("CVD 1 saat (z)", "z"),
    "volz": ("Hacim (5 dk, z)", "z"), "volz3": ("Hacim (15 dk, z)", "z"),
    "atsz": ("Ortalama işlem büyüklüğü (z, büyük oyuncu)", "z"), "vwapd": ("24s VWAP'tan uzaklık", "atr"),
    "rpos": ("24s aralıktaki konum", "pos"), "absorb": ("Emilim (hacim yüksek, hareket küçük)", "z"),
    "uwick": ("Üst fitil payı", "pos"), "lwick": ("Alt fitil payı", "pos"),
    "doiz3": ("Açık pozisyon değişimi 15 dk (z)", "z"), "doiz12": ("Açık pozisyon değişimi 1 saat (z)", "z"),
    "topacc_z": ("Top trader hesap L/S (z)", "z"), "toppos_z": ("Top trader pozisyon L/S (z)", "z"),
    "glacc_z": ("Perakende (tüm hesaplar) L/S (z)", "z"), "topacc_d12": ("Top trader hesap L/S 1s değişim", "lg"),
    "toppos_d12": ("Top trader pozisyon L/S 1s değişim", "lg"), "glacc_d12": ("Perakende L/S 1s değişim", "lg"),
    "smart": ("Top trader − perakende pozisyonlanma farkı", "z"), "dimb": ("Emir defteri ±%1 dengesizliği", "pct"),
    "dimb_m12": ("Emir defteri dengesizliği 1s ort.", "pct"), "dimb_d12": ("Emir defteri dengesizliği 1s değişim", "pct"),
    "fund": ("Funding", "bp"), "latr": ("Volatilite (log ATR)", "num"),
    "fd3": ("Akışla aynı yönlü 15 dk hareket", "sig"), "liq3": ("Likidasyon izi (fiyat + OI düşüşü)", "sig"),
    "build3": ("OI birikimiyle 15 dk hareket", "sig"), "rn3v": ("Hacimli 15 dk hareket", "sig"),
    "dimb_rn3": ("Derinlik × hareket", "num"), "btc_r1": ("BTC 5 dk hareketi", "sig"),
    "btc_r3": ("BTC 15 dk hareketi", "sig"), "btc_r12": ("BTC 1 saat hareketi", "sig"),
    "resid1": ("BTC'den arındırılmış 5 dk hareket", "sig"), "resid3": ("BTC'den arındırılmış 15 dk hareket", "sig"),
    "resid12": ("BTC'den arındırılmış 1 saat hareket", "sig"), "btc_dl3": ("BTC taker alış-satış farkı (15 dk)", "pct"),
    "beta": ("BTC betası", "num"),
}


def _flow_fmt(kind: str, v: float) -> str:
    if v is None or not math.isfinite(v):
        return "veri yok"
    return {"sig": f"{v:+.1f}σ", "pct": f"%{v * 100:+.0f}", "z": f"z {v:+.1f}", "atr": f"{v:+.1f} ATR",
            "pos": f"%{v * 100:.0f}", "bp": f"{v:+.2f} bp", "lg": f"%{v * 100:+.1f}"}.get(kind, f"{v:+.2f}")


def flow_explain(x: np.ndarray, pred: float, k: int = 4, model: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """The k inputs that pushed the prediction most in its own direction (weight x standardized value)."""
    m = model or FLOW_MODEL
    lo, hi, mu, sd, w = (np.asarray(m[q], dtype=np.float64) for q in ("lo", "hi", "mu", "sd", "w"))
    xr = np.asarray(x, dtype=np.float64).ravel()
    with np.errstate(invalid="ignore"):
        z = np.nan_to_num((np.clip(xr, lo, hi) - mu) / sd)
    c = z * w
    order = [j for j in np.argsort(-np.abs(c)) if np.sign(c[j]) == np.sign(pred) and c[j] != 0][:k]
    out = []
    for j in order:
        nm = m["names"][j]
        lab, kind = FLOW_LABELS.get(nm, (nm, "num"))
        out.append({"name": nm, "label": lab, "text": _flow_fmt(kind, float(xr[j])), "c": round(float(c[j]), 3)})
    return out


def flow_thr0(per_day_raw: float, model: dict[str, Any] | None = None) -> float:
    """Starting threshold (until the live engine has 2 days of its own predictions): the |prediction| quantile of
    the last dev week that gives `per_day_raw` candidates per day."""
    m = model or FLOW_MODEL
    q = 1 - per_day_raw / float(m["rows_per_day"])
    return float(np.interp(q, m["q_levels"], m["q_values"]))


def flow_threshold_from(preds: list[tuple[int, float]], per_day_raw: float, thr0: float) -> tuple[float, int, int]:
    """Research rule (flowlab.select_and_simulate): the (1 - per_day x days / rows) quantile of |prediction| over the
    eligible rows of the previous days; the start value when there are < 1000 rows or < 2 days."""
    if not preds:
        return thr0, 0, 0
    days = {int(t) // DAY for t, _ in preds}
    if len(preds) < 1000 or len(days) < 2:
        return thr0, len(preds), len(days)
    q = 1 - per_day_raw * len(days) / len(preds)
    ap = np.array([a for _, a in preds], dtype=np.float64)
    return float(np.quantile(ap, min(max(q, 0.0), 1.0))), len(preds), len(days)


@dataclass
class FlowTrade:
    """One flow signal: market entry at the open of the 1m bar that starts at the 5m close (t), stop k x ATR,
    target x times the stop distance, exit at market after hold_bars 5m bars. Same arithmetic as the research
    simulator (tools/flow_research/sim.py)."""
    id: str
    symbol: str
    d: int
    t: int
    atr: float
    ref: float
    pred: float
    thr: float
    tick: float = 0.0
    seq: int = 0
    drivers: list[dict[str, Any]] = field(default_factory=list)
    levels: dict[str, float] = field(default_factory=dict)
    spread_bps: float | None = None
    state: str = "OPEN"                  # OPEN -> CLOSED | CANCELLED
    entry_ref: float | None = None       # open of the entry minute
    entry: float | None = None           # entry_ref with half spread + market slippage
    D: float | None = None               # stop distance (price)
    stop: float | None = None
    target: float | None = None
    entry_t: int | None = None
    exit_t: int | None = None
    exit_price: float | None = None
    reason: str = ""
    r: float | None = None
    bps: float | None = None
    fees: float = 0.0
    funding: float = 0.0
    mfe: float = 0.0
    mae: float = 0.0
    last_bar_t: int | None = None
    msg_id: int | None = None

    @property
    def side(self) -> str:
        return "LONG" if self.d > 0 else "SHORT"


def flow_trade_id(symbol: str, t: int, d: int) -> str:
    return f"FL-{symbol}-{utc(t, '%Y%m%d%H%M')}-{'L' if d > 0 else 'S'}"


def flow_on_bar(tr: FlowTrade, t: int, o: float, h: float, l: float, c: float, C: "CostSettings", FS: "FlowSettings",
                funding: Callable[[str, int, int], list[tuple[int, float]]] | None = None) -> bool:
    """Advance one closed 1m bar (t = open time). Returns True when the trade ends on this bar."""
    if tr.state != "OPEN" or t < tr.t:
        return False
    hs = C.backtest_spread_bps / 2 / 1e4
    sm, ss, th = C.market_slippage_bps / 1e4, C.stop_slippage_bps / 1e4, C.trade_through_bps / 1e4
    d = tr.d
    if tr.entry is None:
        if t != tr.t:                                   # the entry minute is missing: the research skips these too
            tr.state, tr.reason, tr.exit_t = "CANCELLED", "giriş dakikasının verisi yok", t
            return True
        tr.entry_ref = o
        tr.entry = o * (1 + d * (hs + sm))
        tr.D = FS.stop_atr * tr.atr * o
        tr.stop = tr.entry - d * tr.D
        tr.target = tr.entry + d * FS.target_x * tr.D if FS.target_x > 0 else None
        tr.entry_t = t
    e, D, stop, tgt = tr.entry, tr.D, tr.stop, tr.target
    exit_p, why = None, ""
    if d > 0:
        tr.mae = min(tr.mae, (l - e) / D)
        tr.mfe = max(tr.mfe, (h - e) / D)
        if l <= stop:
            exit_p, why = min(stop, o) * (1 - ss), "stop"
        elif tgt is not None and h >= tgt * (1 + th):
            exit_p, why = (o if o > tgt else tgt), "target"
    else:
        tr.mae = min(tr.mae, (e - h) / D)
        tr.mfe = max(tr.mfe, (e - l) / D)
        if h >= stop:
            exit_p, why = max(stop, o) * (1 + ss), "stop"
        elif tgt is not None and l <= tgt * (1 - th):
            exit_p, why = (o if o < tgt else tgt), "target"
    if exit_p is None and t >= tr.entry_t + (FS.hold_bars * 5 - 1) * MIN1:
        exit_p, why = c * (1 - d * (sm + hs)), "time"
    tr.last_bar_t = t
    if exit_p is None:
        return False
    fee = e * C.taker_fee + exit_p * (C.maker_fee if why == "target" else C.taker_fee)
    fund = 0.0
    if funding is not None:
        for _, rate in funding(tr.symbol, tr.entry_t, t + MIN1):
            fund -= d * rate * e
    pnl = d * (exit_p - e) - fee + fund
    risk = D + e * C.taker_fee + (e - d * D) * C.taker_fee + e * ss
    tr.state, tr.exit_t, tr.exit_price = "CLOSED", t + MIN1, exit_p
    tr.reason = {"stop": "stop", "target": "hedef", "time": "süre doldu"}[why]
    tr.r, tr.bps, tr.fees, tr.funding = pnl / risk, pnl / e * 1e4, fee / risk, fund / risk
    return True


def flow_trade_to_dict(tr: FlowTrade) -> dict[str, Any]:
    return _jsonable(dataclasses.asdict(tr))


def flow_target_x(body: str | None) -> float | None:
    """The target distance a stored flow signal was tracked with, in units of its stop distance (None before entry)."""
    try:
        b = json.loads(body or "{}")
        e, D, tg = b.get("entry"), b.get("D"), b.get("target")
        return round(abs(float(tg) - float(e)) / float(D), 2) if e is not None and D and tg is not None else None
    except (TypeError, ValueError):
        return None


def flow_trade_from_dict(d: dict[str, Any]) -> FlowTrade:
    names = {f.name for f in dataclasses.fields(FlowTrade)}
    return FlowTrade(**{k: v for k, v in d.items() if k in names})


def flow_evidence_for(FS: "FlowSettings | None" = None) -> tuple[dict[str, Any], str]:
    """Holdout result that belongs to the configured exit, and a short note in Turkish. The default exit is the
    pre-registered one; other tested exits come from the exit study; an untested exit falls back to the default's
    numbers and says so."""
    if FS is None or (math.isclose(FS.stop_atr, 3.0) and math.isclose(FS.target_x, 1.5) and FS.hold_bars == 24):
        return FLOW_EVIDENCE["live_rate"], ""
    for key, E in FLOW_EVIDENCE["exits"].items():
        ks, kt, hb = key.split("|")
        if math.isclose(FS.stop_atr, float(ks)) and math.isclose(FS.target_x, float(kt), abs_tol=1e-9) \
                and FS.hold_bars == int(hb):
            return E, f"hedef {FS.target_x:g}× ile; sonradan yapılan çıkış testi"
    return FLOW_EVIDENCE["live_rate"], "bu çıkış ayarı test edilmedi; varsayılan çıkışın (stop 3 ATR, hedef 1.5×, 120 dk) sonucu"


INDEPENDENT_TESTS = (("h0", "2025-01→06"), ("y24", "2024-07→12"))   # periods first used for these checks


def flow_evidence_line(FS: "FlowSettings | None" = None) -> str:
    E, note = flow_evidence_for(FS)
    ind = [f"{lab}: {E[k + '_avg_r']:+.3f}R" for k, lab in INDEPENDENT_TESTS if k + "_avg_r" in E]
    h0 = f" · bağımsız test {', '.join(ind)}/işlem" if ind else ""
    return (f"Saklı test (2025-07→12 ve 2026-09→11; ücret, kayma, funding dahil{'; ' + note if note else ''}): "
            f"{E['signals_per_day']:.0f} sinyal/gün · %{E['win'] * 100:.0f} kazanma · ort. {E['avg_r']:+.3f}R/işlem{h0} → "
            + ("<b>kanıtlı</b>" if FLOW_EVIDENCE.get("positive") else "<b>kâr kanıtı yok</b>"))


def format_flow_signal(tr: FlowTrade, FS: "FlowSettings") -> str:
    e = html.escape
    p, tick, d = tr.ref, tr.tick, tr.d
    D = FS.stop_atr * tr.atr * p
    stop, tgt = p - d * D, p + d * FS.target_x * D
    band = 0.3 * tr.atr * p
    head = "🧪 <b>DENEYSEL · AKIŞ</b>" if not FLOW_EVIDENCE.get("positive") else "✅ <b>AKIŞ</b>"
    L = [f"{head} · bugün #{tr.seq}",
         f"{'🟢' if d > 0 else '🔴'} <b>{e(tr.symbol)} {tr.side}</b> · 5m · {utc(tr.t, '%H:%M')} UTC",
         f"Giriş: <b>piyasa</b> ≈ <code>{pfmt(p, tick)}</code> (fiyat <code>{pfmt(p - band, tick)}</code>–"
         f"<code>{pfmt(p + band, tick)}</code> dışına çıktıysa girme)",
         f"Stop: <code>{pfmt(stop, tick)}</code> ({FS.stop_atr:g} ATR · %{D / p * 100:.2f})",
         f"Hedef: <code>{pfmt(tgt, tick)}</code> ({FS.target_x:g}× stop · %{FS.target_x * D / p * 100:.2f})",
         f"Süre: hedef/stop olmazsa {utc(tr.t + FS.hold_bars * MIN5, '%H:%M')} UTC'de piyasadan çık "
         f"({FS.hold_bars * 5} dk)",
         f"Model: 1 saatte beklenen hareket {tr.pred:+.2f} ATR (%{tr.pred * tr.atr * 100:+.2f}) · eşik {tr.thr:.2f} ATR "
         f"(×{abs(tr.pred) / tr.thr:.1f})" if tr.thr > 0 else f"Model: 1 saatte beklenen hareket {tr.pred:+.2f} ATR"]
    if tr.drivers:
        L += ["", "<b>Alıcı/satıcı akışı ve pozisyonlanma</b> (bu yöne en çok iten):"]
        for x in tr.drivers:
            L.append(f"• {e(x['label'])}: {e(x['text'])}")
    lv = tr.levels
    if lv:
        parts = [f"{lab} <code>{pfmt(lv[k], tick)}</code>" for k, lab in (("hh", "24s tepe"), ("ll", "24s dip"), ("vwap", "VWAP"))
                 if k in lv and lv[k] is not None and math.isfinite(lv[k])]
        if parts:
            L.append("Seviyeler: " + " · ".join(parts))
    if tr.spread_bps is not None:
        L.append(f"Spread {tr.spread_bps:.1f} bp · ATR(5m) %{tr.atr * 100:.2f}")
    L += ["", f"<i>{flow_evidence_line(FS)}</i>",
          "<i>Analiz amaçlıdır; sistem emir göndermez. Risk: işlem başına sabit küçük oran.</i>"]
    return "\n".join(L)


def format_flow_close(tr: FlowTrade) -> str:
    sym = html.escape(tr.symbol)
    if tr.state == "CANCELLED":
        return f"✖️ {sym} {tr.side} akış sinyali iptal: {html.escape(tr.reason)}"
    icon = {"hedef": "✅", "stop": "❌", "süre doldu": "⏱"}.get(tr.reason, "🏁")
    return (f"{icon} {sym} {tr.side} kapandı ({html.escape(tr.reason)}): net {tr.r:+.2f}R (%{(tr.bps or 0) / 100:+.2f}) · "
            f"giriş <code>{pfmt(tr.entry_ref or 0, tr.tick)}</code> → çıkış <code>{pfmt(tr.exit_price or 0, tr.tick)}</code> "
            f"(ücret + kayma + funding dahil)")


def flow_summary_line(rows: list[dict[str, Any]], a: int, b: int) -> str:
    rs = [float(x["r"]) for x in rows if x["state"] == "CLOSED" and x["r"] is not None and x["exit_t"] is not None
          and a <= x["exit_t"] < b]
    n = sum(1 for x in rows if a <= x["t"] < b)
    if not rs:
        return f"{n} sinyal · kapanan işlem yok"
    return (f"{n} sinyal · {len(rs)} kapanan · kazanma %{np.mean(np.array(rs) > 0) * 100:.0f} · ort. {np.mean(rs):+.2f}R · "
            f"toplam {np.sum(rs):+.1f}R")


def flow_report_lines(rows: list[dict[str, Any]], recent_days: int = 14, FS: "FlowSettings | None" = None) -> list[str]:
    """`python stp5m.py report`: live results of the flow signals (rows from Storage.flow_since)."""
    E, note = flow_evidence_for(FS)
    closed = [x for x in rows if x["state"] == "CLOSED" and x["r"] is not None and x["exit_t"] is not None]
    n_open = sum(1 for x in rows if x["state"] == "OPEN")
    n_cancel = sum(1 for x in rows if x["state"] == "CANCELLED")
    out = [f"AKIŞ motoru (Telegram'a giden sinyaller): {len(rows)} sinyal · {len(closed)} kapanan · {n_open} açık · "
           f"{n_cancel} iptal (giriş dakikasının verisi yok)"]
    if closed:
        r = np.array([float(x["r"]) for x in closed])
        days = np.array([int(x["exit_t"]) // DAY for x in closed])
        out.append(f"  canlı: kazanma %{np.mean(r > 0) * 100:.0f} · ort. {r.mean():+.3f}R · toplam {r.sum():+.1f}R · "
                   f"%95 GA (gün kümeli) {_ci(day_cluster_ci(days, r))}")
        for d, name in ((1, "LONG"), (-1, "SHORT")):
            rd = np.array([float(x["r"]) for x in closed if x["dir"] == d])
            if rd.size:
                out.append(f"  {name:5s}: {rd.size} kapanan · kazanma %{np.mean(rd > 0) * 100:.0f} · ort. {rd.mean():+.3f}R")
        why = Counter(str(x["reason"]) for x in closed)
        out.append("  çıkış: " + " · ".join(f"{k} {v} (%{v / len(closed) * 100:.0f})" for k, v in why.most_common()))
        kts = sorted({x.get("target_x") for x in closed if x.get("target_x") is not None}, reverse=True)
        if len(kts) > 1:                                  # the exit setting was changed while running
            for kt in kts:
                rk = np.array([float(x["r"]) for x in closed if x.get("target_x") == kt])
                wk = Counter(str(x["reason"]) for x in closed if x.get("target_x") == kt)
                out.append(f"  hedef {kt:g}× stop ile: {rk.size} kapanan · kazanma %{np.mean(rk > 0) * 100:.0f} · "
                           f"ort. {rk.mean():+.3f}R · toplam {rk.sum():+.1f}R · "
                           + " · ".join(f"{k} %{v / rk.size * 100:.0f}" for k, v in wk.most_common()))
        out.append(f"  son {recent_days} gün (UTC, kapanış gününe göre):")
        last = int(days.max())
        for d in range(last - recent_days + 1, last + 1):
            k = days == d
            if k.any():
                out.append(f"    {utc(d * DAY, '%Y-%m-%d')}: {int(k.sum()):3d} kapanan · ort. {r[k].mean():+.3f}R · "
                           f"toplam {r[k].sum():+.1f}R")
    out.append(f"  saklı test beklentisi{' (' + note + ')' if note else ''}: {E['signals_per_day']:.0f} sinyal/gün · "
               f"%{E['win'] * 100:.0f} kazanma · ort. {E['avg_r']:+.3f}R · %95 GA [{E['ci'][0]:+.3f}, {E['ci'][1]:+.3f}]")
    for k, lab in INDEPENDENT_TESTS:
        if k + "_avg_r" in E:
            out.append(f"  bağımsız test ({lab}, daha önce hiç kullanılmamış dönem): ort. {E[k + '_avg_r']:+.3f}R · "
                       f"%95 GA [{E[k + '_ci'][0]:+.3f}, {E[k + '_ci'][1]:+.3f}]")
    out.append("  İşlem başı R'nin dağılımı geniş (std ≈ 0.87R): 500 işlemde GA ±0.08R, 5000 işlemde ±0.02R olur. "
               "−0.02R ile 0'ı ayırmak için ~5000 işlem gerekir; 500 işlem yalnızca büyük farkları gösterir.")
    return out


# =================================================================================================
# Signal state machine — the SAME rules drive the live engine and the backtest
# =================================================================================================

class SState(str, enum.Enum):
    RAW_CANDIDATE = "RAW_CANDIDATE"
    SETUP_DETECTED = "SETUP_DETECTED"
    PENDING_RETEST = "PENDING_RETEST"
    ARMED_ENTRY_ZONE = "ARMED_ENTRY_ZONE"
    MICRO_CONFIRM = "MICRO_CONFIRM"
    LIMIT_ENTRY_SIGNAL = "LIMIT_ENTRY_SIGNAL"   # published (Telegram)
    ENTRY_FILLED = "ENTRY_FILLED"
    MANAGED_TRADE = "MANAGED_TRADE"            # after TP1: partial taken, stop at break-even
    CANCELLED = "CANCELLED"
    EXPIRED = "EXPIRED"
    CLOSED = "CLOSED"                          # trade finished (targets / stop / time / reverse signal)


PRE_PUBLISH = {SState.RAW_CANDIDATE, SState.SETUP_DETECTED, SState.PENDING_RETEST, SState.ARMED_ENTRY_ZONE,
               SState.MICRO_CONFIRM}
OPEN_STATES = {SState.ENTRY_FILLED, SState.MANAGED_TRADE}
TERMINAL = {SState.CANCELLED, SState.EXPIRED, SState.CLOSED}
ALLOWED: dict[SState, set[SState]] = {
    SState.RAW_CANDIDATE: {SState.SETUP_DETECTED, SState.CANCELLED},
    SState.SETUP_DETECTED: {SState.PENDING_RETEST, SState.ARMED_ENTRY_ZONE, SState.CANCELLED, SState.EXPIRED},
    SState.PENDING_RETEST: {SState.ARMED_ENTRY_ZONE, SState.CANCELLED, SState.EXPIRED},
    SState.ARMED_ENTRY_ZONE: {SState.MICRO_CONFIRM, SState.LIMIT_ENTRY_SIGNAL, SState.CANCELLED, SState.EXPIRED},
    SState.MICRO_CONFIRM: {SState.LIMIT_ENTRY_SIGNAL, SState.CANCELLED, SState.EXPIRED},
    SState.LIMIT_ENTRY_SIGNAL: {SState.ENTRY_FILLED, SState.CANCELLED, SState.EXPIRED},
    SState.ENTRY_FILLED: {SState.MANAGED_TRADE, SState.CLOSED},
    SState.MANAGED_TRADE: {SState.CLOSED},
}


class InvalidTransition(RuntimeError):
    pass


@dataclass
class Event:
    t: int
    kind: str            # 'state' | 'tp' | 'stop_moved' | 'funding'
    state: str
    reason: str
    data: dict[str, Any] = field(default_factory=dict)


@dataclass
class Signal:
    id: str
    plan: Plan
    state: SState = SState.RAW_CANDIDATE
    created_t: int = 0
    approved: bool = False
    shadow: bool = True
    events: list[Event] = field(default_factory=list)
    publish_t: int | None = None
    publish_price: float | None = None
    fill_t: int | None = None
    fill_close_t: int | None = None
    stop: float = 0.0
    tp_hits: int = 0
    remaining: float = 1.0
    pnl: float = 0.0             # price units per 1 unit of position (fees and funding included)
    fees: float = 0.0
    funding: float = 0.0
    exit_t: int | None = None
    close_reason: str = ""
    micro_count: int = -1
    mfe: float = 0.0             # price units
    mae: float = 0.0
    telegram_msg_id: int | None = None
    version: int = 0

    @property
    def symbol(self) -> str:
        return self.plan.setup.symbol

    @property
    def d(self) -> int:
        return self.plan.setup.direction

    @property
    def r(self) -> float:
        return self.pnl / self.plan.risk_net

    @property
    def is_terminal(self) -> bool:
        return self.state in TERMINAL

    @property
    def filled(self) -> bool:
        return self.fill_t is not None


def make_signal_id(p: Plan) -> str:
    h = hashlib.sha1(f"{p.setup.symbol}|{p.setup.strategy}|{p.d}|{p.setup.t}|{p.entry}".encode()).hexdigest()[:8].upper()
    return f"{p.setup.symbol}-{'L' if p.d > 0 else 'S'}-{h}"


class SignalMachine:
    """Pure decision logic (no I/O). Feed closed 1m bars (and, live, trades) in time order.

    Rules (identical in `fast_simulate`):
      * not yet published: expiry -> runaway toward TP1 -> price through the stop level -> 5m close beyond the
        invalidation -> arming/publication at a 1m CLOSE that is on the resting side of the limit and within the
        arm distance (never chase). Micro strategies: arm -> zone touch -> 1m confirmation close within N bars.
      * published limit: expiry -> FILL if price trades THROUGH the entry -> runaway -> 5m invalidation.
        A fill and a stop in the same bar = stop (conservative); targets are not credited in the fill bar.
      * open trade: stop first when stop and target share a bar; TP1 moves the stop to break-even (+fees),
        effective from the next bar; time exit after max hold; funding at the real settlement times (1h, 4h or 8h) while open.
    """

    def __init__(self, micro_max: int = 6, funding_fn: Callable[[str, int], float] | None = None):
        self.micro_max = micro_max
        self.funding_fn = funding_fn or (lambda sym, t: 0.0)

    # ------------------------------------------------------------------ transitions
    def _go(self, s: Signal, new: SState, t: int, reason: str, **data: Any) -> Event:
        if new not in ALLOWED.get(s.state, set()):
            raise InvalidTransition(f"{s.id}: {s.state.value} -> {new.value}")
        s.state = new
        s.version += 1
        ev = Event(t, "state", new.value, reason, data)
        s.events.append(ev)
        return ev

    def start(self, s: Signal, t: int, price: float) -> list[Event]:
        """Detection at the close of the 5m bar (time t, close `price`)."""
        p = s.plan
        s.created_t = t
        s.stop = p.stop
        evs = [self._go(s, SState.SETUP_DETECTED, t, p.setup.label, score=p.score)]
        if p.d * (price - p.runaway) >= 0:
            evs.append(self._go(s, SState.CANCELLED, t, "price already moved toward TP1 at detection"))
            return evs
        dist = p.d * (price - p.entry)
        if p.setup.confirm == "none":
            if p.tt < dist <= p.arm_dist:
                evs.append(self._go(s, SState.ARMED_ENTRY_ZONE, t, "price within the arm distance"))
                evs.append(self._publish(s, t, price))
            else:
                evs.append(self._go(s, SState.PENDING_RETEST, t, "waiting for price to come back to the zone"))
        else:
            if dist <= p.arm_dist:
                evs.append(self._go(s, SState.ARMED_ENTRY_ZONE, t, "price within the arm distance"))
            else:
                evs.append(self._go(s, SState.PENDING_RETEST, t, "waiting for price to come back to the zone"))
        return evs

    def _publish(self, s: Signal, t: int, price: float) -> Event:
        s.publish_t, s.publish_price = t, price
        return self._go(s, SState.LIMIT_ENTRY_SIGNAL, t, "limit entry published", price=price)

    def cancel(self, s: Signal, t: int, reason: str) -> list[Event]:
        if s.state in PRE_PUBLISH or s.state is SState.LIMIT_ENTRY_SIGNAL:
            return [self._go(s, SState.CANCELLED, t, reason)]
        return []

    def force_exit(self, s: Signal, t: int, price: float, reason: str) -> list[Event]:
        """Reverse signal / manual: unfilled -> cancelled, open -> closed at market."""
        if s.state in OPEN_STATES:
            return self._exit(s, t, price * (1 - s.d * s.plan.slip_mkt), s.plan.taker, reason)
        return self.cancel(s, t, reason)

    def _exit(self, s: Signal, t: int, xp: float, fee: float, reason: str, frac: float | None = None) -> list[Event]:
        p = s.plan
        f = s.remaining if frac is None else frac
        s.pnl += s.d * (xp - p.entry) * f - xp * fee * f
        s.fees += xp * fee * f
        s.remaining = max(0.0, s.remaining - f)
        if s.remaining <= 1e-9:
            s.remaining = 0.0
            s.exit_t, s.close_reason = t, reason
            return [self._go(s, SState.CLOSED, t, reason, r=round(s.r, 4))]
        return []

    def _fill(self, s: Signal, t_open: int, t_close: int) -> list[Event]:
        p = s.plan
        s.fill_t, s.fill_close_t = t_open, t_close
        s.pnl -= p.entry * p.maker
        s.fees += p.entry * p.maker
        return [self._go(s, SState.ENTRY_FILLED, t_close, "limit filled (traded through)", price=p.entry)]

    # ------------------------------------------------------------------ bar processing
    def on_bar(self, s: Signal, t_open: int, o: float, h: float, l: float, c: float, dr: float,
               trades_covered: bool = False) -> list[Event]:
        """One CLOSED 1m bar. 5m invalidation is checked here when the bar closes a 5m bar.

        trades_covered=True (live only): every trade of this minute was already fed through `on_trade`, which
        handled fills, stops and targets in their true order. The bar then only drives the close/time based
        rules; its high/low are not used again for fills, stops or targets (the high of a bar can lie before
        a fill or the low before TP1, and re-using them would invent events)."""
        if s.is_terminal:
            return []
        p, d = s.plan, s.d
        t_close = t_open + MIN1
        five = t_close % MIN5 == 0
        hi_d, lo_d = (h, l) if d > 0 else (-l, -h)       # favourable extreme / adverse extreme (signed)
        if s.state in PRE_PUBLISH:
            if t_open >= p.deadline:
                return [self._go(s, SState.EXPIRED, p.deadline, "limit not reached in time")]
            if (h >= p.runaway) if d > 0 else (l <= p.runaway):
                return [self._go(s, SState.CANCELLED, t_close, "price moved toward TP1 without a retest")]
            if (l <= p.stop) if d > 0 else (h >= p.stop):
                return [self._go(s, SState.CANCELLED, t_close, "price traded through the stop level before entry")]
            if five and d * (c - p.invalidation) < 0:
                return [self._go(s, SState.CANCELLED, t_close, "structure broken (5m close beyond invalidation)")]
            dist = d * (c - p.entry)
            evs: list[Event] = []
            if p.setup.confirm == "none":
                if p.tt < dist <= p.arm_dist:
                    evs.append(self._go(s, SState.ARMED_ENTRY_ZONE, t_close, "price within the arm distance"))
                    evs.append(self._publish(s, t_close, c))
                return evs
            # micro confirmation path
            if s.state in (SState.SETUP_DETECTED, SState.PENDING_RETEST):
                if dist <= p.arm_dist:
                    evs.append(self._go(s, SState.ARMED_ENTRY_ZONE, t_close, "price within the arm distance"))
                else:
                    return evs
            if s.state is SState.ARMED_ENTRY_ZONE:
                touch = (l <= p.zone_hi) if d > 0 else (h >= p.zone_lo)
                if not touch:
                    return evs
                evs.append(self._go(s, SState.MICRO_CONFIRM, t_close, "price in the entry zone, waiting for 1m confirmation"))
                s.micro_count = 0
            else:
                s.micro_count += 1
            edge = p.zone_hi if d > 0 else p.zone_lo
            if d * (c - edge) >= 0 and d * (c - o) > 0 and d * dr > 0:
                if p.tt < dist <= p.arm_dist:
                    evs.append(self._publish(s, t_close, c))
                else:
                    evs.append(self._go(s, SState.CANCELLED, t_close, "1m confirmation came too far from the entry"))
            elif s.micro_count >= self.micro_max:
                evs.append(self._go(s, SState.CANCELLED, t_close, "no 1m confirmation in time"))
            return evs
        if s.state is SState.LIMIT_ENTRY_SIGNAL:
            if t_open >= p.deadline:
                return [self._go(s, SState.EXPIRED, p.deadline, "limit not filled in time")]
            if not trades_covered and ((l <= p.entry - p.tt) if d > 0 else (h >= p.entry + p.tt)):
                evs = self._fill(s, t_open, t_close)
                s.mae = max(s.mae, d * (p.entry - (l if d > 0 else h)))
                if (l <= s.stop) if d > 0 else (h >= s.stop):
                    evs += self._exit(s, t_close, s.stop * (1 - d * p.slip_stop), p.taker, "stop loss (fill bar)")
                if not s.is_terminal:
                    evs += self._funding(s, t_close)
                return evs
            if (h >= p.runaway) if d > 0 else (l <= p.runaway):
                return [self._go(s, SState.CANCELLED, t_close, "price moved toward TP1 without filling")]
            if five and d * (c - p.invalidation) < 0:
                return [self._go(s, SState.CANCELLED, t_close, "structure broken (5m close beyond invalidation)")]
            return []
        # open trade
        evs = []
        if trades_covered:
            if s.fill_close_t is not None and t_close > s.fill_close_t:
                s.mfe = max(s.mfe, hi_d - d * p.entry)
                s.mae = max(s.mae, d * p.entry - lo_d)
            if s.fill_close_t is not None and t_close >= s.fill_close_t + p.max_hold_ms:
                return self._exit(s, t_close, c * (1 - d * p.slip_mkt), p.taker, "max holding time")
            return self._funding(s, t_close)
        s.mfe = max(s.mfe, hi_d - d * p.entry)
        s.mae = max(s.mae, d * p.entry - lo_d)
        if (l <= s.stop) if d > 0 else (h >= s.stop):
            why = "stop loss" if s.tp_hits == 0 else "break-even stop"
            return self._exit(s, t_close, s.stop * (1 - d * p.slip_stop), p.taker, why)
        while s.tp_hits < len(p.targets):
            tp = p.targets[s.tp_hits][0]
            if not ((h >= tp + p.tt) if d > 0 else (l <= tp - p.tt)):
                break
            k = s.tp_hits
            s.tp_hits += 1
            last = s.tp_hits == len(p.targets)
            evs.append(Event(t_close, "tp", s.state.value, f"TP{k + 1} hit", {"price": tp, "fraction": p.alloc[k]}))
            evs += self._exit(s, t_close, tp, p.maker, f"TP{k + 1} (final target)" if last else f"TP{k + 1}",
                              frac=None if last else p.alloc[k])
            if s.is_terminal:
                return evs
            if k == 0:
                s.stop = p.be_price
                evs.append(Event(t_close, "stop_moved", SState.MANAGED_TRADE.value, "stop moved to break-even (+fees)",
                                 {"stop": p.be_price}))
                evs.append(self._go(s, SState.MANAGED_TRADE, t_close, "TP1 taken, managing the rest"))
        if s.fill_close_t is not None and t_close >= s.fill_close_t + p.max_hold_ms:
            evs += self._exit(s, t_close, c * (1 - d * p.slip_mkt), p.taker, "max holding time")
            return evs
        evs += self._funding(s, t_close)
        return evs

    def _funding(self, s: Signal, t_close: int) -> list[Event]:
        """funding_fn returns the settled rate when a settlement happened exactly at t_close, else 0."""
        if t_close % HOUR != 0 or s.remaining <= 0:
            return []
        rate = self.funding_fn(s.symbol, t_close)
        if not rate:
            return []
        amt = s.d * rate * s.plan.entry * s.remaining
        s.pnl -= amt
        s.funding += amt
        return [Event(t_close, "funding", s.state.value, "funding", {"rate": rate})]

    def on_trade(self, s: Signal, t: int, price: float) -> list[Event]:
        """Live trades between bar closes: fills, stops and targets react immediately (no ambiguity)."""
        if s.is_terminal:
            return []
        p, d = s.plan, s.d
        if s.state is SState.LIMIT_ENTRY_SIGNAL:
            if t >= p.deadline:
                return []
            if d * (p.entry - price) >= p.tt:
                s.fill_t, s.fill_close_t = t, t - t % MIN1 + MIN1
                s.pnl -= p.entry * p.maker
                s.fees += p.entry * p.maker
                return [self._go(s, SState.ENTRY_FILLED, t, "limit filled (traded through)", price=p.entry)]
            return []
        if s.state in OPEN_STATES:
            if d * (s.stop - price) >= 0:
                why = "stop loss" if s.tp_hits == 0 else "break-even stop"
                return self._exit(s, t, s.stop * (1 - d * p.slip_stop), p.taker, why)
            evs = []
            while s.tp_hits < len(p.targets) and d * (price - p.targets[s.tp_hits][0]) >= p.tt:
                k = s.tp_hits
                tp = p.targets[k][0]
                s.tp_hits += 1
                last = s.tp_hits == len(p.targets)
                evs.append(Event(t, "tp", s.state.value, f"TP{k + 1} hit", {"price": tp, "fraction": p.alloc[k]}))
                evs += self._exit(s, t, tp, p.maker, f"TP{k + 1} (final target)" if last else f"TP{k + 1}",
                                  frac=None if last else p.alloc[k])
                if s.is_terminal:
                    return evs
                if k == 0:
                    s.stop = p.be_price
                    evs.append(Event(t, "stop_moved", SState.MANAGED_TRADE.value, "stop moved to break-even (+fees)",
                                     {"stop": p.be_price}))
                    evs.append(self._go(s, SState.MANAGED_TRADE, t, "TP1 taken, managing the rest"))
            return evs
        return []


# --------------------------------------------------------------------------------- fast simulator

@dataclass
class M1:
    """1m arrays of one symbol for the simulator."""
    t: np.ndarray
    o: np.ndarray
    h: np.ndarray
    l: np.ndarray
    c: np.ndarray
    dr: np.ndarray

    @classmethod
    def from_bars(cls, b: Bars) -> "M1":
        with np.errstate(invalid="ignore", divide="ignore"):
            dr = np.where(b.qv > 0, (2 * b.tbq - b.qv) / b.qv, 0.0)
        return cls(b.t, b.o, b.h, b.l, b.c, dr)


@dataclass
class Outcome:
    published: bool
    publish_t: int | None
    filled: bool
    fill_t: int | None
    final_state: str
    reason: str
    exit_t: int | None
    r: float
    tp_hits: int
    fees_r: float
    funding_r: float
    mfe_r: float
    mae_r: float


def _first(mask: np.ndarray) -> int:
    k = int(np.argmax(mask)) if mask.size else 0
    return k if mask.size and mask[k] else -1


def fast_simulate(p: Plan, m: M1, funding: dict[int, float] | None = None, force_t: int | None = None,
                  micro_max: int = 6, horizon_ms: int | None = None) -> Outcome:
    """Same rules as SignalMachine, evaluated with vectorised searches (tested for equality)."""
    st, d = p.setup, p.setup.direction
    funding = funding or {}
    t_det = st.t
    j0 = int(np.searchsorted(m.t, t_det, side="left"))
    end_t = (p.deadline + p.max_hold_ms + 2 * MIN5) if horizon_ms is None else t_det + horizon_ms
    j1 = int(np.searchsorted(m.t, end_t, side="left"))
    t, o, h, l, c, dr = (x[j0:j1] for x in (m.t, m.o, m.h, m.l, m.c, m.dr))
    n = t.size
    tcl = t + MIN1
    five = (tcl % MIN5) == 0
    hs, ls = (h, l) if d > 0 else (-l, -h)          # signed favourable / adverse extremes
    cs = d * c
    entry_s, stop_s = d * p.entry, d * p.stop
    run_s, inv_s = d * p.runaway, d * p.invalidation
    fx = int(np.searchsorted(tcl, force_t, side="left")) if force_t is not None else n
    if force_t is not None and fx >= n:
        fx = n

    def out(state: str, reason: str, pub=None, fill=None, exit_t=None, r=0.0, tp=0, fees=0.0, fund=0.0, mfe=0.0, mae=0.0):
        return Outcome(pub is not None, pub, fill is not None, fill, state, reason, exit_t, r, tp, fees / p.risk_net,
                       fund / p.risk_net, mfe / p.risk_net, mae / p.risk_net)

    # ---------------- pre-publication
    exp_i = _first(t >= p.deadline)
    exp_i = n if exp_i < 0 else exp_i
    run_i = _first(hs >= run_s)
    stp_i = _first(ls <= stop_s)
    inv_i = _first(five & (cs < inv_s))
    run_i, stp_i, inv_i = (n if x < 0 else x for x in (run_i, stp_i, inv_i))
    kill = min(exp_i, run_i, stp_i, inv_i)
    kill_reason = ("EXPIRED", "limit not reached in time") if kill == exp_i else \
        ("CANCELLED", "price moved toward TP1 without a retest") if kill == run_i else \
        ("CANCELLED", "price traded through the stop level before entry") if kill == stp_i else \
        ("CANCELLED", "structure broken (5m close beyond invalidation)")
    c0 = p.detect_close
    if d * (c0 - p.runaway) >= 0:
        return out("CANCELLED", "price already moved toward TP1 at detection", exit_t=int(t_det))
    dist_det = d * (c0 - p.entry)
    dist = cs - entry_s
    pub_i = -2   # -1 means published at detection
    if st.confirm == "none":
        if p.tt < dist_det <= p.arm_dist:
            pub_i = -1
        else:
            a_i = _first((dist > p.tt) & (dist <= p.arm_dist))
            a_i = n if a_i < 0 else a_i
            if kill <= a_i or fx < a_i:
                if fx < kill and fx < a_i:
                    return out("CANCELLED", "reverse signal", exit_t=int(tcl[fx]))
                if kill >= n:
                    return out("PENDING_RETEST", "data end")
                return out(kill_reason[0], kill_reason[1], exit_t=int(p.deadline if kill == exp_i else tcl[kill]))
            pub_i = a_i
    else:
        armed_at = -1 if dist_det <= p.arm_dist else _first(dist <= p.arm_dist)
        if armed_at == -1 and not dist_det <= p.arm_dist:
            armed_at = n
        start = 0 if armed_at == -1 else armed_at
        touch = (ls <= (d * p.zone_hi if d > 0 else d * p.zone_lo))
        tc_i = _first(touch[start:]) if start < n else -1
        tc_i = n if tc_i < 0 else tc_i + start
        edge_s = d * (p.zone_hi if d > 0 else p.zone_lo)
        conf = (cs >= edge_s) & (d * (c - o) > 0) & (d * dr > 0)
        cf_i = -1
        if tc_i < n:
            seg = conf[tc_i:min(n, tc_i + micro_max + 1)]
            cf_i = _first(seg)
            cf_i = tc_i + cf_i if cf_i >= 0 else -1
        stop_point = cf_i if cf_i >= 0 else (tc_i + micro_max if tc_i < n else n)
        if kill <= stop_point or fx < stop_point:
            if fx < kill and fx < stop_point:
                return out("CANCELLED", "reverse signal", exit_t=int(tcl[fx]))
            if kill >= n:
                return out("PENDING_RETEST", "data end")
            return out(kill_reason[0], kill_reason[1], exit_t=int(p.deadline if kill == exp_i else tcl[kill]))
        if stop_point >= n:
            return out("MICRO_CONFIRM", "data end")
        if cf_i < 0:
            return out("CANCELLED", "no 1m confirmation in time", exit_t=int(tcl[stop_point]))
        if not (p.tt < dist[cf_i] <= p.arm_dist):
            return out("CANCELLED", "1m confirmation came too far from the entry", exit_t=int(tcl[cf_i]))
        pub_i = cf_i
    pub_t = int(t_det if pub_i == -1 else tcl[pub_i])
    if pub_i >= 0 and fx == pub_i:
        return out("CANCELLED", "reverse signal", pub=pub_t, exit_t=int(tcl[fx]))
    # ---------------- published limit
    b0 = pub_i + 1
    if b0 >= n:
        return out("LIMIT_ENTRY_SIGNAL", "data end", pub=pub_t)
    seg = slice(b0, n)
    fill_i = _first(ls[seg] <= entry_s - p.tt)
    e_i = _first(t[seg] >= p.deadline)
    r_i = _first(hs[seg] >= run_s)
    v_i = _first(five[seg] & (cs[seg] < inv_s))
    fill_i, e_i, r_i, v_i = (n if x < 0 else x + b0 for x in (fill_i, e_i, r_i, v_i))
    if e_i <= min(fill_i, r_i, v_i, fx) and e_i < n:
        return out("EXPIRED", "limit not filled in time", pub=pub_t, exit_t=int(p.deadline))
    if fill_i > min(r_i, v_i) or fill_i > fx:
        k = min(r_i, v_i, fx, e_i)
        if k >= n:
            return out("LIMIT_ENTRY_SIGNAL", "data end", pub=pub_t)
        if k == fx and fx < min(r_i, v_i):
            return out("CANCELLED", "reverse signal", pub=pub_t, exit_t=int(tcl[fx]))
        if k == r_i:
            return out("CANCELLED", "price moved toward TP1 without filling", pub=pub_t, exit_t=int(tcl[r_i]))
        return out("CANCELLED", "structure broken (5m close beyond invalidation)", pub=pub_t, exit_t=int(tcl[v_i]))
    if fill_i >= n:
        return out("LIMIT_ENTRY_SIGNAL", "data end", pub=pub_t)
    # ---------------- open trade
    f = fill_i
    fill_t = int(t[f])
    pnl = -p.entry * p.maker
    fees = p.entry * p.maker
    exits: list[tuple[int, float]] = []          # (bar index, fraction)
    mae = max(0.0, entry_s - ls[f])
    mfe = 0.0
    stop_cur = stop_s
    tp_hits = 0
    reason = ""
    state = "ENTRY_FILLED"
    rem = 1.0
    hold_deadline = int(tcl[f]) + p.max_hold_ms
    if ls[f] <= stop_s:
        xp = p.stop * (1 - d * p.slip_stop)
        pnl += d * (xp - p.entry) - xp * p.taker
        fees += xp * p.taker
        return out("CLOSED", "stop loss (fill bar)", pub=pub_t, fill=fill_t, exit_t=int(tcl[f]), r=pnl / p.risk_net,
                   fees=fees, mae=mae)
    cur = f
    forced: set[int] = set()
    if fx == f:
        k = f
        xp = c[k] * (1 - d * p.slip_mkt)
        pnl += d * (xp - p.entry) - xp * p.taker
        fees += xp * p.taker
        fund = 0.0
        if funding and int(tcl[f]) in funding:
            fund = d * funding[int(tcl[f])] * p.entry
            pnl -= fund
        return out("CLOSED", "reverse signal", pub=pub_t, fill=fill_t, exit_t=int(tcl[f]), r=pnl / p.risk_net,
                   fees=fees, fund=fund, mae=mae)
    tps_s = [d * tp for tp, _ in p.targets]
    exit_bar = -1
    while True:
        a0 = cur + 1
        if a0 >= n:
            reason = "data end"
            break
        sl_ = slice(a0, n)
        s_i = _first(ls[sl_] <= stop_cur)
        tp_i = _first(hs[sl_] >= tps_s[tp_hits] + p.tt) if tp_hits < len(tps_s) else -1
        tm_i = _first(tcl[sl_] >= hold_deadline)
        s_i, tp_i, tm_i = (n if x < 0 else x + a0 for x in (s_i, tp_i, tm_i))
        k = min(s_i, tp_i, tm_i, fx if fx > f else n)
        if k >= n:
            reason = "data end"
            break
        if k == s_i:
            xp = (stop_cur / d) * (1 - d * p.slip_stop)
            pnl += d * (xp - p.entry) * rem - xp * p.taker * rem
            fees += xp * p.taker * rem
            exits.append((k, rem))
            rem = 0.0
            reason = "stop loss" if tp_hits == 0 else "break-even stop"
            exit_bar = k
            break
        if k == tp_i:
            while tp_hits < len(tps_s) and hs[k] >= tps_s[tp_hits] + p.tt:
                tp = p.targets[tp_hits][0]
                last = tp_hits == len(tps_s) - 1
                fr = rem if last else p.alloc[tp_hits]
                pnl += d * (tp - p.entry) * fr - tp * p.maker * fr
                fees += tp * p.maker * fr
                exits.append((k, fr))
                rem -= fr
                tp_hits += 1
                if tp_hits == 1:
                    stop_cur = d * p.be_price
                    state = "MANAGED_TRADE"
            if rem <= 1e-9:
                rem = 0.0
                reason = f"TP{tp_hits} (final target)"
                exit_bar = k
                break
            if tcl[k] >= hold_deadline or k == fx:
                xp = c[k] * (1 - d * p.slip_mkt)
                pnl += d * (xp - p.entry) * rem - xp * p.taker * rem
                fees += xp * p.taker * rem
                if tcl[k] < hold_deadline:
                    forced.add(k)
                exits.append((k, rem))
                rem = 0.0
                reason = "max holding time" if tcl[k] >= hold_deadline else "reverse signal"
                exit_bar = k
                break
            cur = k
            continue
        if k == tm_i or k == fx:
            xp = c[k] * (1 - d * p.slip_mkt)
            pnl += d * (xp - p.entry) * rem - xp * p.taker * rem
            fees += xp * p.taker * rem
            if k != tm_i:
                forced.add(k)
            exits.append((k, rem))
            rem = 0.0
            reason = "max holding time" if k == tm_i else "reverse signal"
            exit_bar = k
            break
    last_bar = exit_bar if exit_bar >= 0 else n - 1
    if last_bar > f:
        mfe = max(0.0, float(hs[f + 1:last_bar + 1].max()) - entry_s)
        mae = max(mae, float(entry_s - ls[f:last_bar + 1].min()))
    # funding at the real settlement times (8h, 4h or 1h depending on the symbol) while still open after
    # that bar's exits
    fund = 0.0
    if funding:
        last_bar = exit_bar if exit_bar >= 0 else n - 1
        fb = [b for b in range(f, last_bar + 1) if int(tcl[b]) in funding] if last_bar - f < 2000 else \
            (np.flatnonzero(np.isin(tcl[f:last_bar + 1], np.fromiter(funding.keys(), np.int64))) + f).tolist()
        for b in fb:
            left = 1.0 - sum(fr for kb, fr in exits if kb < b or (kb == b and kb not in forced))
            if left > 1e-9:
                rate = funding.get(int(tcl[b]), 0.0)
                amt = d * rate * p.entry * left
                fund += amt
                pnl -= amt
    if exit_bar < 0:
        return out(state, "data end", pub=pub_t, fill=fill_t, r=pnl / p.risk_net, tp=tp_hits, fees=fees, fund=fund,
                   mfe=mfe, mae=mae)
    return out("CLOSED", reason, pub=pub_t, fill=fill_t, exit_t=int(tcl[exit_bar]), r=pnl / p.risk_net, tp=tp_hits,
               fees=fees, fund=fund, mfe=mfe, mae=mae)


# =================================================================================================
# Metrics
# =================================================================================================

def day_cluster_ci(days: np.ndarray, r: np.ndarray, n_boot: int = 2000, seed: int = 7) -> tuple[float, float] | None:
    """95 % bootstrap CI of the mean R, resampling whole UTC days (trades on one day are not independent)."""
    if r.size < 10:
        return None
    ud, inv = np.unique(days, return_inverse=True)
    sums, cnts = np.bincount(inv, weights=r), np.bincount(inv)
    rng = np.random.default_rng(seed)
    k = rng.integers(0, ud.size, (n_boot, ud.size))
    s, c = sums[k].sum(axis=1), cnts[k].sum(axis=1)
    bs = s[c > 0] / c[c > 0]
    return float(np.percentile(bs, 2.5)), float(np.percentile(bs, 97.5))


def metrics(recs: list[dict[str, Any]], days: float) -> dict[str, Any]:
    pub = [x for x in recs if x["published"]]
    fil = [x for x in pub if x["filled"] and x["final_state"] == "CLOSED"]
    r = np.array([x["r"] for x in fil])
    out: dict[str, Any] = {"signals": len(pub), "signals_per_day": len(pub) / days if days > 0 else 0.0,
                           "filled": len(fil), "fill_rate": (sum(x["filled"] for x in pub) / len(pub)) if pub else None}
    if not fil:
        return {**out, "win_rate": None, "avg_r": None, "pf": None, "net_r": 0.0, "max_dd_r": 0.0, "ci95": None,
                "tp1": None, "tp2": None, "tp3": None, "stop_first": None, "hold_min": None, "fees_r": None,
                "funding_r": None}
    order = np.argsort([x["exit_t"] for x in fil])
    eq = np.cumsum(r[order])
    dd = float(np.max(np.maximum.accumulate(np.concatenate([[0.0], eq])) - np.concatenate([[0.0], eq])))
    gains, losses = r[r > 0].sum(), -r[r < 0].sum()
    ntp = np.array([x["tp_hits"] for x in fil])
    out.update({
        "win_rate": float(np.mean(r > 0)), "avg_r": float(r.mean()), "pf": float(gains / losses) if losses > 0 else float("inf"),
        "net_r": float(r.sum()), "max_dd_r": dd,
        "ci95": day_cluster_ci(np.array([x["fill_t"] // DAY for x in fil]), r),
        "tp1": float(np.mean(ntp >= 1)), "tp2": float(np.mean(ntp >= 2)), "tp3": float(np.mean(ntp >= 3)),
        "stop_first": float(np.mean([(x["tp_hits"] == 0 and x["reason"].startswith("stop")) for x in fil])),
        "hold_min": float(np.mean([(x["exit_t"] - x["fill_t"]) / MIN1 for x in fil])),
        "fees_r": float(np.mean([x["fees_r"] for x in fil])), "funding_r": float(np.mean([x["funding_r"] for x in fil])),
    })
    return out


# =================================================================================================
# Binance public archive (data.binance.vision): download, cache, parse
# =================================================================================================

class ArchiveStore:
    """Read-through cache of the Binance archive. Missing files (404) are remembered, never invented."""

    def __init__(self, root: str, base_url: str = "https://data.binance.vision"):
        self.root = Path(root)
        self.base = base_url.rstrip("/")
        self.root.mkdir(parents=True, exist_ok=True)
        self._missing_file = self.root / "missing.txt"
        self._missing = set(self._missing_file.read_text().split()) if self._missing_file.is_file() else set()

    def _remember_missing(self, rel: str) -> None:
        if rel not in self._missing:
            self._missing.add(rel)
            with open(self._missing_file, "a") as f:
                f.write(rel + "\n")

    @staticmethod
    def _zip_ok(data: bytes) -> bool:
        try:
            with zipfile.ZipFile(io.BytesIO(data)) as z:
                return bool(z.namelist())
        except (zipfile.BadZipFile, OSError):
            return False

    def fetch(self, rel: str, retries: int = 4) -> bytes | None:
        p = self.root / rel
        if p.is_file() and p.stat().st_size > 0:
            data = p.read_bytes()
            if not rel.endswith(".zip") or self._zip_ok(data):
                return data
            p.unlink()   # corrupt / partial file: download again
        if rel in self._missing:
            return None
        url = f"{self.base}/{urllib.parse.quote(rel)}"
        for k in range(retries):
            try:
                st, _, body = http_request(url, timeout=60)
            except HttpError:
                time.sleep(1.5 * (k + 1))
                continue
            if st == 200 and body and (not rel.endswith(".zip") or self._zip_ok(body)):
                p.parent.mkdir(parents=True, exist_ok=True)
                tmp = p.with_name(f"{p.name}.{os.getpid()}.{threading.get_ident()}.tmp")
                tmp.write_bytes(body)
                tmp.replace(p)
                return body
            if st == 404:
                self._remember_missing(rel)
                return None
            time.sleep(1.5 * (k + 1))
        return None

    def _month_bars(self, rel: str, tf_ms: int) -> Bars | None:
        """Parsed monthly kline file, cached as .npy next to the raw cache (parsing CSV is the slow part)."""
        npy = self.root / "derived" / (rel[:-4] + ".npy")
        if npy.is_file():
            with contextlib.suppress(OSError, ValueError):
                a = np.load(npy)
                return Bars(tf_ms, {f: a[:, i] for i, f in enumerate(BAR_FIELDS)})
        blob = self.fetch(rel)
        if blob is None:
            return None
        b = Bars.from_rows(tf_ms, self._csv_rows(blob))
        a = np.stack([getattr(b, f).astype(np.float64) for f in BAR_FIELDS], axis=1) if len(b) else \
            np.zeros((0, len(BAR_FIELDS)))
        npy.parent.mkdir(parents=True, exist_ok=True)
        tmp = npy.with_name(f"{npy.stem}.{os.getpid()}.tmp.npy")
        np.save(tmp, a)
        tmp.replace(npy)
        return b

    @staticmethod
    def _csv_rows(blob: bytes) -> list[list[str]]:
        with zipfile.ZipFile(io.BytesIO(blob)) as z:
            txt = z.read(z.namelist()[0]).decode()
        return [ln.split(",") for ln in txt.splitlines() if ln and ln[0].isdigit()]

    # ---------------------------------------------------------------- klines
    def klines(self, sym: str, tf: str, start_ms: int, end_ms: int) -> Bars:
        """Monthly files, with daily files for months that are not published (yet)."""
        tf_ms = {"1m": MIN1, "5m": MIN5, "15m": MIN15, "1h": HOUR, "4h": H4, "1d": DAY}[tf]
        rows: list[list[str]] = []
        parts: list[Bars] = []
        for y, mo in months_between(start_ms, end_ms):
            rel = f"data/futures/um/monthly/klines/{sym}/{tf}/{sym}-{tf}-{y}-{mo:02d}.zip"
            mb = self._month_bars(rel, tf_ms)
            month_start = parse_day(f"{y}-{mo:02d}-01")
            if mb is None and month_start >= now_ms() - 62 * DAY:
                # the monthly file of a recent month may not be published yet: use the daily files
                for day in days_of_month(y, mo, start_ms, end_ms):
                    rel_d = f"data/futures/um/daily/klines/{sym}/{tf}/{sym}-{tf}-{day}.zip"
                    blob = self.fetch(rel_d)
                    if blob is not None:
                        rows += self._csv_rows(blob)
            elif mb is not None:
                parts.append(mb)
        b = Bars.from_rows(tf_ms, rows)
        for mb in parts:
            b = b.concat(mb)
        if len(b):
            k0 = int(np.searchsorted(b.t, start_ms, side="left"))
            k1 = int(np.searchsorted(b.t, end_ms, side="left"))
            b = b.slice(k0, k1)
        return b

    # ---------------------------------------------------------------- metrics (open interest, 5m)
    def open_interest(self, sym: str, start_ms: int, end_ms: int) -> tuple[np.ndarray, np.ndarray]:
        """(known_ms, OI). A 5m statistic stamped T is treated as known only at T + 5 minutes."""
        ts, vs = [], []
        for day in iter_days(start_ms, end_ms):
            blob = self.fetch(f"data/futures/um/daily/metrics/{sym}/{sym}-metrics-{day}.zip")
            if blob is None:
                continue
            with zipfile.ZipFile(io.BytesIO(blob)) as z:
                txt = z.read(z.namelist()[0]).decode()
            for ln in txt.splitlines()[1:]:
                parts = ln.split(",")
                if len(parts) < 3:
                    continue
                try:
                    t = int(parse_dt(parts[0]))
                    ts.append(t + MIN5)
                    vs.append(float(parts[2]))
                except ValueError:
                    continue
        if not ts:
            return np.zeros(0, np.int64), np.zeros(0)
        t, v = np.array(ts, np.int64), np.array(vs)
        o = np.argsort(t, kind="stable")
        return t[o], v[o]

    # ---------------------------------------------------------------- bookDepth (coarse L2, 30 s)
    def book_depth(self, sym: str, start_ms: int, end_ms: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """Imbalance within ±0.2 % and ±1 % of the mid from Binance's 30-second depth snapshots.
        Reduced files are cached as .npy; the original zip is deleted after reduction to save disk."""
        T, A, B = [], [], []
        for day in iter_days(start_ms, end_ms):
            red = self.root / "derived" / "bookDepth" / sym / f"{sym}-{day}.npy"
            if red.is_file():
                arr = np.load(red)
            else:
                rel = f"data/futures/um/daily/bookDepth/{sym}/{sym}-bookDepth-{day}.zip"
                blob = self.fetch(rel)
                if blob is None:
                    continue
                arr = reduce_book_depth(blob)
                red.parent.mkdir(parents=True, exist_ok=True)
                np.save(red, arr)
                with contextlib.suppress(OSError):
                    (self.root / rel).unlink()
            if arr.size:
                T.append(arr[:, 0].astype(np.int64))
                A.append(arr[:, 1])
                B.append(arr[:, 2])
        if not T:
            return np.zeros(0, np.int64), np.zeros(0), np.zeros(0)
        return np.concatenate(T), np.concatenate(A), np.concatenate(B)

    # ---------------------------------------------------------------- funding
    def funding(self, sym: str, start_ms: int, end_ms: int) -> tuple[np.ndarray, np.ndarray]:
        ts, vs = [], []
        for y, mo in months_between(start_ms, end_ms):
            blob = self.fetch(f"data/futures/um/monthly/fundingRate/{sym}/{sym}-fundingRate-{y}-{mo:02d}.zip")
            if blob is None:
                continue
            with zipfile.ZipFile(io.BytesIO(blob)) as z:
                txt = z.read(z.namelist()[0]).decode()
            for ln in txt.splitlines()[1:]:
                parts = ln.split(",")
                with contextlib.suppress(ValueError, IndexError):
                    ts.append(int(parts[0]))
                    vs.append(float(parts[2]))
        if not ts:
            return np.zeros(0, np.int64), np.zeros(0)
        t = (np.array(ts, np.int64) // MIN1) * MIN1       # settlement stamps carry a few ms of jitter
        return t, np.array(vs)


def parse_dt(s: str) -> int:
    import calendar
    return int(calendar.timegm(time.strptime(s.strip(), "%Y-%m-%d %H:%M:%S")) * 1000)


def reduce_book_depth(blob: bytes) -> np.ndarray:
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        txt = z.read(z.namelist()[0]).decode()
    snaps: dict[int, dict[float, float]] = defaultdict(dict)
    for ln in txt.splitlines()[1:]:
        parts = ln.split(",")
        if len(parts) < 4:
            continue
        try:
            t = parse_dt(parts[0])
            snaps[t][float(parts[1])] = float(parts[3])
        except ValueError:
            continue
    rows = []
    for t in sorted(snaps):
        s = snaps[t]
        b02, a02, b1, a1 = s.get(-0.2), s.get(0.2), s.get(-1.0), s.get(1.0)
        if None in (b1, a1) or b1 + a1 <= 0:
            continue
        # files before ~2026 have no ±0.2 % level (only ±1..±5 %): that imbalance stays NaN, never estimated
        i02 = (b02 - a02) / (b02 + a02) if None not in (b02, a02) and b02 + a02 > 0 else math.nan
        rows.append((t, i02, (b1 - a1) / (b1 + a1)))
    return np.array(rows, dtype=np.float64).reshape(-1, 3)


def months_between(start_ms: int, end_ms: int) -> list[tuple[int, int]]:
    y, m = map(int, time.strftime("%Y %m", time.gmtime(start_ms / 1000)).split())
    y2, m2 = map(int, time.strftime("%Y %m", time.gmtime((end_ms - 1) / 1000)).split())
    out = []
    while (y, m) <= (y2, m2):
        out.append((y, m))
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return out


def iter_days(start_ms: int, end_ms: int) -> list[str]:
    d = start_ms - start_ms % DAY
    out = []
    while d < end_ms:
        out.append(utc(d, "%Y-%m-%d"))
        d += DAY
    return out


def days_of_month(y: int, mo: int, start_ms: int, end_ms: int) -> list[str]:
    first = parse_day(f"{y}-{mo:02d}-01")
    nxt = parse_day(f"{y + (mo == 12)}-{1 if mo == 12 else mo + 1:02d}-01")
    return iter_days(max(first, start_ms - start_ms % DAY), min(nxt, end_ms))


# =================================================================================================
# Research: universe, per-symbol replay, dev/holdout selection, walk-forward, report, approvals
# =================================================================================================

def listing_symbols(store: ArchiveStore) -> list[str]:
    """USDT-M symbols that have monthly 1d klines in the archive (S3 listing, cached)."""
    cache = store.root / "listing_um.txt"
    if cache.is_file() and time.time() - cache.stat().st_mtime < 7 * 86400 and cache.read_text().split():
        return cache.read_text().split()
    syms: list[str] = []
    marker = ""
    while True:
        url = ("https://s3-ap-northeast-1.amazonaws.com/data.binance.vision?delimiter=/&prefix="
               "data/futures/um/monthly/klines/" + (f"&marker={urllib.parse.quote(marker)}" if marker else ""))
        st, _, body = http_request(url, timeout=60)
        if st != 200:
            raise HttpError(f"archive listing HTTP {st}")
        txt = body.decode()
        prefixes = [x.split("</Prefix>")[0] for x in txt.split("<Prefix>")[1:]]
        found = [x.split("/")[-2] for x in prefixes if x.count("/") == 6]
        syms += [x for x in found if x]
        if "<IsTruncated>true</IsTruncated>" not in txt:
            break
        marker = txt.split("<NextMarker>")[1].split("</NextMarker>")[0] if "<NextMarker>" in txt else \
            "data/futures/um/monthly/klines/" + syms[-1] + "/"
    syms = sorted({s for s in syms if s.endswith("USDT")})
    cache.write_text("\n".join(syms))
    return syms


def build_universe(store: ArchiveStore, rs: ResearchSettings, start_ms: int, end_ms: int,
                   symbols: list[str] | None = None, log_fn: Callable[[str], None] = print) -> dict[int, list[str]]:
    """day (ms) -> top-N symbols by the PREVIOUS day's quote volume (survivorship-aware, crypto only)."""
    syms = symbols or [s for s in listing_symbols(store) if s not in set(rs.tradfi)]
    vol: dict[str, dict[int, float]] = {}
    first: dict[str, int] = {}
    from concurrent.futures import ThreadPoolExecutor

    def load(s: str) -> tuple[str, Bars]:
        return s, store.klines(s, "1d", start_ms - 40 * DAY, end_ms)
    with ThreadPoolExecutor(16) as ex:
        for s, b in ex.map(load, syms):
            if len(b):
                vol[s] = dict(zip(b.t.tolist(), b.qv.tolist()))
                first[s] = int(b.t[0])
    out: dict[int, list[str]] = {}
    for day in range(start_ms - start_ms % DAY, end_ms, DAY):
        prev = day - DAY
        cand = [(v[prev], s) for s, v in vol.items() if prev in v and first[s] <= day - 14 * DAY]
        cand.sort(reverse=True)
        out[day] = [s for _, s in cand[:rs.top_n]]
    log_fn(f"universe: {len(syms)} symbols scanned, {len({s for v in out.values() for s in v})} ever in the daily top {rs.top_n}")
    return out


@dataclass
class SymbolJob:
    symbol: str
    member_days: list[int]
    start_ms: int
    end_ms: int
    cache_dir: str
    archive_url: str
    settings: dict[str, Any]
    use_depth: bool


def _settings_from(d: dict[str, Any]) -> Settings:
    s = Settings()
    _apply(s, d)
    return s


def load_symbol_inputs(store: ArchiveStore, sym: str, a: int, b: int, use_depth: bool,
                       depth_days: list[int] | None = None) -> tuple[Bars, ExtSeries]:
    """1m klines, open interest and funding for [a, b). Depth snapshots only for `depth_days` (the days the
    symbol is in the universe; depth is only read at detection bars) or for the whole window."""
    m1 = store.klines(sym, "1m", a, b)
    oi = store.open_interest(sym, a, b)
    dep = None
    if use_depth:
        if depth_days is None:
            dep = store.book_depth(sym, a, b)
        else:
            parts = [store.book_depth(sym, d, d + DAY) for d in sorted(depth_days)]
            parts = [x for x in parts if x[0].size]
            dep = tuple(np.concatenate([x[i] for x in parts]) for i in range(3)) if parts else None
    fu = store.funding(sym, a - 2 * DAY, b)
    return m1, ExtSeries(oi if oi[0].size else None, dep if dep is not None and dep[0].size else None,
                         fu if fu[0].size else None)


def features_from_1m(sym: str, m1: Bars, ext: ExtSeries, btc: Features | None) -> Features:
    return Features(sym, m1.aggregate(MIN5), m1.aggregate(MIN15), m1.aggregate(HOUR), ext, btc)


def run_symbol(job: SymbolJob) -> dict[str, Any]:
    """Phase 1 for one symbol: features -> every detector -> plan -> score -> simulate (independently)."""
    t0 = time.time()
    S = _settings_from(job.settings)
    store = ArchiveStore(job.cache_dir, job.archive_url)
    warm = S.research.warmup_days * DAY
    a, b = job.start_ms - warm, job.end_ms + DAY
    m1, ext = load_symbol_inputs(store, job.symbol, a, b, job.use_depth, job.member_days)
    if len(m1) < 5000:
        return {"symbol": job.symbol, "records": [], "note": "not enough 1m data", "seconds": time.time() - t0}
    if job.symbol == S.universe.context_symbol:
        F = features_from_1m(job.symbol, m1, ext, None)
        F._btc(F)
    else:
        bm1, bext = load_symbol_inputs(store, S.universe.context_symbol, a, b, False)
        btc = features_from_1m(S.universe.context_symbol, bm1, bext, None) if len(bm1) else None
        F = features_from_1m(job.symbol, m1, ext, btc)
    member = np.isin((F.t // DAY) * DAY, np.array(job.member_days, np.int64))
    member &= (F.t >= job.start_ms) & (F.t < job.end_ms)
    idxs = np.flatnonzero(member)
    planner = TradePlanner(S)
    M = M1.from_bars(m1)
    fmap = dict(zip(ext.funding[0].tolist(), ext.funding[1].tolist())) if ext.funding is not None else {}
    recs: list[dict[str, Any]] = []
    rejects: dict[str, dict[str, int]] = {}
    names = S.research.strategies or list(DETECTORS)
    for name, det in ((n, DETECTORS[n]) for n in names):
        rj = rejects.setdefault(name, defaultdict(int))
        for st in det.detect(F, idxs):
            plan, why = planner.plan(F, st)
            rj[why] += 1
            if plan is None:
                continue
            score_plan(F, plan, S.plan.max_cost_r)
            o = fast_simulate(plan, M, fmap, micro_max=S.engine.micro_confirm_max_1m)
            recs.append({
                "symbol": job.symbol, "strategy": name, "dir": st.direction, "t": st.t, "label": st.label,
                "regime": REGIMES.get(plan.regime, "RANGE"), "vol": VOL_STATES.get(plan.vol_state, "NORMAL_VOL"),
                "score": plan.score, "cost_r": round(plan.cost_r, 4), "tp1_net_r": round(plan.tp_net_r[0], 3),
                "n_tp": len(plan.targets), "stop_atr": round(plan.risk / plan.atr, 3), "missing": plan.missing,
                "comp": {k: round(v, 3) for k, v in plan.components.items()},
                "published": o.published, "publish_t": o.publish_t, "filled": o.filled, "fill_t": o.fill_t,
                "final_state": o.final_state, "reason": o.reason, "exit_t": o.exit_t, "r": round(o.r, 5),
                "tp_hits": o.tp_hits, "fees_r": round(o.fees_r, 5), "funding_r": round(o.funding_r, 5),
                "mfe_r": round(o.mfe_r, 3), "mae_r": round(o.mae_r, 3),
                **({"v2": {k: st.meta[k] for k in ("n_of", "pool_w", "touches", "pattern", "room") if k in st.meta},
                    "tp1_fixed": str(plan.targets[0][1]).startswith("kısmi kâr")} if getattr(det, "v2", False) else {})})
    q = {"oi": bool(F.has_oi), "depth": bool(F.has_depth), "funding": ext.funding is not None,
         "gaps_1m": m1.gaps(), "bars_1m": len(m1)}
    return {"symbol": job.symbol, "records": recs, "rejects": {k: dict(v) for k, v in rejects.items()},
            "quality": q, "seconds": round(time.time() - t0, 1)}


def replay(recs: list[dict[str, Any]], thr: float = 0.0, regimes: set[str] | None = None,
           start: int = 0, end: int = 1 << 62) -> list[dict[str, Any]]:
    """One strategy+direction alone: a symbol holds one signal at a time (later same-side setups are skipped)."""
    busy: dict[str, int] = {}
    taken = []
    for x in sorted(recs, key=lambda r: r["t"]):
        if not (start <= x["t"] < end) or x["score"] < thr or (regimes is not None and x["regime"] not in regimes):
            continue
        if busy.get(x["symbol"], 0) > x["t"]:
            continue
        if x["final_state"] in ("CLOSED", "CANCELLED", "EXPIRED"):
            busy[x["symbol"]] = int(x["exit_t"] or x["t"])
        else:
            busy[x["symbol"]] = 1 << 62
        taken.append(x)
    return taken


def select_on_dev(recs: list[dict[str, Any]], rs: ResearchSettings, start: int, end: int) -> dict[str, Any]:
    """Pre-registered selection, using ONLY the development window."""
    base = replay(recs, 0.0, None, start, end)
    by_reg: dict[str, list] = defaultdict(list)
    for x in base:
        by_reg[x["regime"]].append(x)
    allowed = []
    for reg, xs in by_reg.items():
        m = metrics(xs, 1.0)
        if m["filled"] >= rs.min_dev_regime_n and (m["avg_r"] or -1) > 0:
            allowed.append(reg)
    if not allowed:
        return {"eligible": False, "why": "no regime with >= %d dev fills and positive mean R" % rs.min_dev_regime_n}
    best = None
    for thr in rs.score_grid:
        m = metrics(replay(recs, thr, set(allowed), start, end), 1.0)
        if m["filled"] >= rs.min_dev_n and m["avg_r"] is not None and m["avg_r"] > 0:
            if best is None or m["avg_r"] > best[1]["avg_r"]:
                best = (thr, m)
    if best is None:
        return {"eligible": False, "why": f"no score threshold with >= {rs.min_dev_n} dev fills and positive mean R",
                "regimes": sorted(allowed)}
    return {"eligible": True, "regimes": sorted(allowed), "min_score": best[0], "dev": best[1]}


def gate(hold: dict[str, Any], halves: tuple[dict[str, Any], dict[str, Any]], wf: dict[str, Any], rs: ResearchSettings) -> list[str]:
    fails = []
    if hold["filled"] < rs.min_holdout_n:
        fails.append(f"only {hold['filled']} out-of-sample fills (< {rs.min_holdout_n})")
    if not (hold["avg_r"] is not None and hold["avg_r"] > 0):
        fails.append(f"out-of-sample mean {fnum(hold['avg_r'], 3)}R <= 0")
    if not (hold["ci95"] and hold["ci95"][0] > 0):
        fails.append("95% CI includes zero" if hold["ci95"] else "no CI (too few trades)")
    for nm, h in zip(("first", "second"), halves):
        if not (h["avg_r"] is not None and h["avg_r"] > 0):
            fails.append(f"{nm} half {fnum(h['avg_r'], 3)}R")
    if not (wf.get("avg_r") is not None and wf["avg_r"] > 0):
        fails.append(f"walk-forward OOS {fnum(wf.get('avg_r'), 3)}R")
    return fails


def job_key(job: SymbolJob) -> str:
    return f"{job.symbol}:{utc(job.start_ms, '%Y-%m-%d')}"


def member_segments(days: list[int], warm_days: int) -> list[list[int]]:
    """Group the days a symbol is in the universe into runs that can share one warm-up."""
    segs: list[list[int]] = []
    cur: list[int] = []
    for d in sorted(set(days)):
        if cur and d - cur[-1] > (warm_days + 2) * DAY:
            segs.append(cur)
            cur = []
        cur.append(d)
    if cur:
        segs.append(cur)
    return segs


def job_settings(S: Settings) -> dict[str, Any]:
    """Settings handed to worker processes and written to reports: never the credentials."""
    d = dataclasses.asdict(S)
    d.pop("telegram", None)
    d.pop("binance", None)
    return d


def make_jobs(universe: dict[int, list[str]], S: Settings, cache_dir: str, use_depth: bool) -> list[SymbolJob]:
    by_sym: dict[str, list[int]] = defaultdict(list)
    for d, syms in universe.items():
        for sym in syms:
            by_sym[sym].append(int(d))
    sd = job_settings(S)
    jobs = []
    for sym, days in sorted(by_sym.items()):
        for seg in member_segments(days, S.research.warmup_days):
            jobs.append(SymbolJob(sym, seg, seg[0], seg[-1] + DAY, cache_dir, S.research.archive_url, sd, use_depth))
    return jobs


def prefetch(store: ArchiveStore, jobs: list[SymbolJob], S: Settings, log_fn: Callable[[str], None] = print,
             threads: int = 16) -> dict[str, int]:
    """Download every archive file the jobs need (klines, metrics, funding, bookDepth) in parallel.
    Nothing is parsed here except bookDepth, which is reduced to a small .npy right away."""
    from concurrent.futures import ThreadPoolExecutor, as_completed
    warm = S.research.warmup_days * DAY
    rels: set[str] = set()
    kl: set[tuple[str, int, int, int, int]] = set()      # (sym, y, mo, a, b): monthly file or recent daily files
    depth: set[tuple[str, int]] = set()
    ctx = S.universe.context_symbol
    for j in jobs:
        a, b = j.start_ms - warm, j.end_ms + DAY
        for sym in {j.symbol, ctx}:
            for y, mo in months_between(a, b):
                kl.add((sym, y, mo, a, b))
        for day in iter_days(a, b):
            rels.add(f"data/futures/um/daily/metrics/{j.symbol}/{j.symbol}-metrics-{day}.zip")
        for y, mo in months_between(a - 2 * DAY, b):
            rels.add(f"data/futures/um/monthly/fundingRate/{j.symbol}/{j.symbol}-fundingRate-{y}-{mo:02d}.zip")
        if j.use_depth:
            depth.update((j.symbol, d) for d in j.member_days)
    # one kline task per (symbol, month); recent months fall back to daily files for the union window
    months: dict[tuple[str, int, int], tuple[int, int]] = {}
    for sym, y, mo, a, b in kl:
        lo, hi = months.get((sym, y, mo), (a, b))
        months[(sym, y, mo)] = (min(lo, a), max(hi, b))

    def get_month(key: tuple[str, int, int]) -> int:
        sym, y, mo = key
        a, b = months[key]
        rel = f"data/futures/um/monthly/klines/{sym}/1m/{sym}-1m-{y}-{mo:02d}.zip"
        if (store.root / "derived" / (rel[:-4] + ".npy")).is_file() or store.fetch(rel) is not None:
            return 1
        if parse_day(f"{y}-{mo:02d}-01") >= now_ms() - 62 * DAY:
            n = 0
            for day in days_of_month(y, mo, a, b):
                n += store.fetch(f"data/futures/um/daily/klines/{sym}/1m/{sym}-1m-{day}.zip") is not None
            return n
        return 0

    def get_rel(rel: str) -> int:
        return int(store.fetch(rel) is not None)

    def get_depth(key: tuple[str, int]) -> int:
        return int(store.book_depth(key[0], key[1], key[1] + DAY)[0].size > 0)

    tasks: list[tuple[str, Callable[[Any], int], Any]] = (
        [("klines", get_month, k) for k in sorted(months)] + [("metrics/funding", get_rel, r) for r in sorted(rels)]
        + [("bookDepth", get_depth, k) for k in sorted(depth)])
    got: dict[str, int] = defaultdict(int)
    t0 = time.time()
    with ThreadPoolExecutor(threads) as ex:
        futs = {ex.submit(fn, arg): kind for kind, fn, arg in tasks}
        for k, fut in enumerate(as_completed(futs), 1):
            try:
                got[futs[fut]] += fut.result()
            except Exception as e:  # noqa: BLE001 - one bad file must not stop the download
                got["errors"] += 1
                log_fn(f"prefetch error: {e!r}")
            if k % 500 == 0 or k == len(tasks):
                log_fn(f"prefetch {k}/{len(tasks)} files ({time.time() - t0:.0f}s) {dict(got)}")
    return dict(got)


def _read_results(path: Path) -> dict[str, dict[str, Any]]:
    done: dict[str, dict[str, Any]] = {}
    if not path.is_file():
        return done
    try:
        with gzip.open(path, "rt") as f:
            for ln in f:
                with contextlib.suppress(ValueError):
                    obj = json.loads(ln)
                    done[obj["key"]] = obj
    except (EOFError, OSError, gzip.BadGzipFile):
        pass  # a run that was killed mid-write leaves a truncated tail: the complete lines are kept
    return done


def run_phase1(jobs: list[SymbolJob], workers: int, out_path: Path,
               log_fn: Callable[[str], None] = print) -> list[dict[str, Any]]:
    """Run every job (resumable: finished jobs stored in out_path are not recomputed)."""
    done = _read_results(out_path)
    if out_path.is_file():
        # rewrite cleanly (drops a truncated tail) before appending
        tmp = out_path.with_suffix(".tmp")
        with gzip.open(tmp, "wt") as f:
            for obj in done.values():
                f.write(json.dumps(obj, separators=(",", ":")) + "\n")
        tmp.replace(out_path)
    todo = [j for j in jobs if job_key(j) not in done]
    log_fn(f"phase 1: {len(jobs)} jobs, {len(done)} already done, {len(todo)} to run with {workers} worker(s)")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    with gzip.open(out_path, "at") as f:
        def store_result(job: SymbolJob, res: dict[str, Any], k: int) -> None:
            res["key"] = job_key(job)
            done[res["key"]] = res
            f.write(json.dumps(res, separators=(",", ":")) + "\n")
            f.flush()
            if k % 10 == 0 or k == len(todo):
                log_fn(f"phase 1: {k}/{len(todo)} jobs ({time.time() - t0:.0f}s), last {res['key']} "
                       f"{len(res['records'])} setups in {res.get('seconds', 0)}s")
        if workers <= 1:
            for k, j in enumerate(todo, 1):
                store_result(j, run_symbol(j), k)
        else:
            from concurrent.futures import ProcessPoolExecutor, as_completed
            try:
                ex = ProcessPoolExecutor(workers)
            except (OSError, NotImplementedError, ImportError) as e:  # e.g. Android without /dev/shm
                log_fn(f"process pool unavailable ({e!r}); running sequentially")
                for k, j in enumerate(todo, 1):
                    store_result(j, run_symbol(j), k)
            else:
                with ex:
                    futs = {ex.submit(run_symbol, j): j for j in todo}
                    for k, fut in enumerate(as_completed(futs), 1):
                        store_result(futs[fut], fut.result(), k)
    return [done[job_key(j)] for j in jobs if job_key(j) in done]


def walk_forward(recs: list[dict[str, Any]], rs: ResearchSettings, start: int, wf_start: int, end: int) -> dict[str, Any]:
    """Anchored monthly walk-forward: for every test month the selection is re-run on [start, month) only
    and its trades in that month are collected. The pooled OOS trades decide the walk-forward result."""
    oos: list[dict[str, Any]] = []
    months = []
    m = wf_start
    while m < end:
        y, mo = map(int, utc(m, "%Y %m").split())
        nxt = min(end, parse_day(f"{y + (mo == 12)}-{1 if mo == 12 else mo + 1:02d}-01"))
        sel = select_on_dev(recs, rs, start, m)
        tr: list[dict[str, Any]] = []
        if sel["eligible"]:
            tr = replay(recs, sel["min_score"], set(sel["regimes"]), m, nxt)
            oos += tr
        mm = metrics(tr, (nxt - m) / DAY)
        months.append({"month": utc(m, "%Y-%m"), "eligible": sel["eligible"], "regimes": sel.get("regimes"),
                       "min_score": sel.get("min_score"), "filled": mm["filled"], "avg_r": mm["avg_r"]})
        m = nxt
    out = metrics(oos, (end - wf_start) / DAY)
    out["months"] = months
    return out


def portfolio_replay(recs: list[dict[str, Any]], E: EngineSettings, start: int, end: int,
                     allowed: Callable[[dict[str, Any]], bool]) -> list[dict[str, Any]]:
    """All allowed setups together under the live engine's rules (exactly what LiveEngine does):
    one candidate/signal per symbol, highest score first on the same bar, cooldown after a stop,
    and at PUBLICATION time at most `max_active` live signals and `max_per_direction` per side
    (a candidate that would break a cap is dropped, never queued)."""
    cands = sorted((x for x in recs if start <= x["t"] < end and allowed(x)), key=lambda r: (r["t"], -r["score"]))
    busy: dict[str, int] = {}
    cool: dict[str, int] = {}
    live: list[dict[str, Any]] = []        # published and not yet finished
    accepted: list[dict[str, Any]] = []
    pending: list[tuple[int, int, dict[str, Any]]] = []   # (publish_t, seq, rec) waiting for their publish time
    seq = 0

    def end_t(x: dict[str, Any]) -> int:
        return int(x["exit_t"]) if x["final_state"] in ("CLOSED", "CANCELLED", "EXPIRED") and x["exit_t"] else 1 << 62

    def publish_until(t: int) -> None:
        pending.sort()
        while pending and pending[0][0] <= t:
            pt, _, x = pending.pop(0)
            live[:] = [y for y in live if end_t(y) > pt]
            nd = sum(1 for y in live if y["dir"] == x["dir"])
            if len(live) >= E.max_active or nd >= E.max_per_direction:
                busy[x["symbol"]] = pt                       # dropped at publication: symbol is free again
                continue
            live.append(x)
            accepted.append(x)
            if x["filled"] and str(x["reason"]).startswith("stop"):
                cool[x["symbol"]] = end_t(x) + E.cooldown_after_stop_min * MIN1

    for x in cands:
        publish_until(x["t"])
        sym = x["symbol"]
        if busy.get(sym, 0) > x["t"] or cool.get(sym, 0) > x["t"]:
            continue
        if x["published"] and x["publish_t"] is not None:
            busy[sym] = end_t(x)
            seq += 1
            pending.append((int(x["publish_t"]), seq, x))
        else:
            busy[sym] = end_t(x)                            # cancelled / expired before publication
    publish_until(1 << 62)
    return accepted


def analyze(results: list[dict[str, Any]], S: Settings, start: int, split: int, end: int,
            wf_start: int) -> dict[str, Any]:
    rs = S.research
    recs_all = [r for res in results for r in res["records"]]
    groups: dict[tuple[str, int], list[dict[str, Any]]] = defaultdict(list)
    for r in recs_all:
        groups[(r["strategy"], r["dir"])].append(r)
    dev_days, hold_days = (split - start) / DAY, (end - split) / DAY
    mid = split + int((end - split) // DAY // 2) * DAY
    out: dict[str, Any] = {"period": {"start": utc(start, "%Y-%m-%d"), "split": utc(split, "%Y-%m-%d"),
                                      "end": utc(end, "%Y-%m-%d"), "mid": utc(mid, "%Y-%m-%d"),
                                      "wf_start": utc(wf_start, "%Y-%m-%d")},
                           "strategies": {}}
    for name in DETECTORS:
        for d in (1, -1):
            recs = groups.get((name, d), [])
            key = f"{name}:{'LONG' if d > 0 else 'SHORT'}"
            base_dev = metrics(replay(recs, 0.0, None, start, split), dev_days)
            base_hold = metrics(replay(recs, 0.0, None, split, end), hold_days)
            by_reg = {}
            for reg in REGIMES.values():
                rd = metrics(replay([x for x in recs if x["regime"] == reg], 0.0, None, start, split), dev_days)
                rh = metrics(replay([x for x in recs if x["regime"] == reg], 0.0, None, split, end), hold_days)
                by_reg[reg] = {"dev_n": rd["filled"], "dev_avg_r": rd["avg_r"], "hold_n": rh["filled"],
                               "hold_avg_r": rh["avg_r"]}
            sel = select_on_dev(recs, rs, start, split)
            hold = halves = None
            if sel["eligible"]:
                regs = set(sel["regimes"])
                hold = metrics(replay(recs, sel["min_score"], regs, split, end), hold_days)
                halves = (metrics(replay(recs, sel["min_score"], regs, split, mid), (mid - split) / DAY),
                          metrics(replay(recs, sel["min_score"], regs, mid, end), (end - mid) / DAY))
                fails = gate(hold, halves, wf := walk_forward(recs, rs, start, wf_start, end), rs)
            else:
                wf = walk_forward(recs, rs, start, wf_start, end)
                fails = [sel["why"]]
            out["strategies"][key] = {
                "setups": len(recs), "selection": sel, "dev_all": base_dev, "holdout_all": base_hold,
                "by_regime": by_reg, "holdout": hold, "halves": halves, "walk_forward": wf,
                "approved": not fails, "fails": fails}
    approved = {k: v for k, v in out["strategies"].items() if v["approved"]}

    def ok(x: dict[str, Any]) -> bool:
        a = approved.get(f"{x['strategy']}:{'LONG' if x['dir'] > 0 else 'SHORT'}")
        return bool(a) and x["regime"] in a["selection"]["regimes"] and x["score"] >= a["selection"]["min_score"]
    port = portfolio_replay(recs_all, S.engine, split, end, ok) if approved else []
    out["portfolio"] = metrics(port, hold_days)
    out["portfolio"]["approved_keys"] = sorted(approved)
    # what the engine would see without any approval filter (every strategy, live portfolio rules)
    allp = portfolio_replay(recs_all, S.engine, split, end, lambda x: True)
    out["portfolio_unfiltered"] = metrics(allp, hold_days)
    rej: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    q = {"jobs": len(results), "with_oi": 0, "with_depth": 0, "with_funding": 0, "gaps_1m": 0, "bars_1m": 0}
    for res in results:
        for det, cnt in (res.get("rejects") or {}).items():
            for why, n in cnt.items():
                rej[det][why] += n
        qq = res.get("quality") or {}
        q["with_oi"] += bool(qq.get("oi"))
        q["with_depth"] += bool(qq.get("depth"))
        q["with_funding"] += bool(qq.get("funding"))
        q["gaps_1m"] += int(qq.get("gaps_1m") or 0)
        q["bars_1m"] += int(qq.get("bars_1m") or 0)
    out["rejects"] = {k: dict(v) for k, v in rej.items()}
    out["quality"] = q
    out["n_setups"] = len(recs_all)
    return out


def _pct(x: float | None, nd: int = 0) -> str:
    return "–" if x is None else f"{x * 100:.{nd}f}%"


def _ci(ci: Any) -> str:
    return "–" if not ci else f"[{ci[0]:+.3f}, {ci[1]:+.3f}]"


def write_report(res: dict[str, Any], path: Path, S: Settings) -> None:
    P = res["period"]
    L: list[str] = []
    a = L.append
    a("# STP5M araştırma raporu: her strateji tek başına, geliştirme / saklı dönem\n")
    a(f"- Geliştirme (seçim) dönemi: **{P['start']} → {P['split']}** (bitiş hariç)")
    a(f"- Saklı (out-of-sample) dönem: **{P['split']} → {P['end']}**; yarılar {P['split']}→{P['mid']} ve {P['mid']}→{P['end']}")
    a(f"- Walk-forward: {P['wf_start']} tarihinden itibaren aylık, genişleyen (anchored) eğitim penceresi")
    a(f"- Evren: her gün, bir önceki günün USDT hacmine göre ilk {S.research.top_n} kripto USDT-M perpetual "
      f"(listeleme ≥ 14 gün; hisse/ETF/emtia perp'leri hariç). Isınma: {S.research.warmup_days} gün.")
    a(f"- Maliyetler: maker {S.costs.maker_fee * 1e4:.1f} bps, taker {S.costs.taker_fee * 1e4:.1f} bps, stop kayması "
      f"{S.costs.stop_slippage_bps:.0f} bps, limit dolumu için fiyatın emri {S.costs.trade_through_bps:.0f} bps geçmesi şartı, "
      f"varsayılan spread {S.costs.backtest_spread_bps:.0f} bps (2026 spread arşivi yok: VARSAYIM). Funding gerçek arşiv verisi.")
    a("- R birimi: tam stopun maliyetler dahil gerçek kaybı (tam stop = −1R). Bütün sonuçlar ücretler dahil nettir.")
    a(f"- Toplam kurulum (setup): {res['n_setups']:,}; iş (sembol × dönem): {res['quality']['jobs']}\n")
    a("## Ön-kayıtlı kabul kuralı\n")
    a(f"Geliştirme döneminde: rejim başına ≥ {S.research.min_dev_regime_n} dolum ve ortalama R > 0 olan rejimler seçilir; "
      f"ardından {S.research.score_grid} eşiklerinden, ≥ {S.research.min_dev_n} dolumla ortalama R'yi en yükselten skor eşiği seçilir. "
      f"Saklı dönemde onay için HEPSİ gerekir: ≥ {S.research.min_holdout_n} dolum, ortalama R > 0, gün-kümeli %95 güven aralığının alt sınırı > 0, "
      "iki yarının ikisi de > 0 ve walk-forward OOS ortalaması > 0.\n")
    a("## Karar tablosu (saklı dönem, seçilen rejim + skor filtresiyle)\n")
    a("| Strateji:yön | Seçilen rejimler | Min skor | Dolum | Kazanma | Ort. R | %95 GA | 1. yarı | 2. yarı | WF OOS | Karar |")
    a("|---|---|---|---|---|---|---|---|---|---|---|")
    for k, v in res["strategies"].items():
        sel, h = v["selection"], v["holdout"]
        wf = v["walk_forward"]
        if h is None:
            a(f"| {k} | – | – | – | – | – | – | – | – | {fnum(wf.get('avg_r'), 3)} ({wf['filled']}) | ✗ {sel['why']} |")
            continue
        hv = v["halves"]
        verdict = "✓ ONAYLANDI" if v["approved"] else "✗ " + "; ".join(v["fails"])
        a(f"| {k} | {', '.join(sel['regimes'])} | {sel['min_score']:.0f} | {h['filled']} | {_pct(h['win_rate'])} | "
          f"{fnum(h['avg_r'], 3)} | {_ci(h['ci95'])} | {fnum(hv[0]['avg_r'], 3)} | {fnum(hv[1]['avg_r'], 3)} | "
          f"{fnum(wf.get('avg_r'), 3)} ({wf['filled']}) | {verdict} |")
    appr = [k for k, v in res["strategies"].items() if v["approved"]]
    a("")
    if appr:
        a(f"**Onaylanan strateji/yön: {', '.join(appr)}.** Canlı motor yalnızca bunları, yalnızca seçilen rejim ve skor "
          "filtresiyle Telegram'a gönderir.\n")
    else:
        a("**Hiçbir strateji/yön ön-kayıtlı kabul kuralını geçemedi.** Canlı motor varsayılan ayarla Telegram'a işlem "
          "sinyali göndermez; bütün kurulumlar yalnızca SQLite'a 'gölge' (shadow) kayıt olarak yazılır ve sonuçları izlenir.\n")
    a("## Filtresiz temel sonuçlar (her kurulum, skor/rejim filtresi yok)\n")
    a("| Strateji:yön | Kurulum | Geliştirme dolum | Geliştirme ort. R | Saklı dolum | Saklı kazanma | Saklı ort. R | Saklı %95 GA | Saklı sinyal/gün |")
    a("|---|---|---|---|---|---|---|---|---|")
    for k, v in res["strategies"].items():
        d, h = v["dev_all"], v["holdout_all"]
        a(f"| {k} | {v['setups']} | {d['filled']} | {fnum(d['avg_r'], 3)} | {h['filled']} | {_pct(h['win_rate'])} | "
          f"{fnum(h['avg_r'], 3)} | {_ci(h['ci95'])} | {h['signals_per_day']:.2f} |")
    a("\n## Rejime göre (filtresiz; dolum / ort. R)\n")
    regs = list(REGIMES.values())
    a("| Strateji:yön | " + " | ".join(f"{r} geliştirme | {r} saklı" for r in regs) + " |")
    a("|---|" + "---|" * (2 * len(regs)))
    for k, v in res["strategies"].items():
        cells = []
        for r in regs:
            b = v["by_regime"][r]
            cells += [f"{b['dev_n']} / {fnum(b['dev_avg_r'], 2)}", f"{b['hold_n']} / {fnum(b['hold_avg_r'], 2)}"]
        a(f"| {k} | " + " | ".join(cells) + " |")
    a("\n## Birleşik sistem (saklı dönem, canlı motorun portföy kurallarıyla)\n")
    E = S.engine
    a(f"Kurallar: sembol başına tek aday/sinyal, aynı barda en yüksek skor önce, stop sonrası {E.cooldown_after_stop_min} dk "
      f"bekleme, yayın anında en fazla {E.max_active} aktif sinyal ve yön başına {E.max_per_direction}.\n")
    a("| Küme | Sinyal | Sinyal/gün | Dolum oranı | Dolum | Kazanma | Ort. R | %95 GA | Toplam R | Maks. DD (R) |")
    a("|---|---|---|---|---|---|---|---|---|---|")
    for nm, m in (("Onaylananlar", res["portfolio"]), ("Filtresiz (her strateji)", res["portfolio_unfiltered"])):
        a(f"| {nm} | {m['signals']} | {m['signals_per_day']:.1f} | {_pct(m['fill_rate'])} | {m['filled']} | "
          f"{_pct(m['win_rate'])} | {fnum(m['avg_r'], 3)} | {_ci(m['ci95'])} | {m['net_r']:+.1f} | {m['max_dd_r']:.1f} |")
    a(f"\nHedeflenen 25–40 sinyal/gün bir kota değildir: sistem yalnızca kanıtı olan kurulumları gönderir. "
      f"Onaylı kümede gerçekleşen: **{res['portfolio']['signals_per_day']:.1f} sinyal/gün**.\n")
    a("## Planlayıcının reddettiği kurulumlar (tüm dönem)\n")
    a("| Dedektör | " + " | ".join(["kabul", "stop geçersiz", "stop çok geniş", "maliyet yüksek", "hedef yok", "TP1 yetersiz"]) + " |")
    a("|---|---|---|---|---|---|---|")
    for det, cnt in res["rejects"].items():
        a(f"| {det} | {cnt.get('ok', 0)} | {cnt.get('invalid stop', 0)} | {cnt.get('stop too wide', 0)} | "
          f"{cnt.get('costs too high for this stop', 0)} | {cnt.get('no liquidity target', 0)} | "
          f"{cnt.get('TP1 too close for the stop (net R/R)', 0)} |")
    q = res["quality"]
    a("\n## Veri kalitesi\n")
    a(f"- İş sayısı {q['jobs']}; açık pozisyon (OI) verisi olan: {q['with_oi']}, bookDepth olan: {q['with_depth']}, "
      f"funding olan: {q['with_funding']}.")
    a(f"- 1m bar: {q['bars_1m']:,}; eksik 1m bar (boşluk): {q['gaps_1m']:,}. Eksik barlar doldurulmaz; eksik bar içeren 5m/15m/1h "
      "barları 'tamamlanmamış' sayılır ve dedektörler bu barlarda sinyal üretmez.")
    a("- Arşivde olmayan veriler: 2026 bookTicker (spread geçmişi) ve likidasyon akışı. Spread sabit varsayımdır; "
      "likidasyon temelli kurulum açık pozisyon düşüşü + fiyat hareketiyle ölçülür, gerçek likidasyon verisi kullanılmaz.")
    a("- bookDepth 30 sn'lik ±%0.2 / ±%1 kümülatif derinliktir (gerçek L2 değil). Duvar/spoofing tespiti geçmişte "
      "ölçülemez; yalnızca canlıda bilgi olarak gösterilir ve skora girmez.\n")
    path.write_text("\n".join(L) + "\n", encoding="utf-8")


def write_approvals(res: dict[str, Any], py_path: Path) -> int:
    """Rewrite the APPROVED / STRATEGY_EVIDENCE block of this file from a research result."""
    import pprint
    P = res["period"]
    approved: dict[str, dict[str, Any]] = {}
    evidence: dict[str, dict[str, Any]] = {}
    for k, v in res["strategies"].items():
        h = v["holdout"] or v["holdout_all"]
        ev = {"n": h["filled"], "win": None if h["win_rate"] is None else round(h["win_rate"], 4),
              "avg_r": None if h["avg_r"] is None else round(h["avg_r"], 4),
              "ci": None if not h["ci95"] else [round(h["ci95"][0], 4), round(h["ci95"][1], 4)],
              "filtered": v["holdout"] is not None, "approved": v["approved"], "fails": v["fails"]}
        evidence[k] = ev
        if v["approved"]:
            hv = v["halves"]
            approved[k] = {"regimes": v["selection"]["regimes"], "min_score": v["selection"]["min_score"],
                           "n": ev["n"], "win": ev["win"], "avg_r": ev["avg_r"], "ci": ev["ci"],
                           "halves": [round(hv[0]["avg_r"], 4), round(hv[1]["avg_r"], 4)],
                           "wf_avg_r": round(v["walk_forward"]["avg_r"], 4)}
    note = (f"pre-registered dev {P['start']}..{P['split']} / holdout {P['split']}..{P['end']} test; "
            f"{len(approved)} strategy/direction pair(s) passed")
    block = (f"APPROVALS_PERIOD = {P['split'] + ' .. ' + P['end']!r}\n"
             f"APPROVALS_NOTE = {note!r}\n"
             f"APPROVED: dict[str, dict[str, Any]] = {pprint.pformat(approved, width=110, sort_dicts=True)}\n"
             f"STRATEGY_EVIDENCE: dict[str, dict[str, Any]] = {pprint.pformat(evidence, width=110, sort_dicts=True)}\n")
    src = py_path.read_text(encoding="utf-8")
    a = src.index("\nAPPROVALS_PERIOD = ") + 1
    b = src.index("\n\n\ndef approval_for(")
    py_path.write_text(src[:a] + block.rstrip("\n") + src[b:], encoding="utf-8")
    return len(approved)


def _jsonable(o: Any) -> Any:
    if isinstance(o, dict):
        return {str(k): _jsonable(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [_jsonable(v) for v in o]
    if isinstance(o, (np.floating, float)):
        return None if not math.isfinite(float(o)) else float(o)
    if isinstance(o, np.integer):
        return int(o)
    if isinstance(o, np.bool_):
        return bool(o)
    if isinstance(o, np.ndarray):
        return _jsonable(o.tolist())
    return o


def research_universe(store: ArchiveStore, S: Settings, start: int, end: int, out_dir: Path,
                      log_fn: Callable[[str], None]) -> dict[int, list[str]]:
    path = out_dir / "universe.json"
    meta = {"start": start, "end": end, "top_n": S.research.top_n, "excluded": sorted(S.research.tradfi)}
    if path.is_file():
        with contextlib.suppress(ValueError, KeyError):
            obj = json.loads(path.read_text())
            if obj.get("meta") == meta:
                return {int(k): v for k, v in obj["days"].items()}
    syms = [s for s in listing_symbols(store) if s not in set(S.research.tradfi)]
    u = build_universe(store, S.research, start, end, syms, log_fn)
    out_dir.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"meta": meta, "days": {str(k): v for k, v in u.items()}}))
    return u


def cmd_research(args: argparse.Namespace) -> int:
    S = settings_from_args(args)
    setup_logging(S.engine.log_level, None)
    rs = S.research
    start, split = parse_day(args.start), parse_day(args.split)
    end = parse_day(args.end) + DAY                       # --end is inclusive
    wf_start = parse_day(args.wf_start) if args.wf_start else parse_day(utc(start + 92 * DAY, "%Y-%m-01"))
    if not (start < wf_start <= split < end):
        print("dates must satisfy start < wf-start <= split < end")
        return 2
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    store = ArchiveStore(args.cache or rs.cache_dir, rs.archive_url)

    def say(msg: str) -> None:
        print(f"{time.strftime('%H:%M:%S')} {msg}", flush=True)
    u = research_universe(store, S, start, end, out_dir, say)
    jobs = make_jobs(u, S, str(store.root), rs.use_book_depth and not args.no_depth)
    say(f"{len(jobs)} jobs over {len({j.symbol for j in jobs})} symbols")
    if not args.no_download:
        prefetch(store, jobs, S, say)
    say("parsing the context symbol once")
    store.klines(S.universe.context_symbol, "1m", start - rs.warmup_days * DAY, end + DAY)
    workers = args.workers or rs.workers or max(1, os.cpu_count() or 1)
    results = run_phase1(jobs, workers, out_dir / "records.jsonl.gz", say)
    say("analysing")
    res = analyze(results, S, start, split, end, wf_start)
    res["settings"] = job_settings(S)
    res["generated"] = utc(now_ms(), "%Y-%m-%d %H:%M UTC")
    (out_dir / "results.json").write_text(json.dumps(_jsonable(res), indent=1))
    write_report(res, out_dir / "report.md", S)
    say(f"report: {out_dir / 'report.md'}")
    if args.write_approvals:
        n = write_approvals(res, Path(__file__).resolve())
        say(f"approvals written into {Path(__file__).name}: {n} strategy/direction pair(s)")
    for k, v in res["strategies"].items():
        h = v["holdout"]
        tail = "" if h is None else f"n={h['filled']} avgR={fnum(h['avg_r'], 3)}"
        say(f"{k:34s} {'APPROVED' if v['approved'] else 'rejected':9s} {tail}")
    return 0


# =================================================================================================
# Confluence (v2) research: pre-registered walk-forward selection on dev, frozen test on the holdout
# =================================================================================================
# reports/confluence_research/preregistration.md fixes all of this before the first full run:
#   * per engine/direction, the score threshold and the scorecard EV threshold are chosen on the DEV
#     walk-forward (each month scored with a scorecard built only from trades closed before that month):
#     the pair with the highest total net R among those with >= 60 fills and a positive mean;
#   * the HOLDOUT is scored with the scorecard of the whole dev period and tested once with that pair;
#   * approval needs >= 100 holdout fills, mean > 0, day-clustered 95 % CI lower bound > 0, both holdout
#     halves > 0.

V2_SCORE_GRID = [0.0, 50.0, 55.0, 60.0, 65.0, 70.0]
V2_EV_GRID: list[float | None] = [None, -0.10, -0.05, 0.0, 0.05]
V2_MIN_DEV_N = 60
V2_MIN_HOLD_N = 100


def _next_month(t: int) -> int:
    y, mo = map(int, utc(t, "%Y %m").split())
    return parse_day(f"{y + (mo == 12)}-{1 if mo == 12 else mo + 1:02d}-01")


def _sd_key(x: dict[str, Any]) -> str:
    return f"{x['strategy']}:{'LONG' if x['dir'] > 0 else 'SHORT'}"


def v2_pass(x: dict[str, Any], thr: float, ev_min: float | None) -> bool:
    return x["score"] >= thr and (ev_min is None or x["ev"] >= ev_min)


def v2_ev_walk_forward(recs: list[dict[str, Any]], start: int, wf_start: int, end: int) -> list[dict[str, Any]]:
    """Records of [wf_start, end), each annotated with the EV the scorecard gave it at the start of its month,
    the scorecard being built only from trades (t >= start) that had CLOSED before that month."""
    base = [x for x in recs if x["t"] >= start]
    out: list[dict[str, Any]] = []
    m = wf_start
    while m < end:
        nxt = min(end, _next_month(m))
        sc = Scorecard.from_records(base, until=m)
        for x in base:
            if m <= x["t"] < nxt:
                y = dict(x)
                y["ev"] = sc.estimate(x["strategy"], x["dir"], x["regime"], x["symbol"])["ev"]
                out.append(y)
        m = nxt
    return out


def v2_select(wf_recs: list[dict[str, Any]], days: float) -> dict[str, Any]:
    grid = []
    best = None
    for thr in V2_SCORE_GRID:
        for evm in V2_EV_GRID:
            m = metrics(replay([x for x in wf_recs if v2_pass(x, thr, evm)]), days)
            grid.append({"min_score": thr, "ev_min": evm, "signals_per_day": m["signals_per_day"],
                         "filled": m["filled"], "win_rate": m["win_rate"], "avg_r": m["avg_r"], "net_r": m["net_r"]})
            if m["filled"] >= V2_MIN_DEV_N and m["avg_r"] is not None and m["avg_r"] > 0 \
                    and (best is None or m["net_r"] > best["dev"]["net_r"]):
                best = {"min_score": thr, "ev_min": evm, "dev": m}
    if best is None:
        return {"eligible": False, "grid": grid,
                "why": f"no score / EV threshold with >= {V2_MIN_DEV_N} walk-forward fills and a positive mean R"}
    return {"eligible": True, "grid": grid, **best}


def analyze_v2(dev_recs: list[dict[str, Any]], hold_recs: list[dict[str, Any]], S: Settings, dev_start: int,
               dev_end: int, wf_start: int, hold_start: int, hold_end: int) -> dict[str, Any]:
    E = S.engine
    E_free = dataclasses.replace(E, max_active=10 ** 6, max_per_direction=10 ** 6)
    dev_days, wf_days, hold_days = (dev_end - dev_start) / DAY, (dev_end - wf_start) / DAY, (hold_end - hold_start) / DAY
    hold_mid = hold_start + int((hold_end - hold_start) // DAY // 2) * DAY
    wf = v2_ev_walk_forward(dev_recs, dev_start, wf_start, dev_end)
    sc_dev = Scorecard.from_records([x for x in dev_recs if dev_start <= x["t"] < dev_end], until=dev_end)
    hold = []
    for x in hold_recs:
        if hold_start <= x["t"] < hold_end:
            y = dict(x)
            y["ev"] = sc_dev.estimate(x["strategy"], x["dir"], x["regime"], x["symbol"])["ev"]
            hold.append(y)
    out: dict[str, Any] = {"period": {"dev_start": utc(dev_start, "%Y-%m-%d"), "dev_end": utc(dev_end, "%Y-%m-%d"),
                                      "wf_start": utc(wf_start, "%Y-%m-%d"), "hold_start": utc(hold_start, "%Y-%m-%d"),
                                      "hold_mid": utc(hold_mid, "%Y-%m-%d"), "hold_end": utc(hold_end, "%Y-%m-%d")},
                           "strategies": {}}
    for name in V2_NAMES:
        for d in (1, -1):
            key = f"{name}:{'LONG' if d > 0 else 'SHORT'}"
            dv = [x for x in dev_recs if x["strategy"] == name and x["dir"] == d]
            wv = [x for x in wf if x["strategy"] == name and x["dir"] == d]
            hv = [x for x in hold if x["strategy"] == name and x["dir"] == d]
            by_reg = {}
            for reg in REGIMES.values():
                rd = metrics(replay([x for x in dv if x["regime"] == reg], 0.0, None, dev_start, dev_end), dev_days)
                rh = metrics(replay([x for x in hv if x["regime"] == reg], 0.0, None, hold_start, hold_end), hold_days)
                by_reg[reg] = {"dev_n": rd["filled"], "dev_avg_r": rd["avg_r"], "hold_n": rh["filled"], "hold_avg_r": rh["avg_r"]}
            sel = v2_select(wv, wf_days)
            res: dict[str, Any] = {
                "setups_dev": len(dv), "setups_hold": len(hv), "by_regime": by_reg, "selection": sel,
                "dev_all": metrics(replay(dv, 0.0, None, dev_start, dev_end), dev_days),
                "wf_all": metrics(replay(wv), wf_days),
                "holdout_all": metrics(replay(hv, 0.0, None, hold_start, hold_end), hold_days),
                "tp1_fixed_share": (sum(1 for x in hv if x.get("tp1_fixed")) / len(hv)) if hv else None}
            if sel["eligible"]:
                keep = [x for x in hv if v2_pass(x, sel["min_score"], sel["ev_min"])]
                h = metrics(replay(keep, 0.0, None, hold_start, hold_end), hold_days)
                halves = (metrics(replay(keep, 0.0, None, hold_start, hold_mid), (hold_mid - hold_start) / DAY),
                          metrics(replay(keep, 0.0, None, hold_mid, hold_end), (hold_end - hold_mid) / DAY))
                fails = []
                if h["filled"] < V2_MIN_HOLD_N:
                    fails.append(f"only {h['filled']} holdout fills (< {V2_MIN_HOLD_N})")
                if not (h["avg_r"] is not None and h["avg_r"] > 0):
                    fails.append(f"holdout mean {fnum(h['avg_r'], 3)}R <= 0")
                if not (h["ci95"] and h["ci95"][0] > 0):
                    fails.append("95% CI includes zero" if h["ci95"] else "no CI (too few trades)")
                for nm, hh in zip(("first", "second"), halves):
                    if not (hh["avg_r"] is not None and hh["avg_r"] > 0):
                        fails.append(f"{nm} half {fnum(hh['avg_r'], 3)}R")
                res.update(holdout=h, halves=halves, approved=not fails, fails=fails)
            else:
                res.update(holdout=None, halves=None, approved=False, fails=[sel["why"]])
            out["strategies"][key] = res

    def allow(pool: dict[str, Any]) -> Callable[[dict[str, Any]], bool]:
        def f(x: dict[str, Any]) -> bool:
            v = pool.get(_sd_key(x))
            return bool(v) and v2_pass(x, v["selection"]["min_score"], v["selection"]["ev_min"])
        return f
    approved = {k: v for k, v in out["strategies"].items() if v["approved"]}
    selected = {k: v for k, v in out["strategies"].items() if v["selection"]["eligible"]}
    out["portfolio"] = {}
    for nm, fn in (("approved", allow(approved)), ("selected", allow(selected)), ("unfiltered", lambda x: True)):
        out["portfolio"][nm] = metrics(portfolio_replay(hold, E, hold_start, hold_end, fn), hold_days)
        out["portfolio"][nm + "_uncapped"] = metrics(portfolio_replay(hold, E_free, hold_start, hold_end, fn), hold_days)
    # information only (no decision uses it): one common filter for all engines -> signals/day vs. result
    out["tradeoff"] = {"dev_wf": [], "holdout": []}
    for thr in V2_SCORE_GRID:
        for evm in V2_EV_GRID:
            fn = (lambda t, e: lambda x: v2_pass(x, t, e))(thr, evm)
            for nm, recs, a, b, days in (("dev_wf", wf, wf_start, dev_end, wf_days),
                                         ("holdout", hold, hold_start, hold_end, hold_days)):
                m = metrics(portfolio_replay(recs, E_free, a, b, fn), days)
                out["tradeoff"][nm].append({"min_score": thr, "ev_min": evm, "signals_per_day": m["signals_per_day"],
                                            "fill_rate": m["fill_rate"], "filled": m["filled"], "win_rate": m["win_rate"],
                                            "tp1": m["tp1"], "avg_r": m["avg_r"], "ci95": m["ci95"], "net_r": m["net_r"]})
    # coins: the scorecard's coin cells with enough trades (dev), best and worst
    coins = []
    for k, (n, sm, w) in sc_dev.cells.items():
        if "|@" in k and n >= 20:
            sd, sym = k.split("|@")
            coins.append({"key": sd, "symbol": sym, "n": int(n), "avg_r": sm / n, "win": w / n})
    coins.sort(key=lambda c: c["avg_r"])
    out["coins"] = {"worst": coins[:10], "best": coins[-10:][::-1], "n_cells": len(coins)}
    # the scorecard the live engine starts from: every closed dev + holdout trade
    out["scorecard"] = {k: [int(v[0]), round(v[1], 4), int(v[2])] for k, v in
                        Scorecard.from_records([x for x in dev_recs if dev_start <= x["t"] < dev_end] + hold).cells.items()}
    out["n_setups"] = {"dev": len(dev_recs), "holdout": len(hold_recs)}
    out["diagnostics"] = {"dev": v2_diagnostics(dev_recs, dev_start, dev_end),
                          "holdout": v2_diagnostics(hold_recs, hold_start, hold_end)}
    return out


def v2_diagnostics(recs: list[dict[str, Any]], a: int, b: int) -> dict[str, dict[str, Any] | None]:
    """Where does the result come from? Every filled and closed setup in [a, b) (no filter, no portfolio rule):
    net R, R with commissions added back, R with commissions and funding added back, target distance vs. how far
    price actually went in favour (MFE), and how trades end."""
    out: dict[str, dict[str, Any] | None] = {}
    for name in list(V2_NAMES) + ["ALL"]:
        fl = [x for x in recs if a <= x["t"] < b and x["filled"] and x["final_state"] == "CLOSED"
              and (name == "ALL" or x["strategy"] == name)]
        if not fl:
            out[name] = None
            continue
        r = np.array([x["r"] for x in fl], float)
        fee = np.array([x["fees_r"] for x in fl], float)
        fund = np.array([x["funding_r"] for x in fl], float)
        mfe = np.array([x["mfe_r"] for x in fl], float)
        tp1 = np.array([x["tp1_net_r"] for x in fl], float)
        why = [x["reason"] for x in fl]
        out[name] = {"n": len(fl), "net": float(r.mean()), "pre_fee": float((r + fee).mean()),
                     "pre_fee_funding": float((r + fee + fund).mean()), "med_tp1": float(np.median(tp1)),
                     "med_mfe": float(np.median(mfe)), "mfe_1r": float(np.mean(mfe >= 1.0)),
                     "mfe_tp1": float(np.mean(mfe >= tp1)),
                     "stop": float(np.mean([w.startswith("stop loss") for w in why])),
                     "stop_fill_bar": float(np.mean([w == "stop loss (fill bar)" for w in why])),
                     "breakeven": float(np.mean([w == "break-even stop" for w in why])),
                     "time_exit": float(np.mean([w == "max holding time" for w in why]))}
    return out


def write_report_v2(res: dict[str, Any], path: Path, S: Settings, quality: dict[str, Any]) -> None:
    P = res["period"]
    L: list[str] = []
    a = L.append
    a("# Konfluens motorları (v2) araştırma raporu\n")
    a("Motorlar: **A** `lq_sweep_mss` (15m/1h/gün/hafta likidite havuzu süpürme + reclaim + 5m mikro BOS), "
      "**B** `tr_break_retest` (15m trend + 5m taban kırılımı + retest, hacim / taker / OI teyidi, sahte kırılım "
      "kontrolleri), **C** `h15_prz` (15m Bat / AB=CD PRZ + 5m mikro BOS). Kurallar ön-kayıtta "
      "(`preregistration.md`) sonuçlardan önce sabitlendi.\n")
    a(f"- Geliştirme (dev): **{P['dev_start']} → {P['dev_end']}**; walk-forward test ayları {P['wf_start']} → {P['dev_end']}")
    a(f"- Saklı (holdout, 5m'de daha önce hiç kullanılmadı): **{P['hold_start']} → {P['hold_end']}**; yarılar "
      f"{P['hold_start']}→{P['hold_mid']} ve {P['hold_mid']}→{P['hold_end']}")
    a(f"- Evren: her gün önceki günün hacmine göre ilk {S.research.top_n} kripto USDT-M perpetual. Maliyetler: maker "
      f"{S.costs.maker_fee * 1e4:.1f} bps, taker {S.costs.taker_fee * 1e4:.1f} bps, stop kayması {S.costs.stop_slippage_bps:.0f} bps, "
      f"spread {S.costs.backtest_spread_bps:.0f} bps (arşivde spread yok: VARSAYIM), funding gerçek. Sonuçlar net R "
      "(tam stop = −1R).")
    a(f"- Kurulum sayısı: dev {res['n_setups']['dev']:,}, saklı {res['n_setups']['holdout']:,}.\n")
    a("## Karar (saklı dönem, dev'de seçilen skor + EV eşiğiyle)\n")
    a("| Motor:yön | Min skor | Min EV | Dev WF dolum / ort. R | Saklı dolum | Kazanma | TP1 | Ort. R | %95 GA | 1. yarı | 2. yarı | Karar |")
    a("|---|---|---|---|---|---|---|---|---|---|---|---|")
    for k, v in res["strategies"].items():
        sel, h = v["selection"], v["holdout"]
        if h is None:
            a(f"| {k} | – | – | – | – | – | – | – | – | – | – | ✗ {sel['why']} |")
            continue
        hv = v["halves"]
        ev = "yok" if sel["ev_min"] is None else f"{sel['ev_min']:+.2f}"
        verdict = "✓ ONAYLANDI" if v["approved"] else "✗ " + "; ".join(v["fails"])
        a(f"| {k} | {sel['min_score']:.0f} | {ev} | {sel['dev']['filled']} / {fnum(sel['dev']['avg_r'], 3)} | {h['filled']} | "
          f"{_pct(h['win_rate'])} | {_pct(h['tp1'])} | {fnum(h['avg_r'], 3)} | {_ci(h['ci95'])} | {fnum(hv[0]['avg_r'], 3)} | "
          f"{fnum(hv[1]['avg_r'], 3)} | {verdict} |")
    appr = [k for k, v in res["strategies"].items() if v["approved"]]
    a("")
    a(f"**Onaylanan motor/yön: {', '.join(appr)}.**\n" if appr else
      "**Hiçbir motor/yön ön-kayıtlı kabul kuralını geçemedi.** Canlı motor bunları Telegram'a işlem sinyali olarak "
      "göndermez (gölge kayıt olarak izler); `telegram.send_unapproved: true` ile uyarı etiketiyle gönderilebilir.\n")
    a("## Filtresiz sonuçlar (her kurulum, filtre yok)\n")
    a("| Motor:yön | Dev dolum | Dev kazanma | Dev ort. R | Saklı sinyal/gün | Saklı dolum oranı | Saklı dolum | Saklı kazanma | Saklı TP1 | Saklı ort. R | Saklı %95 GA | Sabit TP1 payı |")
    a("|---|---|---|---|---|---|---|---|---|---|---|---|")
    for k, v in res["strategies"].items():
        d, h = v["dev_all"], v["holdout_all"]
        a(f"| {k} | {d['filled']} | {_pct(d['win_rate'])} | {fnum(d['avg_r'], 3)} | {h['signals_per_day']:.2f} | "
          f"{_pct(h['fill_rate'])} | {h['filled']} | {_pct(h['win_rate'])} | {_pct(h['tp1'])} | {fnum(h['avg_r'], 3)} | "
          f"{_ci(h['ci95'])} | {_pct(v['tp1_fixed_share'])} |")
    a("\n## Sonuç nereden geliyor? (her dolan ve kapanan kurulum, filtre ve portföy sınırı yok)\n")
    a("'Komisyonsuz' = komisyon geri eklenmiş R (stop kayması ve spread varsayımı içinde kalır). 'MFE' = dolumdan "
      "sonra fiyatın lehte gittiği en uzak nokta (R). Hedefe uzaklık ile gerçek hareket karşılaştırılır.\n")
    a("| Dönem | Motor | Dolum | Net ort. R | Komisyonsuz | Komisyon + funding'siz | Medyan TP1 (R) | Medyan MFE (R) | "
      "MFE ≥ 1R | MFE ≥ TP1 | Tam stop | Dolum barında stop | Başa baş stop | Süre çıkışı |")
    a("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    for per, lab in (("dev", "dev"), ("holdout", "saklı")):
        for nm, g in res["diagnostics"][per].items():
            if g is None:
                continue
            a(f"| {lab} | {nm} | {g['n']} | {g['net']:+.3f} | {g['pre_fee']:+.3f} | {g['pre_fee_funding']:+.3f} | "
              f"{g['med_tp1']:.2f} | {g['med_mfe']:.2f} | {_pct(g['mfe_1r'])} | {_pct(g['mfe_tp1'])} | {_pct(g['stop'])} | "
              f"{_pct(g['stop_fill_bar'], 1)} | {_pct(g['breakeven'])} | {_pct(g['time_exit'])} |")
    a("")
    a("Okuma: komisyon geri eklendiğinde ortalama sıfıra yakın veya negatifse, girişlerin yön avantajı yoktur ve "
      "zarar maliyetten gelir. Sinyal sayısını artırmak bu durumda toplam zararı büyütür.")
    a("\n## Rejime göre (filtresiz; dolum / ort. R)\n")
    regs = list(REGIMES.values())
    a("| Motor:yön | " + " | ".join(f"{r} dev | {r} saklı" for r in regs) + " |")
    a("|---|" + "---|" * (2 * len(regs)))
    for k, v in res["strategies"].items():
        cells = []
        for r in regs:
            b = v["by_regime"][r]
            cells += [f"{b['dev_n']} / {fnum(b['dev_avg_r'], 2)}", f"{b['hold_n']} / {fnum(b['hold_avg_r'], 2)}"]
        a(f"| {k} | " + " | ".join(cells) + " |")
    E = S.engine
    a("\n## Birleşik sistem (saklı dönem, canlı portföy kurallarıyla)\n")
    a(f"Canlı kurallar: sembol başına tek sinyal, stop sonrası {E.cooldown_after_stop_min} dk bekleme, aynı anda en fazla "
      f"{E.max_active} aktif sinyal ve yön başına {E.max_per_direction}. 'Limitsiz' satırlar bu iki sınırı kaldırır.\n")
    a("| Küme | Sinyal/gün | Dolum oranı | Dolum | Kazanma | TP1 | Ort. R | %95 GA | Toplam R | Maks. DD (R) |")
    a("|---|---|---|---|---|---|---|---|---|---|")
    names = {"approved": "Onaylananlar", "selected": "Dev'de seçilen filtreler (onaysızlar dahil)", "unfiltered": "Filtresiz"}
    for nm, lab in names.items():
        for suf, extra in (("", ""), ("_uncapped", " · limitsiz")):
            m = res["portfolio"][nm + suf]
            a(f"| {lab}{extra} | {m['signals_per_day']:.1f} | {_pct(m['fill_rate'])} | {m['filled']} | {_pct(m['win_rate'])} | "
              f"{_pct(m['tp1'])} | {fnum(m['avg_r'], 3)} | {_ci(m['ci95'])} | {m['net_r']:+.1f} | {m['max_dd_r']:.1f} |")
    a("\n## Sinyal sayısı ↔ sonuç dengesi (bilgi amaçlı; hiçbir karar bu tablodan verilmedi)\n")
    a("Bütün motorlara aynı filtre uygulanır, portföy sınırı yok. 'EV' = puan kartının tahmini (dolan işlem başına net R).\n")
    a("| Min skor | Min EV | Dev WF sinyal/gün | Dev WF ort. R | Saklı sinyal/gün | Saklı dolum | Saklı kazanma | Saklı TP1 | Saklı ort. R | Saklı %95 GA | Saklı toplam R |")
    a("|---|---|---|---|---|---|---|---|---|---|---|")
    for dv, hv in zip(res["tradeoff"]["dev_wf"], res["tradeoff"]["holdout"]):
        ev = "yok" if hv["ev_min"] is None else f"{hv['ev_min']:+.2f}"
        a(f"| {hv['min_score']:.0f} | {ev} | {dv['signals_per_day']:.1f} | {fnum(dv['avg_r'], 3)} | {hv['signals_per_day']:.1f} | "
          f"{hv['filled']} | {_pct(hv['win_rate'])} | {_pct(hv['tp1'])} | {fnum(hv['avg_r'], 3)} | {_ci(hv['ci95'])} | "
          f"{hv['net_r']:+.1f} |")
    a("\n## Coin bazında (dev, ≥ 20 dolum; puan kartının coin hücreleri)\n")
    for lab, lst in (("En iyi", res["coins"]["best"]), ("En kötü", res["coins"]["worst"])):
        a(f"**{lab}:** " + ("; ".join(f"{c['symbol']} {c['key']} n={c['n']} {c['avg_r']:+.2f}R" for c in lst) or "–"))
        a("")
    a(f"Toplam {res['coins']['n_cells']} coin hücresi ≥ 20 dolumlu. Küçük örnekte coin sonucu gürültülüdür; bu yüzden "
      "puan kartı coin sonucunu rejim ve kurulum ortalamasına doğru büzer (k = 30 işlem).\n")
    a("## Veri kalitesi\n")
    for nm, q in quality.items():
        a(f"- {nm}: {q['jobs']} iş; OI olan {q['with_oi']}, bookDepth olan {q['with_depth']}, funding olan {q['with_funding']}; "
          f"1m bar {q['bars_1m']:,}, eksik 1m bar {q['gaps_1m']:,} (doldurulmadı; eksik barlı üst barlarda sinyal yok).")
    a("- Order book teyidi arşivde ±%1 kümülatif derinlik dengesizliğidir (bookDepth, 30–60 sn). 2025 dosyalarında ±%0.2 "
      "seviyesi yok; v2 motorları bu yüzden her iki dönemde de ±%1'i kullanır. Gerçek L2 / spread geçmişi arşivde yok.")
    a("- Likidasyon akışı arşivde yok: 'OI düştü' teyidi pozisyon kapanmasını ölçer, likidasyonu tahmin etmez.\n")
    path.write_text("\n".join(L) + "\n", encoding="utf-8")


def write_v2_approvals(res: dict[str, Any], py_path: Path) -> int:
    """Rewrite the v2 evidence block of this file (approvals, holdout evidence, scorecard)."""
    import pprint
    P = res["period"]
    approved: dict[str, dict[str, Any]] = {}
    evidence: dict[str, dict[str, Any]] = {}
    for k, v in res["strategies"].items():
        h = v["holdout"] or v["holdout_all"]
        ev = {"n": h["filled"], "win": None if h["win_rate"] is None else round(h["win_rate"], 4),
              "avg_r": None if h["avg_r"] is None else round(h["avg_r"], 4),
              "ci": None if not h["ci95"] else [round(h["ci95"][0], 4), round(h["ci95"][1], 4)],
              "filtered": v["holdout"] is not None, "approved": v["approved"], "fails": v["fails"]}
        evidence[k] = ev
        if v["approved"]:
            sel, hv = v["selection"], v["halves"]
            approved[k] = {"min_score": sel["min_score"], "ev_min": sel["ev_min"], "n": ev["n"], "win": ev["win"],
                           "avg_r": ev["avg_r"], "ci": ev["ci"], "halves": [round(hv[0]["avg_r"], 4), round(hv[1]["avg_r"], 4)],
                           "dev_wf_avg_r": round(sel["dev"]["avg_r"], 4)}
    note = (f"pre-registered dev {P['dev_start']}..{P['dev_end']} (walk-forward from {P['wf_start']}) / holdout "
            f"{P['hold_start']}..{P['hold_end']}; {len(approved)} engine/direction pair(s) passed")
    block = ("# >>> v2 evidence: written by `python stp5m.py confluence --write-approvals`; do not edit by hand\n"
             f"V2_PERIOD = {P['hold_start'] + ' .. ' + P['hold_end']!r}\n"
             f"V2_NOTE = {note!r}\n"
             f"V2_APPROVED: dict[str, dict[str, Any]] = {pprint.pformat(approved, width=110, sort_dicts=True)}\n"
             f"V2_EVIDENCE: dict[str, dict[str, Any]] = {pprint.pformat(evidence, width=110, sort_dicts=True)}\n"
             f"V2_SCORECARD: dict[str, list[float]] = {pprint.pformat(res['scorecard'], width=110, sort_dicts=True)}\n"
             "# <<< v2 evidence")
    src = py_path.read_text(encoding="utf-8")
    a = src.index("\n# >>> v2 evidence:") + 1                  # markers at the start of a line (the block itself)
    b = src.index("\n# <<< v2 evidence\n", a) + len("\n# <<< v2 evidence")
    py_path.write_text(src[:a] + block + src[b:], encoding="utf-8")
    return len(approved)


# =================================================================================================
# Adaptive policy research: chronological walk-forward of the live publishing policy
# (rules: reports/adaptive_research/preregistration.md)
# =================================================================================================

ADAPTIVE_EV_BINS = [(-1e9, -0.20), (-0.20, -0.10), (-0.10, 0.0), (0.0, 0.05), (0.05, 0.10), (0.10, 0.15), (0.15, 1e9)]
ADAPTIVE_MIN_N = 100


def shadow_trades(recs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """What the live shadow book closes: each strategy/direction alone, one signal per symbol at a time;
    filled and closed trades only, in the order their results became known."""
    groups: dict[tuple[str, int], list[dict[str, Any]]] = defaultdict(list)
    for x in recs:
        groups[(x["strategy"], int(x["dir"]))].append(x)
    out = []
    for g in groups.values():
        out += [x for x in replay(g) if x["filled"] and x["final_state"] == "CLOSED" and x["exit_t"]]
    out.sort(key=lambda x: (int(x["exit_t"]), x["symbol"], x["strategy"], int(x["dir"])))
    return out


def adaptive_replay(recs: list[dict[str, Any]], E: EngineSettings, Q: QualitySettings, start: int,
                    end: int) -> tuple[list[dict[str, Any]], list[dict[str, Any]], QualityGate]:
    """The live adaptive policy, bar by bar, starting from an EMPTY memory at `start`. Before every decision
    the gate learns only what had finished strictly before it: closed shadow trades -> scorecard, closed sent
    trades -> brake. Candidates of one bar are ranked by expected R, then the live portfolio rules apply
    (one signal per symbol, cooldown after a stop, caps at publication time).
    Returns (sent signals, every candidate with its estimate, the gate at the end)."""
    gate = QualityGate(Q)
    recs = [x for x in recs if start <= x["t"] < end]
    learn = shadow_trades(recs)
    sh_ids = {id(x) for x in learn}
    li = 0
    sent_heap: list[tuple[int, int, float]] = []
    cands = sorted(recs, key=lambda r: (r["t"], r["symbol"], r["strategy"], int(r["dir"])))
    busy: dict[str, int] = {}
    cool: dict[str, int] = {}
    live: list[dict[str, Any]] = []
    accepted: list[dict[str, Any]] = []
    pending: list[tuple[int, int, dict[str, Any]]] = []
    evaluated: list[dict[str, Any]] = []
    seq = 0

    def end_t(x: dict[str, Any]) -> int:
        return int(x["exit_t"]) if x["final_state"] in ("CLOSED", "CANCELLED", "EXPIRED") and x["exit_t"] else 1 << 62

    def publish_until(t: int) -> None:
        nonlocal seq
        pending.sort(key=lambda z: (z[0], z[1]))
        while pending and pending[0][0] <= t:
            pt, _, x = pending.pop(0)
            live[:] = [y for y in live if end_t(y) > pt]
            nd = sum(1 for y in live if y["dir"] == x["dir"])
            if len(live) >= E.max_active or nd >= E.max_per_direction:
                busy[x["symbol"]] = pt
                continue
            live.append(x)
            accepted.append(x)
            if x["filled"] and x["final_state"] == "CLOSED" and x["exit_t"]:
                seq += 1
                heapq.heappush(sent_heap, (int(x["exit_t"]), seq, float(x["r"])))
            if x["filled"] and str(x["reason"]).startswith("stop"):
                cool[x["symbol"]] = end_t(x) + E.cooldown_after_stop_min * MIN1

    def advance(t: int) -> None:
        nonlocal li
        while li < len(learn) and int(learn[li]["exit_t"]) < t:
            y = learn[li]
            gate.learn(y["strategy"], int(y["dir"]), y["regime"], y["symbol"], float(y["r"]), int(y["exit_t"]))
            li += 1
        while sent_heap and sent_heap[0][0] < t:
            gate.sent_closed(heapq.heappop(sent_heap)[2])

    i = 0
    while i < len(cands):
        t = cands[i]["t"]
        j = i
        while j < len(cands) and cands[j]["t"] == t:
            j += 1
        publish_until(t)
        advance(t)
        ok = []
        for x in cands[i:j]:
            q = gate.evaluate(x["strategy"], int(x["dir"]), x["regime"], x["symbol"], t)
            y = dict(x)
            y["gate"] = {"ev": q["ev"], "grade": q["grade"], "thr": q["thr"], "brake": q["brake"], "ok": q["ok"]}
            y["_shadow"] = id(x) in sh_ids               # this exact setup is one of the tracked shadow trades
            evaluated.append(y)
            if q["ok"]:
                ok.append(y)
        ok.sort(key=lambda y: -y["gate"]["ev"])
        for y in ok:
            sym = y["symbol"]
            if busy.get(sym, 0) > t or cool.get(sym, 0) > t:
                continue
            busy[sym] = end_t(y)
            if y["published"] and y["publish_t"] is not None:
                seq += 1
                pending.append((int(y["publish_t"]), seq, y))
        i = j
    publish_until(1 << 62)
    return accepted, evaluated, gate


def _in(recs: list[dict[str, Any]], a: int, b: int) -> list[dict[str, Any]]:
    return [x for x in recs if a <= x["t"] < b]


def _months(a: int, b: int) -> list[tuple[int, int]]:
    out, m = [], a
    while m < b:
        n = _next_month(m)
        out.append((m, min(n, b)))
        m = n
    return out


def analyze_adaptive(recs: list[dict[str, Any]], S: Settings, start: int, end: int,
                     windows: list[tuple[str, int, int]]) -> dict[str, Any]:
    """windows: the evaluation windows [(name, a, b)], all inside [start, end) (the time before the first one
    is the learning warm-up)."""
    E, Q = S.engine, S.quality
    sent, evald, gate = adaptive_replay(recs, E, Q, start, end)
    days = {nm: (b - a) / DAY for nm, a, b in windows}
    tot_days = sum(days.values())

    def pick(xs: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [x for x in xs if any(a <= x["t"] < b for _, a, b in windows)]
    out: dict[str, Any] = {"period": {"start": utc(start, "%Y-%m-%d"), "end": utc(end, "%Y-%m-%d"),
                                      "windows": [[nm, utc(a, "%Y-%m-%d"), utc(b, "%Y-%m-%d")] for nm, a, b in windows]},
                           "quality": dataclasses.asdict(Q), "engine": {"max_active": E.max_active,
                           "max_per_direction": E.max_per_direction, "cooldown_after_stop_min": E.cooldown_after_stop_min}}
    out["sent"] = {nm: metrics(_in(sent, a, b), days[nm]) for nm, a, b in windows}
    out["sent"]["combined"] = metrics(pick(sent), tot_days)
    allow_all = (lambda x: True)
    base = portfolio_replay([x for x in recs if start <= x["t"] < end], E, start, end, allow_all)
    out["unfiltered"] = {nm: metrics(_in(base, a, b), days[nm]) for nm, a, b in windows}
    out["unfiltered"]["combined"] = metrics(pick(base), tot_days)
    # verdict (pre-registered): positive evidence or experimental
    c = out["sent"]["combined"]
    fails = []
    if c["filled"] < ADAPTIVE_MIN_N:
        fails.append(f"only {c['filled']} filled sent signals (< {ADAPTIVE_MIN_N})")
    if not (c["avg_r"] is not None and c["avg_r"] > 0):
        fails.append(f"mean {fnum(c['avg_r'], 3)}R <= 0")
    if not (c["ci95"] and c["ci95"][0] > 0):
        fails.append(("95% CI includes zero" if c["ci95"][1] > 0 else "95% CI entirely below zero") if c["ci95"] else "no CI")
    for nm, _, _ in windows:
        w = out["sent"][nm]
        if not (w["avg_r"] is not None and w["avg_r"] > 0):
            fails.append(f"{nm} mean {fnum(w['avg_r'], 3)}R")
    out["verdict"] = {"positive": not fails, "fails": fails}
    # months
    out["months"] = []
    for nm, a, b in windows:
        for ma, mb in _months(a, b):
            m = metrics(_in(sent, ma, mb), (mb - ma) / DAY)
            u = metrics(_in(base, ma, mb), (mb - ma) / DAY)
            out["months"].append({"month": utc(ma, "%Y-%m"), "sent": m, "unfiltered": u})
    # calibration: does a higher estimate mean a better result? (every candidate that became a shadow trade)
    cal = []
    ev_sh = [y for y in pick(evald) if y["_shadow"]]
    for lo, hi in ADAPTIVE_EV_BINS:
        g = [y for y in ev_sh if lo <= y["gate"]["ev"] < hi]
        r = np.array([y["r"] for y in g], float)
        cal.append({"lo": lo, "hi": hi, "n": len(g), "avg_r": float(r.mean()) if len(r) else None,
                    "win": float(np.mean(r > 0)) if len(r) else None,
                    "ci95": day_cluster_ci(np.array([y["fill_t"] // DAY for y in g]), r) if len(g) >= 10 else None})
    out["calibration"] = cal
    # who was sent: strategies, grades, brake steps (evaluation windows)
    sp = pick(sent)
    by_st: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for x in sp:
        by_st[f"{x['strategy']}:{'LONG' if x['dir'] > 0 else 'SHORT'}"].append(x)
    out["strategies"] = sorted(({"key": k, **{kk: metrics(v, tot_days)[kk] for kk in
                                ("signals", "filled", "win_rate", "avg_r", "net_r")}} for k, v in by_st.items()),
                               key=lambda z: -z["signals"])
    out["grades"] = {g: metrics([x for x in sp if x["gate"]["grade"] == g], tot_days) for g in ("A", "B", "C")}
    out["brake"] = {str(s_): sum(1 for x in sp if x["gate"]["brake"] == s_) for s_ in range(len(Q.brake_levels) + 1)}
    # sensitivity (information only: the live default is the pre-registered setting above)
    sens = []
    variants = [("ev_min 0.00", {"ev_min": 0.0}), ("ev_min 0.10", {"ev_min": 0.10}), ("ev_min 0.15", {"ev_min": 0.15}),
                ("fren kapalı", {"brake_window": 0}), ("yarı ömür 60 gün", {"half_life_days": 60.0}),
                ("yarı ömür 180 gün", {"half_life_days": 180.0}), ("unutma yok", {"half_life_days": 0.0}),
                ("büzülme k=60", {"shrink_k": 60.0})]
    for lab, ch in variants:
        Qv = dataclasses.replace(Q, **ch)
        sv, _, _ = adaptive_replay(recs, E, Qv, start, end)
        row = {"label": lab, "combined": metrics(pick(sv), tot_days)}
        for nm, a, b in windows:
            row[nm] = metrics(_in(sv, a, b), days[nm])
        sens.append(row)
    out["sensitivity"] = sens
    # the scorecard the live engine starts from: every shadow trade of the whole period, as of `end`
    sc = AdaptiveScorecard(Q.half_life_days, Q.shrink_k)
    for y in shadow_trades([x for x in recs if start <= x["t"] < end]):
        sc.add(y["strategy"], int(y["dir"]), y["regime"], y["symbol"], float(y["r"]), int(y["exit_t"]))
    out["asof"] = int(end)
    out["scorecard"] = sc.snapshot(end)
    out["n_setups"] = len([x for x in recs if start <= x["t"] < end])
    out["n_shadow"] = sum(1 for y in evald if y["_shadow"])
    out["gate_end"] = {"learned": gate.learned, "level": list(gate.level())}
    return out


def _mrow(m: dict[str, Any]) -> str:
    return (f"{m['signals_per_day']:.1f} | {_pct(m['fill_rate'])} | {m['filled']} | {_pct(m['win_rate'])} | {_pct(m['tp1'])} | "
            f"{fnum(m['avg_r'], 3)} | {_ci(m['ci95'])} | {m['net_r']:+.1f} | {m['max_dd_r']:.1f}")


def write_report_adaptive(res: dict[str, Any], path: Path, quality: dict[str, Any]) -> None:
    P, Qd = res["period"], res["quality"]
    L: list[str] = []
    a = L.append
    a("# Adaptif kalite kapısı: ileri test (walk-forward) raporu\n")
    a("Canlı yayın politikası olduğu gibi, geçmiş veride **gün gün** çalıştırıldı. Kapı başlangıçta hiçbir şey "
      "bilmez; her karardan önce yalnızca o ana kadar **kapanmış** işlemleri öğrenir. Kurallar ön-kayıtta "
      "(`preregistration.md`) sonuçlardan önce sabitlendi.\n")
    a(f"- Çalışma aralığı: {P['start']} → {P['end']} (ilk pencereden önceki süre öğrenme ısınmasıdır, sayılmaz).")
    a("- Değerlendirme pencereleri: " + "; ".join(f"**{nm}** {x} → {y}" for nm, x, y in P["windows"]) + ".")
    a(f"- 18 dedektörün hepsi; her gün önceki günün hacmine göre ilk 20 kripto USDT-M perpetual. Kurulum: "
      f"{res['n_setups']:,}; gölge işlem (öğrenme verisi): {res['n_shadow']:,}.")
    a(f"- Kapı: beklenen net R (dolan işlem başına) ≥ {Qd['ev_min']:+.2f}R; yarı ömür {Qd['half_life_days']:.0f} gün; "
      f"büzülme k = {Qd['shrink_k']:.0f}; fren: son {Qd['brake_window']} gönderilen işlemin ortalaması "
      + ", ".join(f"< {lim:+.2f}R ise eşik +{add:.2f}R" for lim, add in Qd["brake_levels"]) + ".")
    a("- Maliyetler ve sonuç birimi diğer raporlarla aynı: komisyon, kayma, spread varsayımı ve gerçek funding dahil "
      "net R (tam stop = −1R).\n")
    v = res["verdict"]
    a("## Karar\n")
    if v["positive"]:
        a("**Pozitif kanıt:** ön-kayıtlı şartların hepsi sağlandı. Canlı mesajlar 'ileri testte pozitif' etiketiyle gider.\n")
    else:
        a("**Pozitif kanıt yok** (" + "; ".join(v["fails"]) + "). Kullanıcı sinyal istediği için canlı mesajlar yine "
          "gönderilir, ama **DENEYSEL** etiketi ve aşağıdaki ölçülmüş sayılarla.\n")
    a("## Gönderilen sinyaller (canlı portföy kurallarıyla)\n")
    a("| Pencere | Sinyal/gün | Dolum oranı | Dolum | Kazanma | TP1 | Ort. R | %95 GA | Toplam R | Maks. DD (R) |")
    a("|---|---|---|---|---|---|---|---|---|---|")
    for nm in [w[0] for w in P["windows"]] + ["combined"]:
        a(f"| {'toplam' if nm == 'combined' else nm} | {_mrow(res['sent'][nm])} |")
    a("\n## Karşılaştırma: kapı olmadan (her kurulum, aynı portföy kuralları)\n")
    a("| Pencere | Sinyal/gün | Dolum oranı | Dolum | Kazanma | TP1 | Ort. R | %95 GA | Toplam R | Maks. DD (R) |")
    a("|---|---|---|---|---|---|---|---|---|---|")
    for nm in [w[0] for w in P["windows"]] + ["combined"]:
        a(f"| {'toplam' if nm == 'combined' else nm} | {_mrow(res['unfiltered'][nm])} |")
    a("\n## Aylık\n")
    a("| Ay | Kapı: sinyal/gün | Kapı: dolum | Kapı: kazanma | Kapı: ort. R | Kapı: toplam R | Kapısız: ort. R |")
    a("|---|---|---|---|---|---|---|")
    for m in res["months"]:
        s_, u = m["sent"], m["unfiltered"]
        a(f"| {m['month']} | {s_['signals_per_day']:.1f} | {s_['filled']} | {_pct(s_['win_rate'])} | {fnum(s_['avg_r'], 3)} | "
          f"{s_['net_r']:+.1f} | {fnum(u['avg_r'], 3)} |")
    a("\n## Kalibrasyon: tahmin sonucu öngörüyor mu?\n")
    a("Değerlendirme pencerelerindeki her gölge işlem, karar anındaki tahmine göre gruplandı. Tahmin işe yarıyorsa "
      "gerçekleşen ortalama R soldan sağa artmalıdır.\n")
    a("| Tahmini beklenti | İşlem | Gerçekleşen ort. R | Kazanma | %95 GA |")
    a("|---|---|---|---|---|")
    for c in res["calibration"]:
        lo = "−∞" if c["lo"] < -1e8 else f"{c['lo']:+.2f}"
        hi = "+∞" if c["hi"] > 1e8 else f"{c['hi']:+.2f}"
        a(f"| [{lo}, {hi}) | {c['n']} | {fnum(c['avg_r'], 3)} | {_pct(c['win'])} | {_ci(c['ci95'])} |")
    a("\n## Gönderilenler: strateji ve kalite notu\n")
    a("| Strateji:yön | Sinyal | Dolum | Kazanma | Ort. R | Toplam R |")
    a("|---|---|---|---|---|---|")
    for z in res["strategies"]:
        a(f"| {z['key']} | {z['signals']} | {z['filled']} | {_pct(z['win_rate'])} | {fnum(z['avg_r'], 3)} | {z['net_r']:+.1f} |")
    a("")
    a("| Not | Sinyal | Dolum | Kazanma | Ort. R | %95 GA |")
    a("|---|---|---|---|---|---|")
    for g, m in res["grades"].items():
        a(f"| {g} | {m['signals']} | {m['filled']} | {_pct(m['win_rate'])} | {fnum(m['avg_r'], 3)} | {_ci(m['ci95'])} |")
    a("")
    a("Fren: " + ", ".join(f"seviye {k}: {n} sinyal" for k, n in res["brake"].items()) + " (karar anındaki seviye).\n")
    a("## Duyarlılık (bilgi amaçlı; canlı varsayılan yukarıdaki ön-kayıtlı ayardır)\n")
    wn = [w[0] for w in P["windows"]]
    a("| Varyant | Sinyal/gün | Dolum | Kazanma | Ort. R | %95 GA | " + " | ".join(f"{n} ort. R" for n in wn) + " |")
    a("|---|---|---|---|---|---|" + "---|" * len(wn))
    for row in res["sensitivity"]:
        c = row["combined"]
        a(f"| {row['label']} | {c['signals_per_day']:.1f} | {c['filled']} | {_pct(c['win_rate'])} | {fnum(c['avg_r'], 3)} | "
          f"{_ci(c['ci95'])} | " + " | ".join(fnum(row[n]["avg_r"], 3) for n in wn) + " |")
    a("\n## Veri kalitesi\n")
    for nm, q in quality.items():
        a(f"- {nm}: {q['jobs']} iş; OI olan {q['with_oi']}, bookDepth olan {q['with_depth']}, funding olan "
          f"{q['with_funding']}; 1m bar {q['bars_1m']:,}, eksik 1m bar {q['gaps_1m']:,} (doldurulmadı).")
    a("- Arşivde spread geçmişi ve likidasyon akışı yok; derinlik teyidi ±%1 kümülatif dengesizliktir.\n")
    path.write_text("\n".join(L) + "\n", encoding="utf-8")


def write_adaptive_block(res: dict[str, Any], py_path: Path) -> None:
    """Rewrite the adaptive evidence block of this file (live scorecard as of the end of the study + evidence)."""
    import pprint
    c = res["sent"]["combined"]
    ev = {"period": f"{res['period']['windows'][0][1]} .. {res['period']['windows'][-1][2]}",
          "windows": [w[0] for w in res["period"]["windows"]], "positive": res["verdict"]["positive"],
          "fails": res["verdict"]["fails"], "signals_per_day": round(c["signals_per_day"], 2), "filled": c["filled"],
          "win": None if c["win_rate"] is None else round(c["win_rate"], 4),
          "tp1": None if c["tp1"] is None else round(c["tp1"], 4),
          "avg_r": None if c["avg_r"] is None else round(c["avg_r"], 4),
          "ci": None if not c["ci95"] else [round(c["ci95"][0], 4), round(c["ci95"][1], 4)],
          "quality": {k: res["quality"][k] for k in ("ev_min", "half_life_days", "shrink_k", "brake_window")}}
    z = base64.b64encode(zlib.compress(json.dumps(res["scorecard"], separators=(",", ":"), sort_keys=True).encode(), 9)).decode()
    chunks = [z[i:i + 100] for i in range(0, len(z), 100)]
    block = ("# >>> adaptive evidence: written by `python stp5m.py adaptive --write-scorecard`; do not edit by hand\n"
             f"ADAPTIVE_ASOF = {int(res['asof'])}\n"
             f"ADAPTIVE_EVIDENCE: dict[str, Any] = {pprint.pformat(ev, width=110, sort_dicts=True)}\n"
             "ADAPTIVE_SCORECARD_Z: list[str] = [\n" + "".join(f"    {ch!r},\n" for ch in chunks) + "]\n"
             "# <<< adaptive evidence")
    src = py_path.read_text(encoding="utf-8")
    a = src.index("\n# >>> adaptive evidence:") + 1
    b = src.index("\n# <<< adaptive evidence\n", a) + len("\n# <<< adaptive evidence")
    py_path.write_text(src[:a] + block + src[b:], encoding="utf-8")


def _quality_summary(results: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    quality = {}
    for nm in results:
        q = {"jobs": len(results[nm]), "with_oi": 0, "with_depth": 0, "with_funding": 0, "gaps_1m": 0, "bars_1m": 0}
        for r in results[nm]:
            qq = r.get("quality") or {}
            q["with_oi"] += bool(qq.get("oi"))
            q["with_depth"] += bool(qq.get("depth"))
            q["with_funding"] += bool(qq.get("funding"))
            q["gaps_1m"] += int(qq.get("gaps_1m") or 0)
            q["bars_1m"] += int(qq.get("bars_1m") or 0)
        quality[nm] = q
    return quality


def cmd_adaptive(args: argparse.Namespace) -> int:
    S = settings_from_args(args)
    setup_logging(S.engine.log_level, None)
    S.research.strategies = list(STRATEGY_NAMES)
    rs = S.research
    blocks = [("y2025h2", parse_day(args.a_start), parse_day(args.a_end) + DAY),
              ("y2026", parse_day(args.b_start), parse_day(args.b_end) + DAY)]
    windows = [("2025-H2", parse_day(args.a_eval), blocks[0][2]), ("2026", blocks[1][1], blocks[1][2])]
    if not (blocks[0][1] < windows[0][1] < blocks[0][2] <= blocks[1][1] < blocks[1][2]):
        print("dates must satisfy a-start < a-eval < a-end < b-start < b-end")
        return 2
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    store = ArchiveStore(args.cache or rs.cache_dir, rs.archive_url)
    workers = args.workers or rs.workers or max(1, os.cpu_count() or 1)

    def say(msg: str) -> None:
        print(f"{time.strftime('%H:%M:%S')} {msg}", flush=True)
    results: dict[str, list[dict[str, Any]]] = {}
    for nm, a, b in blocks:
        sub = out_dir / nm
        u = research_universe(store, S, a, b, sub, say)
        jobs = make_jobs(u, S, str(store.root), rs.use_book_depth and not args.no_depth)
        say(f"{nm}: {len(jobs)} jobs over {len({j.symbol for j in jobs})} symbols")
        if not args.no_download:
            prefetch(store, jobs, S, say)
        store.klines(S.universe.context_symbol, "1m", a - rs.warmup_days * DAY, b + DAY)
        results[nm] = run_phase1(jobs, workers, sub / "records.jsonl.gz", say)
    say("walk-forward replay of the live policy")
    recs = [r for nm in results for res in results[nm] for r in res["records"]]
    res = analyze_adaptive(recs, S, blocks[0][1], blocks[1][2], windows)
    res["data_quality"] = _quality_summary(results)
    res["generated"] = utc(now_ms(), "%Y-%m-%d %H:%M UTC")
    sc = res.pop("scorecard")
    (out_dir / "results.json").write_text(json.dumps(_jsonable(res), indent=1))
    res["scorecard"] = sc
    write_report_adaptive(res, out_dir / "report.md", res["data_quality"])
    say(f"report: {out_dir / 'report.md'}")
    if args.write_scorecard:
        write_adaptive_block(res, Path(__file__).resolve())
        say(f"live scorecard ({len(sc)} cells, as of {utc(res['asof'], '%Y-%m-%d')}) and evidence written into "
            f"{Path(__file__).name}")
    for nm in [w[0] for w in windows] + ["combined"]:
        m = res["sent"][nm]
        say(f"{nm:9s} sent {m['signals_per_day']:.1f}/day filled={m['filled']} win={_pct(m['win_rate'])} "
            f"avgR={fnum(m['avg_r'], 3)} CI={_ci(m['ci95'])}")
    say("verdict: " + ("POSITIVE" if res["verdict"]["positive"] else "experimental (" + "; ".join(res["verdict"]["fails"]) + ")"))
    return 0


def cmd_confluence(args: argparse.Namespace) -> int:
    S = settings_from_args(args)
    setup_logging(S.engine.log_level, None)
    S.research.strategies = list(V2_NAMES)
    rs = S.research
    dev_start, dev_end = parse_day(args.dev_start), parse_day(args.dev_end) + DAY      # --*-end are inclusive
    hold_start, hold_end = parse_day(args.hold_start), parse_day(args.hold_end) + DAY
    wf_start = parse_day(args.wf_start)
    if not (dev_start < wf_start < dev_end and hold_start < hold_end):
        print("dates must satisfy dev-start < wf-start < dev-end and hold-start < hold-end")
        return 2
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    store = ArchiveStore(args.cache or rs.cache_dir, rs.archive_url)
    workers = args.workers or rs.workers or max(1, os.cpu_count() or 1)

    def say(msg: str) -> None:
        print(f"{time.strftime('%H:%M:%S')} {msg}", flush=True)
    windows = [("dev", dev_start, dev_end)] + ([] if args.smoke else [("holdout", hold_start, hold_end)])
    results: dict[str, list[dict[str, Any]]] = {}
    for nm, a, b in windows:
        sub = out_dir / nm
        u = research_universe(store, S, a, b, sub, say)
        jobs = make_jobs(u, S, str(store.root), rs.use_book_depth and not args.no_depth)
        if args.smoke:
            jobs = jobs[:args.smoke]
            sub = out_dir / "smoke"
        say(f"{nm}: {len(jobs)} jobs over {len({j.symbol for j in jobs})} symbols")
        if not args.no_download:
            prefetch(store, jobs, S, say)
        store.klines(S.universe.context_symbol, "1m", a - rs.warmup_days * DAY, b + DAY)
        results[nm] = run_phase1(jobs, workers, sub / "records.jsonl.gz", say)
    if args.smoke:
        recs = [r for res in results["dev"] for r in res["records"]]
        say(f"smoke run: {len(recs)} setups (dev only, no analysis)")
        for name in V2_NAMES:
            for d in (1, -1):
                xs = [x for x in recs if x["strategy"] == name and x["dir"] == d]
                say(f"  {name}:{'LONG' if d > 0 else 'SHORT'} setups={len(xs)} "
                    f"published={sum(x['published'] for x in xs)} filled={sum(x['filled'] for x in xs)}")
        rej: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        for res in results["dev"]:
            for det, cnt in (res.get("rejects") or {}).items():
                for why, n in cnt.items():
                    rej[det][why] += n
        say("  planner: " + json.dumps({k: dict(v) for k, v in rej.items()}))
        say("  seconds per job: " + ", ".join(str(res.get("seconds")) for res in results["dev"]))
        return 0
    say("analysing")
    dev_recs = [r for res in results["dev"] for r in res["records"]]
    hold_recs = [r for res in results["holdout"] for r in res["records"]]
    res = analyze_v2(dev_recs, hold_recs, S, dev_start, dev_end, wf_start, hold_start, hold_end)
    quality = {}
    for nm in results:
        q = {"jobs": len(results[nm]), "with_oi": 0, "with_depth": 0, "with_funding": 0, "gaps_1m": 0, "bars_1m": 0}
        for r in results[nm]:
            qq = r.get("quality") or {}
            q["with_oi"] += bool(qq.get("oi"))
            q["with_depth"] += bool(qq.get("depth"))
            q["with_funding"] += bool(qq.get("funding"))
            q["gaps_1m"] += int(qq.get("gaps_1m") or 0)
            q["bars_1m"] += int(qq.get("bars_1m") or 0)
        quality[nm] = q
    res["quality"] = quality
    res["settings"] = job_settings(S)
    res["generated"] = utc(now_ms(), "%Y-%m-%d %H:%M UTC")
    (out_dir / "results.json").write_text(json.dumps(_jsonable(res), indent=1))
    write_report_v2(res, out_dir / "report.md", S, quality)
    say(f"report: {out_dir / 'report.md'}")
    if args.write_approvals:
        n = write_v2_approvals(res, Path(__file__).resolve())
        say(f"v2 evidence written into {Path(__file__).name}: {n} engine/direction pair(s) approved")
    for k, v in res["strategies"].items():
        h = v["holdout"] or v["holdout_all"]
        say(f"{k:26s} {'APPROVED' if v['approved'] else 'rejected':9s} holdout n={h['filled']} avgR={fnum(h['avg_r'], 3)}")
    return 0


# =================================================================================================
# Live layer 1: Binance REST client with a request-weight limiter (public endpoints only)
# =================================================================================================

class BinanceError(RuntimeError):
    def __init__(self, status: int, msg: str, fatal: bool = False):
        super().__init__(f"HTTP {status}: {msg}")
        self.status, self.fatal = status, fatal


def kline_weight(limit: int) -> int:
    return 1 if limit < 100 else 2 if limit < 500 else 5 if limit <= 1000 else 10


class RestClient:
    """Public USDT-M endpoints. Tracks X-MBX-USED-WEIGHT-1M, backs off on 429 / 418 (Retry-After).
    No API key is sent: market data endpoints do not need one, so the key never leaves the device."""

    def __init__(self, bs: BinanceSettings, http: Callable[..., tuple[int, dict[str, str], bytes]] = http_request,
                 clock: Callable[[], float] = time.time):
        self.base = bs.rest_url.rstrip("/")
        self.max_w = bs.max_weight_per_min
        self.timeout = bs.timeout_s
        self.http = http
        self.clock = clock
        self.minute = -1
        self.used = 0
        self.banned_until = 0.0
        self.requests = 0
        self.errors = 0
        self._lock = asyncio.Lock()

    async def _reserve(self, w: int) -> None:
        while True:
            async with self._lock:
                now = self.clock()
                if now < self.banned_until:
                    wait = self.banned_until - now
                else:
                    m = int(now // 60)
                    if m != self.minute:
                        self.minute, self.used = m, 0
                    if self.used + w <= self.max_w:
                        self.used += w
                        return
                    wait = 60.0 - now % 60 + 0.05
            log.info("REST weight limiter: waiting %.1fs (used %d / %d)", wait, self.used, self.max_w)
            await asyncio.sleep(wait)

    async def get(self, path: str, params: dict[str, Any] | None = None, weight: int = 1) -> Any:
        url = self.base + path + ("?" + urllib.parse.urlencode(params) if params else "")
        delay = 1.0
        for attempt in range(5):
            await self._reserve(weight)
            self.requests += 1
            try:
                st, hdr, body = await asyncio.to_thread(self.http, url, "GET", None, {}, self.timeout)
            except HttpError as e:
                self.errors += 1
                log.warning("REST %s network error (%s), retry in %.0fs", path, e, delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)
                continue
            used = hdr.get("x-mbx-used-weight-1m")
            if used and used.isdigit():
                async with self._lock:
                    if int(self.clock() // 60) == self.minute:
                        self.used = max(self.used, int(used))
            if st == 200:
                return jloads(body)
            self.errors += 1
            if st in (429, 418):
                ra = hdr.get("retry-after", "")
                wait = float(ra) if ra.replace(".", "", 1).isdigit() else (60.0 if st == 429 else 300.0)
                self.banned_until = self.clock() + wait
                log.warning("REST %s HTTP %d (rate limit): pausing all requests for %.0fs", path, st, wait)
                continue
            if st in (451, 403):
                raise BinanceError(st, "Binance refuses access from this network/location", fatal=True)
            if st >= 500:
                log.warning("REST %s HTTP %d, retry in %.0fs", path, st, delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)
                continue
            raise BinanceError(st, body[:200].decode(errors="replace"))
        raise BinanceError(0, f"{path}: giving up after retries")

    # ---------------------------------------------------------------- endpoints
    async def exchange_info(self) -> dict[str, Any]:
        return await self.get("/fapi/v1/exchangeInfo", weight=1)

    async def tickers_24h(self) -> list[dict[str, Any]]:
        return await self.get("/fapi/v1/ticker/24hr", weight=40)

    async def book_tickers(self) -> list[dict[str, Any]]:
        return await self.get("/fapi/v1/ticker/bookTicker", weight=5)

    async def premium_index(self) -> list[dict[str, Any]]:
        return await self.get("/fapi/v1/premiumIndex", weight=10)

    async def klines(self, symbol: str, interval: str, limit: int = 500, start: int | None = None,
                     end: int | None = None) -> list[list[Any]]:
        p: dict[str, Any] = {"symbol": symbol, "interval": interval, "limit": min(limit, 1500)}
        if start is not None:
            p["startTime"] = int(start)
        if end is not None:
            p["endTime"] = int(end)
        return await self.get("/fapi/v1/klines", p, weight=kline_weight(p["limit"]))

    async def klines_range(self, symbol: str, interval: str, start: int, end: int) -> list[list[Any]]:
        """All klines with open time in [start, end] (paged by 1500)."""
        tf = {"1m": MIN1, "5m": MIN5, "15m": MIN15, "1h": HOUR}[interval]
        out: list[list[Any]] = []
        t = start
        while t <= end:
            rows = await self.klines(symbol, interval, 1500, t, end)
            if not rows:
                break
            out += rows
            t = int(rows[-1][0]) + tf
            if len(rows) < 1500:
                break
        return out

    async def depth(self, symbol: str, limit: int = 1000) -> dict[str, Any]:
        w = 2 if limit <= 50 else 5 if limit <= 100 else 10 if limit <= 500 else 20
        return await self.get("/fapi/v1/depth", {"symbol": symbol, "limit": limit}, weight=w)

    async def open_interest_hist(self, symbol: str, limit: int = 500) -> list[dict[str, Any]]:
        return await self.get("/futures/data/openInterestHist", {"symbol": symbol, "period": "5m", "limit": limit})

    async def futures_data(self, path: str, symbol: str, limit: int = 30, end: int | None = None) -> list[dict[str, Any]]:
        """5m statistics: openInterestHist, topLongShortAccountRatio, topLongShortPositionRatio,
        globalLongShortAccountRatio (Binance keeps the last 30 days)."""
        p: dict[str, Any] = {"symbol": symbol, "period": "5m", "limit": limit}
        if end is not None:
            p["endTime"] = int(end)
        return await self.get(f"/futures/data/{path}", p)

    async def funding_history(self, symbol: str, limit: int = 100) -> list[dict[str, Any]]:
        return await self.get("/fapi/v1/fundingRate", {"symbol": symbol, "limit": limit})


# =================================================================================================
# Live layer 2: minimal RFC 6455 WebSocket client (stdlib only, TLS) and a reconnecting stream
# =================================================================================================

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class WSClosed(ConnectionError):
    pass


class WebSocket:
    """Client side of RFC 6455: handshake check, masked frames, ping/pong, fragmentation, close."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader, self.writer = reader, writer
        self.closed = False

    @classmethod
    async def connect(cls, url: str, timeout: float = 15.0) -> "WebSocket":
        u = urllib.parse.urlsplit(url)
        secure = u.scheme == "wss"
        host = u.hostname or ""
        port = u.port or (443 if secure else 80)
        path = (u.path or "/") + (f"?{u.query}" if u.query else "")
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=ssl_context() if secure else None,
                                    server_hostname=host if secure else None, limit=2 ** 22), timeout)
        key = base64.b64encode(os.urandom(16)).decode()
        hostport = host if port in (80, 443) else f"{host}:{port}"
        req = (f"GET {path} HTTP/1.1\r\nHost: {hostport}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
               f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\nUser-Agent: stp5m/{VERSION}\r\n\r\n")
        writer.write(req.encode())
        await writer.drain()
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout)
        lines = head.decode(errors="replace").split("\r\n")
        status = lines[0].split(" ")
        hdrs = {ln.split(":", 1)[0].strip().lower(): ln.split(":", 1)[1].strip() for ln in lines[1:] if ":" in ln}
        if len(status) < 2 or status[1] != "101":
            writer.close()
            raise WSClosed(f"handshake refused: {lines[0]}")
        want = base64.b64encode(hashlib.sha1((key + WS_GUID).encode()).digest()).decode()
        if hdrs.get("sec-websocket-accept") != want:
            writer.close()
            raise WSClosed("handshake: bad Sec-WebSocket-Accept")
        return cls(reader, writer)

    async def _send_frame(self, opcode: int, payload: bytes) -> None:
        n = len(payload)
        head = bytes([0x80 | opcode])
        if n < 126:
            head += bytes([0x80 | n])
        elif n < 65536:
            head += bytes([0x80 | 126]) + struct.pack("!H", n)
        else:
            head += bytes([0x80 | 127]) + struct.pack("!Q", n)
        mask = os.urandom(4)
        if n:
            arr = np.frombuffer(payload, np.uint8)
            m = np.frombuffer((mask * (n // 4 + 1))[:n], np.uint8)
            payload = (arr ^ m).tobytes()
        self.writer.write(head + mask + payload)
        await self.writer.drain()

    async def send_text(self, text: str) -> None:
        if self.closed:
            raise WSClosed("closed")
        await self._send_frame(0x1, text.encode())

    async def _read_frame(self) -> tuple[bool, int, bytes]:
        b0, b1 = await self.reader.readexactly(2)
        fin, opcode = bool(b0 & 0x80), b0 & 0x0F
        masked, n = bool(b1 & 0x80), b1 & 0x7F
        if n == 126:
            n = struct.unpack("!H", await self.reader.readexactly(2))[0]
        elif n == 127:
            n = struct.unpack("!Q", await self.reader.readexactly(8))[0]
        mask = await self.reader.readexactly(4) if masked else b""
        data = await self.reader.readexactly(n) if n else b""
        if masked and n:
            arr = np.frombuffer(data, np.uint8)
            m = np.frombuffer((mask * (n // 4 + 1))[:n], np.uint8)
            data = (arr ^ m).tobytes()
        return fin, opcode, data

    async def recv(self) -> str | bytes:
        """Next complete data message. Pings are answered, pongs ignored, close raises WSClosed."""
        parts: list[bytes] = []
        first_op = 0
        while True:
            try:
                fin, op, data = await self._read_frame()
            except (asyncio.IncompleteReadError, ConnectionError, OSError) as e:
                self.closed = True
                raise WSClosed(f"connection lost: {e!r}") from e
            if op == 0x9:
                with contextlib.suppress(Exception):
                    await self._send_frame(0xA, data)
                continue
            if op == 0xA:
                continue
            if op == 0x8:
                code = struct.unpack("!H", data[:2])[0] if len(data) >= 2 else 1005
                with contextlib.suppress(Exception):
                    await self._send_frame(0x8, data[:2])
                self.closed = True
                raise WSClosed(f"closed by server (code {code})")
            if op in (0x1, 0x2):
                parts, first_op = [data], op
            elif op == 0x0:
                parts.append(data)
            if fin:
                msg = b"".join(parts)
                return msg.decode() if first_op == 0x1 else msg

    async def close(self, code: int = 1000) -> None:
        if not self.closed:
            self.closed = True
            with contextlib.suppress(Exception):
                await self._send_frame(0x8, struct.pack("!H", code))
        with contextlib.suppress(Exception):
            self.writer.close()


class StreamConn:
    """One reconnecting combined-stream connection (<base>/stream?streams=a/b/...).

    * stale detection: no message for `stale_s` -> reconnect
    * proactive reconnect after `max_age_s` (Binance drops connections after 24 h)
    * exponential back-off with jitter; SUBSCRIBE / UNSUBSCRIBE for universe changes (<= 5 msgs/s)
    * on_state(connected, streams) lets the owner resync order books and backfill klines after a gap
    """

    def __init__(self, name: str, base_url: str, on_message: Callable[[str, dict[str, Any]], None],
                 on_state: Callable[[bool, set[str]], None] | None = None, stale_s: float = 30.0,
                 max_age_s: float = 23 * 3600, connect: Callable[[str], Any] = WebSocket.connect,
                 max_streams: int = 200):
        self.name, self.base = name, base_url.rstrip("/")
        self.on_message, self.on_state = on_message, on_state or (lambda up, s: None)
        self.stale_s, self.max_age_s = stale_s, max_age_s
        self.connect = connect
        self.max_streams = max_streams
        self.wanted: set[str] = set()
        self.active: set[str] = set()
        self.ws: WebSocket | None = None
        self.connects = 0
        self.messages = 0
        self.last_msg = 0.0
        self._changed = asyncio.Event()
        self._stop = False
        self._req_id = 0

    def set_streams(self, streams: Iterable[str]) -> None:
        new = set(list(streams)[: self.max_streams])
        if new != self.wanted:
            self.wanted = new
            self._changed.set()

    def url(self, streams: Iterable[str]) -> str:
        return f"{self.base}/stream?streams={'/'.join(sorted(streams))}"

    async def stop(self) -> None:
        self._stop = True
        self._changed.set()
        if self.ws:
            await self.ws.close()

    async def _sync_subs(self) -> None:
        if not self.ws:
            return
        add, rem = sorted(self.wanted - self.active), sorted(self.active - self.wanted)
        for method, items in (("UNSUBSCRIBE", rem), ("SUBSCRIBE", add)):
            for k in range(0, len(items), 50):
                self._req_id += 1
                await self.ws.send_text(json.dumps({"method": method, "params": items[k:k + 50], "id": self._req_id}))
                await asyncio.sleep(0.25)
        self.active = set(self.wanted)

    async def run(self) -> None:
        backoff = 1.0
        while not self._stop:
            if not self.wanted:
                self._changed.clear()
                await self._changed.wait()
                continue
            streams = set(self.wanted)
            try:
                self.ws = await asyncio.wait_for(self.connect(self.url(streams)), 20)
            except (OSError, WSClosed, asyncio.TimeoutError, ssl.SSLError) as e:
                log.warning("WS %s connect failed: %r; retry in %.0fs", self.name, e, backoff)
                await asyncio.sleep(backoff * (0.8 + 0.4 * random.random()))
                backoff = min(backoff * 2, 60.0)
                continue
            self.connects += 1
            self.active = streams
            born = time.time()
            self.last_msg = born
            log.info("WS %s connected (%d streams)", self.name, len(streams))
            self.on_state(True, set(streams))
            try:
                while not self._stop:
                    if self._changed.is_set():
                        self._changed.clear()
                        await self._sync_subs()
                    if time.time() - born > self.max_age_s:
                        log.info("WS %s proactive reconnect after %.1f h", self.name, (time.time() - born) / 3600)
                        break
                    try:
                        raw = await asyncio.wait_for(self.ws.recv(), timeout=self.stale_s)
                    except asyncio.TimeoutError:
                        log.warning("WS %s stale (no message for %.0fs): reconnecting", self.name, self.stale_s)
                        break
                    backoff = 1.0
                    self.last_msg = time.time()
                    self.messages += 1
                    try:
                        msg = jloads(raw)
                    except ValueError:
                        continue
                    if isinstance(msg, dict) and "stream" in msg and "data" in msg:
                        try:
                            self.on_message(msg["stream"], msg["data"])
                        except Exception:  # noqa: BLE001 - a handler bug must not kill the stream
                            log.exception("WS %s handler error", self.name)
            except WSClosed as e:
                log.warning("WS %s: %s", self.name, e)
            finally:
                ws, self.ws = self.ws, None
                if ws:
                    await ws.close()
                self.active = set()
                self.on_state(False, streams)
            if not self._stop:
                await asyncio.sleep(backoff * (0.8 + 0.4 * random.random()))
                backoff = min(backoff * 2, 60.0)


# =================================================================================================
# Live layer 3: local order book (snapshot + diff stream with U / u / pu checks)
# =================================================================================================

class OrderBook:
    """Futures diff-depth book. Rules (Binance USDT-M):
      * buffer stream events, then fetch a REST snapshot (lastUpdateId L)
      * drop events with u < L; the first applied event must have U <= L <= u
      * every following event must have pu == previous u, otherwise the book is out of sync -> resync
    Walls / spoofing are measured from this live book only (no history exists): display, never scored."""

    def __init__(self, symbol: str, max_buffer: int = 5000):
        self.symbol = symbol
        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}
        self.synced = False
        self.snapshot_id: int | None = None
        self.last_u: int | None = None
        self.buffer: deque[dict[str, Any]] = deque(maxlen=max_buffer)
        self.resyncs = 0
        self.last_update_ms = 0
        self.need_snapshot = True
        self._walls: dict[tuple[int, float], dict[str, float]] = {}
        self.spoof_events: deque[dict[str, Any]] = deque(maxlen=50)

    def reset(self, why: str = "") -> None:
        if self.synced and why:
            log.info("order book %s out of sync (%s): resync", self.symbol, why)
            self.resyncs += 1
        self.synced = False
        self.need_snapshot = True
        self.snapshot_id = self.last_u = None
        self.bids.clear()
        self.asks.clear()

    @staticmethod
    def _apply_side(book: dict[float, float], levels: list[list[str]]) -> None:
        for p, q in levels:
            pf, qf = float(p), float(q)
            if qf == 0.0:
                book.pop(pf, None)
            else:
                book[pf] = qf

    def _apply(self, ev: dict[str, Any]) -> None:
        self._apply_side(self.bids, ev.get("b", []))
        self._apply_side(self.asks, ev.get("a", []))
        self.last_u = int(ev["u"])
        self.last_update_ms = int(ev.get("E") or ev.get("T") or 0)

    def on_event(self, ev: dict[str, Any]) -> None:
        if not self.synced:
            self.buffer.append(ev)
            return
        U, u, pu = int(ev["U"]), int(ev["u"]), int(ev.get("pu", -1))
        if self.last_u is None:                       # first event after the snapshot
            if u < (self.snapshot_id or 0):
                return
            if U <= (self.snapshot_id or 0) <= u:
                self._apply(ev)
                return
            self.reset("gap after snapshot")
            self.buffer.append(ev)
            return
        if pu != self.last_u:
            self.reset(f"pu {pu} != last u {self.last_u}")
            self.buffer.append(ev)
            return
        self._apply(ev)

    def apply_snapshot(self, snap: dict[str, Any]) -> bool:
        """Install a REST snapshot and replay the buffered events. False: the buffer did not connect (retry)."""
        L = int(snap["lastUpdateId"])
        self.bids = {float(p): float(q) for p, q in snap.get("bids", []) if float(q) > 0}
        self.asks = {float(p): float(q) for p, q in snap.get("asks", []) if float(q) > 0}
        self.snapshot_id, self.last_u = L, None
        self.synced = True
        self.need_snapshot = False
        buf = list(self.buffer)
        self.buffer.clear()
        for ev in buf:
            self.on_event(ev)
            if not self.synced:
                return False
        return True

    # ---------------------------------------------------------------- reads
    def best(self) -> tuple[float, float] | None:
        if not self.synced or not self.bids or not self.asks:
            return None
        b, a = max(self.bids), min(self.asks)
        return (b, a) if b < a else None

    def spread_bps(self) -> float | None:
        ba = self.best()
        if ba is None:
            return None
        b, a = ba
        return (a - b) / ((a + b) / 2) * 1e4

    def imbalance(self, pct: float) -> float | None:
        """(bid notional - ask notional) / total within ±pct of mid. None when the book does not reach the band."""
        ba = self.best()
        if ba is None:
            return None
        mid = (ba[0] + ba[1]) / 2
        lo, hi = mid * (1 - pct), mid * (1 + pct)
        if min(self.bids) > lo or max(self.asks) < hi:
            return None                                # snapshot depth does not cover the band: unknown
        bn = sum(p * q for p, q in self.bids.items() if p >= lo)
        an = sum(p * q for p, q in self.asks.items() if p <= hi)
        return (bn - an) / (bn + an) if bn + an > 0 else None

    def walls(self, pct: float = 0.01, mult: float = 8.0, now_ms: int = 0) -> list[dict[str, Any]]:
        """Levels whose notional is >= mult x the median level notional within ±pct. Tracks walls that vanish
        within 30 s while price never reached them (a spoofing hint, display only)."""
        ba = self.best()
        if ba is None:
            return []
        mid = (ba[0] + ba[1]) / 2
        out: list[dict[str, Any]] = []
        for side, book, sgn in (("bid", self.bids, -1), ("ask", self.asks, 1)):
            lv = [(p, p * q) for p, q in book.items() if abs(p / mid - 1) <= pct]
            if len(lv) < 10:
                continue
            med = float(np.median([n for _, n in lv]))
            for p, n in lv:
                if med > 0 and n >= mult * med:
                    out.append({"side": side, "price": p, "notional": n, "x_median": n / med,
                                "dist_pct": sgn * (p / mid - 1) * 100})
        if now_ms:
            seen = {(1 if w["side"] == "ask" else -1, w["price"]) for w in out}
            for key in list(self._walls):
                if key not in seen:
                    info = self._walls.pop(key)
                    side, price = key
                    reached = (mid >= price) if side == 1 else (mid <= price)
                    if now_ms - info["since"] <= 30_000 and not reached:
                        self.spoof_events.append({"t": now_ms, "side": "ask" if side == 1 else "bid", "price": price,
                                                  "notional": info["notional"], "lived_ms": now_ms - info["since"]})
            for w in out:
                key = (1 if w["side"] == "ask" else -1, w["price"])
                self._walls.setdefault(key, {"since": now_ms, "notional": w["notional"]})
        return sorted(out, key=lambda w: -w["notional"])[:6]


# =================================================================================================
# Live layer 4: SQLite persistence (signals, events, sent-message ledger) — restart safe, no resends
# =================================================================================================

def plan_to_dict(p: Plan) -> dict[str, Any]:
    return _jsonable(dataclasses.asdict(p))


def plan_from_dict(d: dict[str, Any]) -> Plan:
    d = dict(d)
    st = dict(d.pop("setup"))
    st["hints"] = [tuple(h) for h in st.get("hints", [])]
    setup = Setup(**st)
    d["targets"] = [tuple(x) for x in d.get("targets", [])]
    return Plan(setup=setup, **d)


SIGNAL_FIELDS = ("created_t", "approved", "shadow", "publish_t", "publish_price", "fill_t", "fill_close_t", "stop",
                 "tp_hits", "remaining", "pnl", "fees", "funding", "exit_t", "close_reason", "micro_count", "mfe",
                 "mae", "telegram_msg_id", "version")


def signal_to_dict(s: Signal) -> dict[str, Any]:
    d = {k: getattr(s, k) for k in SIGNAL_FIELDS}
    d.update(id=s.id, state=s.state.value, plan=plan_to_dict(s.plan), n_events=len(s.events))
    return _jsonable(d)


def signal_from_dict(d: dict[str, Any]) -> Signal:
    s = Signal(id=d["id"], plan=plan_from_dict(d["plan"]), state=SState(d["state"]))
    for k in SIGNAL_FIELDS:
        if k in d:
            setattr(s, k, d[k])
    s.events = []
    return s


class Storage:
    """SQLite in WAL mode. Every state change is written before anything is sent to Telegram."""

    SCHEMA = """
    CREATE TABLE IF NOT EXISTS signals (
        id TEXT PRIMARY KEY, symbol TEXT, strategy TEXT, direction INTEGER, state TEXT, approved INTEGER,
        shadow INTEGER, created_t INTEGER, publish_t INTEGER, fill_t INTEGER, exit_t INTEGER, r REAL,
        score REAL, regime TEXT, last_bar_t INTEGER, body TEXT, updated_t INTEGER);
    CREATE INDEX IF NOT EXISTS ix_signals_state ON signals(state);
    CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY AUTOINCREMENT, signal_id TEXT, t INTEGER, kind TEXT, state TEXT, reason TEXT, data TEXT);
    CREATE INDEX IF NOT EXISTS ix_events_sig ON events(signal_id);
    CREATE TABLE IF NOT EXISTS sent (
        key TEXT PRIMARY KEY, signal_id TEXT, t INTEGER, status TEXT, msg_id INTEGER);
    CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT);
    CREATE TABLE IF NOT EXISTS flow_signals (
        id TEXT PRIMARY KEY, symbol TEXT, direction INTEGER, t INTEGER, state TEXT, entry_t INTEGER, exit_t INTEGER,
        r REAL, bps REAL, reason TEXT, last_bar_t INTEGER, body TEXT, updated_t INTEGER);
    CREATE INDEX IF NOT EXISTS ix_flow_state ON flow_signals(state);
    CREATE TABLE IF NOT EXISTS flow_pred (t INTEGER, symbol TEXT, apred REAL, PRIMARY KEY (t, symbol));
    """

    def __init__(self, path: str):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.db = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript(self.SCHEMA)

    def close(self) -> None:
        with contextlib.suppress(sqlite3.Error):
            self.db.close()

    def save_signal(self, s: Signal, last_bar_t: int | None = None, events: list[Event] | None = None) -> None:
        body = json.dumps(signal_to_dict(s), separators=(",", ":"))
        with self.db:
            self.db.execute("BEGIN")
            self.db.execute(
                "INSERT INTO signals(id, symbol, strategy, direction, state, approved, shadow, created_t, publish_t, fill_t,"
                " exit_t, r, score, regime, last_bar_t, body, updated_t) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
                " ON CONFLICT(id) DO UPDATE SET state=excluded.state, approved=excluded.approved, shadow=excluded.shadow,"
                " publish_t=excluded.publish_t, fill_t=excluded.fill_t, exit_t=excluded.exit_t, r=excluded.r,"
                " last_bar_t=COALESCE(excluded.last_bar_t, signals.last_bar_t), body=excluded.body,"
                " updated_t=excluded.updated_t",
                (s.id, s.symbol, s.plan.setup.strategy, s.d, s.state.value, int(s.approved), int(s.shadow), s.created_t,
                 s.publish_t, s.fill_t, s.exit_t, s.r if s.state is SState.CLOSED else None, s.plan.score,
                 REGIMES.get(s.plan.regime, "RANGE"), last_bar_t, body, now_ms()))
            for ev in events or []:
                self.db.execute("INSERT INTO events(signal_id, t, kind, state, reason, data) VALUES (?,?,?,?,?,?)",
                                (s.id, ev.t, ev.kind, ev.state, ev.reason, json.dumps(_jsonable(ev.data))))

    def load_open(self) -> list[tuple[Signal, int | None]]:
        rows = self.db.execute("SELECT body, last_bar_t FROM signals WHERE state NOT IN ('CANCELLED','EXPIRED','CLOSED')")
        out = []
        for body, last in rows.fetchall():
            try:
                out.append((signal_from_dict(json.loads(body)), last))
            except (ValueError, TypeError, KeyError) as e:
                log.error("cannot restore a signal from the database: %r", e)
        return out

    # ---------------------------------------------------------------- sent-message ledger (dedupe)
    def claim(self, key: str, signal_id: str) -> bool:
        """Reserve a message key BEFORE sending. False when it was already claimed (sent or in flight before a
        restart): the message is never sent twice."""
        try:
            with self.db:
                self.db.execute("INSERT INTO sent(key, signal_id, t, status) VALUES (?,?,?, 'claimed')",
                                (key, signal_id, now_ms()))
            return True
        except sqlite3.IntegrityError:
            return False

    def mark_sent(self, key: str, msg_id: int | None, ok: bool) -> None:
        with self.db:
            self.db.execute("UPDATE sent SET status=?, msg_id=? WHERE key=?", ("sent" if ok else "failed", msg_id, key))

    def sent_status(self, key: str) -> str | None:
        row = self.db.execute("SELECT status FROM sent WHERE key=?", (key,)).fetchone()
        return row[0] if row else None

    def kv_get(self, key: str, default: str | None = None) -> str | None:
        row = self.db.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
        return row[0] if row else default

    def kv_set(self, key: str, value: str) -> None:
        with self.db:
            self.db.execute("INSERT INTO kv(key, value) VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                            (key, value))

    def closed_trades(self) -> list[dict[str, Any]]:
        rows = self.db.execute("SELECT id, symbol, strategy, direction, shadow, approved, regime, score, fill_t, exit_t, r,"
                               " body FROM signals WHERE state='CLOSED' AND fill_t IS NOT NULL ORDER BY exit_t")
        cols = ["id", "symbol", "strategy", "dir", "shadow", "approved", "regime", "score", "fill_t", "exit_t", "r", "body"]
        return [dict(zip(cols, r)) for r in rows.fetchall()]

    def counts(self) -> dict[str, int]:
        return {st: n for st, n in self.db.execute("SELECT state, COUNT(*) FROM signals GROUP BY state").fetchall()}

    def signals_since(self, t: int) -> list[dict[str, Any]]:
        """Signals published or finished at or after t (daily report)."""
        rows = self.db.execute("SELECT id, symbol, strategy, direction, shadow, state, publish_t, fill_t, exit_t, r"
                               " FROM signals WHERE publish_t >= ? OR exit_t >= ?", (t, t))
        cols = ["id", "symbol", "strategy", "dir", "shadow", "state", "publish_t", "fill_t", "exit_t", "r"]
        return [dict(zip(cols, r)) for r in rows.fetchall()]

    # ---------------------------------------------------------------- flow engine
    def save_flow(self, tr: "FlowTrade") -> None:
        body = json.dumps(flow_trade_to_dict(tr), separators=(",", ":"))
        with self.db:
            self.db.execute(
                "INSERT INTO flow_signals(id, symbol, direction, t, state, entry_t, exit_t, r, bps, reason, last_bar_t,"
                " body, updated_t) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET state=excluded.state,"
                " entry_t=excluded.entry_t, exit_t=excluded.exit_t, r=excluded.r, bps=excluded.bps,"
                " reason=excluded.reason, last_bar_t=excluded.last_bar_t, body=excluded.body, updated_t=excluded.updated_t",
                (tr.id, tr.symbol, tr.d, tr.t, tr.state, tr.entry_t, tr.exit_t, tr.r, tr.bps, tr.reason, tr.last_bar_t,
                 body, now_ms()))

    def load_open_flow(self) -> list["FlowTrade"]:
        out = []
        for (body,) in self.db.execute("SELECT body FROM flow_signals WHERE state='OPEN' ORDER BY t").fetchall():
            try:
                out.append(flow_trade_from_dict(json.loads(body)))
            except (ValueError, TypeError, KeyError) as e:
                log.error("cannot restore a flow signal from the database: %r", e)
        return out

    def flow_since(self, t: int) -> list[dict[str, Any]]:
        rows = self.db.execute("SELECT id, symbol, direction, t, state, entry_t, exit_t, r, bps, reason, body"
                               " FROM flow_signals WHERE t >= ? OR exit_t >= ?", (t, t))
        cols = ["id", "symbol", "dir", "t", "state", "entry_t", "exit_t", "r", "bps", "reason"]
        out = []
        for r in rows.fetchall():
            x = dict(zip(cols, r[:-1]))
            x["target_x"] = flow_target_x(r[-1])
            out.append(x)
        return out

    def flow_exists(self, sid: str) -> bool:
        return self.db.execute("SELECT 1 FROM flow_signals WHERE id=?", (sid,)).fetchone() is not None

    def flow_count_since(self, t: int) -> int:
        return int(self.db.execute("SELECT COUNT(*) FROM flow_signals WHERE t >= ?", (t,)).fetchone()[0])

    def flow_pred_add(self, t: int, symbol: str, apred: float) -> None:
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO flow_pred(t, symbol, apred) VALUES (?,?,?)", (t, symbol, apred))

    def flow_preds(self, a: int, b: int) -> list[tuple[int, float]]:
        return [(int(t), float(x)) for t, x in
                self.db.execute("SELECT t, apred FROM flow_pred WHERE t >= ? AND t < ?", (a, b)).fetchall()]

    def flow_pred_prune(self, before: int) -> None:
        with self.db:
            self.db.execute("DELETE FROM flow_pred WHERE t < ?", (before,))


# =================================================================================================
# Live layer 5: Telegram (queue, per-chat pacing, 429 retry_after, reply threading)
# =================================================================================================

class Telegram:
    def __init__(self, ts: TelegramSettings, http: Callable[..., tuple[int, dict[str, str], bytes]] = http_request,
                 clock: Callable[[], float] = time.monotonic):
        self.ts = ts
        self.http = http
        self.clock = clock
        self.queue: asyncio.Queue[tuple[str, str, int | None, asyncio.Future]] = asyncio.Queue()
        self.last_sent: dict[str, float] = {}
        self.window: deque[float] = deque()
        self.sent = 0
        self.failed = 0

    @property
    def configured(self) -> bool:
        return bool(self.ts.enabled and self.ts.bot_token and self.ts.chat_id)

    def send(self, text: str, chat_id: str | None = None, reply_to: int | None = None) -> asyncio.Future:
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        chat = chat_id or self.ts.chat_id
        if not self.configured or not chat:
            fut.set_result(None)
            return fut
        self.queue.put_nowait((chat, text, reply_to, fut))
        return fut

    def admin(self, text: str) -> asyncio.Future:
        return self.send(text, chat_id=self.ts.admin_chat_id or None) if self.ts.admin_chat_id else self.send_none()

    def send_none(self) -> asyncio.Future:
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        fut.set_result(None)
        return fut

    async def _pace(self, chat: str) -> None:
        while True:
            now = self.clock()
            while self.window and now - self.window[0] > 60:
                self.window.popleft()
            wait = 0.0
            if len(self.window) >= self.ts.max_per_minute:
                wait = 60 - (now - self.window[0]) + 0.05
            last = self.last_sent.get(chat)
            if last is not None:
                wait = max(wait, self.ts.min_interval_s - (now - last))
            if wait <= 0:
                return
            await asyncio.sleep(wait)

    async def _post(self, chat: str, text: str, reply_to: int | None) -> int | None:
        url = f"{self.ts.api_base.rstrip('/')}/bot{self.ts.bot_token}/sendMessage"
        payload: dict[str, Any] = {"chat_id": chat, "text": text, "parse_mode": "HTML",
                                   "disable_web_page_preview": True}
        if reply_to:
            payload["reply_to_message_id"] = reply_to
            payload["allow_sending_without_reply"] = True
        delay = 2.0
        for attempt in range(self.ts.max_attempts):
            await self._pace(chat)
            try:
                st, _, body = await asyncio.to_thread(self.http, url, "POST", json.dumps(payload).encode(),
                                                      {"Content-Type": "application/json"}, 15.0)
            except HttpError as e:
                log.warning("Telegram network error (%s); retry in %.0fs", e, delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 60)
                continue
            now = self.clock()
            self.last_sent[chat] = now
            self.window.append(now)
            try:
                res = json.loads(body or b"{}")
            except ValueError:
                res = {}
            if st == 200 and res.get("ok"):
                return int(res["result"]["message_id"])
            if st == 429:
                ra = float((res.get("parameters") or {}).get("retry_after", 5))
                log.warning("Telegram rate limit: waiting %.0fs", ra)
                await asyncio.sleep(ra + 0.5)
                continue
            if st == 400 and "parse" in str(res.get("description", "")).lower() and payload.get("parse_mode"):
                payload.pop("parse_mode")                  # never lose a signal over HTML formatting
                payload["text"] = html.unescape(re_strip_tags(text))
                continue
            if st in (401, 403, 404):
                log.error("Telegram refused the message (HTTP %d: %s). Check the token / chat id with "
                          "`python stp5m.py setup`.", st, res.get("description", ""))
                return None
            log.warning("Telegram HTTP %d (%s); retry in %.0fs", st, res.get("description", ""), delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)
        return None

    async def run(self) -> None:
        while True:
            chat, text, reply_to, fut = await self.queue.get()
            try:
                mid = await self._post(chat, text, reply_to)
            except Exception as e:  # noqa: BLE001
                log.exception("Telegram worker error")
                mid = None
                if not fut.done():
                    fut.set_exception(e)
            if mid is None:
                self.failed += 1
            else:
                self.sent += 1
            if not fut.done():
                fut.set_result(mid)


def max_safe_leverage(stop_frac: float, maintenance_margin: float = 0.01, buffer: float = 1.5, cap: float = 20.0) -> int:
    """Highest isolated-margin leverage whose liquidation price stays at least `buffer` x the stop distance away
    (liquidation distance ~ 1/leverage - maintenance margin rate; fees ignored), at most `cap`, at least 1.
    Sized from the risk (risk / stop distance) the loss at the stop does not depend on the leverage; more
    leverage only adds the risk of being liquidated before the stop."""
    if stop_frac <= 0:
        return 1
    return int(max(1.0, min(cap, 1.0 / (buffer * stop_frac + maintenance_margin))))


def re_strip_tags(text: str) -> str:
    out, depth = [], 0
    for ch in text:
        if ch == "<":
            depth += 1
        elif ch == ">" and depth:
            depth -= 1
        elif not depth:
            out.append(ch)
    return "".join(out)


# =================================================================================================
# Live layer 6: message formatting (Turkish UI, numbers from the plan only)
# =================================================================================================

TR_OFFSET_MS = 3 * HOUR     # Türkiye saati (UTC+3, yaz/kış saati yok)


def tstr(ms: int | float | None) -> str:
    if ms is None:
        return "–"
    return f"{utc(ms, '%H:%M')} UTC ({utc(ms + TR_OFFSET_MS, '%H:%M')} TR)"


def pfmt(x: float, tick: float) -> str:
    nd = max(0, min(10, -int(math.floor(math.log10(tick))) if tick > 0 else 4))
    return f"{x:.{nd}f}"


def evidence_line(strategy: str, d: int) -> str:
    key = f"{strategy}:{'LONG' if d > 0 else 'SHORT'}"
    if strategy in V2_NAMES:
        ev = V2_EVIDENCE.get(key)
        if not ev or not ev.get("n"):
            return "Saklı dönem testi: bu motor/yön için ölçülmüş kayıt yok (KANITSIZ)"
        ci = ev.get("ci")
        ci_txt = f" [%95 GA {ci[0]:+.2f}, {ci[1]:+.2f}]" if ci else ""
        win = f" · kazanma %{ev['win'] * 100:.0f}" if ev.get("win") is not None else ""
        return (f"Saklı dönem testi ({V2_PERIOD or '–'}, ücretler dahil): {ev['n']} işlem{win} · "
                f"ort. {ev['avg_r']:+.2f}R{ci_txt} → {'ONAYLI' if ev.get('approved') else 'ONAYSIZ'}")
    ev = STRATEGY_EVIDENCE.get(key)
    if not ev or not ev.get("n"):
        return "Geçmiş test: bu strateji/yön için ölçülmüş kayıt yok (KANITSIZ)"
    ci = ev.get("ci")
    ci_txt = f" [%95 GA {ci[0]:+.2f}, {ci[1]:+.2f}]" if ci else ""
    win = f" · kazanma %{ev['win'] * 100:.0f}" if ev.get("win") is not None else ""
    verdict = "ONAYLI" if ev.get("approved") else "ONAYSIZ"
    return (f"Geçmiş test ({APPROVALS_PERIOD or '–'}, saklı dönem, ücretler dahil): {ev['n']} işlem{win} · "
            f"ort. {ev['avg_r']:+.2f}R{ci_txt} → {verdict}")


def format_signal(s: Signal, live: dict[str, Any] | None = None) -> str:
    p, st = s.plan, s.plan.setup
    tick = p.tick
    side = "🟢 LONG" if s.d > 0 else "🔴 SHORT"
    e = html.escape
    L = []
    g = st.meta.get("gate") or {}
    if not s.approved:
        if g.get("ok"):
            L.extend(gate_header_lines(g))
        else:
            L.append("⚠️ <b>ONAYSIZ STRATEJİ</b>: ön-kayıtlı geçmiş testi geçmedi; yalnızca bilgi amaçlı.")
    L.append(f"<b>{e(st.symbol)}</b> {side} · 5m (bağlam 15m/1h) · LIMIT giriş")
    L.append(f"Strateji: <b>{e(st.strategy)}</b> — {e(st.label)}")
    L.append(f"Rejim: {REGIMES.get(p.regime, 'RANGE')} · Volatilite: {VOL_STATES.get(p.vol_state, 'NORMAL_VOL')}")
    L.append("")
    L.append(f"Giriş bölgesi: <code>{pfmt(p.zone_lo, tick)} – {pfmt(p.zone_hi, tick)}</code>")
    L.append(f"İdeal limit: <code>{pfmt(p.entry, tick)}</code> (fiyatı kovalamayın)")
    L.append(f"Stop: <code>{pfmt(p.stop, tick)}</code> (yapısal; spread + kayma + volatilite payı dahil)")
    far = p.zone_hi if s.d > 0 else p.zone_lo                   # the worst fill inside the entry zone
    stop_frac = abs(far - p.stop) / far if far > 0 else 0.0
    L.append(f"Stop mesafesi en kötü dolumdan %{stop_frac * 100:.2f} · en fazla <b>{max_safe_leverage(stop_frac)}x</b> "
             "kaldıraç (izole); fazlası stoptan önce likidasyon riski taşır")
    for k, ((tp, why), r) in enumerate(zip(p.targets, p.tp_net_r)):
        L.append(f"TP{k + 1}: <code>{pfmt(tp, tick)}</code> · net {r:+.2f}R · %{p.alloc[k] * 100:.0f} · {e(why)}")
    L.append(f"Net R/R (TP1, maliyet sonrası): {p.tp_net_r[0]:.2f} · maliyet {p.cost_r:.2f}R · spread {p.spread_bps:.1f} bps")
    L.append(f"Skor: {p.score:.0f}/100 ({p.grade})")
    L.append("")
    L.append("İptal koşulları:")
    L.append(f"• {tstr(p.deadline)} itibarıyla dolmazsa iptal")
    L.append(f"• 5m kapanış <code>{pfmt(p.invalidation, tick)}</code> {'altında' if s.d > 0 else 'üstünde'} ise iptal")
    L.append(f"• Fiyat dolmadan <code>{pfmt(p.runaway, tick)}</code> seviyesine giderse iptal (kovalanmaz)")
    L.append(f"• TP1 sonrası stop başabaşa (+ücret): <code>{pfmt(p.be_price, tick)}</code>; en uzun tutma {p.max_hold_ms // HOUR} saat")
    if live:
        if live.get("walls"):
            w = live["walls"][0]
            L.append(f"Defter (canlı, bilgi): en büyük {('alış' if w['side'] == 'bid' else 'satış')} duvarı "
                     f"<code>{pfmt(w['price'], tick)}</code> ({w['x_median']:.0f}× medyan)")
        if live.get("spoof"):
            L.append(f"Defter: son 5 dk'da {live['spoof']} kez kaybolan duvar (spoofing şüphesi, skora girmez)")
    if st.strategy in V2_NAMES:
        L.extend(v2_message_lines(s, (live or {}).get("quality")))
    ql = quality_lines(s)
    if ql:
        L.append("")
        L.extend(ql)
    if p.missing:
        L.append(f"Eksik veri (tahminle doldurulmadı): {', '.join(p.missing)}")
    L.append("")
    L.append(evidence_line(st.strategy, s.d))
    L.append(f"Yayın: {tstr(s.publish_t)} · ID <code>{e(s.id)}</code>")
    L.append("<i>Bu bir işlem önerisi değil, analiz çıktısıdır. Sistem emir göndermez.</i>")
    return "\n".join(L)


def gate_header_lines(g: dict[str, Any]) -> list[str]:
    """First lines of a signal sent by the adaptive quality gate: its grade and the policy's measured record."""
    E = ADAPTIVE_EVIDENCE
    pos = bool(E.get("positive"))
    L = [f"{'✅ <b>KALİTE ' if pos else '🧪 <b>DENEYSEL · KALİTE '}{g['grade']}</b> · öğrenen kalite kapısından geçti "
         f"(tahmini beklenti {g['ev']:+.2f}R)"]
    if E and E.get("avg_r") is not None:
        ci = E.get("ci") or [None, None]
        tail = "" if pos else (" → geçmişte zarar ettirdi, kanıt yok" if E["avg_r"] < 0 else " → kanıt yetersiz")
        L.append(f"Bu politikanın ileri testi ({E['period']}, ücretler dahil): {E['signals_per_day']:.1f} sinyal/gün · "
                 f"%{(E['win'] or 0) * 100:.0f} kazanma · ort. {E['avg_r']:+.2f}R/işlem "
                 f"[%95 GA {fnum(ci[0])}, {fnum(ci[1])}]{tail}")
    else:
        L.append("Bu politika henüz ileri testten geçirilmedi.")
    return L


def quality_lines(s: Signal) -> list[str]:
    """Quality-control lines: what the learning scorecard knew about this setup when it was decided."""
    g = s.plan.setup.meta.get("gate")
    if not g:
        return []

    def part(c: dict[str, Any] | None, lab: str) -> str:
        if not c or c.get("avg_r") is None or (c.get("n") or 0) < 0.5:
            return f"{lab}: kayıt yok"
        return f"{lab}: ≈{c['n']:.0f} işlem (zaman ağırlıklı), %{(c['win'] or 0) * 100:.0f} kazanma, ort. {c['avg_r']:+.2f}R"
    L = ["<b>Kalite kontrol</b> (öğrenen puan kartı · ücretler dahil · yakın geçmiş ağır basar)",
         "• " + part(g.get("setup"), "Bu kurulum"),
         "• " + part(g.get("regime"), f"Bu rejimde ({REGIMES.get(s.plan.regime, 'RANGE')})"),
         "• " + part(g.get("coin"), f"Bu coinde ({html.escape(s.symbol)})")]
    t = f"• Tahmini beklenti: <b>{g['ev']:+.2f}R</b> · kapı eşiği {g['thr']:+.2f}R"
    if g.get("brake"):
        t += f" (fren seviyesi {g['brake']}: son gönderilen işlemler zararda, eşik yükseltildi)"
    L.append(t)
    return L


def daily_report_text(rows: list[dict[str, Any]], day0: int, gate: QualityGate,
                      flow_rows: list[dict[str, Any]] | None = None, FS: "FlowSettings | None" = None) -> str:
    """Telegram summary of the previous UTC day and the last 30 days: sent signals, their closed results, every
    tracked setup (shadow) and the gate's state."""
    def closed(a: int, b: int, shadow: bool) -> list[float]:
        return [float(x["r"]) for x in rows if bool(x["shadow"]) == shadow and x["state"] == "CLOSED"
                and x["fill_t"] is not None and x["r"] is not None and x["exit_t"] is not None and a <= x["exit_t"] < b
                and (shadow or x["publish_t"] is not None)]

    def line(r: list[float]) -> str:
        if not r:
            return "kapanan işlem yok"
        return (f"{len(r)} kapanan · kazanma %{np.mean(np.array(r) > 0) * 100:.0f} · ort. {np.mean(r):+.2f}R · "
                f"toplam {np.sum(r):+.1f}R")
    y0, m0 = day0 - DAY, day0 - 30 * DAY
    pub = [x for x in rows if not x["shadow"] and x["publish_t"] is not None and y0 <= x["publish_t"] < day0]
    pub30 = [x for x in rows if not x["shadow"] and x["publish_t"] is not None and m0 <= x["publish_t"] < day0]
    thr, step, m = gate.level()
    L = [f"📊 <b>STP5M günlük sonuç</b> · {utc(y0, '%Y-%m-%d')} (UTC)",
         f"Dün gönderilen: {len(pub)} sinyal · {sum(1 for x in pub if x['fill_t'] is not None)} doldu",
         f"Dün (gönderilenler): {line(closed(y0, day0, False))}",
         f"Son 30 gün (gönderilenler, {len(pub30)} sinyal): {line(closed(m0, day0, False))}",
         f"Son 30 gün (tüm kurulumlar, gölge): {line(closed(m0, day0, True))}",
         f"Kalite kapısı: eşik {thr:+.2f}R · fren " + ("yok" if not step else f"seviye {step}")
         + (f" (son {len(gate.recent)} gönderilen işlemin ort. {m:+.2f}R)" if m is not None else "")]
    if flow_rows is not None:
        E, note = flow_evidence_for(FS)
        L[1:1] = [f"<b>Akış motoru</b> dün: {flow_summary_line(flow_rows, y0, day0)}",
                  f"<b>Akış motoru</b> son 30 gün: {flow_summary_line(flow_rows, m0, day0)}",
                  f"(saklı test beklentisi{', ' + note if note else ''}: {E['signals_per_day']:.0f} sinyal/gün, "
                  f"%{E['win'] * 100:.0f} kazanma, ort. {E['avg_r']:+.3f}R/işlem)",
                  "<b>Formasyon dedektörleri</b>:"]
    L.append("<i>Net R: komisyon, kayma ve funding dahil; tam stop = −1R. Sistem emir göndermez.</i>")
    return "\n".join(L)


def v2_message_lines(s: Signal, quality: dict[str, Any] | None = None) -> list[str]:
    """Confluence evidence of a v2 signal (its quality-control lines come from quality_lines, for every strategy)."""
    st, e = s.plan.setup, html.escape
    m = st.meta
    L = ["", "<b>Konfluens</b>"]
    for x in st.evidence:
        L.append("• " + e(x))
    of = m.get("of") or []
    L.append(f"Order flow teyidi: {len(of)}/{m.get('of_max', 6)}" + (f" ({e(', '.join(of))})" if of else ""))
    return L


def format_update(s: Signal, ev: Event) -> str | None:
    p, tick = s.plan, s.plan.tick
    sym = html.escape(s.symbol)
    if ev.kind == "tp":
        k = int(ev.reason.replace("TP", "").split()[0]) if ev.reason.startswith("TP") else 0
        return f"✅ {sym} {s.plan.setup.side} TP{k} gerçekleşti: <code>{pfmt(ev.data.get('price', 0), tick)}</code>"
    if ev.kind == "stop_moved":
        return f"🔒 {sym}: stop başabaşa çekildi <code>{pfmt(ev.data.get('stop', 0), tick)}</code>"
    if ev.kind != "state":
        return None
    if ev.state == SState.ENTRY_FILLED.value:
        return f"📥 {sym} limit doldu: <code>{pfmt(p.entry, tick)}</code> · stop <code>{pfmt(s.stop, tick)}</code>"
    if ev.state == SState.CLOSED.value:
        return f"🏁 {sym} kapandı ({html.escape(ev.reason)}): net {s.r:+.2f}R (ücret + funding dahil)"
    if ev.state in (SState.CANCELLED.value, SState.EXPIRED.value):
        return f"✖️ {sym} sinyali iptal: {html.escape(ev.reason)} (giriş yapılmadıysa emri iptal edin)"
    return None


# =================================================================================================
# Live layer 7: universe selection (same ranking as the research: USDT volume, crypto perpetuals only)
# =================================================================================================

def eligible_symbols(info: dict[str, Any], us: UniverseSettings, excluded: set[str], now: int) -> dict[str, float]:
    """symbol -> tick size for USDT-M perpetuals that may enter the universe."""
    out: dict[str, float] = {}
    for s in info.get("symbols", []):
        sym = s.get("symbol", "")
        if (s.get("contractType") != "PERPETUAL" or s.get("quoteAsset") != "USDT" or s.get("status") != "TRADING"
                or sym in excluded or sym in us.exclude):
            continue
        if us.underlying_types and s.get("underlyingType", "COIN") not in us.underlying_types:
            continue
        if int(s.get("onboardDate", 0)) > now - us.min_listing_days * DAY:
            continue
        tick = 0.0
        for f in s.get("filters", []):
            if f.get("filterType") == "PRICE_FILTER":
                tick = float(f.get("tickSize", 0) or 0)
        out[sym] = tick
    return out


def select_universe(eligible: dict[str, float], tickers: list[dict[str, Any]], books: list[dict[str, Any]],
                    us: UniverseSettings, current: list[str]) -> tuple[list[str], dict[str, dict[str, float]]]:
    """Rank by 24 h USDT volume (liquidity), drop wide spreads (cost) and optional range filters (volatility).
    Hysteresis: a current member stays while it is still eligible and ranked within `keep_rank`."""
    bk = {b["symbol"]: b for b in books if "symbol" in b}
    rows: list[tuple[float, str, dict[str, float]]] = []
    for t in tickers:
        sym = t.get("symbol", "")
        if sym not in eligible:
            continue
        qv = float(t.get("quoteVolume", 0) or 0)
        hi, lo = float(t.get("highPrice", 0) or 0), float(t.get("lowPrice", 0) or 0)
        rng = (hi - lo) / lo * 100 if lo > 0 else 0.0
        b = bk.get(sym)
        spread = None
        if b:
            bid, ask = float(b.get("bidPrice", 0) or 0), float(b.get("askPrice", 0) or 0)
            if bid > 0 and ask > bid:
                spread = (ask - bid) / ((ask + bid) / 2) * 1e4
        info = {"qv": qv, "range_pct": rng, "spread_bps": spread if spread is not None else float("nan")}
        if qv < us.min_quote_volume or spread is None or spread > us.max_spread_bps:
            continue
        if us.min_range_pct and rng < us.min_range_pct:
            continue
        if us.max_range_pct and rng > us.max_range_pct:
            continue
        rows.append((qv, sym, info))
    rows.sort(reverse=True)
    rank = {sym: k for k, (_, sym, _) in enumerate(rows)}
    keep = [s for s in current if s in rank and rank[s] < us.keep_rank]
    out = sorted(keep, key=lambda s: rank[s])[: us.top_n]
    for _, sym, _ in rows:
        if len(out) >= us.top_n:
            break
        if sym not in out:
            out.append(sym)
    return out, {sym: info for _, sym, info in rows}


# =================================================================================================
# Live layer 8: the engine
# =================================================================================================

def kline_row_from_ws(k: dict[str, Any]) -> list[Any]:
    return [k["t"], k["o"], k["h"], k["l"], k["c"], k["v"], k["T"], k["q"], k["n"], k["V"], k["Q"], 0]


class SymState:
    def __init__(self, symbol: str, S: Settings):
        self.symbol = symbol
        self.S = S
        self.tick = 0.0
        self.m1 = Bars(MIN1)
        self.m5 = Bars(MIN5)
        self.m15 = Bars(MIN15)
        self.h1 = Bars(HOUR)
        self.oi: dict[int, float] = {}
        self.met: dict[int, list[float]] = {}         # stamp -> [OI, OI value, top acc L/S, top pos L/S, global L/S, nan]
        self.depth: deque[tuple[int, float, float]] = deque(maxlen=int(S.engine.history_5m * 10 + 100))
        self.funding: dict[int, float] = {}
        self.next_funding: tuple[int, float] | None = None
        self.book = OrderBook(symbol)
        self.snapshot_task: asyncio.Task | None = None
        self.ready = False
        self.loading = False
        self.last_1m_t = 0
        self.trade_cov_since: int | None = None
        self.F: Features | None = None
        self.last_analyzed = 0

    def add_1m(self, b: Bars) -> None:
        E = self.S.engine
        self.m1 = self.m1.concat(b).tail(E.history_1m)
        t_close = int(b.t[-1]) + MIN1
        for tf, attr, hist in ((MIN5, "m5", E.history_5m), (MIN15, "m15", E.history_15m), (HOUR, "h1", E.history_1h)):
            if t_close % tf:
                continue
            k0 = int(np.searchsorted(self.m1.t, t_close - tf, side="left"))
            sub = self.m1.slice(k0)
            agg = sub.aggregate(tf)
            if len(agg) == 0:
                continue
            last = agg.slice(len(agg) - 1)
            if int(last.t[0]) != t_close - tf:
                continue
            setattr(self, attr, getattr(self, attr).concat(last).tail(hist))

    def ext(self) -> ExtSeries:
        oi = None
        if self.oi:
            ks = sorted(self.oi)
            oi = (np.array(ks, np.int64), np.array([self.oi[k] for k in ks]))
        dep = None
        if self.depth:
            a = np.array(self.depth)
            dep = (a[:, 0].astype(np.int64), a[:, 1], a[:, 2])
        fu = None
        if self.funding:
            ks = sorted(self.funding)
            fu = (np.array(ks, np.int64), np.array([self.funding[k] for k in ks]))
        return ExtSeries(oi, dep, fu)

    def met_array(self) -> np.ndarray:
        """Flow-engine metrics rows: stamp, OI, OI value, top-trader account L/S, top-trader position L/S, global
        account L/S, (taker L/S: not used, NaN). The same column order as the research panel."""
        if not self.met:
            return np.zeros((0, 7))
        ks = sorted(self.met)
        return np.array([[k] + self.met[k] for k in ks], dtype=np.float64)


FLOW_METRICS = (("openInterestHist", (("sumOpenInterest", 0), ("sumOpenInterestValue", 1))),
                ("topLongShortAccountRatio", (("longShortRatio", 2),)),
                ("topLongShortPositionRatio", (("longShortRatio", 3),)),
                ("globalLongShortAccountRatio", (("longShortRatio", 4),)))
FLOW_HIST_BARS = 1300                       # >= 864 (3-day z-scores) + 288 + margin


def flow_live_row(m5: Bars, met: np.ndarray, dep: tuple[np.ndarray, ...] | None, fu: tuple[np.ndarray, np.ndarray] | None,
                  bm5: Bars | None, t5: int, delay_ms: int, n_bars: int = FLOW_HIST_BARS) -> dict[str, Any] | None:
    """Model inputs of the 5m bar that closed at t5 (None when that bar is missing)."""
    a = t5 - n_bars * MIN5
    g = flow_grid(m5, a, t5)
    if g["t"].size == 0 or not np.isfinite(g["c"][-1]):
        return None
    bg = flow_grid(bm5, a, t5) if bm5 is not None and len(bm5) else None
    F = flow_features(g, met, dep, fu, bg, delay_ms)
    x = flow_design(F, FLOW_MODEL["names"], slice(-1, None))[0]
    return {"x": x, "atr": float(F["atr"][-1]), "c": float(g["c"][-1]), "hh": float(F["hh288"][-1]),
            "ll": float(F["ll288"][-1]), "vwap": float(F["vwap"][-1]),
            "n_met": int(np.isfinite(F["toppos_z"][-1])) if "toppos_z" in F else 0}


def flow_startup_text(FS: FlowSettings, thr: float, basis: str) -> str:
    if not FS.enabled:
        return " · akış motoru: kapalı"
    E, note = flow_evidence_for(FS)
    return (f" · AKIŞ motoru {'Telegram' if FS.publish else 'yalnızca kayıt'}: hedef ≈ {E['signals_per_day']:.0f} sinyal/gün "
            f"(eşik {thr:.3f} ATR, {basis}) · stop {FS.stop_atr:g} ATR, hedef {FS.target_x:g}× stop, {FS.hold_bars * 5} dk"
            + ("" if FLOW_EVIDENCE.get("positive") else
               f" · DENEYSEL: saklı testte ort. {E['avg_r']:+.3f}R/işlem, %{E['win'] * 100:.0f} kazanma"
               f"{' (' + note + ')' if note else ''} (kâr kanıtı yok)"))


def startup_message(n_members: int, n_approved: int, send_unapproved: bool, policy: str = "approved",
                    level: tuple[float, int, float | None] | None = None) -> str:
    msg = f"STP5M {VERSION} başladı · evren {n_members} sembol · onaylı strateji/yön: {n_approved}"
    if policy == "shadow":
        return msg + (" · formasyon dedektörleri: yalnızca gölge kayıt (Telegram'a gitmez; açmak için "
                      "quality.policy=adaptive)")
    if policy == "adaptive":
        thr, step = (level[0], level[1]) if level else (0.05, 0)
        msg += f" · yayın: öğrenen kalite kapısı (tahmini beklenti ≥ {thr:+.2f}R" + (f", fren seviyesi {step}" if step else "") + ")"
        E = ADAPTIVE_EVIDENCE
        if E and not E.get("positive") and E.get("avg_r") is not None:
            msg += (f" · DENEYSEL: ileri testte {E['signals_per_day']:.1f} sinyal/gün, %{(E['win'] or 0) * 100:.0f} "
                    f"kazanma, ort. {E['avg_r']:+.2f}R/işlem (zararda)")
        return msg
    if policy == "all":
        return msg + " · yayın: hepsi (kalite kapısı yok, planlayıcıyı geçen her kurulum gönderilir)"
    if send_unapproved:
        return msg + (" · send_unapproved açık: testi geçmemiş stratejilerin sinyalleri de '⚠️ ONAYSIZ STRATEJİ' "
                      "uyarısıyla Telegram'a gönderilir")
    if not n_approved:
        return msg + " (onaylı yok: sinyaller yalnızca gölge kayıt, Telegram'a işlem sinyali gitmez)"
    return msg


class LiveEngine:
    """WebSocket-first live engine. Detection at 5m closes, state machine on closed 1m bars (and optionally on
    trades), Telegram only for approved, published limit signals; everything is persisted in SQLite."""

    def __init__(self, S: Settings, rest: RestClient | None = None, tg: Telegram | None = None,
                 store: Storage | None = None, connect: Callable[[str], Any] = WebSocket.connect,
                 clock: Callable[[], int] = now_ms):
        self.S = S
        self.clock = clock
        self.rest = rest or RestClient(S.binance)
        self.tg = tg or Telegram(S.telegram)
        self.store = store or Storage(S.engine.db_path)
        self.planner = TradePlanner(S)
        self.machine = SignalMachine(S.engine.micro_confirm_max_1m, self.funding_rate)
        self.scorecard = self.load_scorecard()
        self.gate = self.load_gate()
        self.syms: dict[str, SymState] = {}
        self.members: list[str] = []
        self.universe_info: dict[str, dict[str, float]] = {}
        self.eligible: dict[str, float] = {}
        self.active: dict[str, Signal] = {}          # non-terminal signals, real and shadow
        self.cool: dict[str, int] = {}
        self.btcF: Features | None = None
        self.btc_done: dict[int, asyncio.Event] = {}
        self.bar_q: asyncio.Queue[tuple[str, list[Any], bool]] = asyncio.Queue()
        # 5m closes. (None, t5) releases the coins held for that close when BTC is late (see _hold_for_btc).
        self.analysis_q: asyncio.Queue[tuple[str | None, int]] = asyncio.Queue()
        self.flow_q: asyncio.Queue[tuple[str | None, int]] = asyncio.Queue()   # flow engine: its own worker, first
        self.tasks: set[asyncio.Task] = set()
        self.pub_futs: dict[str, asyncio.Future] = {}
        self.stats: dict[str, int] = defaultdict(int)
        self.flow_open: dict[str, FlowTrade] = {}
        self.flow_thr: dict[int, tuple[float, int, int]] = {}
        self.flow_round: dict[int, list[tuple[str, float, str]]] = {}
        self.fatal: str | None = None
        self.stopping = False
        bs = S.binance
        self.market = StreamConn("market", bs.ws_market_url, self.on_market, self.on_market_state, bs.stale_stream_s,
                                 bs.proactive_reconnect_h * 3600, connect, bs.max_streams_per_conn)
        self.public = StreamConn("public", bs.ws_public_url, self.on_public, self.on_public_state, bs.stale_stream_s,
                                 bs.proactive_reconnect_h * 3600, connect, bs.max_streams_per_conn)

    # ------------------------------------------------------------------ helpers
    def load_gate(self) -> QualityGate:
        """Adaptive quality gate: the research scorecard of every detector (as of ADAPTIVE_ASOF) + every shadow trade
        this engine closed after that; the brake starts from the last sent (published) trades in SQLite."""
        Q = self.S.quality
        gate = QualityGate(Q, adaptive_scorecard_embedded(Q))
        rows: list[dict[str, Any]] = []
        with contextlib.suppress(sqlite3.Error):
            rows = self.store.closed_trades()
        n = 0
        for x in rows:                                   # ordered by exit time
            if x["r"] is None or x["exit_t"] is None:
                continue
            if x["shadow"]:
                if int(x["exit_t"]) > ADAPTIVE_ASOF:
                    gate.learn(x["strategy"], int(x["dir"]), x["regime"] or "RANGE", x["symbol"], float(x["r"]),
                               int(x["exit_t"]))
                    n += 1
            else:
                gate.sent_closed(float(x["r"]))
        thr, step, m = gate.level()
        log.info("quality gate: policy %s · %d forward shadow trades learned · %d recent sent trades · threshold %+.2fR"
                 " · brake level %d", Q.policy, n, len(gate.recent), thr, step)
        return gate

    def load_scorecard(self) -> Scorecard:
        """Research scorecard + every v2 shadow trade this engine has closed since (forward results)."""
        sc = Scorecard(V2_SCORECARD)
        n = 0
        with contextlib.suppress(sqlite3.Error):
            for x in self.store.closed_trades():
                if x["shadow"] and x["strategy"] in V2_NAMES and x["r"] is not None:
                    sc.add(x["strategy"], int(x["dir"]), x["regime"] or "RANGE", x["symbol"], float(x["r"]))
                    n += 1
        if n:
            log.info("scorecard: %d forward (live shadow) v2 trades added to the research history", n)
        return sc

    def spawn(self, coro: Any, name: str = "") -> asyncio.Task:
        t = asyncio.create_task(coro, name=name or None)
        self.tasks.add(t)
        t.add_done_callback(self._task_done)
        return t

    def _task_done(self, t: asyncio.Task) -> None:
        self.tasks.discard(t)
        if not t.cancelled() and t.exception() is not None:
            e = t.exception()
            if isinstance(e, BinanceError) and e.fatal:
                self.fatal = str(e)
            log.error("task %s failed: %r", t.get_name(), e, exc_info=e)

    def funding_rate(self, sym: str, t: int) -> float:
        st = self.syms.get(sym)
        if st is None:
            return 0.0
        if t in st.funding:
            return st.funding[t]
        if st.next_funding and st.next_funding[0] == t:
            return st.next_funding[1]             # premiumIndex rate polled shortly before this settlement
        return 0.0

    def watch_set(self) -> list[str]:
        ctx = self.S.universe.context_symbol
        need = set(self.members) | {s.symbol for s in self.active.values()} | {ctx}
        need |= {x.symbol for x in self.flow_open.values()}
        return sorted(need)

    def update_streams(self) -> None:
        w = [s for s in self.watch_set() if s in self.syms]
        mk = [f"{s.lower()}@kline_1m" for s in w]
        if self.S.engine.use_trades:
            inplay = {s.symbol for s in self.active.values() if s.state in (SState.LIMIT_ENTRY_SIGNAL, *OPEN_STATES)}
            mk += [f"{s.lower()}@aggTrade" for s in sorted(inplay) if s in self.syms]
        self.market.set_streams(mk)
        self.public.set_streams([f"{s.lower()}@{self.S.engine.depth_stream}" for s in w])

    # ------------------------------------------------------------------ websocket callbacks
    def on_market(self, stream: str, data: dict[str, Any]) -> None:
        if data.get("e") == "kline":
            k = data["k"]
            if k.get("x") and k.get("s") in self.syms:
                self.bar_q.put_nowait((k["s"], kline_row_from_ws(k), True))
        elif data.get("e") == "aggTrade":
            sym = data.get("s")
            st = self.syms.get(sym)
            if st is None:
                return
            t = int(data["T"])
            if st.trade_cov_since is None:
                st.trade_cov_since = t - t % MIN1 + MIN1     # coverage starts with the next full minute
            price = float(data["p"])
            for s in [x for x in self.active.values() if x.symbol == sym]:
                evs = self.machine.on_trade(s, t, price)
                if evs:
                    self.handle_events(s, evs, None)

    def on_market_state(self, up: bool, streams: set[str]) -> None:
        for st in self.syms.values():
            st.trade_cov_since = None
        self.stats["market_ws_" + ("up" if up else "down")] += 1

    def on_public(self, stream: str, data: dict[str, Any]) -> None:
        if data.get("e") != "depthUpdate":
            return
        st = self.syms.get(data.get("s", ""))
        if st is None:
            return
        st.book.on_event(data)
        if st.book.need_snapshot and (st.snapshot_task is None or st.snapshot_task.done()):
            st.snapshot_task = self.spawn(self.load_snapshot(st), f"snapshot-{st.symbol}")

    def on_public_state(self, up: bool, streams: set[str]) -> None:
        for st in self.syms.values():
            st.book.reset("stream reconnect" if up else "stream down")
            st.book.buffer.clear()
        self.stats["public_ws_" + ("up" if up else "down")] += 1

    async def load_snapshot(self, st: SymState) -> None:
        for attempt in range(5):
            await asyncio.sleep(0.5 + attempt)
            if not st.book.buffer:
                continue
            snap = await self.rest.depth(st.symbol, self.S.binance.depth_snapshot_limit)
            if st.book.apply_snapshot(snap):
                self.stats["book_syncs"] += 1
                return
        log.warning("order book %s: could not sync after 5 snapshots", st.symbol)

    # ------------------------------------------------------------------ history bootstrap
    async def bootstrap(self, sym: str) -> None:
        st = self.syms.setdefault(sym, SymState(sym, self.S))
        if st.ready or st.loading:
            return
        st.loading = True
        E = self.S.engine
        try:
            now = self.clock()
            last_closed = now - now % MIN1 - MIN1
            st.tick = self.eligible.get(sym, 0.0)
            for tf, attr, hist in ((MIN5, "m5", E.history_5m), (MIN15, "m15", E.history_15m), (HOUR, "h1", E.history_1h)):
                iv = {MIN5: "5m", MIN15: "15m", HOUR: "1h"}[tf]
                start = now - now % tf - hist * tf
                rows = await self.rest.klines_range(sym, iv, start, now - now % tf - tf)
                b = Bars.from_rows(tf, [r for r in rows if int(r[0]) + tf <= now])
                setattr(st, attr, b.tail(hist))
            rows = await self.rest.klines(sym, "1m", min(E.history_1m, 1500))
            st.m1 = Bars.from_rows(MIN1, [r for r in rows if int(r[0]) <= last_closed]).tail(E.history_1m)
            st.last_1m_t = int(st.m1.t[-1]) if len(st.m1) else 0
            with contextlib.suppress(BinanceError):
                for r in await self.rest.open_interest_hist(sym, 500):
                    st.oi[int(r["timestamp"]) + MIN5] = float(r["sumOpenInterest"])
            with contextlib.suppress(BinanceError):
                for r in await self.rest.funding_history(sym, 100):
                    t = int(r["fundingTime"]) // MIN1 * MIN1
                    st.funding[t] = float(r["fundingRate"])
            if self.S.flow.enabled:
                await self.load_flow_metrics(st)
            st.ready = True
            log.info("%s history loaded: 1m %d, 5m %d, 15m %d, 1h %d, OI %d, funding %d, flow metrics %d", sym, len(st.m1),
                     len(st.m5), len(st.m15), len(st.h1), len(st.oi), len(st.funding), len(st.met))
        finally:
            st.loading = False

    # ------------------------------------------------------------------ 1m bars -> state machines
    async def bar_worker(self) -> None:
        while True:
            sym, row, from_ws = await self.bar_q.get()
            try:
                await self.process_1m(sym, row, from_ws)
            except BinanceError as e:
                if e.fatal:
                    self.fatal = str(e)
                log.error("bar %s: %s", sym, e)
            except Exception:  # noqa: BLE001
                log.exception("bar processing failed for %s", sym)

    async def process_1m(self, sym: str, row: list[Any], from_ws: bool = True) -> None:
        st = self.syms.get(sym)
        if st is None or not st.ready:
            return
        t = int(row[0])
        if t <= st.last_1m_t:
            return
        if st.last_1m_t and t > st.last_1m_t + MIN1:
            gap = await self.rest.klines_range(sym, "1m", st.last_1m_t + MIN1, t - MIN1)
            self.stats["gap_bars"] += len(gap)
            for g in gap:
                if st.last_1m_t < int(g[0]) < t:
                    self._apply_1m(st, g, False)
        self._apply_1m(st, row, from_ws)

    def _apply_1m(self, st: SymState, row: list[Any], from_ws: bool) -> None:
        b = Bars.from_rows(MIN1, [row])
        if len(b) == 0:
            return
        t = int(b.t[0])
        st.add_1m(b)
        st.last_1m_t = t
        self.stats["bars"] += 1
        o, h, l, c = float(b.o[0]), float(b.h[0]), float(b.l[0]), float(b.c[0])
        qv, tbq = float(b.qv[0]), float(b.tbq[0])
        dr = (2 * tbq - qv) / qv if qv > 0 else 0.0
        covered = bool(from_ws and self.S.engine.use_trades and st.trade_cov_since is not None and st.trade_cov_since <= t)
        for s in [x for x in self.active.values() if x.symbol == st.symbol]:
            evs = self.machine.on_bar(s, t, o, h, l, c, dr, trades_covered=covered)
            self.handle_events(s, evs, t)
        for tr in [x for x in self.flow_open.values() if x.symbol == st.symbol]:
            self.flow_bar(tr, t, o, h, l, c)
        if (t + MIN1) % MIN5 == 0:
            if self.S.flow.enabled:
                self.flow_q.put_nowait((st.symbol, t + MIN1))
            self.analysis_q.put_nowait((st.symbol, t + MIN1))

    # ------------------------------------------------------------------ 5m analysis -> new signals
    def build_features(self, st: SymState, btc: Features | None) -> Features:
        return Features(st.symbol, st.m5, st.m15, st.h1, st.ext(), btc, st.tick)

    async def _release_after(self, q: asyncio.Queue, t5: int, wait_s: float) -> None:
        await asyncio.sleep(wait_s)
        q.put_nowait((None, t5))

    def _hold_for_btc(self, q: asyncio.Queue, held: dict[int, list[str]], sym: str, t5: int) -> None:
        """Park a coin until BTC's bar of the same close is done. The worker keeps running, so BTC is never stuck
        behind coins that wait for it (before: each such coin blocked the single worker for up to 20 s)."""
        if t5 not in held:
            self.spawn(self._release_after(q, t5, 20.0), f"btc-wait-{t5}")
        held.setdefault(t5, []).append(sym)
        for k in [k for k in held if k < t5 - HOUR]:
            held.pop(k, None)

    async def analysis_worker(self) -> None:
        """Pattern detectors (shadow by default). Coins whose bar arrives before BTC's wait without blocking."""
        ctx = self.S.universe.context_symbol
        held: dict[int, list[str]] = {}
        while True:
            sym, t5 = await self.analysis_q.get()
            if sym is None:                                   # BTC was late: go on with the latest BTC context
                for s in held.pop(t5, []):
                    await self._analyze_one(s, t5)
                continue
            if sym != ctx and sym in self.members and not self.btc_done.get(t5, asyncio.Event()).is_set():
                bst = self.syms.get(ctx)
                if bst is None or bst.last_analyzed < t5:
                    self._hold_for_btc(self.analysis_q, held, sym, t5)
                    continue
            await self._analyze_one(sym, t5)
            if sym == ctx:
                for s in held.pop(t5, []):
                    await self._analyze_one(s, t5)

    async def _analyze_one(self, sym: str, t5: int) -> None:
        ctx = self.S.universe.context_symbol
        try:
            st = self.syms.get(sym)
            if st is None or (sym != ctx and sym not in self.members):
                return                                        # watched only for an open signal: no new setups
            ext = st.ext()                                    # built on the event-loop thread (deques change there)
            F = await asyncio.to_thread(Features, st.symbol, st.m5, st.m15, st.h1, ext,
                                        None if sym == ctx else self.btcF, st.tick)
            if sym == ctx:
                F._btc(F)
                self.btcF = F
                self.btc_done.setdefault(t5, asyncio.Event()).set()
                for k in [k for k in self.btc_done if k < t5 - HOUR]:
                    self.btc_done.pop(k, None)
            st.F = F
            st.last_analyzed = t5
            if sym in self.members:
                self.analyze(st, F, t5)
        except Exception:  # noqa: BLE001
            log.exception("analysis failed for %s", sym)

    async def flow_worker(self) -> None:
        """Flow engine, separate from (and ahead of) the pattern detectors so its signals go out right after the
        5m close. A coin waits only for BTC's 5m BAR of the same close (an input of the model), not for any analysis."""
        ctx = self.S.universe.context_symbol
        held: dict[int, list[str]] = {}
        while True:
            sym, t5 = await self.flow_q.get()
            if sym is None:
                for s in held.pop(t5, []):
                    await self._flow_one(s, t5)
                continue
            bst = self.syms.get(ctx)
            btc_ready = bst is not None and len(bst.m5) > 0 and int(bst.m5.t[-1]) + MIN5 >= t5
            if sym != ctx and not btc_ready:
                self._hold_for_btc(self.flow_q, held, sym, t5)
                continue
            await self._flow_one(sym, t5)
            if sym == ctx:
                for s in held.pop(t5, []):
                    await self._flow_one(s, t5)

    async def _flow_one(self, sym: str, t5: int) -> None:
        try:
            st = self.syms.get(sym)
            if st is not None and self.S.flow.enabled and sym in self.members:
                await self.flow_eval(st, t5)
        except Exception:  # noqa: BLE001
            log.exception("flow analysis failed for %s", sym)

    def data_ok(self, st: SymState, t5: int) -> str:
        if st.last_1m_t + MIN1 < t5:
            return "1m data not current"
        if len(st.m5) == 0 or int(st.m5.t[-1]) + MIN5 != t5:
            return "5m bar missing"
        if st.book.spread_bps() is None:
            return "order book not in sync (no live spread)"
        return ""

    def analyze(self, st: SymState, F: Features, t5: int) -> None:
        i = F.n - 1
        if i < 0 or int(F.t[i]) + MIN5 != t5:
            return
        why = self.data_ok(st, t5)
        if why:
            self.stats["skipped_data"] += 1
            log.debug("%s: no new setups (%s)", st.symbol, why)
            return
        spread = st.book.spread_bps()
        setups = [x for det in DETECTORS.values() for x in det.detect(F, np.array([i]))]
        self.stats["setups"] += len(setups)
        cands: list[tuple[Plan, bool, dict[str, Any]]] = []
        for x in setups:
            plan, why = self.planner.plan(F, x, spread)
            if plan is None:
                self.stats["rejected_plan"] += 1
                continue
            score_plan(F, plan, self.S.plan.max_cost_r)
            ok, _ = approval_for(x.strategy, x.direction, plan.regime, plan.score, x.symbol, self.scorecard)
            q = self.gate.evaluate(x.strategy, x.direction, REGIMES.get(plan.regime, "RANGE"), x.symbol, t5)
            x.meta["gate"] = gate_meta(q)
            cands.append((plan, ok, q))
            pol = self.S.quality.policy
            log.log(logging.DEBUG if pol == "shadow" else logging.INFO,
                    "kalite kapısı: %s %s %s (%s) · tahmini beklenti %+.2fR %s eşik %+.2fR → %s", x.symbol, x.strategy,
                    "LONG" if x.direction > 0 else "SHORT", REGIMES.get(plan.regime, "RANGE"), q["ev"],
                    "≥" if q["ok"] else "<", q["thr"],
                    "yalnızca gölge kayıt (quality.policy=shadow)" if pol == "shadow" else
                    f"GEÇTİ (kalite {q['grade']}): fiyat giriş bölgesine yaklaşınca Telegram'a gider"
                    if (q["ok"] or ok or pol == "all") else "gönderilmez, gölge kayıt olarak izlenir")
        # shadow book: every strategy/direction alone, exactly like the research replay (the gate learns from it)
        for plan, ok, _ in cands:
            key = (st.symbol, plan.setup.strategy, plan.d)
            if any(s.shadow and (s.symbol, s.plan.setup.strategy, s.d) == key for s in self.active.values()):
                continue
            self.start_signal(plan, ok, shadow=True, t5=t5, price=float(F.c[i]))
        # real book: what the publishing policy lets through, under the portfolio rules
        real = select_real(cands, self.S.quality.policy, self.S.telegram.send_unapproved)
        self.stats["gate_pass"] += sum(1 for _, _, q in cands if q["ok"])
        if real and not any(not s.shadow and s.symbol == st.symbol for s in self.active.values()) \
                and self.cool.get(st.symbol, 0) <= t5:
            plan, ok, _ = real[0]
            self.start_signal(plan, ok, shadow=False, t5=t5, price=float(F.c[i]))

    def start_signal(self, plan: Plan, approved: bool, shadow: bool, t5: int, price: float) -> Signal:
        sid = make_signal_id(plan) + ("-SH" if shadow else "")
        s = Signal(id=sid, plan=plan, approved=approved, shadow=shadow)
        self.active[sid] = s
        evs = self.machine.start(s, t5, price)
        self.handle_events(s, evs, None)
        st = self.syms[plan.setup.symbol]
        if st.last_1m_t >= t5 and not s.is_terminal:      # bars processed while the analysis ran
            k0 = int(np.searchsorted(st.m1.t, t5, side="left"))
            for k in range(k0, len(st.m1)):
                qv, tbq = float(st.m1.qv[k]), float(st.m1.tbq[k])
                evs = self.machine.on_bar(s, int(st.m1.t[k]), float(st.m1.o[k]), float(st.m1.h[k]), float(st.m1.l[k]),
                                          float(st.m1.c[k]), (2 * tbq - qv) / qv if qv > 0 else 0.0)
                self.handle_events(s, evs, int(st.m1.t[k]))
        if not shadow:
            self.update_streams()
        return s

    # ------------------------------------------------------------------ events -> SQLite + Telegram
    def live_published(self, exclude: str = "") -> list[Signal]:
        return [s for s in self.active.values() if not s.shadow and s.id != exclude
                and s.state in (SState.LIMIT_ENTRY_SIGNAL, *OPEN_STATES)]

    def handle_events(self, s: Signal, evs: list[Event], last_bar_t: int | None) -> None:
        if not evs:
            return
        out: list[Event] = []
        for ev in evs:
            out.append(ev)
            if ev.kind == "state" and ev.state == SState.LIMIT_ENTRY_SIGNAL.value and not s.shadow:
                live = self.live_published(exclude=s.id)
                nd = sum(1 for x in live if x.d == s.d)
                if len(live) >= self.S.engine.max_active or nd >= self.S.engine.max_per_direction:
                    out += self.machine.cancel(s, ev.t, "portfolio limit (max active / per direction)")
                    self.stats["portfolio_drops"] += 1
                    break
        self.store.save_signal(s, last_bar_t, out)
        if not s.shadow:
            for ev in out:
                self.notify(s, ev)
        if s.state is SState.CLOSED and s.close_reason.startswith("stop loss") and not s.shadow:
            self.cool[s.symbol] = int(s.exit_t or 0) + self.S.engine.cooldown_after_stop_min * MIN1
        if s.is_terminal:
            if s.shadow and s.state is SState.CLOSED and s.fill_t and s.plan.setup.strategy in V2_NAMES:
                self.scorecard.add(s.plan.setup.strategy, s.d, REGIMES.get(s.plan.regime, "RANGE"), s.symbol, s.r)
            if s.state is SState.CLOSED and s.fill_t:
                if s.shadow:                             # every tracked setup teaches the quality gate
                    self.gate.learn(s.plan.setup.strategy, s.d, REGIMES.get(s.plan.regime, "RANGE"), s.symbol, s.r,
                                    int(s.exit_t or self.clock()))
                elif s.publish_t is not None:            # results of what was actually sent drive the brake
                    self.gate.sent_closed(s.r)
            self.active.pop(s.id, None)
            self.stats["closed_" + s.state.value.lower()] += 1
            if not s.shadow:
                self.update_streams()

    def daily_report_tick(self) -> None:
        """Once per UTC day (after `daily_report_hour_utc`:05): the sent signals' results and the gate's state."""
        Q = self.S.quality
        if not Q.daily_report:
            return
        now = self.clock()
        day0 = now // DAY * DAY
        if now < day0 + Q.daily_report_hour_utc * HOUR + 5 * MIN1:
            return
        key = f"daily:{utc(day0, '%Y-%m-%d')}"
        if not self.store.claim(key, "daily"):
            return
        text = daily_report_text(self.store.signals_since(day0 - 31 * DAY), day0, self.gate,
                                 self.store.flow_since(day0 - 31 * DAY) if self.S.flow.enabled else None, self.S.flow)
        fut = self.tg.send(text)
        self.spawn(self._after_daily(key, fut), "tg-daily")

    async def _after_daily(self, key: str, fut: asyncio.Future) -> None:
        mid = await fut
        self.store.mark_sent(key, mid, mid is not None)

    def notify(self, s: Signal, ev: Event) -> None:
        if ev.kind == "state" and ev.state == SState.LIMIT_ENTRY_SIGNAL.value and s.state is not SState.CANCELLED:
            key = f"{s.id}:publish"
            if not self.store.claim(key, s.id):
                return
            st = self.syms.get(s.symbol)
            live = {}
            if st is not None:
                live["walls"] = st.book.walls(now_ms=self.clock())
                live["spoof"] = sum(1 for x in st.book.spoof_events if self.clock() - x["t"] <= 5 * MIN1)
            text = format_signal(s, live)
            self.stats["published"] += 1
            if not self.tg.configured:
                log.info("SIGNAL (Telegram is not configured, shown here only):\n%s", html.unescape(re_strip_tags(text)))
            fut = self.tg.send(text)
            self.pub_futs[s.id] = fut
            self.spawn(self._after_send(s, key, fut, is_pub=True), f"tg-{s.id}")
            return
        if s.publish_t is None or not self.S.telegram.send_updates:
            return
        if self.store.sent_status(f"{s.id}:publish") is None:
            return                                   # never published (e.g. dropped by the portfolio limit)
        text = format_update(s, ev)
        if not text:
            return
        key = f"{s.id}:{ev.kind}:{ev.state}:{ev.reason}:{ev.t}"
        if not self.store.claim(key, s.id):
            return
        self.spawn(self._send_reply(s, key, text), f"tg-{s.id}")

    async def _after_send(self, s: Signal, key: str, fut: asyncio.Future, is_pub: bool) -> None:
        mid = await fut
        self.store.mark_sent(key, mid, mid is not None)
        if is_pub and mid is not None:
            s.telegram_msg_id = mid
            self.store.save_signal(s)

    async def _send_reply(self, s: Signal, key: str, text: str) -> None:
        mid = s.telegram_msg_id
        if mid is None and s.id in self.pub_futs:
            mid = await self.pub_futs[s.id]
        fut = self.tg.send(text, reply_to=mid)
        res = await fut
        self.store.mark_sent(key, res, res is not None)


    # ------------------------------------------------------------------ flow engine
    async def load_flow_metrics(self, st: SymState) -> None:
        """5m OI / long-short statistics history (>= 3 days: the flow z-scores use 864 bars)."""
        for path, cols in FLOW_METRICS:
            end = None
            for _ in range(max(1, self.S.flow.metrics_pages)):
                try:
                    rows = await self.rest.futures_data(path, st.symbol, 500, end)
                except BinanceError as e:
                    log.warning("%s %s: %s (flow features that need it stay missing)", st.symbol, path, e)
                    break
                if not rows:
                    break
                self._met_merge(st, cols, rows)
                end = min(int(r["timestamp"]) for r in rows) - 1

    @staticmethod
    def _met_merge(st: SymState, cols: tuple[tuple[str, int], ...], rows: list[dict[str, Any]]) -> None:
        for r in rows:
            try:
                ts = int(r["timestamp"])
            except (KeyError, TypeError, ValueError):
                continue
            row = st.met.setdefault(ts, [math.nan] * 6)
            for key, col in cols:
                with contextlib.suppress(KeyError, TypeError, ValueError):
                    row[col] = float(r[key])

    async def poll_flow_metrics(self) -> None:
        cut = self.clock() - 4 * DAY
        for sym in self.watch_set():
            st = self.syms.get(sym)
            if st is None or not st.ready:
                continue
            for path, cols in FLOW_METRICS:
                with contextlib.suppress(BinanceError):
                    self._met_merge(st, cols, await self.rest.futures_data(path, sym, 3))
            for k in [k for k in st.met if k < cut]:
                st.met.pop(k, None)

    def flow_funding(self, sym: str, a: int, b: int) -> list[tuple[int, float]]:
        """Funding settlements in (a, b] (real settled rates; the next one from premiumIndex)."""
        st = self.syms.get(sym)
        if st is None:
            return []
        ks = {k for k in st.funding if a < k <= b}
        if st.next_funding and a < st.next_funding[0] <= b:
            ks.add(st.next_funding[0])
        return [(k, self.funding_rate(sym, k)) for k in sorted(ks)]

    def flow_threshold(self, day0: int) -> tuple[float, int, int]:
        """Threshold of a UTC day from the previous `window_days` days of this engine's own predictions (research
        rule); the research start value until there are 2 days / 1000 rows."""
        if day0 not in self.flow_thr:
            FS = self.S.flow
            preds = self.store.flow_preds(day0 - FS.window_days * DAY, day0)
            self.flow_thr[day0] = flow_threshold_from(preds, FS.per_day_raw, flow_thr0(FS.per_day_raw))
            self.store.flow_pred_prune(day0 - (FS.window_days + 1) * DAY)
            for k in [k for k in self.flow_thr if k < day0 - DAY]:
                self.flow_thr.pop(k, None)
            thr, n, nd = self.flow_thr[day0]
            log.info("akış eşiği %s: %.4f ATR (%s)", utc(day0, "%Y-%m-%d"), thr,
                     f"son {nd} günün {n} tahmini" if nd >= 2 and n >= 1000 else "başlangıç: araştırma eşiği")
        return self.flow_thr[day0]

    async def flow_eval(self, st: SymState, t5: int) -> None:
        FS = self.S.flow
        ctx = self.S.universe.context_symbol
        if len(st.m5) < 300:
            return
        sym = st.symbol
        met = st.met_array()
        dep = None
        if st.depth:
            arr = np.array(st.depth)
            dep = (arr[:, 0].astype(np.int64), arr[:, 1], arr[:, 2])
        fu = None
        if st.funding:
            ks = sorted(st.funding)
            fu = (np.array(ks, np.int64), np.array([st.funding[k] for k in ks]))
        bst = self.syms.get(ctx)
        bm5 = bst.m5 if (sym != ctx and bst is not None) else None
        row = await asyncio.to_thread(flow_live_row, st.m5, met, dep, fu, bm5, t5, FS.metrics_delay_min * MIN1)
        self.stats["flow_eval"] += 1
        if row is None:
            self._flow_log(t5, sym, math.nan, "5m bar yok")
            return
        pred = float(flow_predict(row["x"])[0])
        tb = t5 - MIN5                                       # research rows are stamped with the bar open time
        thr, _, _ = self.flow_threshold(tb // DAY * DAY)
        atr = row["atr"]
        if not (math.isfinite(atr) and atr >= FS.atr_min_bps / 1e4):
            self._flow_log(t5, sym, pred, "ATR düşük")
            return
        self.stats["flow_elig"] += 1
        self.store.flow_pred_add(tb, sym, abs(pred))
        if abs(pred) < thr:
            self._flow_log(t5, sym, pred, "eşik altı")
            return
        self.stats["flow_pass"] += 1
        if any(x.symbol == sym for x in self.flow_open.values()):
            self.stats["flow_blocked"] += 1
            self._flow_log(t5, sym, pred, "bu coinde açık akış sinyali var")
            return
        why = self.data_ok(st, t5)
        if why:
            self.stats["flow_skipped_data"] += 1
            self._flow_log(t5, sym, pred, f"veri: {why}")
            return
        d = 1 if pred > 0 else -1
        tr = FlowTrade(id=flow_trade_id(sym, t5, d), symbol=sym, d=d, t=t5, atr=atr, ref=row["c"], pred=pred, thr=thr,
                       tick=st.tick, seq=self.store.flow_count_since(t5 // DAY * DAY) + 1,
                       drivers=flow_explain(row["x"], pred),
                       levels={"hh": row["hh"], "ll": row["ll"], "vwap": row["vwap"]}, spread_bps=st.book.spread_bps())
        if self.store.flow_exists(tr.id):
            return                                            # already made before a restart
        self.flow_open[tr.id] = tr
        self.store.save_flow(tr)
        self.stats["flow_signals"] += 1
        self._flow_log(t5, sym, pred, f"GÖNDERİLDİ #{tr.seq}" if FS.publish else f"kaydedildi #{tr.seq}")
        log.info("AKIŞ SİNYALİ #%d: %s %s · beklenen %+.2f ATR (eşik %.2f) · giriş ≈ %s · stop %g ATR · hedef %g× stop",
                 tr.seq, sym, tr.side, pred, thr, pfmt(tr.ref, tr.tick), FS.stop_atr, FS.target_x)
        self.flow_publish(tr)
        self.update_streams()
        if st.last_1m_t >= t5:                                # 1m bars processed while the analysis ran
            k0 = int(np.searchsorted(st.m1.t, t5, side="left"))
            for k in range(k0, len(st.m1)):
                if tr.state != "OPEN":
                    break
                self.flow_bar(tr, int(st.m1.t[k]), float(st.m1.o[k]), float(st.m1.h[k]), float(st.m1.l[k]),
                              float(st.m1.c[k]))

    def flow_bar(self, tr: FlowTrade, t: int, o: float, h: float, l: float, c: float) -> None:
        if tr.state != "OPEN" or (tr.last_bar_t is not None and t <= tr.last_bar_t):
            return
        if flow_on_bar(tr, t, o, h, l, c, self.S.costs, self.S.flow, self.flow_funding):
            self.flow_closed(tr)
        else:
            self.store.save_flow(tr)

    def _flow_log(self, t5: int, sym: str, pred: float, decision: str) -> None:
        self.flow_round.setdefault(t5, []).append((sym, pred, decision))
        for k in [k for k in self.flow_round if k < t5 - 2 * MIN5]:
            self._flow_log_flush(k)
        if len(self.flow_round[t5]) >= len(self.members):
            self._flow_log_flush(t5)

    def _flow_log_flush(self, t5: int) -> None:
        rows = self.flow_round.pop(t5, [])
        if not rows or not self.S.flow.log_round:
            return
        thr = self.flow_thr.get((t5 - MIN5) // DAY * DAY, (math.nan, 0, 0))[0]
        sent = [f"{s} {'LONG' if p > 0 else 'SHORT'} {p:+.2f} → {dec}" for s, p, dec in rows
                if dec.startswith(("GÖNDER", "kaydedildi", "bu coinde", "veri:"))]
        top = sorted((r for r in rows if math.isfinite(r[1]) and not r[2].startswith(("GÖNDER", "kaydedildi"))),
                     key=lambda r: -abs(r[1]))[:3]
        log.info("akış %s UTC · eşik %.3f ATR · %d coin · %s · en güçlü diğerleri: %s", utc(t5, "%H:%M"), thr, len(rows),
                 "; ".join(sent) if sent else "geçen yok",
                 ", ".join(f"{s} {p:+.3f} ({dec})" for s, p, dec in top) or "-")

    def flow_publish(self, tr: FlowTrade) -> None:
        if not self.S.flow.publish:
            return
        key = f"{tr.id}:publish"
        if not self.store.claim(key, tr.id):
            return
        text = format_flow_signal(tr, self.S.flow)
        self.stats["published"] += 1
        if not self.tg.configured:
            log.info("FLOW SIGNAL (Telegram is not configured, shown here only):\n%s", html.unescape(re_strip_tags(text)))
        fut = self.tg.send(text)
        self.pub_futs[tr.id] = fut
        self.spawn(self._after_flow_send(tr, key, fut), f"tg-{tr.id}")

    async def _after_flow_send(self, tr: FlowTrade, key: str, fut: asyncio.Future) -> None:
        mid = await fut
        self.store.mark_sent(key, mid, mid is not None)
        if mid is not None:
            tr.msg_id = mid
            self.store.save_flow(tr)

    def flow_closed(self, tr: FlowTrade) -> None:
        self.flow_open.pop(tr.id, None)
        self.store.save_flow(tr)
        self.stats["flow_" + tr.state.lower()] += 1
        if tr.state == "CLOSED":
            log.info("akış sinyali kapandı: %s %s (%s) net %+.2fR", tr.symbol, tr.side, tr.reason, tr.r)
        if self.S.flow.publish and self.S.telegram.send_updates and self.store.sent_status(f"{tr.id}:publish") is not None:
            key = f"{tr.id}:close"
            if self.store.claim(key, tr.id):
                self.spawn(self._send_flow_reply(tr, key, format_flow_close(tr)), f"tg-{tr.id}-close")
        self.update_streams()

    async def _send_flow_reply(self, tr: FlowTrade, key: str, text: str) -> None:
        mid = tr.msg_id
        if mid is None and tr.id in self.pub_futs:
            mid = await self.pub_futs[tr.id]
        res = await self.tg.send(text, reply_to=mid)
        self.store.mark_sent(key, res, res is not None)
        self.pub_futs.pop(tr.id, None)

    async def restore_flow(self) -> None:
        """Open flow signals survive a restart: the 1m bars that were missed are replayed from Binance."""
        trs = self.store.load_open_flow()
        if not trs:
            return
        for tr in trs:
            self.flow_open[tr.id] = tr
        log.info("restored %d open flow signal(s) from SQLite", len(trs))
        for sym in sorted({tr.symbol for tr in trs}):
            await self.bootstrap(sym)
            st = self.syms[sym]
            mine = [tr for tr in trs if tr.symbol == sym]
            start = min((tr.last_bar_t + MIN1) if tr.last_bar_t is not None else tr.t for tr in mine)
            if st.last_1m_t < start:
                continue
            for r in await self.rest.klines_range(sym, "1m", start, st.last_1m_t):
                t = int(r[0])
                o, h, l, c = (float(r[k]) for k in (1, 2, 3, 4))
                for tr in mine:
                    if tr.id in self.flow_open:
                        self.flow_bar(tr, t, o, h, l, c)

    # ------------------------------------------------------------------ periodic jobs
    async def refresh_universe(self) -> None:
        now = self.clock()
        info = await self.rest.exchange_info()
        excluded = set(self.S.research.tradfi)
        self.eligible = eligible_symbols(info, self.S.universe, excluded, now)
        tickers = await self.rest.tickers_24h()
        books = await self.rest.book_tickers()
        members, self.universe_info = select_universe(self.eligible, tickers, books, self.S.universe, self.members)
        added = [s for s in members if s not in self.members]
        removed = [s for s in self.members if s not in members]
        for sym in [self.S.universe.context_symbol] + members:
            if sym not in self.syms or not self.syms[sym].ready:
                await self.bootstrap(sym)
        self.members = members
        if added or removed:
            log.info("universe: %d symbols (+%s -%s)", len(members), ",".join(added) or "none", ",".join(removed) or "none")
        self.update_streams()

    async def poll_oi(self) -> None:
        for sym in self.watch_set():
            st = self.syms.get(sym)
            if st is None or not st.ready:
                continue
            with contextlib.suppress(BinanceError):
                for r in await self.rest.open_interest_hist(sym, 3):
                    st.oi[int(r["timestamp"]) + MIN5] = float(r["sumOpenInterest"])
            cut = self.clock() - 3 * DAY
            for k in [k for k in st.oi if k < cut]:
                st.oi.pop(k, None)

    async def poll_funding(self) -> None:
        now = self.clock()
        rows = await self.rest.premium_index()
        for r in rows:
            st = self.syms.get(r.get("symbol", ""))
            if st is None:
                continue
            nxt, rate = int(r.get("nextFundingTime") or 0), float(r.get("lastFundingRate") or 0)
            prev = st.next_funding
            if prev and now >= prev[0] + MIN1 and prev[0] not in st.funding:
                with contextlib.suppress(BinanceError):
                    for h in await self.rest.funding_history(st.symbol, 5):
                        st.funding[int(h["fundingTime"]) // MIN1 * MIN1] = float(h["fundingRate"])
            if nxt:
                st.next_funding = (nxt // MIN1 * MIN1, rate)

    def sample_depth(self) -> None:
        now = self.clock()
        for sym in self.watch_set():
            st = self.syms.get(sym)
            if st is None:
                continue
            a, b = st.book.imbalance(0.002), st.book.imbalance(0.01)
            if a is not None and b is not None:
                st.depth.append((now, a, b))
            st.book.walls(now_ms=now)

    async def watchdog(self) -> None:
        """REST fallback when a symbol's 1m bar did not arrive over the WebSocket."""
        now = self.clock()
        expected = now - now % MIN1 - MIN1
        if now - (expected + MIN1) < 8000:
            return
        for sym in self.watch_set():
            st = self.syms.get(sym)
            if st is None or not st.ready or st.last_1m_t >= expected:
                continue
            rows = await self.rest.klines_range(sym, "1m", st.last_1m_t + MIN1, expected)
            self.stats["rest_fallback_bars"] += len(rows)
            for r in rows:
                if int(r[0]) <= expected:
                    self.bar_q.put_nowait((sym, r, False))

    async def every(self, period_s: float, fn: Callable[[], Any], name: str, offset_s: float = 0.0) -> None:
        if offset_s:
            await asyncio.sleep(offset_s)
        while True:
            t0 = time.time()
            try:
                res = fn()
                if asyncio.iscoroutine(res):
                    await res
            except BinanceError as e:
                if e.fatal:
                    self.fatal = str(e)
                    return
                log.warning("%s: %s", name, e)
            except Exception:  # noqa: BLE001
                log.exception("%s failed", name)
            await asyncio.sleep(max(1.0, period_s - (time.time() - t0)))

    def health(self) -> None:
        synced = sum(1 for s in self.members if s in self.syms and self.syms[s].book.synced)
        real = [s for s in self.active.values() if not s.shadow]
        log.info("health: universe %d (books in sync %d) · active signals %d (+%d shadow) · open flow signals %d · bars %d · "
                 "ws msgs %d/%d · REST weight %d/min · telegram sent %d failed %d · %s",
                 len(self.members), synced, len(real), len(self.active) - len(real), len(self.flow_open), self.stats["bars"],
                 self.market.messages, self.public.messages, self.rest.used, self.tg.sent, self.tg.failed,
                 dict((k, v) for k, v in self.stats.items() if k not in ("bars",)))

    # ------------------------------------------------------------------ restart recovery
    async def restore(self) -> None:
        rows = self.store.load_open()
        for s, last in rows:
            self.active[s.id] = s
        if not rows:
            return
        log.info("restored %d open signal(s) from SQLite", len(rows))
        for sym in sorted({s.symbol for s, _ in rows}):
            await self.bootstrap(sym)
            st = self.syms[sym]
            sigs = [(s, last) for s, last in rows if s.symbol == sym]
            start = min((last or s.created_t - MIN1) for s, last in sigs) + MIN1
            if st.last_1m_t < start:
                continue
            bars = await self.rest.klines_range(sym, "1m", start, st.last_1m_t)
            for r in bars:
                t = int(r[0])
                o, h, l, c, qv, tbq = (float(r[k]) for k in (1, 2, 3, 4, 7, 10))
                dr = (2 * tbq - qv) / qv if qv > 0 else 0.0
                for s, last in sigs:
                    if s.id in self.active and t > (last or s.created_t - MIN1):
                        self.handle_events(s, self.machine.on_bar(s, t, o, h, l, c, dr), t)

    # ------------------------------------------------------------------ main loop
    async def run(self, max_seconds: float | None = None) -> int:
        E = self.S.engine
        tg_task = asyncio.create_task(self.tg.run(), name="telegram")
        try:
            try:
                await self.refresh_universe()
            except BinanceError as e:
                if e.fatal:
                    log.error("Binance: %s. The engine needs Binance public market data and cannot run here.", e)
                    return 3
                raise
            await self.restore()
            if self.S.flow.enabled:
                await self.restore_flow()
            self.update_streams()
            msg = startup_message(len(self.members), len(APPROVED) + len(V2_APPROVED), self.S.telegram.send_unapproved,
                                  self.S.quality.policy, self.gate.level())
            now = self.clock()
            fthr, fn, fnd = self.flow_threshold(now // DAY * DAY)
            msg += flow_startup_text(self.S.flow, fthr, f"son {fnd} günün tahminleri" if fnd >= 2 and fn >= 1000
                                     else "araştırma başlangıç eşiği")
            msg += "\n" + settings_line(self.S)
            log.info(msg)
            self.tg.admin(msg)
            jobs = [
                self.spawn(self.market.run(), "ws-market"), self.spawn(self.public.run(), "ws-public"),
                self.spawn(self.bar_worker(), "bars"), self.spawn(self.flow_worker(), "flow"),
                self.spawn(self.analysis_worker(), "analysis"),
                self.spawn(self.every(self.S.universe.refresh_min * 60, self.refresh_universe, "universe",
                                      self.S.universe.refresh_min * 60), "universe"),
                self.spawn(self.every(E.oi_poll_s, self.poll_oi, "oi", 20), "oi"),
                self.spawn(self.every(300, self.poll_funding, "funding", 5), "funding"),
                self.spawn(self.every(E.depth_sample_s, self.sample_depth, "depth"), "depth"),
                self.spawn(self.every(10, self.watchdog, "watchdog", 10), "watchdog"),
                self.spawn(self.every(E.health_log_s, self.health, "health", E.health_log_s), "health"),
                self.spawn(self.every(60, self.daily_report_tick, "daily-report", 30), "daily-report"),
            ]
            if self.S.flow.enabled:
                jobs.append(self.spawn(self.every(self.S.flow.poll_s, self.poll_flow_metrics, "flow-metrics", 45),
                                       "flow-metrics"))
            t0 = time.time()
            while self.fatal is None and not self.stopping:
                await asyncio.sleep(0.2)
                if max_seconds is not None and time.time() - t0 >= max_seconds:
                    break
            if self.fatal:
                log.error("stopping: %s", self.fatal)
                return 3
            return 0
        finally:
            await self.market.stop()
            await self.public.stop()
            for t in list(self.tasks):
                t.cancel()
            with contextlib.suppress(Exception):
                await asyncio.gather(*self.tasks, return_exceptions=True)
            # let queued Telegram messages go out (bounded)
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._drain_tg(), 10)
            tg_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await tg_task

    def request_stop(self) -> None:
        self.stopping = True

    async def _drain_tg(self) -> None:
        while not self.tg.queue.empty():
            await asyncio.sleep(0.2)


# =================================================================================================
# Commands: backtest, live, report, setup
# =================================================================================================

def _say(msg: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} {msg}", flush=True)


def secrets_path(args: argparse.Namespace) -> Path:
    return Path(getattr(args, "secrets", None) or SECRETS_FILE)


def settings_from_args(args: argparse.Namespace, dotenv: Path | str | None = ENV_FILE) -> Settings:
    return load_settings(getattr(args, "config", None), dotenv, secrets_path(args))


def cmd_backtest(args: argparse.Namespace) -> int:
    """Every strategy/direction alone (no selection) + the approved set and the unfiltered set under the live
    portfolio rules, for any period. Uses the same archive data, simulator and records as `research`."""
    S = settings_from_args(args)
    rs = S.research
    start, end = parse_day(args.start), parse_day(args.end) + DAY
    if end <= start:
        print("--end must not be before --start")
        return 2
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    store = ArchiveStore(args.cache or rs.cache_dir, rs.archive_url)
    u = research_universe(store, S, start, end, out_dir, _say)
    jobs = make_jobs(u, S, str(store.root), rs.use_book_depth and not args.no_depth)
    _say(f"{len(jobs)} jobs over {len({j.symbol for j in jobs})} symbols")
    if not args.no_download:
        prefetch(store, jobs, S, _say)
    store.klines(S.universe.context_symbol, "1m", start - rs.warmup_days * DAY, end + DAY)
    workers = args.workers or rs.workers or max(1, os.cpu_count() or 1)
    results = run_phase1(jobs, workers, out_dir / f"records-{args.start}-{args.end}.jsonl.gz", _say)
    recs = [r for res in results for r in res["records"]]
    wanted = set(args.strategy.split(",")) if args.strategy else set(DETECTORS)
    unknown = wanted - set(DETECTORS)
    if unknown:
        print(f"unknown strategy: {', '.join(sorted(unknown))}; choose from {', '.join(DETECTORS)}")
        return 2
    days = (end - start) / DAY
    lines = [f"# STP5M backtest {args.start} → {args.end}\n",
             "Her strateji/yön tek başına; skor/rejim filtresi yok. Ücretler, kayma, funding dahil; R = tam stopun net kaybı.\n",
             "| Strateji:yön | Sinyal | Sinyal/gün | Dolum | Kazanma | Ort. R | %95 GA (gün kümeli) | PF | Maks. DD (R) | Onaylı filtreyle dolum / ort. R |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    print(f"\n{'strategy:dir':36s} {'sig/day':>8s} {'fills':>6s} {'win':>5s} {'avgR':>7s}  CI95")
    for name in DETECTORS:
        if name not in wanted:
            continue
        for d in (1, -1):
            key = f"{name}:{'LONG' if d > 0 else 'SHORT'}"
            rk = [x for x in recs if x["strategy"] == name and x["dir"] == d]
            m = metrics(replay(rk, 0.0, None, start, end), days)
            ap = APPROVED.get(key)
            apt = "–"
            if ap:
                ma = metrics(replay(rk, float(ap["min_score"]), set(ap["regimes"]), start, end), days)
                apt = f"{ma['filled']} / {fnum(ma['avg_r'], 3)}"
            pf = "–" if m["pf"] is None else ("∞" if m["pf"] == float("inf") else f"{m['pf']:.2f}")
            lines.append(f"| {key} | {m['signals']} | {m['signals_per_day']:.2f} | {m['filled']} | {_pct(m['win_rate'])} | "
                         f"{fnum(m['avg_r'], 3)} | {_ci(m['ci95'])} | {pf} | {m['max_dd_r']:.1f} | {apt} |")
            print(f"{key:36s} {m['signals_per_day']:8.2f} {m['filled']:6d} {_pct(m['win_rate']):>5s} "
                  f"{fnum(m['avg_r'], 3):>7s}  {_ci(m['ci95'])}")

    def ok(x: dict[str, Any]) -> bool:
        if x["strategy"] not in wanted:
            return False
        if x["strategy"] in V2_NAMES:
            reg = next((k for k, v in REGIMES.items() if v == x["regime"]), 0)
            return approval_for(x["strategy"], x["dir"], reg, x["score"], x["symbol"])[0]
        a = APPROVED.get(f"{x['strategy']}:{'LONG' if x['dir'] > 0 else 'SHORT'}")
        return bool(a) and x["regime"] in a["regimes"] and x["score"] >= float(a["min_score"])
    lines += ["\n## Portföy kurallarıyla birleşik\n",
              "| Küme | Sinyal/gün | Dolum oranı | Dolum | Kazanma | Ort. R | %95 GA | Toplam R | Maks. DD (R) |",
              "|---|---|---|---|---|---|---|---|---|"]
    for nm, fn in (("Onaylı stratejiler (APPROVED)", ok), ("Filtresiz", lambda x: x["strategy"] in wanted)):
        m = metrics(portfolio_replay(recs, S.engine, start, end, fn), days)
        lines.append(f"| {nm} | {m['signals_per_day']:.1f} | {_pct(m['fill_rate'])} | {m['filled']} | {_pct(m['win_rate'])} | "
                     f"{fnum(m['avg_r'], 3)} | {_ci(m['ci95'])} | {m['net_r']:+.1f} | {m['max_dd_r']:.1f} |")
        print(f"portfolio {nm}: {m['signals_per_day']:.1f} signals/day, {m['filled']} fills, avg {fnum(m['avg_r'], 3)}R "
              f"CI {_ci(m['ci95'])}")
    if not APPROVED and not V2_APPROVED:
        lines.append("\nNot: APPROVED ve V2_APPROVED boş — ön-kayıtlı araştırmayı geçen strateji yok; canlı motor işlem "
                     "sinyali göndermez.")
    path = out_dir / f"backtest-{args.start}-{args.end}.md"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    _say(f"report: {path}")
    return 0


def cmd_live(args: argparse.Namespace) -> int:
    S = settings_from_args(args)
    setup_logging(S.engine.log_level, S.engine.log_file)
    log.info("STP5M %s live · Telegram token %s (%s) · chat %s (%s) · approved strategy/direction pairs: %d · "
             "send_unapproved=%s", VERSION, mask(S.telegram.bot_token), credential_source("telegram", "bot_token") or "-",
             mask(S.telegram.chat_id), credential_source("telegram", "chat_id") or "-", len(APPROVED) + len(V2_APPROVED),
             S.telegram.send_unapproved)
    ignored = ignored_secret_keys(secrets_path(args))
    if ignored:
        log.info("%s: %s not loaded (this program has no order / account code)", secrets_path(args).name,
                 ", ".join(ignored))
    if not (S.telegram.bot_token and S.telegram.chat_id):
        log.warning("Telegram is not configured (run `python stp5m.py setup`): signals are only written to the log")
    if S.quality.policy not in POLICIES:
        log.error("quality.policy must be one of %s (got %r)", ", ".join(POLICIES), S.quality.policy)
        return 2
    log.info("publishing policy (pattern detectors): %s", S.quality.policy)
    FS = S.flow
    if FS.enabled:
        E, note = flow_evidence_for(FS)
        log.info("flow engine: %s · rate %.0f raw candidates/day (holdout: %.1f signals/day) · ATR >= %.0f bps · stop %g "
                 "ATR · target %gx stop · exit after %d min", "Telegram" if FS.publish else "SQLite only",
                 FS.per_day_raw, E["signals_per_day"], FS.atr_min_bps, FS.stop_atr, FS.target_x, FS.hold_bars * 5)
        if not FLOW_EVIDENCE.get("positive"):
            basis = ("pre-registered exit" if not note else "exit study, holdout already seen" if "test edilmedi" not in note
                     else "this exit is UNTESTED; the default exit's result")
            log.warning("flow engine is EXPERIMENTAL: holdout (%s; %s) measured %+.3fR per trade (95%% CI %s, win %.0f%%) "
                        "- not positive evidence", FLOW_EVIDENCE["period"], basis, E["avg_r"], E["ci"], E["win"] * 100)
    if S.quality.policy == "shadow":
        log.info("pattern detectors: shadow only (tracked in SQLite, nothing sent); quality.policy=adaptive sends them")
    if S.quality.policy == "adaptive":
        if S.telegram.send_unapproved:
            log.info("telegram.send_unapproved is not used by the adaptive policy (the quality gate decides)")
        E = ADAPTIVE_EVIDENCE
        if E and not E.get("positive"):
            log.warning("adaptive policy is EXPERIMENTAL: its walk-forward test (%s) measured %.1f signals/day, mean "
                        "%+.3fR per filled trade (CI %s) - not positive evidence", E.get("period"),
                        E.get("signals_per_day") or 0, E.get("avg_r") or 0, E.get("ci"))
    elif S.quality.policy == "approved" and not APPROVED and not V2_APPROVED and not S.telegram.send_unapproved:
        log.warning("No strategy has passed the pre-registered test (APPROVED and V2_APPROVED are empty): the engine "
                    "tracks every setup as a shadow signal in SQLite and sends NO trade signal to Telegram.")
    eng = LiveEngine(S)
    try:
        return asyncio.run(eng.run(args.seconds))
    except KeyboardInterrupt:
        log.info("stopped by user")
        return 0
    finally:
        eng.store.close()


def cmd_report(args: argparse.Namespace) -> int:
    S = settings_from_args(args)
    db = Path(args.db or S.engine.db_path)
    if not db.is_file():
        print(f"no database yet: {db}")
        return 1
    st = Storage(str(db))
    try:
        print("\n".join(flow_report_lines(st.flow_since(0), FS=S.flow)))
        print("\nFormasyon dedektörleri (varsayılan: gölge kayıt, Telegram'a gitmez):")
        rows = st.closed_trades()
        print(f"signals by state: {st.counts()}")
        if not rows:
            print("no closed trades yet")
            return 0
        groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for r in rows:
            groups[(f"{r['strategy']}:{'LONG' if r['dir'] > 0 else 'SHORT'}", "shadow" if r["shadow"] else "sent")].append(r)
        print(f"\nLIVE forward results (closed trades, fees and funding included)\n"
              f"{'strategy:dir':34s} {'book':7s} {'n':>5s} {'win':>5s} {'avgR':>7s} {'sumR':>7s}  CI95 (day-clustered)")
        for (k, book), xs in sorted(groups.items()):
            r = np.array([x["r"] for x in xs], float)
            ci = day_cluster_ci(np.array([int(x["fill_t"]) // DAY for x in xs]), r)
            print(f"{k:34s} {book:7s} {len(xs):5d} {np.mean(r > 0) * 100:4.0f}% {r.mean():+7.3f} {r.sum():+7.2f}  {_ci(ci)}")
        print("\nFewer than 100 trades in a row is not evidence either way.")
        return 0
    finally:
        st.close()


def _env_name(keys: tuple[str, ...], path: Path) -> str:
    """Keep the user's existing variable name (QSE_... or plain) when it is already in .env."""
    txt = path.read_text(encoding="utf-8") if path.is_file() else ""
    for k in keys:
        if any(ln.strip().startswith(k + "=") for ln in txt.splitlines()):
            return k
    return keys[-1]


def _json_name(keys: tuple[str, ...], path: Path) -> str:
    """Keep the user's existing key name (QSE_... or plain) when it is already in the secrets file."""
    data = read_secrets_json(path)
    for k in keys:
        if k in data:
            return k
    return keys[-1]


def ignored_secret_keys(path: Path) -> list[str]:
    """Names (never values) of keys in the secrets file that this program does not load."""
    try:
        return sorted(str(k) for k in read_secrets_json(path) if str(k).strip() not in SECRET_NAMES)
    except ValueError:
        return []


def telegram_check(ts: TelegramSettings, http: Callable[..., tuple[int, dict[str, str], bytes]] | None = None
                   ) -> dict[str, Any]:
    """Read-only check of the bot token and the chat (getMe, getChat, getChatMember). Sends no message.
    Returns {"ok", "bot", "chat_type", "chat_title", "status", "can_post", "error"}; errors never contain the token."""
    http = http or http_request
    out: dict[str, Any] = {"ok": False, "bot": "", "chat_type": "", "chat_title": "", "status": "", "can_post": None,
                           "error": ""}
    if not ts.bot_token:
        out["error"] = "bot token ayarlanmamış"
        return out
    base = f"{ts.api_base.rstrip('/')}/bot{ts.bot_token}/"

    def call(method: str, **q: Any) -> tuple[dict[str, Any] | None, str]:
        url = base + method + ("?" + urllib.parse.urlencode(q) if q else "")
        try:
            st, _, body = http(url, "GET", None, None, 15.0)
        except HttpError as e:
            return None, str(e)
        try:
            res = json.loads(body or b"{}")
        except ValueError:
            res = {}
        if st == 200 and res.get("ok") and isinstance(res.get("result"), dict):
            return res["result"], ""
        return None, f"HTTP {st}: {res.get('description', '')}".rstrip(": ")

    me, err = call("getMe")
    if me is None:
        out["error"] = f"token geçersiz ya da Telegram'a ulaşılamıyor ({err})"
        return out
    out["bot"] = "@" + str(me.get("username", ""))
    if not ts.chat_id:
        out["error"] = "chat id ayarlanmamış"
        return out
    chat, err = call("getChat", chat_id=ts.chat_id)
    if chat is None:
        out["error"] = f"sohbet bulunamadı; chat id doğru mu, bot sohbete ekli mi? ({err})"
        return out
    ctype = str(chat.get("type", ""))
    out["chat_type"] = ctype
    out["chat_title"] = str(chat.get("title") or chat.get("username") or chat.get("first_name") or "")
    if ctype == "private":
        # a bot can write to a person only after that person has started the bot; this cannot be read in advance
        out["status"] = "private"
        out["ok"] = True
        return out
    mem, err = call("getChatMember", chat_id=ts.chat_id, user_id=me.get("id"))
    if mem is None:
        out["error"] = f"botun sohbetteki durumu okunamadı ({err})"
        return out
    status = str(mem.get("status", ""))
    out["status"] = status
    perms = chat.get("permissions") or {}
    if status == "creator":
        can = True
    elif status == "administrator":
        can = bool(mem.get("can_post_messages")) if ctype == "channel" else True
    elif status == "member":
        can = ctype != "channel" and perms.get("can_send_messages", True) is not False
    elif status == "restricted":
        can = bool(mem.get("is_member", True)) and bool(mem.get("can_send_messages"))
    else:                                                   # left / kicked
        can = False
    out["can_post"] = can
    if not can:
        out["error"] = ("bot bu sohbete mesaj yazamaz: kanalda 'mesaj gönderme' izinli yönetici, grupta yazma izni "
                        "olan üye olmalı")
        return out
    out["ok"] = True
    return out


async def send_test_message(ts: TelegramSettings, http: Callable[..., tuple[int, dict[str, str], bytes]] | None = None
                            ) -> int | None:
    """One test message through the same queue / rate limit / retry path the live engine uses."""
    tg = Telegram(ts, http or http_request)
    task = asyncio.create_task(tg.run())
    try:
        return await tg.send(f"STP5M {VERSION}: bağlantı testi ✅\nBu bir test mesajıdır, işlem sinyali değildir.")
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


def cmd_check(args: argparse.Namespace) -> int:
    """Where every credential comes from (masked), Telegram bot + chat check, Binance public API reachability."""
    S = settings_from_args(args)
    sp = secrets_path(args)
    print(f"STP5M {VERSION}: ayar kontrolü (yalnızca okur; --send-test verilmedikçe mesaj göndermez)")
    print(f"  {sp.name:22s}: {'var' if sp.is_file() else 'yok'} ({sp})")
    print(f"  {ENV_FILE.name:22s}: {'var' if ENV_FILE.is_file() else 'yok'} ({ENV_FILE})")
    print(f"  {settings_line(S)}")
    for label, sec, key in (("Telegram bot token", "telegram", "bot_token"), ("Telegram chat id", "telegram", "chat_id"),
                            ("Telegram admin chat id", "telegram", "admin_chat_id"), ("Binance API key", "binance", "api_key")):
        val = getattr(getattr(S, sec), key)
        src = credential_source(sec, key) or (CONFIG_FILE.name if val else "")
        print(f"  {label:22s}: {mask(val)}" + (f"  ← {src}" if val else ""))
    ignored = ignored_secret_keys(sp)
    if ignored:
        print(f"  yüklenmeyen anahtarlar : {', '.join(ignored)} (bu programda emir/hesap kodu yok; ortama yüklenmez, kullanılmaz)")
    if S.binance.api_key:
        print("  Binance API key okunur ama hiçbir isteğe eklenmez: yalnızca halka açık piyasa verisi kullanılır.")
    rc = 0
    main_ok = False
    targets = [("sinyal sohbeti", S.telegram)]
    if S.telegram.admin_chat_id and S.telegram.admin_chat_id != S.telegram.chat_id:
        targets.append(("admin sohbeti", dataclasses.replace(S.telegram, chat_id=S.telegram.admin_chat_id)))
    for name, ts in targets:
        r = telegram_check(ts, http_request)
        if ts is S.telegram:
            main_ok = bool(r["ok"])
        if r["ok"]:
            extra = " (bot'a özelden /start yazılmış olmalı)" if r["chat_type"] == "private" else ""
            print(f"Telegram {name}: OK · bot {r['bot']} · '{r['chat_title']}' ({r['chat_type']}) · bot durumu: "
                  f"{r['status']}{extra}")
        else:
            print(f"Telegram {name}: HATA · {r['error']}")
            rc = 1
    try:
        st, _, _ = http_request(f"{S.binance.rest_url.rstrip('/')}/fapi/v1/ping", timeout=S.binance.timeout_s)
        print("Binance USDT-M halka açık API: OK" if st == 200 else
              f"Binance USDT-M halka açık API: HTTP {st}" + (" (bu konumdan erişim engelli)" if st in (403, 451) else ""))
        if st != 200:
            rc = rc or 1
    except HttpError as e:
        print(f"Binance USDT-M halka açık API: ulaşılamadı ({e})")
        rc = rc or 1
    if getattr(args, "send_test", False):
        if not main_ok:
            print("test mesajı gönderilmedi: önce yukarıdaki Telegram hatasını düzeltin")
            return 1
        mid = asyncio.run(send_test_message(S.telegram, http_request))
        print(f"test mesajı gönderildi (message_id {mid})" if mid else "test mesajı gönderilemedi")
        rc = rc if mid else 1
    return rc


def cmd_setup(args: argparse.Namespace) -> int:
    S = settings_from_args(args)
    env = Path(args.env or ENV_FILE)
    sp = secrets_path(args)
    use_json = sp.is_file()
    target = sp if use_json else env
    print(f"Telegram ayarı ({target.name} dosyasına yazılır; diğer {'anahtarlar' if use_json else 'satırlar'} korunur)")
    print(f"  mevcut token  : {mask(S.telegram.bot_token)}  {credential_source('telegram', 'bot_token')}")
    print(f"  mevcut chat id: {mask(S.telegram.chat_id)}  {credential_source('telegram', 'chat_id')}")
    try:
        import getpass
        tok = getpass.getpass("Yeni bot token (boş = değiştirme): ").strip()
    except (EOFError, KeyboardInterrupt, OSError):
        tok = ""
    try:
        chat = input("Yeni chat id (boş = değiştirme): ").strip()
    except (EOFError, KeyboardInterrupt):
        chat = ""
    name_of = (lambda keys: _json_name(keys, sp)) if use_json else (lambda keys: _env_name(keys, env))
    vals: dict[str, str] = {}
    if tok:
        vals[name_of(_SECRET_ENV[("telegram", "bot_token")])] = tok
    if chat:
        vals[name_of(_SECRET_ENV[("telegram", "chat_id")])] = chat
    if vals:
        if use_json:
            update_secrets_json(vals, sp)
        else:
            update_env_file(vals, env)
        kind = "secrets" if use_json else "dotenv"
        for k, v in vals.items():
            os.environ[k] = v
            _CRED_SOURCE[k] = (kind, target.name, v)
        print(f"kaydedildi: {', '.join(vals)} → {target} (izinler 600)")
    else:
        print("değişiklik yok")
    S = settings_from_args(args, env)
    if S.telegram.bot_token and S.telegram.chat_id:
        r = telegram_check(S.telegram, http_request)
        print(f"kontrol: OK · bot {r['bot']} · '{r['chat_title']}' ({r['chat_type']})" if r["ok"] else
              f"kontrol: HATA · {r['error']}")
        try:
            ans = input("Test mesajı gönderilsin mi? [e/H]: ").strip().lower()
        except (EOFError, KeyboardInterrupt):
            ans = ""
        if ans in ("e", "evet", "y", "yes"):
            mid = asyncio.run(send_test_message(S.telegram, http_request))
            print("gönderildi" if mid else "gönderilemedi: token / chat id ve bot'un sohbete ekli olduğunu kontrol edin")
    return 0


# =================================================================================================
# CLI
# =================================================================================================

def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="stp5m.py", description="Binance USDT-M 5m signal engine (analysis only, no orders)")
    ap.add_argument("--config", default=None, help="JSON settings file (default: stp5m_config.json next to the script)")
    ap.add_argument("--secrets", default=None,
                    help="JSON credentials file (default: secrets.json next to the script, used when it exists)")
    sub = ap.add_subparsers(dest="cmd")
    p = sub.add_parser("live", help="real-time engine")
    p.add_argument("--seconds", type=float, default=None, help="stop after N seconds (testing)")
    for name, hlp in (("research", "pre-registered dev/holdout study on the Binance archive"),
                      ("backtest", "every strategy alone + portfolio on any period")):
        p = sub.add_parser(name, help=hlp)
        p.add_argument("--start", default="2026-03-01")
        p.add_argument("--end", default="2026-11-30", help="inclusive")
        p.add_argument("--cache", default=None, help="archive cache directory")
        p.add_argument("--workers", type=int, default=0)
        p.add_argument("--no-download", action="store_true")
        p.add_argument("--no-depth", action="store_true", help="skip bookDepth (faster; depth features become 'missing')")
        if name == "research":
            p.add_argument("--split", default="2026-08-01", help="first day of the holdout")
            p.add_argument("--wf-start", default=None, help="first walk-forward test month (default start + 3 months)")
            p.add_argument("--out", default=str(HERE / "reports" / "stp5m_research"))
            p.add_argument("--write-approvals", action="store_true", help="write the result into APPROVED in this file")
        else:
            p.add_argument("--strategy", default="", help="comma separated detector names (default: all)")
            p.add_argument("--out", default=str(HERE / "reports" / "stp5m_backtest"))
    p = sub.add_parser("confluence", help="pre-registered study of the v2 confluence engines (dev walk-forward + holdout)")
    p.add_argument("--dev-start", default="2026-03-01")
    p.add_argument("--dev-end", default="2026-11-30", help="inclusive")
    p.add_argument("--wf-start", default="2026-06-01", help="first walk-forward test month of the dev period")
    p.add_argument("--hold-start", default="2025-07-01")
    p.add_argument("--hold-end", default="2025-12-31", help="inclusive")
    p.add_argument("--cache", default=None, help="archive cache directory")
    p.add_argument("--workers", type=int, default=0)
    p.add_argument("--no-download", action="store_true")
    p.add_argument("--no-depth", action="store_true")
    p.add_argument("--smoke", type=int, default=0, help="run only the first N dev jobs and print counts (no analysis)")
    p.add_argument("--out", default=str(HERE / "reports" / "confluence_research"))
    p.add_argument("--write-approvals", action="store_true", help="write the result into the v2 evidence block of this file")
    p = sub.add_parser("adaptive", help="walk-forward test of the live adaptive quality gate (all detectors)")
    p.add_argument("--a-start", default="2025-07-01", help="first block (learning starts here, empty memory)")
    p.add_argument("--a-eval", default="2025-09-01", help="evaluation starts here (before: learning warm-up)")
    p.add_argument("--a-end", default="2025-12-31", help="inclusive")
    p.add_argument("--b-start", default="2026-03-01")
    p.add_argument("--b-end", default="2026-11-30", help="inclusive")
    p.add_argument("--cache", default=None, help="archive cache directory")
    p.add_argument("--workers", type=int, default=0)
    p.add_argument("--no-download", action="store_true")
    p.add_argument("--no-depth", action="store_true")
    p.add_argument("--out", default=str(HERE / "reports" / "adaptive_research"))
    p.add_argument("--write-scorecard", action="store_true",
                   help="write the live scorecard and the evidence into the adaptive block of this file")
    p = sub.add_parser("report", help="live forward results stored in SQLite")
    p.add_argument("--db", default=None)
    p = sub.add_parser("setup", help="change the Telegram token / chat id (in secrets.json if it exists, else .env)")
    p.add_argument("--env", default=None)
    p = sub.add_parser("check", help="show where the credentials come from (masked) and check the bot, chat and API")
    p.add_argument("--send-test", action="store_true", help="also send one test message to the signal chat")
    sub.add_parser("selftest", help="built-in checks (no network)")
    return ap


def menu() -> list[str]:
    print(f"STP5M {VERSION} — Binance USDT-M 5m sinyal motoru (yalnızca analiz, emir göndermez)")
    print("  1) Canlı motor (live)\n  2) Telegram ayarı (setup)\n  3) Canlı sonuç raporu (report)\n"
          "  4) Kendi kendini test (selftest)\n  5) Backtest (son 30 gün)\n"
          "  6) Ayar kontrolü: secrets.json / Telegram / Binance (check)\n  7) Ayar kontrolü + Telegram test mesajı\n"
          "  0) Çıkış")
    try:
        c = input("Seçim: ").strip()
    except (EOFError, KeyboardInterrupt):
        return []
    if c == "5":
        end = utc(now_ms() - 2 * DAY, "%Y-%m-%d")
        start = utc(now_ms() - 32 * DAY, "%Y-%m-%d")
        return ["backtest", "--start", start, "--end", end]
    return {"1": ["live"], "2": ["setup"], "3": ["report"], "4": ["selftest"], "6": ["check"],
            "7": ["check", "--send-test"]}.get(c, [])


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv:
        argv = menu()
        if not argv:
            return 0
    args = build_parser().parse_args(argv)
    if args.secrets and not Path(args.secrets).is_file():
        print(f"secrets file not found: {args.secrets}")
        return 2
    if args.cmd == "live":
        return cmd_live(args)
    if args.cmd == "research":
        return cmd_research(args)
    if args.cmd == "confluence":
        return cmd_confluence(args)
    if args.cmd == "adaptive":
        return cmd_adaptive(args)
    if args.cmd == "backtest":
        return cmd_backtest(args)
    if args.cmd == "report":
        return cmd_report(args)
    if args.cmd == "setup":
        return cmd_setup(args)
    if args.cmd == "check":
        return cmd_check(args)
    if args.cmd == "selftest":
        return run_selftest()
    build_parser().print_help()
    return 2


# =================================================================================================
# Self-test (no network): python stp5m.py selftest
# =================================================================================================

def synthetic_1m(days: float, seed: int = 1, start: int = 1_780_012_800_000, price: float = 100.0) -> Bars:
    """Synthetic 1m klines for OFFLINE TESTS ONLY (regime-switching random walk with volatility clusters and
    taker flow). Never used for any performance figure."""
    rng = np.random.default_rng(seed)
    n = int(days * 1440)
    regime = np.repeat(rng.choice([-1.0, 0.0, 1.0], size=n // 240 + 1), 240)[:n]
    vol = 0.0012 * np.exp(np.cumsum(rng.normal(0, 0.03, n)).clip(-1.2, 1.2))
    ret = regime * 0.00012 + rng.standard_t(4, n) * vol * 0.7
    c = price * np.exp(np.cumsum(ret))
    o = np.concatenate([[price], c[:-1]])
    wick = np.abs(rng.normal(0, 1, (2, n))) * vol * c * 0.6
    h = np.maximum(o, c) + wick[0]
    l = np.minimum(o, c) - wick[1]
    v = rng.lognormal(3, 0.6, n) * (1 + 40 * np.abs(ret))
    qv = v * c
    share = np.clip(0.5 + np.sign(ret) * 0.18 + rng.normal(0, 0.08, n), 0.05, 0.95)
    t = start + np.arange(n, dtype=np.int64) * MIN1
    return Bars(MIN1, {"t": t, "o": o, "h": h, "l": l, "c": c, "v": v, "qv": qv,
                       "n": rng.integers(50, 500, n).astype(float), "tbv": v * share, "tbq": qv * share})


def _test_plan(d: int = 1, confirm: str = "none", t0: int = 1_780_012_800_000) -> Plan:
    """A hand-made plan for state machine / format / storage tests."""
    entry, stop = (100.0, 99.0) if d > 0 else (100.0, 101.0)
    tps = [entry + d * x for x in (1.2, 2.0, 3.0)]
    st = Setup("TESTUSDT", "sweep_reclaim", d, 500, t0, min(entry, entry + d * 0.3), max(entry, entry + d * 0.3), entry,
               stop, entry - d * 0.8, [], confirm, 6, 0.6, "test setup")
    maker, taker, ss, sm = 0.0002, 0.0005, 0.0003, 0.0002
    xp = stop * (1 - d * ss)
    rn = d * (entry - xp) + entry * maker + xp * taker
    tp_r = [(d * (tp - entry) - entry * maker - tp * maker) / rn for tp in tps]
    p = Plan(st, entry, st.zone_lo, st.zone_hi, stop, abs(entry - stop), rn, [(x, "liquidity") for x in tps], tp_r,
             [0.5, 0.3, 0.2], 0.1, entry * (1 + d * (maker + taker + 2 * ss)), 1.5, entry + d * 0.8 * 1.2,
             t0 + 6 * MIN5, 720 * MIN1, st.invalidation, 0.01, 2.0, 1.0, 1, 0, maker, taker, ss, sm, 0.01)
    p.detect_close = entry + d * 1.0
    p.score, p.grade = 66.0, "B"
    return p


def _st_causality() -> str:
    m1 = synthetic_1m(9, seed=3)
    F = Features("TESTUSDT", m1.aggregate(MIN5), m1.aggregate(MIN15), m1.aggregate(HOUR))
    names = ["atr", "ema20", "vwap", "dr", "flow6", "vz", "pdh", "asia_high", "h1_e20", "extension", "maturity"]
    rng = np.random.default_rng(5)
    checked = 0
    n_setups = 0
    for k in sorted(rng.integers(F.n // 2, F.n - 5, 6).tolist()):
        cut = int(F.t[k]) + MIN5
        pre = m1.slice(0, int(np.searchsorted(m1.t, cut, side="left")))
        P = Features("TESTUSDT", pre.aggregate(MIN5), pre.aggregate(MIN15), pre.aggregate(HOUR))
        assert P.n == k + 1, (P.n, k)
        for nm in names:
            a, b = getattr(F, nm)[k], getattr(P, nm)[k]
            assert (np.isnan(a) and np.isnan(b)) or abs(a - b) <= 1e-9 * max(1.0, abs(a)), (nm, k, a, b)
        for nm in ("regime", "h15_trend"):
            assert getattr(F, nm)[k] == getattr(P, nm)[k], (nm, k)
        assert F.st.trend[k] == P.st.trend[k]
        for det in DETECTORS.values():
            a = [(x.direction, round(x.ideal, 9), round(x.stop_anchor, 9), x.label) for x in det.detect(F, np.array([k]))]
            b = [(x.direction, round(x.ideal, 9), round(x.stop_anchor, 9), x.label) for x in det.detect(P, np.array([k]))]
            assert a == b, (det.name, k, a, b)
            n_setups += len(a)
        checked += 1
    return f"{checked} cut points × {len(names) + 3} features and {len(DETECTORS)} detectors identical on prefixes"


def _st_planner() -> str:
    S = Settings()
    m1 = synthetic_1m(10, seed=11)
    F = Features("TESTUSDT", m1.aggregate(MIN5), m1.aggregate(MIN15), m1.aggregate(HOUR))
    pl = TradePlanner(S)
    idx = np.arange(F.n)
    n_set = n_ok = 0
    for det in DETECTORS.values():
        for st in det.detect(F, idx):
            n_set += 1
            plan, why = pl.plan(F, st)
            if plan is None:
                continue
            n_ok += 1
            score_plan(F, plan, S.plan.max_cost_r)
            d = plan.d
            assert d * (plan.entry - plan.stop) > 0, "stop on the wrong side"
            assert d * (st.stop_anchor - plan.stop) > 0, "stop not beyond the structural anchor"
            assert plan.cost_r <= S.plan.max_cost_r + 1e-9
            assert plan.tp_net_r[0] >= S.plan.min_tp1_net_r - 1e-9
            tps = [t for t, _ in plan.targets]
            assert all(d * (b - a) > 0 for a, b in zip([plan.entry] + tps[:-1], tps)), "targets not ordered"
            assert abs(sum(plan.alloc) - 1.0) < 1e-9 and 0 <= plan.score <= 100
            xp = plan.stop * (1 - d * plan.slip_stop)
            full_stop = d * (xp - plan.entry) - plan.entry * plan.maker - xp * plan.taker
            assert abs(full_stop / plan.risk_net + 1.0) < 1e-9, "a full stop must be exactly -1R"
    assert n_set > 0, "no setups on synthetic data"
    return f"{n_set} synthetic setups, {n_ok} plans: stop side, cost gate, TP1 net R/R, target order, -1R stop"


def _random_sim_case(rng: np.random.Generator) -> tuple[Plan, M1, dict[int, float], int | None]:
    T0 = 1_780_000_000_000 - (1_780_000_000_000 % (8 * HOUR)) + 8 * HOUR - 40 * MIN1
    n = 900
    ret = rng.normal(0, 0.0015, n) * (1 + 2 * (rng.random() < 0.3))
    c = 100 * np.exp(np.cumsum(ret))
    o = np.concatenate([[100], c[:-1]])
    h = np.maximum(o, c) * (1 + np.abs(rng.normal(0, 0.0008, n)))
    l = np.minimum(o, c) * (1 - np.abs(rng.normal(0, 0.0008, n)))
    t = T0 + np.arange(n) * MIN1
    if rng.random() < 0.3:
        k = int(rng.integers(50, 600))
        keep = np.ones(n, bool)
        keep[k:k + int(rng.integers(1, 30))] = False
        t, o, h, l, c = t[keep], o[keep], h[keep], l[keep], c[keep]
    M = M1(t, o, h, l, c, rng.normal(0, 0.3, t.size))
    d = 1 if rng.random() < 0.5 else -1
    c0 = 100 * (1 + rng.normal(0, 0.002))
    a = 0.3
    entry = c0 - d * a * rng.uniform(-0.2, 1.5)
    stop = entry - d * a * rng.uniform(0.5, 2.0)
    tps = sorted([entry + d * a * x for x in rng.uniform(0.3, 4.0, int(rng.integers(1, 4)))], key=lambda x: d * (x - entry))
    alloc = {1: [1.0], 2: [0.6, 0.4], 3: [0.5, 0.3, 0.2]}[len(tps)]
    zlo, zhi = sorted([entry - d * a * 0.3, entry + d * a * 0.3])
    st = Setup("TESTUSDT", "x", d, 0, T0, zlo, zhi, entry, stop, entry - d * a * rng.uniform(0.2, 1.2), [],
               "micro" if rng.random() < 0.4 else "none", int(rng.integers(2, 12)), 0.5, "T")
    maker, taker, ss, sm = 0.0002, 0.0005, 0.0003, 0.0002
    xp = stop * (1 - d * ss)
    rn = d * (entry - xp) + entry * maker + xp * taker
    p = Plan(st, entry, zlo, zhi, stop, abs(entry - stop), rn, [(x, "t") for x in tps], [0.0] * len(tps), alloc, 0.1,
             entry * (1 + d * (maker + taker + 2 * ss)), a * rng.uniform(0.5, 2.0), entry + d * 0.8 * abs(tps[0] - entry),
             T0 + st.expiry_bars * MIN5, int(rng.integers(20, 400)) * MIN1, st.invalidation, 0.0, 2.0, a, 0, 0, maker,
             taker, ss, sm, entry * 1e-4)
    p.detect_close = c0
    step = int(rng.choice([1, 4, 8])) * HOUR
    funding = {int(x): float(rng.normal(0, 0.0005)) for x in range(T0 - T0 % HOUR, T0 + 20 * HOUR, step)}
    force = int(T0 + int(rng.integers(1, 150)) * MIN5) if rng.random() < 0.3 else None
    return p, M, funding, force


def _event_run(p: Plan, M: M1, funding: dict[int, float], force: int | None) -> Signal:
    mach = SignalMachine(6, lambda sym, t: funding.get(int(t), 0.0))
    s = Signal("x", p)
    mach.start(s, p.setup.t, p.detect_close)
    end = p.deadline + p.max_hold_ms + 2 * MIN5
    for k in range(M.t.size):
        if M.t[k] < p.setup.t:
            continue
        if M.t[k] >= end:
            break
        mach.on_bar(s, int(M.t[k]), M.o[k], M.h[k], M.l[k], M.c[k], M.dr[k])
        if force is not None and M.t[k] + MIN1 >= force and not s.is_terminal:
            mach.force_exit(s, int(M.t[k] + MIN1), M.c[k], "reverse signal")
        if s.is_terminal:
            break
        if force is not None and M.t[k] + MIN1 >= force:
            force = None
    return s


def _st_equivalence(n: int = 600, seed: int = 0) -> str:
    rng = np.random.default_rng(seed)
    states: dict[str, int] = defaultdict(int)
    for _ in range(n):
        p, M, f, force = _random_sim_case(rng)
        s = _event_run(p, M, f, force)
        o = fast_simulate(p, M, f, force_t=force)
        a = s.state.value if s.is_terminal else "OPEN"
        b = o.final_state if o.final_state in ("CLOSED", "CANCELLED", "EXPIRED") else "OPEN"
        assert a == b, (a, b)
        if s.is_terminal:
            assert (s.close_reason or s.events[-1].reason) == o.reason, (s.close_reason, s.events[-1].reason, o.reason)
            assert s.publish_t == o.publish_t and s.fill_t == o.fill_t and s.tp_hits == o.tp_hits
            assert abs(s.r - o.r) < 1e-9, (s.r, o.r)
        states[a] += 1
    return f"{n} random cases: event state machine == vectorised simulator ({dict(states)})"


def _st_transitions() -> str:
    p = _test_plan(1)
    mach = SignalMachine(6)
    s = Signal("T", p)
    try:
        mach._go(s, SState.ENTRY_FILLED, 0, "illegal")
        raise AssertionError("illegal transition accepted")
    except InvalidTransition:
        pass
    t0 = p.setup.t
    mach.start(s, t0, 100.9)                                    # 0.9 away, arm distance 1.5 -> published at once
    assert s.state is SState.LIMIT_ENTRY_SIGNAL, s.state
    mach.on_bar(s, t0, 100.9, 100.95, 100.5, 100.6, 0.1)         # no trade-through yet, below the runaway level
    assert s.state is SState.LIMIT_ENTRY_SIGNAL
    mach.on_bar(s, t0 + MIN1, 100.6, 100.7, 99.95, 100.2, -0.1)  # traded through 100.00 - tick
    assert s.state is SState.ENTRY_FILLED and s.fill_t == t0 + MIN1
    mach.on_bar(s, t0 + 2 * MIN1, 100.2, 101.3, 100.1, 101.2, 0.3)  # TP1 101.2 + tick
    assert s.state is SState.MANAGED_TRADE and s.tp_hits == 1 and s.stop == p.be_price
    mach.on_bar(s, t0 + 3 * MIN1, 101.2, 101.25, p.be_price - 0.05, 100.2, -0.3)
    assert s.state is SState.CLOSED and s.close_reason == "break-even stop" and s.r > 0, (s.state, s.close_reason, s.r)
    path = " -> ".join(dict.fromkeys(e.state for e in s.events if e.kind == "state"))
    # micro path and cancellations
    s2 = Signal("T2", _test_plan(1, "micro"))
    mach.start(s2, t0, 100.9)
    assert s2.state is SState.ARMED_ENTRY_ZONE
    mach.on_bar(s2, t0, 100.9, 100.9, 100.2, 100.25, -0.2)        # touches the zone -> MICRO_CONFIRM
    assert s2.state is SState.MICRO_CONFIRM
    for k in range(1, 7):
        mach.on_bar(s2, t0 + k * MIN1, 100.25, 100.28, 100.2, 100.22, -0.1)
    assert s2.state is SState.CANCELLED and "confirmation" in s2.events[-1].reason
    s3 = Signal("T3", _test_plan(-1))
    mach.start(s3, t0, 99.1)
    mach.on_bar(s3, t0, 99.0, 99.1, 97.9, 98.0, -0.4)              # runs toward TP1 without a retest
    assert s3.state is SState.CANCELLED
    return f"illegal transition rejected; {path}; micro timeout; runaway cancel"


def _st_metrics() -> str:
    recs = []
    for k, r in enumerate([1.0, -1.0, 0.5, -1.0, 2.0, 0.0] * 2):
        recs.append({"published": True, "filled": True, "final_state": "CLOSED", "r": r, "exit_t": k * HOUR,
                     "fill_t": k * DAY, "tp_hits": 1 if r > 0 else 0, "reason": "TP1" if r > 0 else "stop loss",
                     "fees_r": 0.1, "funding_r": 0.0})
    recs.append({"published": True, "filled": False, "final_state": "EXPIRED", "r": 0.0, "exit_t": 9 * HOUR,
                 "fill_t": None, "tp_hits": 0, "reason": "x", "fees_r": 0.0, "funding_r": 0.0})
    m = metrics(recs, 7.0)
    assert m["filled"] == 12 and m["signals"] == 13 and abs(m["avg_r"] - 0.25) < 1e-12
    assert abs(m["pf"] - 3.5 / 2.0) < 1e-12 and abs(m["max_dd_r"] - 1.5) < 1e-12 and abs(m["win_rate"] - 0.5) < 1e-12
    assert abs(m["fill_rate"] - 12 / 13) < 1e-12 and m["ci95"] is not None and m["ci95"][0] < 0.25 < m["ci95"][1]
    return "mean R, PF, max drawdown, fill rate and the day-clustered bootstrap CI on a known sample"


def _st_format() -> str:
    s = Signal("TESTUSDT-L-ABC", _test_plan(1), approved=True, shadow=False)
    SignalMachine(6).start(s, s.plan.setup.t, 100.9)
    txt = format_signal(s, {"walls": [{"side": "bid", "price": 99.5, "notional": 1e6, "x_median": 12.0}], "spoof": 1})
    for need in ("TESTUSDT", "LONG", "LIMIT", "Giriş bölgesi", "İdeal limit", "Stop", "TP1", "TP2", "TP3", "Net R/R",
                 "Skor", "İptal koşulları", "Rejim", "sweep_reclaim", "UTC", "TR)"):
        assert need in txt, need
    assert "None" not in txt and "nan" not in txt.lower() and len(txt) < 4096
    assert txt.count("<b>") == txt.count("</b>") and txt.count("<code>") == txt.count("</code>")
    s.approved = False
    assert "ONAYSIZ STRATEJİ" in format_signal(s)
    ev = Event(0, "state", SState.ENTRY_FILLED.value, "filled")
    assert "doldu" in (format_update(s, ev) or "")
    return "signal message has every required field, balanced HTML, < 4096 chars; update messages"


def _st_storage(tmp: Path) -> str:
    db = tmp / "t.sqlite3"
    st = Storage(str(db))
    s = Signal("TESTUSDT-L-1", _test_plan(1), approved=True, shadow=False)
    evs = SignalMachine(6).start(s, s.plan.setup.t, 100.9)
    st.save_signal(s, s.plan.setup.t, evs)
    assert st.claim("TESTUSDT-L-1:publish", s.id)
    st.mark_sent("TESTUSDT-L-1:publish", 42, True)
    s.telegram_msg_id = 42
    st.save_signal(s)
    st.close()
    st2 = Storage(str(db))
    rows = st2.load_open()
    assert len(rows) == 1
    r, last = rows[0]
    assert r.id == s.id and r.state is SState.LIMIT_ENTRY_SIGNAL and r.telegram_msg_id == 42 and last == s.plan.setup.t
    assert abs(r.plan.entry - s.plan.entry) < 1e-12 and r.plan.targets[0][0] == s.plan.targets[0][0]
    assert not st2.claim("TESTUSDT-L-1:publish", s.id), "a sent message could be sent again after restart"
    assert st2.sent_status("TESTUSDT-L-1:publish") == "sent"
    st2.close()
    return "signal + plan round-trip through SQLite; publication ledger blocks a resend after restart"


def _st_orderbook() -> str:
    ob = OrderBook("TESTUSDT")
    ob.on_event({"U": 95, "u": 99, "pu": 94, "b": [["99.9", "1"]], "a": []})   # older than the snapshot: dropped
    ob.on_event({"U": 100, "u": 102, "pu": 99, "b": [["99.95", "2"]], "a": [["100.05", "3"]]})
    ok = ob.apply_snapshot({"lastUpdateId": 101, "bids": [[f"{100 - 0.05 * k:.2f}", "1"] for k in range(1, 60)],
                            "asks": [[f"{100 + 0.05 * k:.2f}", "1"] for k in range(1, 60)]})
    assert ok and ob.synced and ob.last_u == 102 and ob.bids[99.95] == 2.0
    ob.on_event({"U": 103, "u": 104, "pu": 102, "b": [["99.95", "0"]], "a": []})
    assert 99.95 not in ob.bids and ob.last_u == 104
    imb = ob.imbalance(0.01)
    assert imb is not None and -1 <= imb <= 1
    assert ob.imbalance(0.5) is None, "a band the book does not cover must be unknown, not guessed"
    ob.on_event({"U": 110, "u": 111, "pu": 109, "b": [], "a": []})              # gap: pu != last u
    assert not ob.synced and ob.need_snapshot and ob.resyncs == 1
    ob.apply_snapshot({"lastUpdateId": 120, "bids": [["99", "1"]], "asks": [["101", "1"]]})
    assert ob.synced and ob.best() == (99.0, 101.0)
    return "snapshot + buffered diff replay, U/u/pu gap -> resync, imbalance coverage check"


async def _fake_ws_server(script: Callable[[asyncio.StreamReader, asyncio.StreamWriter], Any]) -> tuple[Any, int]:
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        head = await reader.readuntil(b"\r\n\r\n")
        key = [ln.split(":", 1)[1].strip() for ln in head.decode().split("\r\n") if ln.lower().startswith("sec-websocket-key")][0]
        acc = base64.b64encode(hashlib.sha1((key + WS_GUID).encode()).digest()).decode()
        writer.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                      f"Sec-WebSocket-Accept: {acc}\r\n\r\n").encode())
        await writer.drain()
        try:
            await script(reader, writer)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
    srv = await asyncio.start_server(handle, "127.0.0.1", 0)
    return srv, srv.sockets[0].getsockname()[1]


def ws_frame(op: int, payload: bytes, fin: bool = True) -> bytes:
    """Unmasked server frame (tests)."""
    n = len(payload)
    head = bytes([(0x80 if fin else 0) | op])
    if n < 126:
        head += bytes([n])
    elif n < 65536:
        head += bytes([126]) + struct.pack("!H", n)
    else:
        head += bytes([127]) + struct.pack("!Q", n)
    return head + payload


async def _read_client_frame(reader: asyncio.StreamReader) -> tuple[int, bytes]:
    b0, b1 = await reader.readexactly(2)
    n = b1 & 0x7F
    if n == 126:
        n = struct.unpack("!H", await reader.readexactly(2))[0]
    elif n == 127:
        n = struct.unpack("!Q", await reader.readexactly(8))[0]
    mask = await reader.readexactly(4)
    data = bytearray(await reader.readexactly(n))
    for k in range(n):
        data[k] ^= mask[k % 4]
    return b0 & 0x0F, bytes(data)


def _st_websocket() -> str:
    async def go() -> str:
        conns = {"n": 0}
        pong = {"ok": False}

        async def script(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            conns["n"] += 1
            k = conns["n"]
            msg = json.dumps({"stream": "x@kline_1m", "data": {"e": "kline", "conn": k, "big": "y" * 70000}}).encode()
            writer.write(ws_frame(0x9, b"hi"))                          # ping first
            writer.write(ws_frame(0x1, msg[:100], fin=False) + ws_frame(0x0, msg[100:], fin=True))  # fragmented, 64-bit len
            await writer.drain()
            op, data = await _read_client_frame(reader)
            pong["ok"] = pong["ok"] or (op == 0xA and data == b"hi")
            if k == 1:
                writer.write(ws_frame(0x8, struct.pack("!H", 1001)))     # server closes -> client must reconnect
                await writer.drain()
                return
            await asyncio.sleep(3)                                       # silent -> stale detection

        srv, port = await _fake_ws_server(script)
        got: list[int] = []
        states: list[bool] = []
        sc = StreamConn("t", f"ws://127.0.0.1:{port}", lambda st, d: got.append(d["conn"]),
                        lambda up, s: states.append(up), stale_s=1.0)
        sc.set_streams(["x@kline_1m"])
        task = asyncio.create_task(sc.run())
        t0 = time.time()
        while time.time() - t0 < 12 and conns["n"] < 3:
            await asyncio.sleep(0.05)
        await sc.stop()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        srv.close()
        assert conns["n"] >= 3, f"no reconnect after close / stale ({conns['n']} connections)"
        assert got[:2] == [1, 2] and pong["ok"] and states[:2] == [True, False]
        return f"handshake, ping/pong, fragmented 64-bit frames, server close + stale -> {conns['n']} connections"
    return asyncio.run(go())


def _st_rest() -> str:
    calls: list[str] = []
    clock = {"t": 1_000_000.0}

    def http(url: str, method: str, body: Any, headers: dict[str, str], timeout: float) -> tuple[int, dict[str, str], bytes]:
        calls.append(url)
        if len(calls) == 1:
            return 429, {"retry-after": "0.2"}, b'{"code":-1003}'
        if len(calls) == 2:
            return 503, {}, b""
        return 200, {"x-mbx-used-weight-1m": "1795"}, b'{"ok": 1}'

    async def go() -> str:
        rc = RestClient(BinanceSettings(max_weight_per_min=1800), http=http, clock=time.time)
        res = await rc.get("/fapi/v1/ping", weight=1)
        assert res == {"ok": 1} and len(calls) == 3 and rc.used >= 1795
        t = time.time()
        rc2 = RestClient(BinanceSettings(max_weight_per_min=10), http=lambda *a: (200, {}, b"[]"), clock=lambda: clock["t"])
        for _ in range(10):
            await rc2.get("/x", weight=1)
        assert rc2.used == 10
        clock["t"] += 61
        await rc2.get("/x", weight=5)
        assert rc2.used == 5
        rc3 = RestClient(BinanceSettings(), http=lambda *a: (451, {}, b"restricted"))
        try:
            await rc3.get("/x")
            raise AssertionError("451 not raised")
        except BinanceError as e:
            assert e.fatal
        return f"429 Retry-After pause, 5xx retry, used-weight header, per-minute budget, 451 fatal ({time.time() - t:.1f}s)"
    return asyncio.run(go())


def _st_telegram() -> str:
    sent: list[dict[str, Any]] = []

    def http(url: str, method: str, body: bytes, headers: dict[str, str], timeout: float) -> tuple[int, dict[str, str], bytes]:
        assert "/botTOKEN123/sendMessage" in url
        p = json.loads(body)
        if not sent and "retry" not in p:
            sent.append({"retry": True})
            return 429, {}, b'{"ok":false,"parameters":{"retry_after":0.1}}'
        if "<bad>" in p["text"] and p.get("parse_mode"):
            return 400, {}, b'{"ok":false,"description":"Bad Request: can\'t parse entities"}'
        sent.append(p)
        return 200, {}, json.dumps({"ok": True, "result": {"message_id": len(sent)}}).encode()

    async def go() -> str:
        tg = Telegram(TelegramSettings(bot_token="TOKEN123", chat_id="-100", min_interval_s=0.01), http=http)
        task = asyncio.create_task(tg.run())
        a = await tg.send("hello <b>x</b>")
        b = await tg.send("reply", reply_to=a)
        c = await tg.send("<bad> text")
        task.cancel()
        assert a and b and c and sent[-2]["reply_to_message_id"] == a and "parse_mode" not in sent[-1]
        assert redact_url("https://api.telegram.org/botTOKEN123/sendMessage?x=1") == "https://api.telegram.org/bot***/sendMessage"
        return "queue, 429 retry_after, reply threading, HTML fallback, token redaction in errors"
    return asyncio.run(go())


def _write_archive(root: Path, sym: str, m1: Bars) -> None:
    """Write synthetic data in the Binance archive layout (offline pipeline test)."""
    by_month: dict[tuple[int, int], list[str]] = defaultdict(list)
    for k in range(len(m1)):
        y, mo = map(int, utc(int(m1.t[k]), "%Y %m").split())
        by_month[(y, mo)].append(",".join(str(x) for x in (
            int(m1.t[k]), m1.o[k], m1.h[k], m1.l[k], m1.c[k], m1.v[k], int(m1.t[k]) + MIN1 - 1, m1.qv[k], int(m1.n[k]),
            m1.tbv[k], m1.tbq[k], 0)))
    for (y, mo), rows in by_month.items():
        rel = root / f"data/futures/um/monthly/klines/{sym}/1m/{sym}-1m-{y}-{mo:02d}.zip"
        rel.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(rel, "w") as z:
            z.writestr(f"{sym}-1m-{y}-{mo:02d}.csv", "open_time,open,high,low,close,volume,close_time,quote_volume,"
                       "count,taker_buy_volume,taker_buy_quote_volume,ignore\n" + "\n".join(rows))
    days = sorted({int(t) // DAY * DAY for t in m1.t})
    rng = np.random.default_rng(len(sym))
    oi = 1e6
    for d in days:
        rows = ["create_time,symbol,sum_open_interest,sum_open_interest_value"]
        for k in range(288):
            oi *= 1 + rng.normal(0, 0.002)
            rows.append(f"{utc(d + k * MIN5, '%Y-%m-%d %H:%M:%S')},{sym},{oi:.3f},{oi * 100:.3f}")
        p = root / f"data/futures/um/daily/metrics/{sym}/{sym}-metrics-{utc(d, '%Y-%m-%d')}.zip"
        p.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(p, "w") as z:
            z.writestr(p.stem + ".csv", "\n".join(rows))
    for (y, mo) in by_month:
        first = parse_day(f"{y}-{mo:02d}-01")
        rows = ["calc_time,funding_interval_hours,last_funding_rate"]
        rows += [f"{first + k * 8 * HOUR + 7},8,{rng.normal(0, 1e-4):.8f}" for k in range(93)]
        p = root / f"data/futures/um/monthly/fundingRate/{sym}/{sym}-fundingRate-{y}-{mo:02d}.zip"
        p.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(p, "w") as z:
            z.writestr(p.stem + ".csv", "\n".join(rows))


def _st_pipeline(tmp: Path) -> str:
    S = Settings()
    start = parse_day("2026-05-01")
    btc = synthetic_1m(14, seed=21, start=start - 8 * DAY, price=60000.0)
    alt = synthetic_1m(14, seed=22, start=start - 8 * DAY, price=2.0)
    root = tmp / "archive"
    _write_archive(root, "BTCUSDT", btc)
    _write_archive(root, "ALTUSDT", alt)
    store = ArchiveStore(str(root), "http://127.0.0.1:9")       # nothing may be downloaded in this test
    m1 = store.klines("ALTUSDT", "1m", start - 8 * DAY, start + 6 * DAY)
    assert len(m1) == 14 * 1440 and np.allclose(m1.c, alt.c) and np.allclose(m1.tbq, alt.tbq)
    oi_t, oi_v = store.open_interest("ALTUSDT", start, start + DAY)
    assert oi_t.size == 288 and oi_t[0] == start + MIN5, "OI must be stamped as known 5 minutes after its period"
    days = [start + k * DAY for k in range(5)]
    jobs = [SymbolJob("ALTUSDT", days, days[0], days[-1] + DAY, str(root), "http://127.0.0.1:9", job_settings(S), False),
            SymbolJob("BTCUSDT", days, days[0], days[-1] + DAY, str(root), "http://127.0.0.1:9", job_settings(S), False)]
    results = run_phase1(jobs, 1, tmp / "rec.jsonl.gz", lambda x: None)
    recs = [r for res in results for r in res["records"]]
    assert results[0]["quality"]["oi"] and results[0]["quality"]["funding"] and results[0]["quality"]["gaps_1m"] == 0
    assert recs and all(start < r["t"] <= days[-1] + DAY for r in recs), "setups outside the member days"
    again = run_phase1(jobs, 1, tmp / "rec.jsonl.gz", lambda x: None)
    assert sum(len(r["records"]) for r in again) == len(recs), "resume changed the records"
    res = analyze(results, S, start, start + 3 * DAY, start + 5 * DAY, start + 2 * DAY)
    assert set(res["strategies"]) == {f"{n}:{d}" for n in DETECTORS for d in ("LONG", "SHORT")}
    assert not any(v["approved"] for v in res["strategies"].values()), "5 synthetic days cannot approve anything"
    write_report(res, tmp / "report.md", S)
    assert "Karar tablosu" in (tmp / "report.md").read_text()
    return f"archive zip -> 1m/OI/funding -> features -> {len(recs)} setups -> simulate -> resume -> analysis/report"


SELFTESTS: list[tuple[str, Callable[..., str]]] = [
    ("no lookahead (features + detectors on prefixes)", _st_causality),
    ("trade planner invariants", _st_planner),
    ("state machine == backtest simulator", _st_equivalence),
    ("state transitions", _st_transitions),
    ("metrics", _st_metrics),
    ("Telegram message format", _st_format),
    ("SQLite restart / no resend", _st_storage),
    ("order book sequencing", _st_orderbook),
    ("WebSocket client: errors and reconnect", _st_websocket),
    ("REST rate limiting", _st_rest),
    ("Telegram delivery", _st_telegram),
    ("archive -> research pipeline (offline)", _st_pipeline),
]


def run_selftest(names: Iterable[str] | None = None) -> int:
    import inspect
    import tempfile
    wanted = set(names) if names else None
    fails = 0
    with tempfile.TemporaryDirectory() as td:
        for k, (name, fn) in enumerate(SELFTESTS):
            if wanted and name not in wanted:
                continue
            t0 = time.time()
            try:
                sub = Path(td) / f"t{k}"
                sub.mkdir()
                msg = fn(sub) if "tmp" in inspect.signature(fn).parameters else fn()
                print(f"PASS  {name} ({time.time() - t0:.1f}s): {msg}", flush=True)
            except Exception as e:  # noqa: BLE001
                fails += 1
                print(f"FAIL  {name}: {e!r}", flush=True)
                traceback.print_exc()
    print("selftest:", "OK" if not fails else f"{fails} FAILED")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
