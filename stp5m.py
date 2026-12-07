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
    python stp5m.py backtest --start ... --end ... [--strategy NAME]
    python stp5m.py report                    shadow / published signal outcomes stored in SQLite
    python stp5m.py setup                     change Telegram token / chat id (secrets.json or .env)
    python stp5m.py check [--send-test]       where credentials come from (masked); bot / chat / API check
    python stp5m.py selftest                  built-in checks (no network)

Layers: data (REST/WS, order book, OI) -> causal features (structure, regime, liquidity, order flow)
-> independent strategy detectors -> trade planner (limit entry, structural stop, liquidity targets,
net R/R after costs) -> per-strategy score -> approval gate (evidence from the research run) ->
state machine (shared by the live engine and the backtest) -> Telegram + SQLite.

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
from collections import defaultdict, deque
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
    all:      every setup that passes the trade planner (no quality gate)."""
    policy: str = "adaptive"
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
    elif config:
        raise FileNotFoundError(f"config file not found: {p}")
    for (sec, key) in _SECRET_ENV:
        val, _ = resolve_secret(sec, key)
        if val:
            setattr(getattr(s, sec), key, val)
    return s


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


# >>> adaptive evidence: written by `python stp5m.py adaptive --write-scorecard`; do not edit by hand
ADAPTIVE_ASOF = 0
ADAPTIVE_EVIDENCE: dict[str, Any] = {}
ADAPTIVE_SCORECARD_Z: list[str] = []
# <<< adaptive evidence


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
        fails.append("95% CI includes zero" if c["ci95"] else "no CI")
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
    sh_keys = {(x["symbol"], x["strategy"], int(x["dir"]), x["t"]) for x in
               shadow_trades([x for x in recs if start <= x["t"] < end])}
    cal = []
    ev_sh = [y for y in pick(evald) if (y["symbol"], y["strategy"], int(y["dir"]), y["t"]) in sh_keys]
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
    out["n_shadow"] = len(sh_keys)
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
    if not s.approved:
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
    if p.missing:
        L.append(f"Eksik veri (tahminle doldurulmadı): {', '.join(p.missing)}")
    L.append("")
    L.append(evidence_line(st.strategy, s.d))
    L.append(f"Yayın: {tstr(s.publish_t)} · ID <code>{e(s.id)}</code>")
    L.append("<i>Bu bir işlem önerisi değil, analiz çıktısıdır. Sistem emir göndermez.</i>")
    return "\n".join(L)


def v2_message_lines(s: Signal, quality: dict[str, Any] | None) -> list[str]:
    """Confluence evidence and the quality-control (scorecard) lines of a v2 signal."""
    st, e = s.plan.setup, html.escape
    m = st.meta
    L = ["", "<b>Konfluens</b>"]
    for x in st.evidence:
        L.append("• " + e(x))
    of = m.get("of") or []
    L.append(f"Order flow teyidi: {len(of)}/{m.get('of_max', 6)}" + (f" ({e(', '.join(of))})" if of else ""))
    if quality:
        def part(nm: str, lab: str) -> str:
            c = quality.get(nm) or {}
            if not c.get("n"):
                return f"{lab}: kayıt yok"
            return f"{lab}: {c['n']} işlem, %{(c['win'] or 0) * 100:.0f} kazanma, ort. {c['avg_r']:+.2f}R"
        L.append("<b>Kalite kontrol</b> (geçmiş + ileri test, ücretler dahil, dolan işlem başına)")
        L.append("• " + part("setup", "Bu kurulum"))
        L.append("• " + part("regime", f"Bu rejimde ({REGIMES.get(s.plan.regime, 'RANGE')})"))
        L.append("• " + part("coin", f"Bu coinde ({e(s.symbol)})"))
        L.append(f"• Tahmini beklenti (küçük örnekler büzülerek): <b>{quality['ev']:+.2f}R</b>")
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


def startup_message(n_members: int, n_approved: int, send_unapproved: bool) -> str:
    msg = f"STP5M {VERSION} başladı · evren {n_members} sembol · onaylı strateji/yön: {n_approved}"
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
        self.syms: dict[str, SymState] = {}
        self.members: list[str] = []
        self.universe_info: dict[str, dict[str, float]] = {}
        self.eligible: dict[str, float] = {}
        self.active: dict[str, Signal] = {}          # non-terminal signals, real and shadow
        self.cool: dict[str, int] = {}
        self.btcF: Features | None = None
        self.btc_done: dict[int, asyncio.Event] = {}
        self.bar_q: asyncio.Queue[tuple[str, list[Any], bool]] = asyncio.Queue()
        self.analysis_q: asyncio.Queue[tuple[str, int]] = asyncio.Queue()
        self.tasks: set[asyncio.Task] = set()
        self.pub_futs: dict[str, asyncio.Future] = {}
        self.stats: dict[str, int] = defaultdict(int)
        self.fatal: str | None = None
        self.stopping = False
        bs = S.binance
        self.market = StreamConn("market", bs.ws_market_url, self.on_market, self.on_market_state, bs.stale_stream_s,
                                 bs.proactive_reconnect_h * 3600, connect, bs.max_streams_per_conn)
        self.public = StreamConn("public", bs.ws_public_url, self.on_public, self.on_public_state, bs.stale_stream_s,
                                 bs.proactive_reconnect_h * 3600, connect, bs.max_streams_per_conn)

    # ------------------------------------------------------------------ helpers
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
            st.ready = True
            log.info("%s history loaded: 1m %d, 5m %d, 15m %d, 1h %d, OI %d, funding %d", sym, len(st.m1), len(st.m5),
                     len(st.m15), len(st.h1), len(st.oi), len(st.funding))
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
        if (t + MIN1) % MIN5 == 0:
            self.analysis_q.put_nowait((st.symbol, t + MIN1))

    # ------------------------------------------------------------------ 5m analysis -> new signals
    def build_features(self, st: SymState, btc: Features | None) -> Features:
        return Features(st.symbol, st.m5, st.m15, st.h1, st.ext(), btc, st.tick)

    async def analysis_worker(self) -> None:
        ctx = self.S.universe.context_symbol
        while True:
            sym, t5 = await self.analysis_q.get()
            try:
                st = self.syms[sym]
                if sym != ctx and sym not in self.members:
                    continue                          # watched only for an open signal: no new setups
                if sym != ctx:
                    ev = self.btc_done.setdefault(t5, asyncio.Event())
                    with contextlib.suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(ev.wait(), 20)
                ext = st.ext()                        # built on the event-loop thread (deques change there)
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
        cands: list[tuple[Plan, bool]] = []
        for x in setups:
            plan, why = self.planner.plan(F, x, spread)
            if plan is None:
                self.stats["rejected_plan"] += 1
                continue
            score_plan(F, plan, self.S.plan.max_cost_r)
            ok, _ = approval_for(x.strategy, x.direction, plan.regime, plan.score, x.symbol, self.scorecard)
            cands.append((plan, ok))
        # shadow book: every strategy/direction alone, exactly like the research replay
        for plan, ok in cands:
            key = (st.symbol, plan.setup.strategy, plan.d)
            if any(s.shadow and (s.symbol, s.plan.setup.strategy, s.d) == key for s in self.active.values()):
                continue
            self.start_signal(plan, ok, shadow=True, t5=t5, price=float(F.c[i]))
        # real book: approved (or, if the user allows it, unapproved) setups under the portfolio rules
        real = [(p, ok) for p, ok in cands if ok or self.S.telegram.send_unapproved]
        real.sort(key=lambda x: -x[0].score)
        if real and not any(not s.shadow and s.symbol == st.symbol for s in self.active.values()) \
                and self.cool.get(st.symbol, 0) <= t5:
            plan, ok = real[0]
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
            self.active.pop(s.id, None)
            self.stats["closed_" + s.state.value.lower()] += 1
            if not s.shadow:
                self.update_streams()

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
            if s.plan.setup.strategy in V2_NAMES:
                live["quality"] = self.scorecard.estimate(s.plan.setup.strategy, s.d, REGIMES.get(s.plan.regime, "RANGE"),
                                                          s.symbol)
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
        log.info("health: universe %d (books in sync %d) · active signals %d (+%d shadow) · bars %d · "
                 "ws msgs %d/%d · REST weight %d/min · telegram sent %d failed %d · %s",
                 len(self.members), synced, len(real), len(self.active) - len(real), self.stats["bars"],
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
            self.update_streams()
            msg = startup_message(len(self.members), len(APPROVED) + len(V2_APPROVED), self.S.telegram.send_unapproved)
            log.info(msg)
            self.tg.admin(msg)
            jobs = [
                self.spawn(self.market.run(), "ws-market"), self.spawn(self.public.run(), "ws-public"),
                self.spawn(self.bar_worker(), "bars"), self.spawn(self.analysis_worker(), "analysis"),
                self.spawn(self.every(self.S.universe.refresh_min * 60, self.refresh_universe, "universe",
                                      self.S.universe.refresh_min * 60), "universe"),
                self.spawn(self.every(E.oi_poll_s, self.poll_oi, "oi", 20), "oi"),
                self.spawn(self.every(300, self.poll_funding, "funding", 5), "funding"),
                self.spawn(self.every(E.depth_sample_s, self.sample_depth, "depth"), "depth"),
                self.spawn(self.every(10, self.watchdog, "watchdog", 10), "watchdog"),
                self.spawn(self.every(E.health_log_s, self.health, "health", E.health_log_s), "health"),
            ]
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
    if not APPROVED and not V2_APPROVED and not S.telegram.send_unapproved:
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
