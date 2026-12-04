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
    python stp5m.py backtest --start ... --end ... [--strategy NAME]
    python stp5m.py report                    shadow / published signal outcomes stored in SQLite
    python stp5m.py setup                     store Telegram token / chat id in .env
    python stp5m.py selftest                  built-in checks (no network)

Layers: data (REST/WS, order book, OI) -> causal features (structure, regime, liquidity, order flow)
-> independent strategy detectors -> trade planner (limit entry, structural stop, liquidity targets,
net R/R after costs) -> per-strategy score -> approval gate (evidence from the research run) ->
state machine (shared by the live engine and the backtest) -> Telegram + SQLite.

Requires: Python >= 3.10 and numpy. Optional: websockets, certifi, orjson.
"""

# ====================================== USER SETTINGS ============================================
# Credentials are NOT written in this file. They are read from the environment or from the `.env`
# file next to this script, with the same names stp1.py uses:
#     TELEGRAM_BOT_TOKEN=123456:ABC...        (or QSE_TELEGRAM_BOT_TOKEN)
#     TELEGRAM_CHAT_ID=-100123456789          (or QSE_TELEGRAM_CHAT_ID)
#     TELEGRAM_ADMIN_CHAT_ID=...              optional: start-up / error notices
#     BINANCE_API_KEY=...                     optional: not needed, only public data is used
# `python stp5m.py setup` writes TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID into .env for you.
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
    min_range_pct: float = 1.5           # 24 h high-low range; dead symbols give no setups
    max_range_pct: float = 60.0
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
    history_5m: int = 1500
    history_1m: int = 600
    history_15m: int = 700
    history_1h: int = 600
    oi_poll_s: float = 300.0
    health_log_s: float = 60.0
    db_path: str = str(DEFAULT_DB)
    log_file: str = str(HERE / "stp5m_data" / "stp5m.log")
    log_level: str = "INFO"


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


_SECRET_ENV = {
    ("telegram", "bot_token"): ("QSE_TELEGRAM_BOT_TOKEN", "TELEGRAM_BOT_TOKEN"),
    ("telegram", "chat_id"): ("QSE_TELEGRAM_CHAT_ID", "TELEGRAM_CHAT_ID"),
    ("telegram", "admin_chat_id"): ("QSE_TELEGRAM_ADMIN_CHAT_ID", "TELEGRAM_ADMIN_CHAT_ID"),
    ("binance", "api_key"): ("QSE_BINANCE_API_KEY", "BINANCE_API_KEY"),
}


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


def load_settings(config: Path | str | None = None, dotenv: Path | str | None = ENV_FILE) -> Settings:
    if dotenv:
        load_dotenv(dotenv)
    s = Settings()
    p = Path(config) if config else CONFIG_FILE
    if p.is_file():
        _apply(s, json.loads(p.read_text(encoding="utf-8")))
    elif config:
        raise FileNotFoundError(f"config file not found: {p}")
    for (sec, key), names in _SECRET_ENV.items():
        for n in names:
            if os.environ.get(n):
                setattr(getattr(s, sec), key, os.environ[n])
                break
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
        raise HttpError(f"{method} {url.split('?')[0]}: {e}") from e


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


DETECTORS: dict[str, Detector] = {d.name: d for d in (
    SweepReclaim(), FailedBreak(), BreakoutRetest(), CompressionExpansion(), FlagPennant(), DoubleTopBottom(),
    HeadShoulders(), FVGRetest(), SupplyDemand(), HarmonicBat(), HarmonicABCD(), HarmonicGartley(),
    HarmonicButterflyCrab(), LiquidationFlush(), HTFPullback())}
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


def target_levels(F: Features, i: int, d: int, entry: float, hints: list[tuple[float, str]]) -> list[tuple[float, str]]:
    """Resting liquidity in the trade direction, known at bar i."""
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
        levels = _merge_levels(target_levels(F, i, d, entry, st.hints), d, entry, P.level_merge_atr * a)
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
APPROVALS_PERIOD = ""
APPROVALS_NOTE = "no research run has been applied yet"
APPROVED: dict[str, dict[str, Any]] = {}
STRATEGY_EVIDENCE: dict[str, dict[str, Any]] = {}


def approval_for(strategy: str, d: int, regime: int, score: float) -> tuple[bool, str]:
    key = f"{strategy}:{'LONG' if d > 0 else 'SHORT'}"
    a = APPROVED.get(key)
    if not a:
        return False, "not approved (no out-of-sample evidence)"
    if a.get("regimes") and REGIMES.get(regime, "RANGE") not in a["regimes"]:
        return False, f"regime {REGIMES.get(regime)} not in the approved set"
    if score < float(a.get("min_score", 0)):
        return False, f"score {score:.0f} below the approved minimum {a['min_score']:.0f}"
    return True, "approved"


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
        effective from the next bar; time exit after max hold; funding at 00/08/16 UTC while open.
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
    def on_bar(self, s: Signal, t_open: int, o: float, h: float, l: float, c: float, dr: float) -> list[Event]:
        """One CLOSED 1m bar. 5m invalidation is checked here when the bar closes a 5m bar."""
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
            if (l <= p.entry - p.tt) if d > 0 else (h >= p.entry + p.tt):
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
        if t_close % (8 * HOUR) != 0 or s.remaining <= 0:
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
        if funding and tcl[f] % (8 * HOUR) == 0:
            fund = d * funding.get(int(tcl[f]), 0.0) * p.entry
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
    # funding at 8h bar closes while still open after that bar's exits
    fund = 0.0
    if funding:
        last_bar = exit_bar if exit_bar >= 0 else n - 1
        fb = np.flatnonzero((tcl[f:last_bar + 1] % (8 * HOUR)) == 0) + f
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
        if None in (b02, a02, b1, a1) or b02 + a02 <= 0 or b1 + a1 <= 0:
            continue
        rows.append((t, (b02 - a02) / (b02 + a02), (b1 - a1) / (b1 + a1)))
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
    for name, det in DETECTORS.items():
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
                "mfe_r": round(o.mfe_r, 3), "mae_r": round(o.mae_r, 3)})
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


def _pct(x: float | None) -> str:
    return "–" if x is None else f"{x * 100:.0f}%"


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
    S = load_settings()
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
