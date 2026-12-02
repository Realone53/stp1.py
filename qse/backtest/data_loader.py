"""Historical data from Binance's public archive (data.binance.vision), with a disk cache.

Datasets (USDT-M futures):
  klines/{SYMBOL}/{TF}       OHLCV + real taker-buy volume          (monthly + daily files)
  metrics/{SYMBOL}           5m OI, OI value, top/global L/S ratios (daily files)
  fundingRate/{SYMBOL}       funding rate history                   (monthly files)
  bookDepth/{SYMBOL}         +-1..5% depth notional snapshots       (daily, COARSE_BOOK)
  aggTrades/{SYMBOL}         aggregated trades                       (daily, large)

The S3 listing endpoint is used to enumerate *all* symbols that existed in a period,
including since-delisted ones, which lets the backtester avoid survivorship bias.
"""

from __future__ import annotations

import csv
import datetime as dt
import io
import logging
import re
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

import numpy as np

from qse.exchange.http import ssl_context
from qse.models import DerivativesSnapshot, Timeframe
from qse.utils.timeutil import DAY_MS, date_str

log = logging.getLogger(__name__)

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
