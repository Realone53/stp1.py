"""Exchange Manager — Binance USDT-M Futures REST client (public market data only).

Connection pooling (one aiohttp session), request-weight accounting synced with the
``X-MBX-USED-WEIGHT-1M`` header, separate limiter for /futures/data endpoints, retries with
exponential backoff + jitter, 429/418 back-off honouring Retry-After, and circuit breakers
per endpoint group so a failing endpoint never stalls the engine.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from typing import Any

import aiohttp

from qse.config import BinanceConfig
from qse.exchange.limits import CircuitBreaker, CircuitOpenError, CountLimiter, WeightLimiter
from qse.models import Bar, DerivativesSnapshot, SymbolInfo

log = logging.getLogger(__name__)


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
        self._session: aiohttp.ClientSession | None = None
        self.stats = {"requests": 0, "errors": 0, "retries": 0, "last_error": ""}
        self.server_time_offset_ms = 0

    async def session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            timeout = aiohttp.ClientTimeout(total=self.cfg.request_timeout_s)
            conn = aiohttp.TCPConnector(limit=20, ttl_dns_cache=300)
            headers = {"User-Agent": "qse-signal-engine/1.0"}
            if self.cfg.api_key:
                headers["X-MBX-APIKEY"] = self.cfg.api_key
            self._session = aiohttp.ClientSession(timeout=timeout, connector=conn, headers=headers, trust_env=True)
        return self._session

    async def close(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()

    async def get(self, path: str, params: dict[str, Any] | None = None, weight: int = 1, group: str = "market") -> Any:
        br = self.breakers[group]
        if not br.allow():
            raise CircuitOpenError(f"circuit {group} open")
        attempt = 0
        while True:
            if group == "futures_data":
                await self.fdata.acquire()
            await self.weights.acquire(weight)
            sess = await self.session()
            self.stats["requests"] += 1
            try:
                async with sess.get(self.base + path, params=params) as resp:
                    used = resp.headers.get("X-MBX-USED-WEIGHT-1M")
                    self.weights.update_from_header(int(used) if used and used.isdigit() else None)
                    if resp.status == 200:
                        data = await resp.json(content_type=None)
                        br.success()
                        return data
                    body = await resp.text()
                    if resp.status in (418, 429):
                        ra = float(resp.headers.get("Retry-After", "60" if resp.status == 418 else "5"))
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
            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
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
