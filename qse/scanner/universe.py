"""Dynamic TOP-N universe scanner.

Stage 1 (every minute, no REST cost): all active USDT perpetuals from the ``!ticker@arr``
stream, hard filters (status, contract, quote asset, excluded underlyings, listing age,
24h quote volume) and a cheap pre-rank (liquidity + range/movement).
Stage 2 (every few minutes, ~60 REST weight): 15m klines and top-of-book depth for the
best candidates -> relative volume, ATR regime, momentum (both directions), volume anomaly,
volatility expansion, *preparation* (compression with rising volume), depth and spread.
The final TOP-N uses hysteresis and a minimum tenure so the list does not churn.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from dataclasses import dataclass, field

import numpy as np

from qse.config import AppConfig
from qse.exchange.rest import BinanceRest
from qse.models import SymbolInfo
from qse.utils.mathx import clamp, cross_rank

log = logging.getLogger(__name__)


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
