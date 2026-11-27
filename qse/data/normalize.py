"""Data Normalisation: Binance WebSocket payloads -> domain models (with validation)."""

from __future__ import annotations

from qse.models import Bar, BookTicker, LiquidationEvent, Trade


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

