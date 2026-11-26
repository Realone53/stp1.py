"""Deterministic, collision-resistant signal identifiers."""

from __future__ import annotations

import hashlib


def signal_id(symbol: str, direction: str, strategy: str, ts: int) -> str:
    h = hashlib.blake2s(f"{symbol}|{direction}|{strategy}|{ts}".encode(), digest_size=5).hexdigest().upper()
    return f"{symbol[:-4] if symbol.endswith('USDT') else symbol}-{direction[0]}-{h}"
