"""Time helpers. Everything is UTC milliseconds."""

from __future__ import annotations

import datetime as dt
import time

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
