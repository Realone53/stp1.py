"""Rate limiting and circuit breaking for exchange access."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass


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
