"""Health Monitoring: component status, data freshness, event-loop lag, degraded mode, /health endpoint."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, Callable

from qse.config import HealthConfig

log = logging.getLogger(__name__)


def _max_rss_mb() -> float | None:
    try:
        import resource  # Unix only
    except ImportError:  # Windows
        return None
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)


class HealthMonitor:
    def __init__(self, cfg: HealthConfig) -> None:
        self.cfg = cfg
        self.providers: dict[str, Callable[[], dict[str, Any]]] = {}
        self.loop_lag_s = 0.0
        self.degraded = False
        self.degraded_reason = ""
        self.started = time.time()
        self._tasks: list[asyncio.Task] = []
        self._server: asyncio.AbstractServer | None = None
        self.on_degraded_change: list[Callable[[bool, str], None]] = []
        self.checks: list[Callable[[], tuple[bool, str]]] = []

    def register(self, name: str, fn: Callable[[], dict[str, Any]]) -> None:
        self.providers[name] = fn

    def add_check(self, fn: Callable[[], tuple[bool, str]]) -> None:
        """A check returns (healthy, reason). Any unhealthy check puts the engine in degraded mode."""
        self.checks.append(fn)

    def snapshot(self) -> dict[str, Any]:
        out: dict[str, Any] = {"uptime_s": round(time.time() - self.started), "loop_lag_s": round(self.loop_lag_s, 3),
                               "degraded": self.degraded, "degraded_reason": self.degraded_reason,
                               "max_rss_mb": _max_rss_mb()}
        for k, fn in self.providers.items():
            try:
                out[k] = fn()
            except Exception as e:
                out[k] = {"error": repr(e)[:200]}
        return out

    def evaluate(self) -> None:
        bad = []
        if self.loop_lag_s > self.cfg.max_event_loop_lag_s:
            bad.append(f"event loop lag {self.loop_lag_s:.2f}s")
        for chk in self.checks:
            try:
                ok, why = chk()
            except Exception as e:
                ok, why = False, f"check failed: {e!r}"
            if not ok:
                bad.append(why)
        now_bad = bool(bad)
        reason = "; ".join(bad)
        if now_bad != self.degraded:
            log.warning("health state change", extra={"data": {"degraded": now_bad, "reason": reason}})
            for cb in self.on_degraded_change:
                try:
                    cb(now_bad, reason)
                except Exception:
                    log.exception("degraded callback failed")
        self.degraded, self.degraded_reason = now_bad, reason

    async def _lag_loop(self) -> None:
        while True:
            t0 = time.monotonic()
            await asyncio.sleep(1.0)
            self.loop_lag_s = max(0.0, time.monotonic() - t0 - 1.0)

    async def _log_loop(self) -> None:
        while True:
            await asyncio.sleep(self.cfg.log_interval_s)
            self.evaluate()
            log.info("health", extra={"data": self.snapshot()})

    async def start(self) -> None:
        self._tasks = [asyncio.create_task(self._lag_loop(), name="health-lag"), asyncio.create_task(self._log_loop(), name="health-log")]
        if self.cfg.http_enabled:
            try:
                self._server = await asyncio.start_server(self._handle_http, self.cfg.host, self.cfg.port)
                log.info("health endpoint", extra={"data": {"url": f"http://{self.cfg.host}:{self.cfg.port}/health"}})
            except OSError as e:
                log.warning("health endpoint not started", extra={"data": {"error": repr(e)}})

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _handle_http(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Minimal HTTP/1.1 handler: GET /health -> JSON (503 when degraded)."""
        try:
            line = await asyncio.wait_for(reader.readline(), 5.0)
            while True:  # drain request headers
                h = await asyncio.wait_for(reader.readline(), 5.0)
                if h in (b"\r\n", b"\n", b""):
                    break
            parts = line.decode("latin-1").split()
            if len(parts) >= 2 and parts[0] == "GET" and parts[1].split("?")[0] in ("/health", "/"):
                body = json.dumps(self.snapshot(), default=str).encode()
                status = "503 Service Unavailable" if self.degraded else "200 OK"
            else:
                body, status = b'{"error": "not found"}', "404 Not Found"
            writer.write(f"HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n"
                         f"Connection: close\r\n\r\n".encode() + body)
            await writer.drain()
        except (asyncio.TimeoutError, ConnectionError, OSError):
            pass  # client went away; nothing to answer
        finally:
            writer.close()
