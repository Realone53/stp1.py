"""Health Monitoring: component status, data freshness, event-loop lag, degraded mode, /health endpoint."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, Callable

from aiohttp import web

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
        self._runner: web.AppRunner | None = None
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
            app = web.Application()
            app.router.add_get("/health", self._http_health)
            self._runner = web.AppRunner(app, access_log=None)
            await self._runner.setup()
            site = web.TCPSite(self._runner, self.cfg.host, self.cfg.port)
            try:
                await site.start()
                log.info("health endpoint", extra={"data": {"url": f"http://{self.cfg.host}:{self.cfg.port}/health"}})
            except OSError as e:
                log.warning("health endpoint not started", extra={"data": {"error": repr(e)}})

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        if self._runner is not None:
            await self._runner.cleanup()

    async def _http_health(self, request: web.Request) -> web.Response:
        snap = self.snapshot()
        return web.json_response(snap, status=503 if self.degraded else 200, dumps=lambda o: json.dumps(o, default=str))
