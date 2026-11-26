"""Telegram Manager — async delivery with rate limiting, retries and message editing.

* One worker drains an outbox queue; per-chat minimum interval (Telegram allows ~1 msg/s per
  chat, 20/min per group) and global back-off on 429 ``retry_after``.
* sendMessage / editMessageText / reply_to_message_id; message ids are returned to the caller
  so status updates edit the original signal message.
* Network/Telegram failures never propagate into the engine; they are logged and retried
  with exponential back-off, then dropped (and counted) after ``max_attempts``.
* ``dry_run`` logs the rendered message instead of sending it.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from dataclasses import dataclass, field
from typing import Any

import aiohttp

from qse.config import TelegramConfig

log = logging.getLogger(__name__)


@dataclass
class OutMsg:
    method: str
    payload: dict[str, Any]
    future: asyncio.Future | None = None
    attempts: int = 0
    created: float = field(default_factory=time.monotonic)


class TelegramManager:
    def __init__(self, cfg: TelegramConfig) -> None:
        self.cfg = cfg
        self.q: asyncio.Queue[OutMsg] = asyncio.Queue()
        self._session: aiohttp.ClientSession | None = None
        self._task: asyncio.Task | None = None
        self._last_sent: dict[str, float] = {}
        self._pause_until = 0.0
        self.stats = {"sent": 0, "edited": 0, "failed": 0, "dropped": 0, "queue": 0}
        self._dry_id = 0

    @property
    def enabled(self) -> bool:
        return self.cfg.enabled and (self.cfg.dry_run or bool(self.cfg.bot_token and self.cfg.chat_id))

    async def start(self) -> None:
        if self.enabled and self._task is None:
            self._task = asyncio.create_task(self._worker(), name="telegram")

    async def stop(self, drain_s: float = 5.0) -> None:
        t0 = time.monotonic()
        while not self.q.empty() and time.monotonic() - t0 < drain_s:
            await asyncio.sleep(0.1)
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        if self._session is not None and not self._session.closed:
            await self._session.close()

    # ------------------------------------------------------------------ public API
    def send(self, text: str, chat_id: str | None = None, reply_to: int | None = None) -> asyncio.Future:
        payload: dict[str, Any] = {"chat_id": chat_id or self.cfg.chat_id, "text": text, "parse_mode": "HTML",
                                   "disable_web_page_preview": True}
        if reply_to:
            payload["reply_to_message_id"] = reply_to
            payload["allow_sending_without_reply"] = True
        return self._enqueue("sendMessage", payload)

    def edit(self, message_id: int, text: str, chat_id: str | None = None) -> asyncio.Future:
        payload = {"chat_id": chat_id or self.cfg.chat_id, "message_id": message_id, "text": text, "parse_mode": "HTML",
                   "disable_web_page_preview": True}
        return self._enqueue("editMessageText", payload)

    def admin(self, text: str) -> None:
        if self.cfg.admin_chat_id:
            self.send(text, chat_id=self.cfg.admin_chat_id)

    def _enqueue(self, method: str, payload: dict[str, Any]) -> asyncio.Future:
        fut: asyncio.Future = asyncio.get_event_loop().create_future()
        if not self.enabled:
            fut.set_result(None)
            return fut
        self.q.put_nowait(OutMsg(method, payload, fut))
        self.stats["queue"] = self.q.qsize()
        return fut

    # ------------------------------------------------------------------ worker
    async def _http(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=self.cfg.timeout_s), trust_env=True)
        return self._session

    async def _worker(self) -> None:
        while True:
            m = await self.q.get()
            self.stats["queue"] = self.q.qsize()
            chat = str(m.payload.get("chat_id"))
            wait = max(self._pause_until - time.monotonic(), self._last_sent.get(chat, 0.0) + self.cfg.min_interval_s - time.monotonic())
            if wait > 0:
                await asyncio.sleep(wait)
            try:
                res = await self._call(m)
                self._last_sent[chat] = time.monotonic()
                if m.future is not None and not m.future.done():
                    m.future.set_result(res)
            except _Retry as r:
                m.attempts += 1
                if m.attempts >= self.cfg.max_attempts:
                    self.stats["dropped"] += 1
                    log.error("telegram message dropped", extra={"data": {"method": m.method, "error": r.reason}})
                    if m.future is not None and not m.future.done():
                        m.future.set_result(None)
                else:
                    delay = r.after if r.after else min(60.0, 2 ** m.attempts) * (0.5 + random.random())
                    asyncio.get_event_loop().call_later(delay, self.q.put_nowait, m)

    async def _call(self, m: OutMsg) -> Any:
        if self.cfg.dry_run:
            self._dry_id += 1
            log.info("telegram dry-run", extra={"data": {"method": m.method, "text": m.payload.get("text", "")[:4000]}})
            return self._dry_id if m.method == "sendMessage" else True
        url = f"{self.cfg.api_base}/bot{self.cfg.bot_token}/{m.method}"
        try:
            sess = await self._http()
            async with sess.post(url, json=m.payload) as resp:
                data = await resp.json(content_type=None)
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
            self.stats["failed"] += 1
            raise _Retry(repr(e)[:150])
        if data.get("ok"):
            if m.method == "sendMessage":
                self.stats["sent"] += 1
                return int(data["result"]["message_id"])
            self.stats["edited"] += 1
            return True
        code = data.get("error_code")
        desc = str(data.get("description", ""))
        if code == 429:
            after = float((data.get("parameters") or {}).get("retry_after", 5))
            self._pause_until = time.monotonic() + after
            raise _Retry("429", after)
        if m.method == "editMessageText" and "message is not modified" in desc:
            return True
        if code and 400 <= int(code) < 500:
            # permanent error (bad chat id, message to edit not found...): do not retry forever
            self.stats["failed"] += 1
            log.error("telegram rejected request", extra={"data": {"method": m.method, "code": code, "description": desc[:200]}})
            if m.method == "editMessageText" and "message to edit not found" in desc:
                return False
            return None
        self.stats["failed"] += 1
        raise _Retry(f"{code}: {desc[:120]}")


class _Retry(Exception):
    def __init__(self, reason: str, after: float = 0.0) -> None:
        super().__init__(reason)
        self.reason = reason
        self.after = after
