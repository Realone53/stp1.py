"""Database Manager — SQLite (WAL) persistence on a dedicated thread.

All writes for one state change (signal row + event rows) happen in a single transaction,
so a crash can never leave a signal half-updated. The event loop never blocks on disk I/O.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from qse.models import SignalState, TradePlan, to_jsonable
from qse.signals.state import Exit, Signal, StateEvent
from qse.storage.serde import from_jsonable

log = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS signals (
  id TEXT PRIMARY KEY, symbol TEXT NOT NULL, direction TEXT NOT NULL, strategy TEXT NOT NULL,
  state TEXT NOT NULL, grade TEXT, score REAL, created_ts INTEGER, updated_ts INTEGER, published_ts INTEGER,
  fill_ts INTEGER, close_ts INTEGER, entry REAL, stop REAL, tp1 REAL, tp2 REAL, tp3 REAL, fill_price REAL,
  realized_r REAL, tp_hit INTEGER, telegram_msg_id INTEGER, version INTEGER, payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_signals_state ON signals(state);
CREATE INDEX IF NOT EXISTS ix_signals_symbol ON signals(symbol, created_ts);
CREATE TABLE IF NOT EXISTS signal_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT, signal_id TEXT NOT NULL, ts INTEGER NOT NULL, old_state TEXT, new_state TEXT,
  reason TEXT, data TEXT
);
CREATE INDEX IF NOT EXISTS ix_events_signal ON signal_events(signal_id);
CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT, updated_ts INTEGER);
CREATE TABLE IF NOT EXISTS health_log (ts INTEGER, component TEXT, status TEXT, detail TEXT);
"""

ACTIVE_STATES = tuple(s.value for s in SignalState if not s.is_terminal)


def signal_to_row(sig: Signal) -> dict[str, Any]:
    p = sig.plan
    tps = [t.price for t in p.targets] + [None, None, None]
    payload = {
        "plan": to_jsonable(p), "expiry_ts": sig.expiry_ts, "armed_ts": sig.armed_ts, "zone_touch_ts": sig.zone_touch_ts,
        "current_stop": sig.current_stop, "remaining": sig.remaining, "exits": to_jsonable(sig.exits), "mae_r": sig.mae_r,
        "mfe_r": sig.mfe_r, "funding_paid": sig.funding_paid, "close_reason": sig.close_reason, "meta": to_jsonable(sig.meta),
    }
    return {
        "id": sig.id, "symbol": p.symbol, "direction": p.direction.value, "strategy": p.setup.strategy, "state": sig.state.value,
        "grade": p.score.grade.value if p.score else None, "score": p.score.total if p.score else None,
        "created_ts": sig.created_ts, "updated_ts": sig.updated_ts, "published_ts": sig.published_ts, "fill_ts": sig.fill_ts,
        "close_ts": sig.close_ts, "entry": p.entry.preferred, "stop": p.stop.price, "tp1": tps[0], "tp2": tps[1], "tp3": tps[2],
        "fill_price": sig.fill_price, "realized_r": sig.realized_r, "tp_hit": sig.tp_hit, "telegram_msg_id": sig.telegram_msg_id,
        "version": sig.version, "payload": json.dumps(payload, default=str),
    }


def signal_from_row(row: sqlite3.Row) -> Signal:
    payload = json.loads(row["payload"])
    plan = from_jsonable(TradePlan, payload["plan"])
    sig = Signal(id=row["id"], plan=plan, state=SignalState(row["state"]), created_ts=row["created_ts"],
                 expiry_ts=payload["expiry_ts"], updated_ts=row["updated_ts"] or 0)
    sig.published_ts = row["published_ts"]
    sig.armed_ts = payload.get("armed_ts")
    sig.zone_touch_ts = payload.get("zone_touch_ts")
    sig.fill_ts = row["fill_ts"]
    sig.fill_price = row["fill_price"]
    sig.current_stop = payload.get("current_stop", plan.stop.price)
    sig.remaining = payload.get("remaining", 1.0)
    sig.tp_hit = row["tp_hit"] or 0
    sig.exits = [from_jsonable(Exit, e) for e in payload.get("exits", [])]
    sig.mae_r, sig.mfe_r = payload.get("mae_r", 0.0), payload.get("mfe_r", 0.0)
    sig.funding_paid = payload.get("funding_paid", 0.0)
    sig.realized_r = row["realized_r"]
    sig.close_ts = row["close_ts"]
    sig.close_reason = payload.get("close_reason", "")
    sig.telegram_msg_id = row["telegram_msg_id"]
    sig.version = row["version"] or 0
    sig.meta = payload.get("meta", {})
    return sig


class Database:
    def __init__(self, path: str) -> None:
        self.path = path
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._ex = ThreadPoolExecutor(max_workers=1, thread_name_prefix="db")
        self._conn: sqlite3.Connection | None = None
        self.stats = {"writes": 0, "errors": 0, "last_latency_ms": 0.0}

    def _connect(self) -> sqlite3.Connection:
        if self._conn is None:
            c = sqlite3.connect(self.path, check_same_thread=False, isolation_level=None)
            c.row_factory = sqlite3.Row
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("PRAGMA synchronous=NORMAL")
            c.executescript(SCHEMA)
            self._conn = c
        return self._conn

    async def _run(self, fn, *args):
        loop = asyncio.get_running_loop()
        t0 = time.perf_counter()
        try:
            return await loop.run_in_executor(self._ex, fn, *args)
        except Exception:
            self.stats["errors"] += 1
            raise
        finally:
            self.stats["last_latency_ms"] = (time.perf_counter() - t0) * 1000

    async def init(self) -> None:
        await self._run(self._connect)

    async def close(self) -> None:
        def _close():
            if self._conn is not None:
                self._conn.close()
                self._conn = None

        await self._run(_close)
        self._ex.shutdown(wait=True)

    # ------------------------------------------------------------------ signals
    def _save(self, sig: Signal, events: list[StateEvent]) -> None:
        c = self._connect()
        row = signal_to_row(sig)
        cols = ",".join(row)
        qs = ",".join("?" for _ in row)
        upd = ",".join(f"{k}=excluded.{k}" for k in row if k != "id")
        c.execute("BEGIN")
        try:
            c.execute(f"INSERT INTO signals ({cols}) VALUES ({qs}) ON CONFLICT(id) DO UPDATE SET {upd}", list(row.values()))
            for ev in events:
                c.execute("INSERT INTO signal_events (signal_id, ts, old_state, new_state, reason, data) VALUES (?,?,?,?,?,?)",
                          (sig.id, ev.ts, ev.old.value, ev.new.value, ev.reason, json.dumps(to_jsonable(ev.data), default=str)))
            c.execute("COMMIT")
        except Exception:
            c.execute("ROLLBACK")
            raise
        self.stats["writes"] += 1

    async def save_signal(self, sig: Signal, events: list[StateEvent] | None = None) -> None:
        await self._run(self._save, sig, list(events or []))

    def _load_active(self) -> list[Signal]:
        c = self._connect()
        rows = c.execute(f"SELECT * FROM signals WHERE state IN ({','.join('?' for _ in ACTIVE_STATES)})", ACTIVE_STATES).fetchall()
        out = []
        for r in rows:
            try:
                out.append(signal_from_row(r))
            except Exception:
                log.exception("could not restore signal %s", r["id"])
        return out

    async def load_active(self) -> list[Signal]:
        return await self._run(self._load_active)

    def _closed(self, since_ts: int) -> list[dict[str, Any]]:
        c = self._connect()
        rows = c.execute("SELECT * FROM signals WHERE close_ts IS NOT NULL AND close_ts >= ? AND published_ts IS NOT NULL", (since_ts,)).fetchall()
        return [dict(r) for r in rows]

    async def closed_since(self, since_ts: int) -> list[dict[str, Any]]:
        return await self._run(self._closed, since_ts)

    # ------------------------------------------------------------------ kv / health
    def _kv_set(self, k: str, v: Any) -> None:
        self._connect().execute("INSERT INTO kv (k, v, updated_ts) VALUES (?,?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v, updated_ts=excluded.updated_ts",
                                (k, json.dumps(v, default=str), int(time.time() * 1000)))

    async def kv_set(self, k: str, v: Any) -> None:
        await self._run(self._kv_set, k, v)

    def _kv_get(self, k: str) -> Any:
        r = self._connect().execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
        return json.loads(r["v"]) if r else None

    async def kv_get(self, k: str) -> Any:
        return await self._run(self._kv_get, k)

    def _health(self, component: str, status: str, detail: str) -> None:
        self._connect().execute("INSERT INTO health_log (ts, component, status, detail) VALUES (?,?,?,?)",
                                (int(time.time() * 1000), component, status, detail[:1000]))

    async def health_event(self, component: str, status: str, detail: str) -> None:
        await self._run(self._health, component, status, detail)
