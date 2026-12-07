"""Tests for stp5m.py (single-file 5m engine). No network: Binance and Telegram are replaced by local fakes.

Covers: every built-in selftest check, a larger state machine / simulator equivalence run, universe
selection, the approvals writer, .env / secrets.json handling, the Telegram check command, the absence of order code, and a live-engine end-to-end run
(WebSocket klines + depth -> 5m analysis -> planner -> state machine -> Telegram -> SQLite) including a
WebSocket drop, a REST gap backfill and a restart in the middle of a trade without any resend.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import re
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import stp5m as m  # noqa: E402


# ----------------------------------------------------------------------------- built-in checks
@pytest.mark.parametrize("name,fn", m.SELFTESTS, ids=[n for n, _ in m.SELFTESTS])
def test_selftest_check(name, fn, tmp_path):
    import inspect
    msg = fn(tmp_path) if "tmp" in inspect.signature(fn).parameters else fn()
    assert isinstance(msg, str) and msg


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_machine_equals_simulator_many_cases(seed):
    assert "random cases" in m._st_equivalence(1500, seed)


# ----------------------------------------------------------------------------- safety properties
def test_no_order_placing_code():
    src = (ROOT / "stp5m.py").read_text(encoding="utf-8")
    for pat in (r"/fapi/v1/order", r"/fapi/v1/batchOrders", r"/fapi/v1/leverage", r"/fapi/v2/account",
                r"/fapi/v1/listenKey", r"hmac\.new", r"signature="):
        assert not re.search(pat, src), f"order / account code found: {pat}"
    # the API key is never sent anywhere
    assert "X-MBX-APIKEY" not in src


def test_env_file_keeps_other_secrets_and_names(tmp_path, monkeypatch):
    env = tmp_path / ".env"
    env.write_text("# my settings\nQSE_TELEGRAM_BOT_TOKEN=old\nBINANCE_API_KEY=keepme\nOTHER=1\n")
    name = m._env_name(m._SECRET_ENV[("telegram", "bot_token")], env)
    assert name == "QSE_TELEGRAM_BOT_TOKEN"            # the user's existing variable name is kept
    m.update_env_file({name: "new"}, env)
    txt = env.read_text()
    assert "QSE_TELEGRAM_BOT_TOKEN=new" in txt and "BINANCE_API_KEY=keepme" in txt and "OTHER=1" in txt
    assert "# my settings" in txt
    assert m._env_name(m._SECRET_ENV[("telegram", "chat_id")], env) == "TELEGRAM_CHAT_ID"
    assert m.mask("1234567890:ABCDEFG") == "1234…FG"


def test_settings_overrides_and_secret_env(tmp_path, monkeypatch):
    cfg = tmp_path / "c.json"
    cfg.write_text(json.dumps({"universe": {"top_n": 12}, "engine": {"max_active": 3}, "telegram": {"send_unapproved": True}}))
    env = tmp_path / ".env"
    env.write_text("TELEGRAM_BOT_TOKEN=abc\nTELEGRAM_CHAT_ID=-1\n")
    _clean_env(monkeypatch)
    S = m.load_settings(cfg, env, tmp_path / "no-secrets.json")
    assert S.universe.top_n == 12 and S.engine.max_active == 3 and S.telegram.send_unapproved is True
    assert S.telegram.bot_token == "abc" and S.telegram.chat_id == "-1"
    assert "bot_token" not in json.dumps(m.job_settings(S))   # credentials never reach worker processes / reports


def _clean_env(monkeypatch):
    """Remove every credential variable for this test and restore the original state afterwards."""
    for k in sorted(m.SECRET_NAMES) + ["BINANCE_API_SECRET"]:
        monkeypatch.setenv(k, "x")        # registers the original value (or absence) for restore
        monkeypatch.delenv(k)


def _write_secrets(path, **kv):
    path.write_text(json.dumps(kv), encoding="utf-8")
    return path


def test_secrets_json_precedence_and_ignored_keys(tmp_path, monkeypatch):
    import os
    _clean_env(monkeypatch)
    sec = _write_secrets(tmp_path / "secrets.json", BINANCE_API_KEY="pubkey", BINANCE_API_SECRET="never-load-me",
                         TELEGRAM_BOT_TOKEN="111:from-json", TELEGRAM_CHAT_ID=-100123)
    env = tmp_path / ".env"
    env.write_text("QSE_TELEGRAM_BOT_TOKEN=222:from-dotenv\nTELEGRAM_ADMIN_CHAT_ID=55\n")
    S = m.load_settings(None, env, sec)
    assert S.telegram.bot_token == "111:from-json"           # secrets.json beats .env, even the QSE_ name there
    assert S.telegram.chat_id == "-100123"                   # a number in JSON becomes the chat id string
    assert S.telegram.admin_chat_id == "55"                  # .env still fills what secrets.json does not have
    assert S.binance.api_key == "pubkey"
    assert "BINANCE_API_SECRET" not in os.environ            # unknown keys are never loaded
    assert m.ignored_secret_keys(sec) == ["BINANCE_API_SECRET"]
    assert m.credential_source("telegram", "bot_token") == "secrets.json (TELEGRAM_BOT_TOKEN)"
    assert m.credential_source("telegram", "admin_chat_id") == ".env (TELEGRAM_ADMIN_CHAT_ID)"
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "333:from-environment")
    S = m.load_settings(None, env, sec)
    assert S.telegram.bot_token == "333:from-environment"    # a real environment variable wins over both files
    assert m.credential_source("telegram", "bot_token") == "environment (TELEGRAM_BOT_TOKEN)"
    bad = tmp_path / "bad.json"
    bad.write_text("{not json")
    with pytest.raises(ValueError, match="not valid JSON"):
        m.load_settings(None, None, bad)


def test_update_secrets_json_keeps_other_keys_and_names(tmp_path):
    import os
    import stat
    sec = _write_secrets(tmp_path / "secrets.json", QSE_TELEGRAM_BOT_TOKEN="old", BINANCE_API_SECRET="keep",
                         BINANCE_API_KEY="keep2", extra={"a": 1})
    name = m._json_name(m._SECRET_ENV[("telegram", "bot_token")], sec)
    assert name == "QSE_TELEGRAM_BOT_TOKEN"
    assert m._json_name(m._SECRET_ENV[("telegram", "chat_id")], sec) == "TELEGRAM_CHAT_ID"
    m.update_secrets_json({name: "new", "TELEGRAM_CHAT_ID": "-5"}, sec)
    data = json.loads(sec.read_text())
    assert data == {"QSE_TELEGRAM_BOT_TOKEN": "new", "BINANCE_API_SECRET": "keep", "BINANCE_API_KEY": "keep2",
                    "extra": {"a": 1}, "TELEGRAM_CHAT_ID": "-5"}
    if os.name == "posix":
        assert stat.S_IMODE(sec.stat().st_mode) == 0o600
    assert not list(tmp_path.glob("*.tmp"))


class FakeTelegramAPI:
    """Bot API stand-in for getMe / getChat / getChatMember / sendMessage and the Binance ping."""

    def __init__(self, chat_type="supergroup", status="administrator", can_post=None, ping_status=200,
                 token_ok=True):
        self.chat_type, self.status, self.can_post = chat_type, status, can_post
        self.ping_status, self.token_ok = ping_status, token_ok
        self.calls: list[str] = []
        self.sent: list[dict] = []

    def __call__(self, url, method="GET", body=None, headers=None, timeout=10.0):
        name = url.split("?")[0].rsplit("/", 1)[-1]
        self.calls.append(name)
        if name == "ping":
            return self.ping_status, {}, b"{}"
        if not self.token_ok:
            return 401, {}, json.dumps({"ok": False, "description": "Unauthorized"}).encode()
        res: dict = {"getMe": {"id": 42, "is_bot": True, "username": "testbot"},
                     "getChat": {"id": -100, "type": self.chat_type, "title": "Test group"},
                     "getChatMember": {"status": self.status, **({"can_post_messages": self.can_post}
                                                                 if self.can_post is not None else {})}}.get(name)
        if name == "sendMessage":
            self.sent.append(json.loads(body))
            res = {"message_id": 777}
        if res is None:
            return 404, {}, b'{"ok": false, "description": "Not Found"}'
        return 200, {}, json.dumps({"ok": True, "result": res}).encode()


def test_telegram_check_read_only(monkeypatch):
    ts = m.TelegramSettings(bot_token="123456:SECRETTOKEN", chat_id="-100")
    api = FakeTelegramAPI()
    r = m.telegram_check(ts, api)
    assert r["ok"] and r["bot"] == "@testbot" and r["chat_type"] == "supergroup" and r["can_post"] is True
    assert api.calls == ["getMe", "getChat", "getChatMember"] and not api.sent      # nothing is sent
    r = m.telegram_check(ts, FakeTelegramAPI(chat_type="channel", status="administrator", can_post=False))
    assert not r["ok"] and "yazamaz" in r["error"]
    assert m.telegram_check(ts, FakeTelegramAPI(chat_type="channel", status="administrator", can_post=True))["ok"]
    assert not m.telegram_check(ts, FakeTelegramAPI(chat_type="channel", status="member"))["ok"]
    assert m.telegram_check(ts, FakeTelegramAPI(chat_type="group", status="member"))["ok"]
    assert not m.telegram_check(ts, FakeTelegramAPI(status="left"))["ok"]
    r = m.telegram_check(ts, FakeTelegramAPI(token_ok=False))
    assert not r["ok"] and "401" in r["error"] and "SECRETTOKEN" not in r["error"]

    def net_down(url, method="GET", body=None, headers=None, timeout=10.0):
        raise m.HttpError(f"{method} {m.redact_url(url)}: timed out")
    r = m.telegram_check(ts, net_down)
    assert not r["ok"] and "SECRETTOKEN" not in r["error"] and "bot***" in r["error"]
    assert not m.telegram_check(m.TelegramSettings(), api)["ok"]


@pytest.mark.parametrize("ping,rc", [(200, 0), (451, 1)])
def test_cmd_check_with_secrets_file_and_test_message(tmp_path, monkeypatch, capsys, ping, rc):
    _clean_env(monkeypatch)
    monkeypatch.setattr(m, "ENV_FILE", tmp_path / ".env")
    sec = _write_secrets(tmp_path / "secrets.json", BINANCE_API_KEY="pubkey-123456", BINANCE_API_SECRET="sec-ret-value",
                         TELEGRAM_BOT_TOKEN="987654:VERYSECRETTOKEN", TELEGRAM_CHAT_ID="-100777")
    api = FakeTelegramAPI(ping_status=ping)
    monkeypatch.setattr(m, "http_request", api)
    assert m.main(["--secrets", str(sec), "check"]) == rc
    out = capsys.readouterr().out
    assert "secrets.json (TELEGRAM_BOT_TOKEN)" in out and "BINANCE_API_SECRET" in out and "@testbot" in out
    for secret in ("VERYSECRETTOKEN", "sec-ret-value", "pubkey-123456", "-100777"):
        assert secret not in out                              # values are only ever shown masked
    assert not api.sent                                       # check alone sends nothing
    assert m.main(["--secrets", str(sec), "check", "--send-test"]) == rc
    out = capsys.readouterr().out
    assert len(api.sent) == 1 and api.sent[0]["chat_id"] == "-100777" and "test" in api.sent[0]["text"]
    assert "message_id 777" in out and "VERYSECRETTOKEN" not in out
    assert m.main(["--secrets", str(tmp_path / "missing.json"), "check"]) == 2


def test_setup_writes_into_secrets_json_when_present(tmp_path, monkeypatch):
    _clean_env(monkeypatch)
    monkeypatch.setattr(m, "ENV_FILE", tmp_path / ".env")
    sec = _write_secrets(tmp_path / "secrets.json", TELEGRAM_BOT_TOKEN="1:old", TELEGRAM_CHAT_ID="-1",
                         BINANCE_API_SECRET="untouched")
    monkeypatch.setattr("getpass.getpass", lambda prompt="": "2:new")
    answers = iter(["-2", "h"])
    monkeypatch.setattr("builtins.input", lambda prompt="": next(answers))
    monkeypatch.setattr(m, "http_request", FakeTelegramAPI())
    assert m.main(["--secrets", str(sec), "setup"]) == 0
    data = json.loads(sec.read_text())
    assert data == {"TELEGRAM_BOT_TOKEN": "2:new", "TELEGRAM_CHAT_ID": "-2", "BINANCE_API_SECRET": "untouched"}
    assert not (tmp_path / ".env").exists()                   # .env is not created next to secrets.json


# ----------------------------------------------------------------------------- universe
def _info(symbols):
    return {"symbols": [
        {"symbol": s, "contractType": ct, "quoteAsset": "USDT", "status": "TRADING", "underlyingType": ut,
         "onboardDate": ob, "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.01"}]}
        for s, ct, ut, ob in symbols]}


def test_universe_selection_rules():
    now = 1_800_000_000_000
    info = _info([("AAAUSDT", "PERPETUAL", "COIN", 0), ("BBBUSDT", "PERPETUAL", "COIN", 0),
                  ("CCCUSDT", "PERPETUAL", "COIN", now - 3 * m.DAY),        # listed 3 days ago
                  ("TSLAUSDT", "TRADIFI_PERPETUAL", "EQUITY", 0),
                  ("XAUUSDT", "PERPETUAL", "COMMODITY", 0),
                  ("DDDUSDT", "PERPETUAL", "COIN", 0), ("EEEUSDT", "PERPETUAL", "COIN", 0),
                  ("SAMSUNGUSDT", "PERPETUAL", "COIN", 0)])
    us = m.UniverseSettings(top_n=2, keep_rank=3, max_spread_bps=8.0, min_quote_volume=1e6)
    elig = m.eligible_symbols(info, us, set(m.ResearchSettings().tradfi), now)
    assert set(elig) == {"AAAUSDT", "BBBUSDT", "DDDUSDT", "EEEUSDT"}
    tick = [{"symbol": s, "quoteVolume": str(v), "highPrice": "11", "lowPrice": "10"}
            for s, v in (("AAAUSDT", 5e8), ("BBBUSDT", 4e8), ("DDDUSDT", 3e8), ("EEEUSDT", 9e8))]
    books = [{"symbol": "AAAUSDT", "bidPrice": "10", "askPrice": "10.001"},
             {"symbol": "BBBUSDT", "bidPrice": "10", "askPrice": "10.001"},
             {"symbol": "DDDUSDT", "bidPrice": "10", "askPrice": "10.001"},
             {"symbol": "EEEUSDT", "bidPrice": "10", "askPrice": "10.05"}]       # 50 bps spread: too costly
    members, info_rows = m.select_universe(elig, tick, books, us, [])
    assert members == ["AAAUSDT", "BBBUSDT"]
    # hysteresis: DDD stays while ranked within keep_rank even when BBB is now bigger
    members2, _ = m.select_universe(elig, tick, books, us, ["DDDUSDT"])
    assert members2 == ["DDDUSDT", "AAAUSDT"]


# ----------------------------------------------------------------------------- approvals writer
def _fake_result(approved: bool) -> dict[str, Any]:
    def mm(n, avg):
        return {"filled": n, "win_rate": 0.55, "avg_r": avg, "ci95": [0.01, 0.2], "signals_per_day": 1.0}
    strategies = {}
    for name in m.DETECTORS:
        for d in ("LONG", "SHORT"):
            ok = approved and name == "fvg_retest" and d == "LONG"
            strategies[f"{name}:{d}"] = {
                "approved": ok, "fails": [] if ok else ["no regime"],
                "selection": {"eligible": ok, "regimes": ["RANGE"], "min_score": 60.0} if ok else {"eligible": False},
                "holdout": mm(150, 0.12) if ok else None, "holdout_all": mm(300, -0.05),
                "halves": (mm(70, 0.1), mm(80, 0.14)) if ok else None, "walk_forward": {"avg_r": 0.05, "filled": 200}}
    return {"period": {"start": "2026-03-01", "split": "2026-08-01", "end": "2026-12-01", "mid": "2026-10-01",
                       "wf_start": "2026-06-01"}, "strategies": strategies}


def test_write_approvals_roundtrip(tmp_path):
    copy = tmp_path / "stp5m_copy.py"
    copy.write_text((ROOT / "stp5m.py").read_text(encoding="utf-8"), encoding="utf-8")
    n = m.write_approvals(_fake_result(True), copy)
    assert n == 1
    spec = importlib.util.spec_from_file_location("stp5m_copy", copy)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["stp5m_copy"] = mod            # dataclasses resolve annotations through sys.modules
    try:
        spec.loader.exec_module(mod)
    finally:
        sys.modules.pop("stp5m_copy", None)
    assert mod.APPROVED["fvg_retest:LONG"]["min_score"] == 60.0 and mod.APPROVALS_PERIOD == "2026-08-01 .. 2026-12-01"
    assert mod.approval_for("fvg_retest", 1, 0, 65.0)[0]
    assert not mod.approval_for("fvg_retest", 1, 2, 65.0)[0]          # regime outside the approved set
    assert not mod.approval_for("fvg_retest", 1, 0, 55.0)[0]          # score below the approved minimum
    assert not mod.approval_for("fvg_retest", -1, 0, 90.0)[0]         # other direction not approved
    assert mod.STRATEGY_EVIDENCE["sweep_reclaim:LONG"]["n"] == 300
    # a second write (no approvals) replaces the block, the rest of the file is unchanged
    assert m.write_approvals(_fake_result(False), copy) == 0
    src = copy.read_text(encoding="utf-8")
    assert len(re.findall(r"^APPROVALS_PERIOD = ", src, re.M)) == 1 and "def approval_for(" in src
    assert len(re.findall(r"^APPROVED: dict", src, re.M)) == 1
    assert len(src.splitlines()) > 5000


# ----------------------------------------------------------------------------- portfolio replay
def test_portfolio_replay_rules():
    E = m.EngineSettings(max_active=2, max_per_direction=1, cooldown_after_stop_min=30)

    def rec(sym, t, d, score, pub_after, end_after, reason="TP1", filled=True):
        return {"symbol": sym, "t": t, "dir": d, "score": score, "published": True, "publish_t": t + pub_after,
                "filled": filled, "final_state": "CLOSED", "exit_t": t + end_after, "reason": reason, "r": 1.0,
                "fill_t": t + pub_after + 1, "tp_hits": 1, "fees_r": 0.1, "funding_r": 0.0}
    M = m.MIN1
    recs = [rec("A", 0, 1, 50, M, 30 * M, reason="stop loss"), rec("A", 0, 1, 70, M, 20 * M),   # same bar: best score
            rec("B", 0, 1, 60, 2 * M, 10 * M),        # second LONG while one is live: dropped at publication
            rec("C", 0, -1, 60, 2 * M, 10 * M),       # SHORT fits
            rec("D", 5 * M, -1, 60, M, 10 * M),        # max_active reached
            rec("A", 25 * M, 1, 80, M, 30 * M)]        # A is free again after its first signal ended
    out = m.portfolio_replay(recs, E, 0, 10 ** 9, lambda x: True)
    got = [(x["symbol"], x["t"], x["score"]) for x in out]
    assert got == [("A", 0, 70), ("C", 0, 60), ("A", 25 * M, 80)], got


# ----------------------------------------------------------------------------- live engine end-to-end
T_TEST = "TESTUSDT"


class FakeRest:
    """Binance REST stand-in serving closed bars of a synthetic series up to the fake clock."""

    def __init__(self, data: dict[str, m.Bars], now):
        self.data = data
        self.now = now
        self.used = 0
        self.calls: dict[str, int] = defaultdict(int)
        self.depth_id = 1000

    def rows(self, sym, tf, start=None, end=None, limit=1500):
        b = self.data[sym] if tf == m.MIN1 else self.data[sym].aggregate(tf)
        now = self.now()
        out = []
        for k in range(len(b)):
            t = int(b.t[k])
            if t + tf > now:
                break
            if start is not None and t < start:
                continue
            if end is not None and t > end:
                break
            out.append([t, str(b.o[k]), str(b.h[k]), str(b.l[k]), str(b.c[k]), str(b.v[k]), t + tf - 1, str(b.qv[k]),
                        int(b.n[k]), str(b.tbv[k]), str(b.tbq[k]), "0"])
        return out[:limit] if start is not None else out[-limit:]

    async def exchange_info(self):
        return _info([(s, "PERPETUAL", "COIN", 0) for s in self.data])

    async def tickers_24h(self):
        return [{"symbol": s, "quoteVolume": "1e9", "highPrice": "1", "lowPrice": "1"} for s in self.data]

    async def book_tickers(self):
        out = []
        for s in self.data:
            c = float(self.data[s].c[-1])
            out.append({"symbol": s, "bidPrice": str(c), "askPrice": str(c * 1.0001)})
        return out

    async def premium_index(self):
        return []

    async def futures_data(self, path, symbol, limit=30, end=None):
        self.calls["futures_data"] += 1
        return []

    async def klines(self, symbol, interval, limit=500, start=None, end=None):
        self.calls["klines"] += 1
        tf = {"1m": m.MIN1, "5m": m.MIN5, "15m": m.MIN15, "1h": m.HOUR}[interval]
        return self.rows(symbol, tf, start, end, limit)

    async def klines_range(self, symbol, interval, start, end):
        self.calls["klines_range_" + interval] += 1
        tf = {"1m": m.MIN1, "5m": m.MIN5, "15m": m.MIN15, "1h": m.HOUR}[interval]
        return self.rows(symbol, tf, start, end, 10 ** 9)

    async def depth(self, symbol, limit=1000):
        self.calls["depth"] += 1
        k = int(np.searchsorted(self.data[symbol].t, self.now() - m.MIN1, side="right")) - 1
        c = float(self.data[symbol].c[max(k, 0)])
        tick = 0.01 if c < 1000 else 0.1
        bids = [[f"{c - tick * j:.2f}", "5"] for j in range(1, 400)]
        asks = [[f"{c + tick * j:.2f}", "5"] for j in range(0, 400)]
        return {"lastUpdateId": self.depth_id, "bids": bids, "asks": asks}

    async def open_interest_hist(self, symbol, limit=500):
        return []

    async def funding_history(self, symbol, limit=100):
        return []


class FakeWS:
    def __init__(self, q: asyncio.Queue, hub):
        self.q, self.hub, self.closed = q, hub, False

    async def recv(self):
        item = await self.q.get()
        if item == "CLOSE":
            self.closed = True
            raise m.WSClosed("test: connection dropped")
        return json.dumps(item)

    async def send_text(self, text):
        self.hub.sent.append(json.loads(text))

    async def close(self, code=1000):
        self.closed = True


class Hub:
    def __init__(self):
        self.q: dict[str, asyncio.Queue] = {}
        self.connects: dict[str, int] = defaultdict(int)
        self.sent: list[Any] = []

    async def connect(self, url: str):
        kind = "market" if url.startswith("fake://market") else "public"
        self.connects[kind] += 1
        self.q[kind] = asyncio.Queue()
        return FakeWS(self.q[kind], self)

    def push(self, kind: str, stream: str, data: Any) -> None:
        if kind in self.q:
            self.q[kind].put_nowait({"stream": stream, "data": data} if data != "CLOSE" else "CLOSE")


class FakeTelegramHTTP:
    def __init__(self):
        self.messages: list[dict[str, Any]] = []

    def __call__(self, url, method, body, headers, timeout):
        p = json.loads(body)
        self.messages.append(p)
        return 200, {}, json.dumps({"ok": True, "result": {"message_id": 100 + len(self.messages)}}).encode()


class FakeDetector(m.Detector):
    name, family = "fake_test", "continuation"
    expiry_bars = 12

    def __init__(self, t_det: int):
        self.t_det = t_det

    def detect(self, F, idxs):
        out = []
        if F.symbol != T_TEST:
            return out
        for i in idxs:
            if int(F.tc[i]) != self.t_det:
                continue
            a, c = float(F.atr[i]), float(F.c[i])
            ideal = c - 0.6 * a
            st = self.make(F, 1, int(i), (ideal - 0.1 * a, ideal + 0.1 * a), ideal, ideal - 3.0 * a, ideal - 3.5 * a,
                           [(ideal + 5.0 * a, "test target A"), (ideal + 8.0 * a, "test target B")], 0.8,
                           "fake test setup", [])
            if st:
                out.append(st)
        return out


def _bar(t, o, h, l, c, v=100.0):
    return {"t": t, "o": o, "h": h, "l": l, "c": c, "v": v, "qv": v * c, "n": 10.0, "tbv": v * 0.5, "tbq": v * c * 0.5}


def _append(b: m.Bars, row: dict[str, float]) -> m.Bars:
    return b.concat(m.Bars(m.MIN1, {k: np.array([row[k]], float if k != "t" else np.int64) for k in m.BAR_FIELDS}))


def _ws_kline(sym, row):
    return {"e": "kline", "s": sym, "k": {"t": int(row["t"]), "T": int(row["t"]) + m.MIN1 - 1, "s": sym, "i": "1m",
                                         "o": str(row["o"]), "h": str(row["h"]), "l": str(row["l"]), "c": str(row["c"]),
                                         "v": str(row["v"]), "n": 10, "x": True, "q": str(row["qv"]),
                                         "V": str(row["tbv"]), "Q": str(row["tbq"])}}


async def _until(cond, timeout=20.0):
    t0 = asyncio.get_running_loop().time()
    while not cond():
        if asyncio.get_running_loop().time() - t0 > timeout:
            raise AssertionError("timeout waiting for the engine")
        await asyncio.sleep(0.02)


def _settings(db: Path) -> m.Settings:
    S = m.Settings()
    S.binance.ws_market_url, S.binance.ws_public_url = "fake://market", "fake://public"
    S.telegram.bot_token, S.telegram.chat_id, S.telegram.min_interval_s = "TEST", "-100", 0.0
    S.universe.top_n, S.universe.min_quote_volume, S.universe.refresh_min = 2, 1.0, 600.0
    S.engine.history_5m, S.engine.history_15m, S.engine.history_1h, S.engine.history_1m = 600, 200, 60, 300
    S.engine.db_path = str(db)
    S.quality.daily_report = False                           # tested on its own (test_stp5m_adaptive.py)
    S.quality.policy = "adaptive"                            # these tests drive the pattern detectors
    S.flow.enabled = False                                   # the flow engine is tested in test_stp5m_flow.py
    return S


def test_live_engine_end_to_end(tmp_path, monkeypatch):
    start = 1_780_012_800_000
    hist_end = start + 3 * m.DAY
    btc = m.synthetic_1m(3.2, seed=31, start=start, price=60000.0)
    alt = m.synthetic_1m(3.2, seed=32, start=start, price=50.0)
    data = {"BTCUSDT": btc.slice(0, int(np.searchsorted(btc.t, hist_end + 3 * m.MIN5))),
            T_TEST: alt.slice(0, int(np.searchsorted(alt.t, hist_end + 3 * m.MIN5)))}
    clock = {"t": hist_end + 1000}
    t_det = hist_end + 3 * m.MIN5
    monkeypatch.setattr(m, "DETECTORS", {"fake_test": FakeDetector(t_det)})
    monkeypatch.setattr(m, "APPROVED", {"fake_test:LONG": {"regimes": list(m.REGIMES.values()), "min_score": 0.0}})
    monkeypatch.setattr(m, "STRATEGY_EVIDENCE", {"fake_test:LONG": {"n": 150, "win": 0.5, "avg_r": 0.1,
                                                                     "ci": [0.01, 0.2], "approved": True}})
    monkeypatch.setattr(m, "target_levels", lambda F, i, d, entry, hints, only_hints=False: list(hints))
    tg_http = FakeTelegramHTTP()

    async def phase_a():
        hub = Hub()
        S = _settings(tmp_path / "e2e.sqlite3")
        S.quality.policy = "approved"
        rest = FakeRest(data, lambda: clock["t"])
        eng = m.LiveEngine(S, rest=rest, tg=m.Telegram(S.telegram, http=tg_http), connect=hub.connect,
                           clock=lambda: clock["t"])
        task = asyncio.create_task(eng.run())
        await _until(lambda: hub.connects["market"] >= 1 and hub.connects["public"] >= 1)
        assert eng.members == ["BTCUSDT", T_TEST] or set(eng.members) == {"BTCUSDT", T_TEST}
        # order books: buffered events + REST snapshot
        u = {"BTCUSDT": 1000, T_TEST: 1000}

        def depth_event(sym):
            ev = {"e": "depthUpdate", "s": sym, "E": clock["t"], "U": u[sym] - 1, "u": u[sym] + 1, "pu": u[sym] - 2,
                  "b": [], "a": []}
            u[sym] += 2
            return ev
        for sym in ("BTCUSDT", T_TEST):
            hub.push("public", f"{sym.lower()}@depth@500ms", depth_event(sym))
        await _until(lambda: all(eng.syms[s].book.synced for s in ("BTCUSDT", T_TEST)))
        # stream the 3 bars of the series up to the detection 5m close, BTC first each minute
        k0 = int(np.searchsorted(btc.t, hist_end))
        for k in range(k0, k0 + 15):
            clock["t"] = int(btc.t[k]) + m.MIN1 + 1000
            for sym, b in (("BTCUSDT", btc), (T_TEST, alt)):
                row = {f: (float(getattr(b, f)[k]) if f != "t" else int(b.t[k])) for f in m.BAR_FIELDS}
                hub.push("market", f"{sym.lower()}@kline_1m", _ws_kline(sym, row))
            await _until(lambda: eng.syms[T_TEST].last_1m_t == int(alt.t[k]))
        await _until(lambda: any(not s.shadow for s in eng.active.values()), timeout=30)
        sig = next(s for s in eng.active.values() if not s.shadow)
        assert sig.state is m.SState.LIMIT_ENTRY_SIGNAL and sig.approved
        await _until(lambda: len(tg_http.messages) >= 1)
        pub = tg_http.messages[0]
        assert T_TEST in pub["text"] and "LIMIT" in pub["text"] and "fake_test" in pub["text"]
        assert "ONAYSIZ" not in pub["text"]
        p = sig.plan
        # minute after detection: price trades through the limit -> filled
        t1 = t_det
        fill = _bar(t1, p.entry + 0.2 * p.atr, p.entry + 0.25 * p.atr, p.entry * (1 - 0.001), p.entry * 1.0005)
        btc_row = _bar(t1, float(btc.c[k0 + 14]), float(btc.c[k0 + 14]) + 1, float(btc.c[k0 + 14]) - 1, float(btc.c[k0 + 14]))
        for sym, row in (("BTCUSDT", btc_row), (T_TEST, fill)):
            data[sym] = _append(data[sym], row)
        clock["t"] = t1 + m.MIN1 + 1000
        hub.push("market", "btcusdt@kline_1m", _ws_kline("BTCUSDT", btc_row))
        hub.push("market", "testusdt@kline_1m", _ws_kline(T_TEST, fill))
        await _until(lambda: sig.state is m.SState.ENTRY_FILLED)
        await _until(lambda: len(tg_http.messages) >= 2)
        assert "limit doldu" in tg_http.messages[1]["text"] and tg_http.messages[1]["reply_to_message_id"] == 101
        # the WebSocket drops: the engine reconnects and resyncs the book
        hub.push("market", "", "CLOSE")
        hub.push("public", "", "CLOSE")
        await _until(lambda: hub.connects["market"] >= 2 and hub.connects["public"] >= 2, timeout=10)
        eng.request_stop()
        assert await task == 0
        eng.store.close()
        return sig.id, p

    sid, p = asyncio.run(phase_a())
    assert len(tg_http.messages) == 2

    # bars that happen while the engine is down: TP1, then a slide to the break-even stop
    t2, t3 = t_det + m.MIN1, t_det + 2 * m.MIN1
    tp1 = p.targets[0][0]
    up = _bar(t2, p.entry, tp1 * 1.002, p.entry * 0.9995, tp1)
    down = _bar(t3, tp1, tp1, p.be_price * 0.995, p.be_price * 0.996)
    for row in (up, down):
        data[T_TEST] = _append(data[T_TEST], row)
        data["BTCUSDT"] = _append(data["BTCUSDT"], _bar(row["t"], 60000.0, 60001.0, 59999.0, 60000.0))
    clock["t"] = t3 + m.MIN1 + 1000

    async def phase_b():
        hub = Hub()
        S = _settings(tmp_path / "e2e.sqlite3")
        S.quality.policy = "approved"
        rest = FakeRest(data, lambda: clock["t"])
        eng = m.LiveEngine(S, rest=rest, tg=m.Telegram(S.telegram, http=tg_http), connect=hub.connect,
                           clock=lambda: clock["t"])
        task = asyncio.create_task(eng.run())
        await _until(lambda: eng.store.counts().get("CLOSED", 0) >= 1, timeout=20)
        await _until(lambda: len(tg_http.messages) >= 5, timeout=10)
        await asyncio.sleep(0.3)
        eng.request_stop()
        assert await task == 0
        row = eng.store.db.execute("SELECT state, r, body FROM signals WHERE id=?", (sid,)).fetchone()
        eng.store.close()
        return row

    state, r, body = asyncio.run(phase_b())
    texts = [x["text"] for x in tg_http.messages]
    assert state == "CLOSED" and r is not None and r > 0, (state, r)
    assert sum("LIMIT giriş" in t for t in texts) == 1, "publication was sent again after the restart"
    assert sum("limit doldu" in t for t in texts) == 1, "fill update was sent again after the restart"
    assert any("TP1 gerçekleşti" in t for t in texts) and any("başabaşa" in t for t in texts)
    assert any("kapandı" in t and "break-even stop" in t for t in texts)
    assert all(x.get("reply_to_message_id") == 101 for x in tg_http.messages[1:])
    assert len(texts) == 5, texts


def test_live_engine_gap_backfill_and_shadow(tmp_path, monkeypatch):
    """A missing 1m bar on the WebSocket is fetched over REST before the next bar is processed; unapproved setups
    are tracked as shadow signals and never sent."""
    start = 1_780_012_800_000
    hist_end = start + 3 * m.DAY
    btc = m.synthetic_1m(3.1, seed=41, start=start, price=60000.0)
    alt = m.synthetic_1m(3.1, seed=42, start=start, price=50.0)
    data = {"BTCUSDT": btc, T_TEST: alt}
    clock = {"t": hist_end + 1000}
    t_det = hist_end + 2 * m.MIN5
    monkeypatch.setattr(m, "DETECTORS", {"fake_test": FakeDetector(t_det)})
    monkeypatch.setattr(m, "APPROVED", {})
    monkeypatch.setattr(m, "target_levels", lambda F, i, d, entry, hints, only_hints=False: list(hints))
    tg_http = FakeTelegramHTTP()

    async def go():
        hub = Hub()
        S = _settings(tmp_path / "g.sqlite3")
        S.quality.policy = "approved"                         # research approvals only (no quality gate)
        rest = FakeRest(data, lambda: clock["t"])
        eng = m.LiveEngine(S, rest=rest, tg=m.Telegram(S.telegram, http=tg_http), connect=hub.connect,
                           clock=lambda: clock["t"])
        task = asyncio.create_task(eng.run())
        await _until(lambda: hub.connects["market"] >= 1 and hub.connects["public"] >= 1)
        for sym in ("BTCUSDT", T_TEST):
            hub.push("public", f"{sym.lower()}@depth@500ms",
                     {"e": "depthUpdate", "s": sym, "E": 0, "U": 999, "u": 1001, "pu": 998, "b": [], "a": []})
        await _until(lambda: all(eng.syms[s].book.synced for s in ("BTCUSDT", T_TEST)))
        k0 = int(np.searchsorted(btc.t, hist_end))
        for k in range(k0, k0 + 10):
            clock["t"] = int(btc.t[k]) + m.MIN1 + 1000
            for sym, b in (("BTCUSDT", btc), (T_TEST, alt)):
                if sym == T_TEST and k == k0 + 3:
                    continue                                  # this bar never arrives over the WebSocket
                row = {f: (float(getattr(b, f)[k]) if f != "t" else int(b.t[k])) for f in m.BAR_FIELDS}
                hub.push("market", f"{sym.lower()}@kline_1m", _ws_kline(sym, row))
            await _until(lambda: eng.syms["BTCUSDT"].last_1m_t == int(btc.t[k]))
        await _until(lambda: eng.syms[T_TEST].last_1m_t == int(alt.t[k0 + 9]))
        assert rest.calls["klines_range_1m"] >= 1 and eng.stats["gap_bars"] == 1
        st = eng.syms[T_TEST]
        assert np.all(np.diff(st.m1.t) == m.MIN1), "1m history has a hole after the backfill"
        await _until(lambda: eng.store.db.execute("SELECT COUNT(*) FROM signals").fetchone()[0] >= 1, timeout=20)
        rows = eng.store.db.execute("SELECT shadow, approved FROM signals").fetchall()
        eng.request_stop()
        assert await task == 0
        eng.store.close()
        return rows

    rows = asyncio.run(go())
    assert rows and all(sh == 1 and ap == 0 for sh, ap in rows)
    assert tg_http.messages == [], "an unapproved setup was sent to Telegram"


def test_startup_message_matches_send_unapproved():
    assert "Telegram'a işlem sinyali gitmez" in m.startup_message(20, 0, False)
    on = m.startup_message(20, 0, True)
    assert "ONAYSIZ" in on and "gitmez" not in on
    assert "gölge" not in m.startup_message(20, 2, False)


def test_signal_message_shows_max_leverage():
    assert m.max_safe_leverage((0.01102 - 0.01053) / 0.01102) == 13
    assert m.max_safe_leverage(0.07) == 8 and m.max_safe_leverage(0.001) == 20 and m.max_safe_leverage(0) == 1
    s = m.Signal(id="X", plan=m._test_plan(), approved=False, shadow=False)
    txt = m.format_signal(s)
    assert "kaldıraç (izole)" in txt and "Stop mesafesi en kötü dolumdan %" in txt and len(txt) < 4096
