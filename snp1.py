"""
SNP1 — Algoritmik scalp motoru (SQLite + durum makinesi).
Bu dosya boş repoya SNP1 spesifikasyonuna göre eklendi.
"""

from __future__ import annotations

import logging
import sqlite3
import time
from collections import defaultdict
from dataclasses import dataclass
from typing import Any, ClassVar, Dict, List, Literal, Optional, Tuple, Union

# ---------------------------------------------------------------------------
# Sabitler (REVIEW değerleri spesifikasyondan)
# ---------------------------------------------------------------------------

BOOTSTRAP_SIGNAL_MIN_CONFIDENCE = 0.50  # REVIEW: 0.56'dan 0.50'ye

HOTLIST_MTF_ABSOLUTE_FLOOR = 0.15  # REVIEW: bu değerin altı kesinlikle geçmez
REGIME_MISMATCH_MTF_FLOOR = 0.25  # REVIEW: regime_alignment=0 ise

MAX_CONCURRENT_TRADES = 5  # REVIEW: aynı anda max açık pozisyon
MAX_SAME_DIRECTION_TRADES = 3  # REVIEW: tek yönde max (LONG veya SHORT)
MAX_SAME_SYMBOL_TRADES = 1  # Aynı sembol max 1 açık pozisyon

STRICT_GATE_VOLUME_FLOOR = 0.40  # REVIEW: 0.60'dan 0.40'a (tam blok eşiği)
STRICT_GATE_VOLUME_WARN = 0.60  # REVIEW: bu altı uyarı verir ama geçer
STRICT_GATE_HTF_ALIGNMENT_FLOOR = 0.015  # REVIEW: mevcut değerden gevşek

MIN_OUTCOMES_FOR_LEARNING = 5  # REVIEW: kaç trade'den sonra öğrenme başlar

SCALP_TIMEOUT_BARS = 12  # REVIEW: 5dk × 12 = 60 dakika (1 saat)
SCALP_TIMEOUT_BARS_EXTENDED = 24  # REVIEW: TP1 vurulduysa uzat

MAX_PENDING_ATTEMPTS = 3  # REVIEW: aynı sinyal max 3 deneme
SAME_SIGNAL_RETRY_COOLDOWN = 5  # REVIEW: iptalden sonra 5 bar bekle (25 dk)

CHRONIC_BLOCK_THRESHOLD = 50  # REVIEW: bu kadar bloktan sonra uyarı
CHRONIC_EJECT_THRESHOLD = 150  # REVIEW: bu kadar blokta pool'dan çıkar adayı

FUNNEL_RR_PASS_TARGET = 0.05  # REVIEW: %5 hedef (mevcut %1.4)

SIGNAL_FREQUENCY_TARGET = 10  # REVIEW: saatte hedef
SIGNAL_FREQUENCY_MIN_WARN = 5  # REVIEW: bu altı uyarı

MAX_ENTRY_GAP_PCT = 0.40  # REVIEW: sinyalden bu kadar uzakta fill izin verilmez

MIN_VOTES_FAST_TRACK = 2  # REVIEW: bu kadar oy alan sinyal → hızlı track
MIN_VOTES_STANDARD = 1  # REVIEW: tek oy → standart kontroller

TARGET_SIGNAL_MIX = {
    "REVERSAL": 0.35,  # REVIEW
    "MOMENTUM": 0.45,  # REVIEW
    "BREAKOUT": 0.20,  # REVIEW
}

GATE_CODES_MTF = {
    "gate_mtf_reversal": "REVERSAL için MTF < eşik",
    "gate_mtf_trend": "TREND sinyali MTF uyumsuz",
    "gate_mtf_momentum": "MOMENTUM sinyali MTF yetersiz",
    "gate_mtf_breakout": "BREAKOUT MTF doğrulaması yok",
    "gate_mtf_general": "Genel MTF eşiği karşılanmadı",
}

VOTE_SOURCES = {
    "HOTLIST_SEED": True,
    "RSI_DIVERGENCE": True,  # REVIEW: aktif mi?
    "DELTA_EXHAUSTION": True,  # REVIEW: aktif mi?
    "FUNDING_EXTREME": True,  # REVIEW: STEEMUSDT'de görüldü
    "VOLUME_SPIKE": True,  # REVIEW
    "L2_WALL": True,  # REVIEW
}


def _make_logger(name: str = "snp1") -> logging.Logger:
    log = logging.getLogger(name)
    if not log.handlers:
        h = logging.StreamHandler()
        h.setFormatter(
            logging.Formatter(
                "%(asctime)s | %(levelname)s | %(name)s | %(message)s",
                datefmt="%Y-%m-%d %H:%M:%S",
            )
        )
        log.addHandler(h)
        log.setLevel(logging.INFO)
    return log


StrictVolumeResult = Union[Literal[False], Tuple[Literal[True], float]]


@dataclass
class FunnelSnapshot:
    raw: int = 0
    sr_pass: int = 0
    mtf_pass: int = 0
    orderflow_pass: int = 0
    rr_pass: int = 0
    pending_pass: int = 0
    final_signal: int = 0


class SNP1:
    """
    Scalp motoru: SL/TP, gate'ler, öğrenme, pool sağlığı, frekans logları.
    """

    _last_fakeout_candle_key: ClassVar[Dict[str, Tuple[float, float]]] = {}

    def __init__(self, db_path: str = ":memory:") -> None:
        self._log_base = _make_logger("snp1")
        self._db_path = db_path
        self.open_trades: Dict[str, Dict[str, Any]] = {}
        self.pool_symbols: List[str] = []
        self.pool_blacklist: set = set()
        self.gate_counts: Dict[str, Dict[str, int]] = defaultdict(
            lambda: defaultdict(int)
        )
        self._last_cancel_ts: Dict[str, float] = {}
        self._signal_timestamps: List[float] = []
        self._funnel = FunnelSnapshot()
        self._conn: Optional[sqlite3.Connection] = None
        self._init_db()

    # -- logging -------------------------------------------------------------

    def _log(self, msg: str, level: int = logging.INFO) -> None:
        """timestamp | level | logger | mesaj formatı (Formatter ile)."""
        self._log_base.log(level, msg)

    # -- DB -----------------------------------------------------------------

    def _init_db(self) -> None:
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        cur = self._conn.cursor()
        cur.executescript(
            """
            CREATE TABLE IF NOT EXISTS adaptive_params (
                scope TEXT NOT NULL,
                symbol TEXT NOT NULL,
                param_key TEXT NOT NULL,
                param_value REAL,
                sample_size INTEGER,
                win_rate REAL,
                avg_r REAL,
                mode TEXT,
                updated_at REAL,
                PRIMARY KEY (scope, symbol, param_key)
            );
            CREATE TABLE IF NOT EXISTS trade_outcomes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                signal_id TEXT,
                pnl_percent REAL NOT NULL,
                r_multiple REAL NOT NULL,
                sl_pct REAL,
                closed_at REAL NOT NULL
            );
            """
        )
        self._conn.commit()
        self._seed_bootstrap_params()

    def _seed_bootstrap_params(self) -> None:
        assert self._conn is not None
        cur = self._conn.cursor()
        cur.execute(
            """
            INSERT OR IGNORE INTO adaptive_params
            (scope, symbol, param_key, param_value, sample_size, win_rate, avg_r, mode, updated_at)
            VALUES ('GLOBAL', '__GLOBAL__', 'signal_min_confidence', ?, NULL, NULL, NULL, 'BOOTSTRAP', ?)
            """,
            (BOOTSTRAP_SIGNAL_MIN_CONFIDENCE, time.time()),
        )
        cur.execute(
            """
            INSERT OR IGNORE INTO adaptive_params
            (scope, symbol, param_key, param_value, sample_size, win_rate, avg_r, mode, updated_at)
            VALUES ('GLOBAL', '__GLOBAL__', 'min_rr_ratio', 1.50, NULL, NULL, NULL, 'BOOTSTRAP', ?)
            """,
            (time.time(),),
        )
        self._conn.commit()

    def _db_get_adaptive_param(
        self, scope: str, symbol: str, param_key: str
    ) -> Optional[float]:
        assert self._conn is not None
        row = self._conn.execute(
            "SELECT param_value FROM adaptive_params WHERE scope=? AND symbol=? AND param_key=?",
            (scope, symbol, param_key),
        ).fetchone()
        if row is None or row["param_value"] is None:
            return None
        return float(row["param_value"])

    def _db_update_adaptive_param(
        self,
        scope: str,
        symbol: str,
        param_key: str,
        value: float,
        *,
        sample_size: int,
        win_rate: float,
        avg_r: float,
        mode: str,
    ) -> None:
        assert self._conn is not None
        self._conn.execute(
            """
            INSERT INTO adaptive_params
            (scope, symbol, param_key, param_value, sample_size, win_rate, avg_r, mode, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(scope, symbol, param_key) DO UPDATE SET
                param_value=excluded.param_value,
                sample_size=excluded.sample_size,
                win_rate=excluded.win_rate,
                avg_r=excluded.avg_r,
                mode=excluded.mode,
                updated_at=excluded.updated_at
            """,
            (
                scope,
                symbol,
                param_key,
                value,
                sample_size,
                win_rate,
                avg_r,
                mode,
                time.time(),
            ),
        )
        self._conn.commit()

    def _db_fetch_recent_outcomes(self, n: int = 30) -> List[Dict[str, Any]]:
        assert self._conn is not None
        rows = self._conn.execute(
            "SELECT pnl_percent, r_multiple, sl_pct FROM trade_outcomes ORDER BY closed_at DESC LIMIT ?",
            (n,),
        ).fetchall()
        return [dict(r) for r in rows]

    def _db_insert_outcome(
        self,
        signal_id: str,
        pnl_percent: float,
        r_multiple: float,
        sl_pct: float,
    ) -> None:
        assert self._conn is not None
        self._conn.execute(
            "INSERT INTO trade_outcomes (signal_id, pnl_percent, r_multiple, sl_pct, closed_at) VALUES (?,?,?,?,?)",
            (signal_id, pnl_percent, r_multiple, sl_pct, time.time()),
        )
        self._conn.commit()

    def _get_param(self, key: str) -> float:
        v = self._db_get_adaptive_param("GLOBAL", "__GLOBAL__", key)
        if v is None and key == "signal_min_confidence":
            return BOOTSTRAP_SIGNAL_MIN_CONFIDENCE
        if v is None and key == "min_rr_ratio":
            return 1.50
        return float(v) if v is not None else 0.0

    def _confidence_gate_ok(self, symbol: str, confidence: float) -> bool:
        threshold = self._get_param("signal_min_confidence")
        if confidence < threshold:
            self._record_gate("gate_low_confidence", symbol)
            return False
        return True

    def _record_hourly_signal_tick(self) -> None:
        self._signal_timestamps.append(time.time())

    # -- 3.1 SL/TP ----------------------------------------------------------

    def _calculate_sl_tp(
        self,
        symbol: str,
        direction: str,
        entry_price: float,
        atr: float,
        structural_levels: Optional[List[Dict[str, Any]]],
    ) -> Dict[str, Any]:
        """
        Scalp-uyumlu SL/TP hesaplama.
        SL: yapısal seviye VEYA 1.5×ATR, hangisi daha dardaysa.
        TP: RR ≥ 1.5 sağlayacak şekilde ayarlanır.
        """
        _ = symbol
        ATR_SL_MULTIPLIER = 1.2  # REVIEW: 1.0-2.0 arası
        SL_MAX_PCT = 0.80  # REVIEW: maksimum %0.80 SL (scalp sınırı)
        SL_MIN_PCT = 0.20  # REVIEW: minimum %0.20 SL (noise'dan koruma)

        atr_sl = atr * ATR_SL_MULTIPLIER

        structural_sl: Optional[float] = None
        if structural_levels:
            if direction == "LONG":
                supports = [
                    float(l["price"])
                    for l in structural_levels
                    if float(l["price"]) < entry_price
                ]
                if supports:
                    structural_sl = abs(entry_price - max(supports))
            else:
                resistances = [
                    float(l["price"])
                    for l in structural_levels
                    if float(l["price"]) > entry_price
                ]
                if resistances:
                    structural_sl = abs(min(resistances) - entry_price)

        candidates = [atr_sl]
        if structural_sl is not None:
            candidates.append(structural_sl)
        sl_distance = min(candidates)

        sl_distance = max(sl_distance, entry_price * SL_MIN_PCT / 100)
        sl_distance = min(sl_distance, entry_price * SL_MAX_PCT / 100)

        sl_pct = sl_distance / entry_price * 100

        TP1_RR = 1.5  # REVIEW
        TP2_RR = 2.5  # REVIEW
        TP3_RR = 3.5  # REVIEW

        tp1_distance = sl_distance * TP1_RR
        tp2_distance = sl_distance * TP2_RR
        tp3_distance = sl_distance * TP3_RR

        if direction == "LONG":
            sl_price = entry_price - sl_distance
            tp1 = entry_price + tp1_distance
            tp2 = entry_price + tp2_distance
            tp3 = entry_price + tp3_distance
        else:
            sl_price = entry_price + sl_distance
            tp1 = entry_price - tp1_distance
            tp2 = entry_price - tp2_distance
            tp3 = entry_price - tp3_distance

        tp1_pct = sl_pct * TP1_RR
        assert tp1_pct >= sl_pct * 1.4, f"TP1 RR < 1.4 kabul edilemez: {tp1_pct/sl_pct:.2f}"

        return {
            "stop_loss": sl_price,
            "take_profit_1": tp1,
            "take_profit_2": tp2,
            "take_profit_3": tp3,
            "sl_pct": sl_pct,
            "tp1_pct": tp1_pct,
            "tp2_pct": sl_pct * TP2_RR,
            "tp3_pct": sl_pct * TP3_RR,
            "risk_reward": TP1_RR,
            "rr_at_tp1": tp1_pct / sl_pct if sl_pct else 0.0,
            "rr_at_tp2": (sl_pct * TP2_RR) / sl_pct if sl_pct else 0.0,
        }

    # -- 3.2 execution RR floor --------------------------------------------

    def _get_execution_rr_floor(self) -> float:
        learned = self._db_get_adaptive_param("GLOBAL", "__GLOBAL__", "min_rr_ratio")
        hardcoded_floor = 1.40  # REVIEW: mutlak minimum
        return max(learned or hardcoded_floor, hardcoded_floor)

    def _check_execution_rr(self, symbol: str, signal_rr: float) -> bool:
        rr_floor = self._get_execution_rr_floor()
        if signal_rr < rr_floor:
            self._record_gate("gate_execution_rr_low", symbol)
            return False
        return True

    # -- 3.3 MTF pre-admission ----------------------------------------------

    def _pre_admission_mtf_gate(self, symbol: str, signal_data: Dict[str, Any]) -> bool:
        mtf = float(signal_data.get("hotlist_mtf_alignment", 0) or 0)
        regime_align = int(signal_data.get("regime_alignment", 1) or 1)

        if mtf < HOTLIST_MTF_ABSOLUTE_FLOOR:
            self._log(
                f"🚫 {symbol}: MTF_FLOOR_REJECT "
                f"mtf={mtf:.3f} < floor={HOTLIST_MTF_ABSOLUTE_FLOOR}"
            )
            self._record_gate("gate_mtf_absolute_floor", symbol)
            return False

        if regime_align == 0 and mtf < REGIME_MISMATCH_MTF_FLOOR:
            self._log(
                f"🚫 {symbol}: MTF_REGIME_MISMATCH_REJECT "
                f"mtf={mtf:.3f} regime_align={regime_align}"
            )
            self._record_gate("gate_mtf_regime_mismatch", symbol)
            return False

        return True

    # -- 3.4 position slots -------------------------------------------------

    def _position_slot_available(self, symbol: str, direction: str) -> bool:
        if len(self.open_trades) >= MAX_CONCURRENT_TRADES:
            self._log(
                f"⛔ {symbol}: position limit "
                f"({len(self.open_trades)}/{MAX_CONCURRENT_TRADES})"
            )
            self._record_gate("gate_position_limit", symbol)
            return False

        same_dir_count = sum(
            1 for t in self.open_trades.values() if t.get("direction") == direction
        )
        if same_dir_count >= MAX_SAME_DIRECTION_TRADES:
            self._log(
                f"⛔ {symbol}: {direction} yön limiti "
                f"({same_dir_count}/{MAX_SAME_DIRECTION_TRADES})"
            )
            self._record_gate("gate_direction_limit", symbol)
            return False

        if symbol in self.open_trades:
            self._log(f"⛔ {symbol}: zaten açık pozisyon var")
            self._record_gate("gate_duplicate_symbol", symbol)
            return False

        _ = MAX_SAME_SYMBOL_TRADES  # sembol başına 1 dict anahtarı ile sağlanır
        return True

    # -- 3.6 strict volume ---------------------------------------------------

    def _strict_gate_volume_check(
        self, symbol: str, volume_ratio: float, confidence: float
    ) -> StrictVolumeResult:
        if volume_ratio < STRICT_GATE_VOLUME_FLOOR:
            self._record_gate("strict_gate_reject_volume_low", symbol)
            return False

        if volume_ratio < STRICT_GATE_VOLUME_WARN:
            confidence_penalty = (STRICT_GATE_VOLUME_WARN - volume_ratio) * 0.3  # REVIEW
            return True, confidence - confidence_penalty

        return True, confidence

    def _strict_gate_htf_alignment_ok(self, symbol: str, htf_alignment: float) -> bool:
        if htf_alignment < STRICT_GATE_HTF_ALIGNMENT_FLOOR:
            self._record_gate("strict_gate_reject_htf_alignment", symbol)
            return False
        return True

    # -- 3.7 learning -------------------------------------------------------

    def _run_learning_cycle(self, trigger_signal_id: str) -> None:
        _ = trigger_signal_id
        outcomes = self._db_fetch_recent_outcomes(n=30)

        self._log(
            f"📚 LEARNING CYCLE: " f"n={len(outcomes)} outcomes mevcut"
        )

        if len(outcomes) < MIN_OUTCOMES_FOR_LEARNING:
            self._log(
                f"📚 LEARNING SKIP: "
                f"yetersiz veri ({len(outcomes)}/{MIN_OUTCOMES_FOR_LEARNING})"
            )
            return

        wins = [o for o in outcomes if o["pnl_percent"] > 0]
        losses = [o for o in outcomes if o["pnl_percent"] <= 0]
        _ = losses
        win_rate = len(wins) / len(outcomes)
        avg_r = sum(o["r_multiple"] for o in outcomes) / len(outcomes)
        avg_sl_pct = sum(o.get("sl_pct", 1.5) or 1.5 for o in outcomes) / len(outcomes)

        self._log(
            f"📚 LEARNING STATS: "
            f"win_rate={win_rate:.2f} avg_R={avg_r:.2f} "
            f"avg_sl={avg_sl_pct:.3f}%"
        )

        if win_rate >= 0.60:
            new_min_rr = max(1.40, avg_r * 0.8)  # REVIEW
        elif win_rate >= 0.45:
            new_min_rr = 1.50  # REVIEW: nötr
        else:
            new_min_rr = min(1.80, avg_r * 1.2)  # REVIEW: daha seçici ol

        cur_conf = self._get_param("signal_min_confidence")
        if win_rate >= 0.60:
            new_conf = max(0.48, cur_conf - 0.02)
        elif win_rate < 0.45:
            new_conf = min(0.65, cur_conf + 0.02)
        else:
            new_conf = cur_conf

        self._db_update_adaptive_param(
            "GLOBAL",
            "__GLOBAL__",
            "min_rr_ratio",
            new_min_rr,
            sample_size=len(outcomes),
            win_rate=win_rate,
            avg_r=avg_r,
            mode="LEARNED",
        )
        self._db_update_adaptive_param(
            "GLOBAL",
            "__GLOBAL__",
            "signal_min_confidence",
            new_conf,
            sample_size=len(outcomes),
            win_rate=win_rate,
            avg_r=avg_r,
            mode="LEARNED",
        )

        self._log(
            f"📚 LEARNING APPLIED: "
            f"min_rr_ratio={new_min_rr:.2f} "
            f"signal_min_confidence={new_conf:.2f}"
        )

    # -- 3.8 fakeout dedupe -------------------------------------------------

    def _log_fakeout_diag(self, symbol: str, veto_data: Dict[str, Any]) -> None:
        candle_key = (
            round(float(veto_data.get("volume_ratio", 0) or 0), 4),
            round(float(veto_data.get("last_close", 0) or 0), 8),
        )
        if SNP1._last_fakeout_candle_key.get(symbol) == candle_key:
            return
        SNP1._last_fakeout_candle_key[symbol] = candle_key
        self._log(f"🔬 {symbol}: fakeout veto diag — {veto_data}")

    # -- 3.9 timeout --------------------------------------------------------

    def _bars_since_fill(self, trade: Dict[str, Any]) -> int:
        return int(trade.get("bars_held", 0))

    def _check_position_timeout(self, trade: Dict[str, Any]) -> bool:
        bars_held = self._bars_since_fill(trade)
        tp1_hit = bool(trade.get("tp1_hit", False))
        max_bars = SCALP_TIMEOUT_BARS_EXTENDED if tp1_hit else SCALP_TIMEOUT_BARS
        if bars_held >= max_bars:
            self._log(
                f"⏰ {trade['symbol']}: timeout exit "
                f"bars={bars_held}/{max_bars} tp1_hit={tp1_hit}"
            )
            return True
        return False

    # -- 3.10 pending / cooldown --------------------------------------------

    def _retry_cooldown_ok(self, symbol: str, direction: str, current_ts: float) -> bool:
        key = f"{symbol}_{direction}"
        last = self._last_cancel_ts.get(key, 0.0)
        bars_elapsed = (current_ts - last) / (5 * 60 * 1000)
        if bars_elapsed < SAME_SIGNAL_RETRY_COOLDOWN:
            self._log(
                f"⏳ {symbol}: retry cooldown "
                f"{bars_elapsed:.1f}/{SAME_SIGNAL_RETRY_COOLDOWN} bar"
            )
            return False
        return True

    def _pending_counter_momentum_cancel(
        self,
        symbol: str,
        direction: str,
        signal_id: str,
        mtf: float,
        attempt: int,
        streak: int,
        close_pos: float,
    ) -> None:
        self._log(
            f"⛔ PENDING CANCELLED: {symbol} {direction} counter-momentum "
            f"[signal_id={signal_id[:8]} mtf={mtf:.3f} attempt={attempt}] "
            f"streak={streak} close_pos={close_pos:.2f}"
        )

    def _pending_max_attempts(
        self, symbol: str, direction: str, attempt: int, current_ts: float
    ) -> str:
        if attempt >= MAX_PENDING_ATTEMPTS:
            self._log(
                f"🗑️  {symbol}: MAX_ATTEMPT ({MAX_PENDING_ATTEMPTS}) → force cancel"
            )
            self._last_cancel_ts[f"{symbol}_{direction}"] = current_ts
            return "FORCE_CANCEL"
        return "CONTINUE"

    # -- 3.11 + 8.3 exit ----------------------------------------------------

    def _evaluate_exit(
        self, trade: Dict[str, Any], current_price: float
    ) -> Tuple[Optional[str], Optional[float]]:
        direction = trade["direction"]
        sl = float(trade["stop_loss"])
        tp1 = float(trade["take_profit_1"])

        if direction == "LONG" and current_price <= sl:
            return "SL", current_price
        if direction == "SHORT" and current_price >= sl:
            return "SL", current_price

        if direction == "LONG" and current_price >= tp1 and not trade.get("tp1_hit"):
            trade["tp1_hit"] = True
            trade["stop_loss"] = float(trade["entry_price"])
            self._log(f"🎯 {trade['symbol']}: TP1 HIT → SL moved to BE")

        if direction == "SHORT" and current_price <= tp1 and not trade.get("tp1_hit"):
            trade["tp1_hit"] = True
            trade["stop_loss"] = float(trade["entry_price"])
            self._log(f"🎯 {trade['symbol']}: TP1 HIT → SL moved to BE")

        sl = float(trade["stop_loss"])

        if self._check_position_timeout(trade):
            if direction == "LONG" and current_price <= sl:
                return "SL", current_price
            if direction == "SHORT" and current_price >= sl:
                return "SL", current_price
            return "TIMEOUT", current_price

        return None, None

    def _determine_exit_reason(
        self, trade: Dict[str, Any], exit_price: float, preliminary: Optional[str] = None
    ) -> str:
        direction = trade["direction"]
        sl = float(trade["stop_loss"])
        sym = trade["symbol"]

        if direction == "LONG" and exit_price < sl:
            overshoot = (sl - exit_price) / sl * 100
            self._log(
                f"⚠️  {sym}: SL OVERSHOOT +{overshoot:.3f}% "
                f"(sl={sl:.6f} exit={exit_price:.6f})"
            )
            return "SL"
        if direction == "SHORT" and exit_price > sl:
            overshoot = (exit_price - sl) / sl * 100
            self._log(
                f"⚠️  {sym}: SL OVERSHOOT +{overshoot:.3f}% "
                f"(sl={sl:.6f} exit={exit_price:.6f})"
            )
            return "SL"

        return preliminary or "UNKNOWN"

    # -- 8.3 tick SL --------------------------------------------------------

    def _on_price_tick(self, symbol: str, bid: float, ask: float) -> None:
        if symbol not in self.open_trades:
            return
        trade = self.open_trades[symbol]
        direction = trade["direction"]
        sl = float(trade["stop_loss"])
        if direction == "LONG" and bid <= sl:
            self._close_trade(symbol, exit_price=bid, reason="SL", source="TICK")
        elif direction == "SHORT" and ask >= sl:
            self._close_trade(symbol, exit_price=ask, reason="SL", source="TICK")

    # -- 8.2 fill -----------------------------------------------------------

    def _on_fill(
        self, symbol: str, fill_price: float, signal_data: Dict[str, Any]
    ) -> Optional[Dict[str, Any]]:
        signal_price = float(signal_data["price"])
        entry_price = float(signal_data.get("entry_price", signal_price))

        signal_gap_pct = abs(fill_price - signal_price) / signal_price * 100
        entry_gap_pct = abs(fill_price - entry_price) / entry_price * 100

        self._log(
            f"📌 {symbol}: FILL gap — "
            f"signal={signal_price:.6f} entry={entry_price:.6f} fill={fill_price:.6f} | "
            f"signal_gap={signal_gap_pct:.3f}% entry_gap={entry_gap_pct:.3f}%"
        )

        signal_data["fill_signal_gap_pct"] = signal_gap_pct
        signal_data["fill_entry_gap_pct"] = entry_gap_pct

        if signal_gap_pct > MAX_ENTRY_GAP_PCT:
            self._log(
                f"🚫 {symbol}: FILL_GAP_REJECT — "
                f"gap={signal_gap_pct:.3f}% > max={MAX_ENTRY_GAP_PCT}%"
            )
            self._record_gate("gate_fill_gap_reject", symbol)
            return None

        return signal_data

    # -- close trade + learning ---------------------------------------------

    def _close_trade(
        self,
        symbol: str,
        exit_price: float,
        reason: str,
        source: str = "BAR",
        signal_id: str = "",
    ) -> None:
        trade = self.open_trades.pop(symbol, None)
        if trade is None:
            return
        final_reason = self._determine_exit_reason(trade, exit_price, preliminary=reason)
        sid = signal_id or str(trade.get("signal_id", ""))
        # basit R ve PnL — test ve öğrenme için yeterli
        entry = float(trade["entry_price"])
        direction = trade["direction"]
        sl_pct = float(trade.get("sl_pct", 1.0) or 1.0)
        risk = abs(entry * sl_pct / 100)
        if risk <= 0:
            risk = 1e-8
        if direction == "LONG":
            pnl_pct = (exit_price - entry) / entry * 100
            r_multiple = (exit_price - entry) / risk
        else:
            pnl_pct = (entry - exit_price) / entry * 100
            r_multiple = (entry - exit_price) / risk

        self._log(
            f"🏁 {symbol}: CLOSE reason={final_reason} src={source} pnl%={pnl_pct:.3f}"
        )
        self._db_insert_outcome(sid, pnl_pct, r_multiple, sl_pct)
        self._run_learning_cycle(sid)

    # -- gates / funnel -----------------------------------------------------

    def _record_gate(self, code: str, symbol: str) -> None:
        self.gate_counts[symbol][code] += 1

    def _log_funnel_line(self) -> None:
        f = self._funnel
        raw = max(f.raw, 1)
        rr_pct = f.rr_pass / raw
        extra = ""
        if rr_pct < FUNNEL_RR_PASS_TARGET:
            extra = f" [hedef: >{FUNNEL_RR_PASS_TARGET:.0%}] UYARI: RR_PASS oranı düşük"
        self._log(
            f"FUNNEL RAW:{f.raw} SR_PASS:{f.sr_pass} MTF_PASS:{f.mtf_pass} "
            f"ORDERFLOW_PASS:{f.orderflow_pass} RR_PASS:{f.rr_pass}({100*f.rr_pass/raw:.1f}%)"
            f"{extra}"
        )

    # -- 3.12 pool health ---------------------------------------------------

    def _evaluate_pool_health(self) -> None:
        for symbol in list(self.pool_symbols):
            total_blocks = sum(self.gate_counts.get(symbol, {}).values())
            if total_blocks >= CHRONIC_EJECT_THRESHOLD:
                self._log(
                    f"🗑️  POOL_EJECT: {symbol} — {total_blocks} toplam blok, "
                    f"pool'dan çıkarılıyor"
                )
                self.pool_blacklist.add(symbol)
            elif total_blocks >= CHRONIC_BLOCK_THRESHOLD:
                gc = self.gate_counts.get(symbol, {}) or {"?": 0}
                dominant = max(gc, key=gc.get)
                self._log(
                    f"⚠️  CHRONIC_BLOCKER: {symbol} — {total_blocks} blok | "
                    f"dominant={dominant}"
                )

    # -- 4.1 status + 5.3 freq ---------------------------------------------

    def _count_signals_in_last_hour(self) -> int:
        now = time.time()
        cutoff = now - 3600
        self._signal_timestamps[:] = [t for t in self._signal_timestamps if t >= cutoff]
        return len(self._signal_timestamps)

    def _log_hourly_signal_stats(self) -> None:
        last_hour_signals = self._count_signals_in_last_hour()
        if last_hour_signals >= SIGNAL_FREQUENCY_TARGET:
            status = "✅"
        elif last_hour_signals >= SIGNAL_FREQUENCY_MIN_WARN:
            status = "⚠️"
        else:
            status = "🚨"
        self._log(
            f"{status} FREQ: son 1 saatte {last_hour_signals} sinyal "
            f"(hedef: {SIGNAL_FREQUENCY_TARGET}/saat)"
        )

    def _log_status_extended(
        self,
        *,
        pool: int,
        focus: str,
        hotfocus: str,
        emerging: int,
        pending: int,
        open_trades: int,
        signals: int,
        hot: int,
        candidates: int,
        promo: int,
        hourly: int,
        sat: int,
        oop: int,
        avg_mtf: float,
        long_pos: int,
        short_pos: int,
        win_rate: float,
        avg_r: float,
    ) -> None:
        self._log(
            f"📊 STATUS: {pool} coins | Focus:{focus} | HotFocus:{hotfocus} | "
            f"Emerging:{emerging} | Pending:{pending} | OpenTrades:{open_trades} | "
            f"Signals:{signals} | Hot:{hot} | Candidates:{candidates} (promo={promo}) | "
            f"Hourly:{hourly}/24 | SatSyms:{sat} | OOPRej:{oop} | "
            f"AvgMTF:{avg_mtf:.2f} | LongPos:{long_pos} | ShortPos:{short_pos} | "
            f"WinRate:{win_rate:.0%} | AvgR:{avg_r:.2f}"
        )

    # -- 4.3 MTF gate reject ------------------------------------------------

    def _record_mtf_reject(self, symbol: str, gate_code: str) -> None:
        desc = GATE_CODES_MTF.get(gate_code, GATE_CODES_MTF["gate_mtf_general"])
        self._record_gate(gate_code, symbol)
        self._log(f"🚫 {symbol}: MTF_REJECT {gate_code} — {desc}")

    # -- 8.1 signal mix / family --------------------------------------------

    def classify_signal_family(
        self,
        candles: List[Dict[str, float]],
        htf_trend: int,
        ema_fast: float,
        ema_slow: float,
        rsi: float,
        vol_ratio: float,
        ob_high: Optional[float] = None,
        ob_low: Optional[float] = None,
    ) -> str:
        """
        MOMENTUM / BREAKOUT / REVERSAL sınıflandırması (frekans için MOMENTUM-BREAKOUT açılır).
        """
        if len(candles) < 21:
            return "REVERSAL"

        last = candles[-1]
        o, h, l, c = last["o"], last["h"], last["l"], last["c"]
        _ = o

        highs = [x["h"] for x in candles[-21:-1]]
        lows = [x["l"] for x in candles[-21:-1]]
        max20 = max(highs)
        min20 = min(lows)
        vols = [x.get("v", 0) for x in candles[-20:]]
        avg_v = sum(vols) / max(len(vols), 1)
        last_v = last.get("v", 0)
        atr_now = max(h - l, 1e-12)
        atr_prev = [max(x["h"] - x["l"], 1e-12) for x in candles[-6:-1]]
        atr_mean5 = sum(atr_prev) / max(len(atr_prev), 1)

        # BREAKOUT
        vol_break = last_v >= 1.5 * avg_v if avg_v > 0 else False
        atr_expand = atr_now > 1.5 * atr_mean5
        broke_high = c > max20
        broke_low = c < min20
        ob_ok = True
        if ob_high is not None and broke_high:
            ob_ok = c > ob_high
        if ob_low is not None and broke_low:
            ob_ok = c < ob_low

        if (broke_high or broke_low) and vol_break and atr_expand and ob_ok:
            return "BREAKOUT"

        # MOMENTUM: EMA hizalı, RSI trend içi, hacim çok düşük değil, inside bar
        ema_aligned = (c >= ema_fast >= ema_slow) if htf_trend >= 0 else (
            c <= ema_fast <= ema_slow
        )
        rsi_ok = 45.0 <= rsi <= 55.0
        vol_ok = vol_ratio >= 0.35
        inside = False
        lo = max(1, len(candles) - 3)
        for i in range(lo, len(candles)):
            prev = candles[i - 1]
            x = candles[i]
            inside = inside or (x["h"] <= prev["h"] and x["l"] >= prev["l"])

        if ema_aligned and rsi_ok and vol_ok and inside:
            return "MOMENTUM"

        return "REVERSAL"

    def mtf_threshold_for_family(self, family: str, base: float) -> float:
        """MOMENTUM/BREAKOUT için MTF eşiği REVERSAL'dan farklı ölçülür."""
        if family == "MOMENTUM":
            return base * 0.75
        if family == "BREAKOUT":
            return base * 0.85
        return base

    # -- 8.4 votes ----------------------------------------------------------

    def aggregate_votes(
        self, symbol: str, contributing_factors: List[str]
    ) -> Tuple[int, List[str]]:
        vote_types = sorted({f for f in contributing_factors if VOTE_SOURCES.get(f)})
        votes = len(vote_types)
        unused = [f for f in contributing_factors if f not in vote_types]
        self._log(
            f"🗳️  {symbol}: votes={votes} sources={vote_types} | "
            f"unused_factors={unused} | std_min_votes={MIN_VOTES_STANDARD}"
        )
        return votes, vote_types

    def is_fast_track(self, votes: int) -> bool:
        return votes >= MIN_VOTES_FAST_TRACK

    # -- hotlist admission (3.3 önce) --------------------------------------

    def _hotlist_admission_check(
        self, symbol: str, signal_data: Dict[str, Any]
    ) -> bool:
        if not self._pre_admission_mtf_gate(symbol, signal_data):
            return False
        # mevcut hotlist bypass mantığı burada devam eder (stub: True)
        return True


def hotlist_bypass_allowed_stub() -> bool:
    """WebSocket / hotlist katmanı ayrı; bypass bayrağı yer tutucu."""
    return True
