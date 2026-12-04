"""Backtest Engine.

Phase 1 (per symbol, parallel processes): replay real archive data bar by bar through the
*same* ContextBuilder -> SignalPipeline -> SignalTracker used live. Every candidate above a
low score floor is recorded with its full outcome path (publication, fill, TP/SL, MAE/MFE,
costs, funding). No lookahead: higher-timeframe bars and metrics are only visible after
they closed; the universe is chosen from the *previous* day's statistics.

Phase 2 (portfolio): replays recorded candidates chronologically with the tradable
threshold, per-symbol de-duplication, opposite-signal handling, cooldowns, max concurrent
signals, correlation-weighted exposure, daily loss limit and consecutive-loss throttling.
Because Phase 2 is cheap, threshold / min-R:R choices can be walk-forward optimised.
"""

from __future__ import annotations

import concurrent.futures as cf
import copy
import logging
import math
import os
import time
from dataclasses import asdict, dataclass, field
from typing import Any

import numpy as np

from qse.analysis.regime import regime_fit
from qse.backtest.data_loader import ArchiveClient
from qse.backtest.feed import ReplayFeed, SymbolHistory
from qse.config import AppConfig
from qse.core.context import ContextBuilder
from qse.core.pipeline import SignalPipeline
from qse.data.symbol_data import SymbolData
from qse.learning.features import features_from_record
from qse.models import ExecutionType, SignalState, SymbolInfo, Timeframe
from qse.planning.risk import ProbabilityModel, expected_value, protection_from_config
from qse.signals.lifecycle import SignalTracker
from qse.signals.portfolio import PortfolioManager
from qse.signals.state import Signal
from qse.utils.platform import is_android
from qse.utils.timeutil import DAY_MS, date_str

log = logging.getLogger(__name__)

TFS = (Timeframe.M1, Timeframe.M5, Timeframe.M15, Timeframe.H1, Timeframe.H4)
WARMUP_DAYS = {Timeframe.M1: 2, Timeframe.M5: 5, Timeframe.M15: 8, Timeframe.H1: 14, Timeframe.H4: 45}


# ---------------------------------------------------------------------------
# Records
# ---------------------------------------------------------------------------


@dataclass
class CandidateRecord:
    id: str
    symbol: str
    direction: str
    strategy: str
    label: str
    regime: str
    vol_regime: str
    regime_fit: float
    score: float
    group_points: dict[str, float]
    threshold: float
    execution: str
    confirmation: str
    entry: float
    stop: float
    targets: list[float]
    rr_net: list[float]
    rr_gross: list[float]
    fractions: list[float]
    p_tp1_prior: float
    p_next_prior: list[float]
    be_r: float
    ev_prior: float
    stop_atr: float
    created_ts: int
    published_ts: int | None
    fill_ts: int | None
    close_ts: int | None
    state: str
    close_reason: str
    tp_hit: int
    realized_r: float | None
    mae_r: float
    mfe_r: float
    funding_r: float
    micro_score: float
    await_retest: bool
    day: str
    exits: list[tuple[int, float, float, str]] = field(default_factory=list)
    # exit-policy study: outcome of the same published signal under alternative exit rules
    variants: dict[str, dict[str, Any]] = field(default_factory=dict)

    @property
    def filled(self) -> bool:
        return self.fill_ts is not None


def record_from_signal(sig: Signal) -> CandidateRecord:
    p = sig.plan
    s = p.setup
    r = p.risk
    maker = r.exit_fee_tp / p.targets[0].price if p.targets and p.targets[0].price > 0 else 0.0
    be_r = -(r.entry_fee + r.slippage_entry + p.entry.preferred * maker) / r.risk_net if r.risk_net > 0 else -1.0
    ev_prior, _ = expected_value(r.rr_net, r.tp_fractions, r.p_tp1_prior, r.p_next_prior, be_r)
    return CandidateRecord(
        id=sig.id, symbol=p.symbol, direction=p.direction.value, strategy=s.strategy, label=s.label,
        regime=s.meta.get("regime", ""), vol_regime=s.meta.get("vol_regime", ""), regime_fit=s.regime_fit,
        score=p.score.total if p.score else 0.0, group_points={k: round(v, 3) for k, v in (p.score.group_points.items() if p.score else [])},
        threshold=p.score.threshold if p.score else 0.0, execution=p.entry.execution.value, confirmation=s.confirmation.value,
        entry=p.entry.preferred, stop=p.stop.price, targets=[t.price for t in p.targets], rr_net=list(r.rr_net),
        rr_gross=list(r.rr_gross), fractions=list(r.tp_fractions), p_tp1_prior=r.p_tp1_prior, p_next_prior=list(r.p_next_prior),
        be_r=be_r, ev_prior=ev_prior, stop_atr=p.stop.atr_multiple, created_ts=sig.created_ts, published_ts=sig.published_ts,
        fill_ts=sig.fill_ts, close_ts=sig.close_ts, state=sig.state.value, close_reason=sig.close_reason, tp_hit=sig.tp_hit,
        realized_r=sig.realized_r, mae_r=sig.mae_r, mfe_r=sig.mfe_r,
        funding_r=sig.funding_paid / r.risk_net if r.risk_net > 0 else 0.0,
        micro_score=float(s.meta.get("micro_score", 0.0)), await_retest=bool(s.meta.get("await_retest", False)),
        day=date_str(s.ts), exits=[(e.ts, e.price, e.fraction, e.reason) for e in sig.exits],
    )


# ---------------------------------------------------------------------------
# Data
# ---------------------------------------------------------------------------


def estimate_tick(arr: np.ndarray) -> float:
    """Estimate the price tick from historical prices (exchangeInfo is not archived)."""
    px = np.unique(np.concatenate([arr[-3000:, 1], arr[-3000:, 2], arr[-3000:, 3], arr[-3000:, 4]]))
    if px.size < 3:
        return 0.0
    diffs = np.diff(px)
    diffs = diffs[diffs > 0]
    if diffs.size == 0:
        return 0.0
    m = float(np.percentile(diffs, 1))
    k = math.floor(math.log10(m) + 1e-9)
    for mult in (5.0, 2.0, 1.0):
        cand = mult * 10 ** k
        if cand <= m * 1.0001:
            r = px / cand
            if np.mean(np.abs(r - np.round(r)) < 1e-6) > 0.98:
                return float(cand)
    return float(10 ** k)


def load_history(ac: ArchiveClient, symbol: str, start_ms: int, end_ms: int, with_book: bool = False) -> SymbolHistory | None:
    kl = {}
    for tf in TFS:
        arr = ac.klines(symbol, tf, start_ms - WARMUP_DAYS[tf] * DAY_MS, end_ms)
        if arr.size == 0:
            return None
        kl[tf] = arr
    met = ac.metrics(symbol, start_ms - 2 * DAY_MS, end_ms)
    fund = ac.funding(symbol, start_ms - 2 * DAY_MS, end_ms)
    book = ac.book_depth(symbol, start_ms, end_ms) if with_book else []
    return SymbolHistory(symbol, kl, met, fund, book)


def prefetch(ac: ArchiveClient, symbols: list[str], start_ms: int, end_ms: int, threads: int = 12, with_book: bool = False) -> None:
    """Warm the on-disk cache in parallel (I/O bound)."""
    jobs = []
    with cf.ThreadPoolExecutor(threads) as ex:
        for s in symbols:
            for tf in TFS:
                jobs.append(ex.submit(ac.klines, s, tf, start_ms - WARMUP_DAYS[tf] * DAY_MS, end_ms))
            jobs.append(ex.submit(ac.metrics, s, start_ms - 2 * DAY_MS, end_ms))
            jobs.append(ex.submit(ac.funding, s, start_ms - 2 * DAY_MS, end_ms))
            if with_book:
                jobs.append(ex.submit(ac.book_depth, s, start_ms, end_ms))
        for j in jobs:
            try:
                j.result()
            except Exception as e:  # surfaced, not swallowed: the symbol will fail to load and be skipped
                log.warning("prefetch failed: %s", e)


# ---------------------------------------------------------------------------
# Universe (survivorship-aware)
# ---------------------------------------------------------------------------


def build_universe(ac: ArchiveClient, cfg: AppConfig, start_ms: int, end_ms: int) -> tuple[list[str], dict[str, set[str]]]:
    """Return (pool, active_days) where active_days[day] is that day's TOP-N chosen from the
    *previous* day's statistics. The pool is ranked by the previous month's quote volume over
    every symbol present in the archive (including later-delisted ones)."""
    bc = cfg.backtest
    if bc.universe_mode == "fixed" and bc.symbols:
        pool = list(dict.fromkeys(bc.symbols + cfg.scanner.context_symbols))
    else:
        all_syms = [s for s in ac.list_symbols("monthly/klines") if s not in cfg.scanner.exclude_symbols]
        prev_month_end = start_ms - start_ms % DAY_MS
        t0 = prev_month_end - 31 * DAY_MS
        vols: list[tuple[float, str]] = []

        def qv(sym: str) -> tuple[float, str]:
            try:
                arr = ac.klines(sym, Timeframe.D1, t0, prev_month_end)
                return (float(arr[:, 6].sum()) if arr.size else 0.0), sym
            except Exception:
                return 0.0, sym

        with cf.ThreadPoolExecutor(16) as ex:
            vols = list(ex.map(qv, all_syms))
        vols.sort(reverse=True)
        pool = [s for v, s in vols[: bc.pool_size] if v > 0]
        for cs in cfg.scanner.context_symbols:
            if cs not in pool:
                pool.append(cs)
    return pool, {}


def daily_top(histories: dict[str, SymbolHistory], cfg: AppConfig, start_ms: int, end_ms: int) -> dict[str, set[str]]:
    """Per-day TOP-N from previous-day 5m stats: liquidity, volatility, momentum, volume change."""
    top_n = cfg.backtest.top_n
    out: dict[str, set[str]] = {}
    day = start_ms - start_ms % DAY_MS
    while day < end_ms:
        stats = []
        for sym, h in histories.items():
            k = h.klines[Timeframe.M5]
            prev = k[(k[:, 0] >= day - DAY_MS) & (k[:, 0] < day)]
            prev2 = k[(k[:, 0] >= day - 2 * DAY_MS) & (k[:, 0] < day - DAY_MS)]
            if prev.shape[0] < 200:
                continue
            qv = float(prev[:, 6].sum())
            if qv < cfg.scanner.min_quote_volume_24h:
                continue
            tr = (prev[:, 2] - prev[:, 3]) / prev[:, 4]
            atrp = float(np.mean(tr) * 100)
            ret = abs(float(prev[-1, 4] / prev[0, 1] - 1))
            vchg = float(prev[:, 6].sum() / max(prev2[:, 6].sum(), 1.0)) if prev2.size else 1.0
            stats.append((sym, qv, atrp, ret, vchg))
        if stats:
            arr = np.array([[s[1], s[2], s[3], s[4]] for s in stats])
            ranks = np.argsort(np.argsort(arr, axis=0), axis=0) / max(1, len(stats) - 1)
            vol_ok = np.clip(1.0 - np.abs(arr[:, 1] - np.median(arr[:, 1])) / (np.median(arr[:, 1]) * 3 + 1e-12), 0, 1)
            score = 0.4 * ranks[:, 0] + 0.2 * vol_ok + 0.2 * ranks[:, 2] + 0.2 * ranks[:, 3]
            order = np.argsort(-score)
            chosen = {stats[i][0] for i in order[:top_n]}
            for cs in cfg.scanner.context_symbols:
                if any(s[0] == cs for s in stats):
                    chosen.add(cs)
            out[date_str(day)] = chosen
        day += DAY_MS
    return out


# ---------------------------------------------------------------------------
# Phase 1 worker
# ---------------------------------------------------------------------------


def _opposite_shift(ctx, d: int) -> bool:
    for e in ctx.s5.events[-3:]:
        if e.direction == -d and e.kind == "CHOCH" and e.mss and ctx.now_idx - e.idx <= 1:
            return True
    return False


class ExitVariants:
    """Shadow copies of every published signal, managed with alternative exit rules.

    Entries are identical (a copy is forked at publication); only the post-publication management
    differs (``risk`` overrides such as break-even triggers or scale-outs, and ``tp_pull_atr`` which
    moves every target that many ATR closer to the entry). Used to compare exit policies on exactly
    the same trades.
    """

    def __init__(self, cfg_dump: dict[str, Any], specs: dict[str, dict[str, Any]]) -> None:
        self.trackers: dict[str, tuple[SignalTracker, float]] = {}
        for name, spec in specs.items():
            vc = AppConfig.model_validate(cfg_dump)
            for k, v in spec.get("risk", {}).items():
                setattr(vc.planning.risk, k, v)
            self.trackers[name] = (SignalTracker(vc), float(spec.get("tp_pull_atr", 0.0)))
        self.shadows: dict[str, dict[str, Signal]] = {}

    def fork(self, sig: Signal) -> None:
        out = {}
        for name, (tr, pull) in self.trackers.items():
            v = copy.deepcopy(sig)
            if pull > 0 and v.plan.stop.atr_multiple > 0:
                atr = v.plan.stop.distance / v.plan.stop.atr_multiple
                e = v.plan.entry.preferred
                for t in v.plan.targets:
                    new = t.price - v.d * pull * atr
                    if (new - e) * v.d > 0.25 * v.plan.stop.distance:
                        t.price = new
            rule = tr.protection_rule()
            if rule:
                v.meta["protect_rule"] = rule
            out[name] = v
        self.shadows[sig.id] = out

    def active(self):
        for sid, vs in self.shadows.items():
            for name, v in vs.items():
                if v.is_active:
                    yield self.trackers[name][0], v

    def result(self, sid: str) -> dict[str, dict[str, Any]]:
        out = {}
        for name, v in self.shadows.get(sid, {}).items():
            out[name] = {"state": v.state.value, "realized_r": v.realized_r, "close_ts": v.close_ts, "fill_ts": v.fill_ts,
                         "tp_hit": v.tp_hit, "mfe_r": round(v.mfe_r, 3), "mae_r": round(v.mae_r, 3),
                         "funding_r": v.funding_paid / v.plan.risk.risk_net if v.plan.risk.risk_net > 0 else 0.0,
                         "close_reason": v.close_reason}
        return out


def simulate_symbol(job: dict[str, Any]) -> dict[str, Any]:
    t_start = time.time()
    cfg = AppConfig.model_validate(job["cfg"])
    ac = ArchiveClient(cfg.backtest.cache_dir, cfg.backtest.archive_base_url, cfg.backtest.archive_list_url)
    sym, start, end = job["symbol"], job["start"], job["end"]
    active_days: set[str] = set(job["active_days"])
    hist = load_history(ac, sym, start, end, cfg.backtest.use_book_depth)
    if hist is None:
        return {"symbol": sym, "records": [], "error": "no data"}
    tick = estimate_tick(hist.klines[Timeframe.M1])
    info = SymbolInfo(sym, tick, 0.0)
    sd = SymbolData.create(info, cfg.analysis)
    feed = ReplayFeed(hist, sd)
    feed.warm_until(start)
    ctx_syms = {}
    for cs in (cfg.market_risk.btc_symbol, cfg.market_risk.eth_symbol):
        if cs == sym:
            ctx_syms[cs] = (sd, None)
            continue
        h2 = load_history(ac, cs, start, end)
        if h2 is None:
            continue
        sd2 = SymbolData.create(SymbolInfo(cs, estimate_tick(h2.klines[Timeframe.M1]), 0.0), cfg.analysis)
        f2 = ReplayFeed(h2, sd2)
        f2.warm_until(start)
        ctx_syms[cs] = (sd2, f2)
    builder = ContextBuilder(cfg)
    pipe = SignalPipeline(cfg, builder)
    tracker = SignalTracker(cfg)
    shadows = ExitVariants(job["cfg"], job["variants"]) if job.get("variants") else None
    pending: dict[str, Signal] = {}
    tracked: list[Signal] = []
    finished: list[Signal] = []
    funding_ts = [f[0] for f in hist.funding]
    funding_rates = [f[1] for f in hist.funding]
    fptr = int(np.searchsorted(funding_ts, start)) if funding_ts else 0
    floor = job.get("floor", cfg.backtest.score_floor)
    n_eval = 0
    errors = 0
    for ts, closed in feed.iter_steps():
        if ts > end:
            break
        for cs, (sd2, f2) in ctx_syms.items():
            if f2 is not None:
                while sd2.series[Timeframe.M1].last_open_time + 60_000 < ts:
                    if f2.step() is None:
                        break
        m1 = sd.series[Timeframe.M1]
        b = m1.bar_at(-1)
        o, h, l, c = b.open, b.high, b.low, b.close
        # 1) existing signals see this bar
        for sig in list(tracked) + list(pending.values()):
            tracker.on_bar(sig, b.open_time, o, h, l, c)
        vact = list(shadows.active()) if shadows is not None else []
        for vt, vs in vact:
            vt.on_bar(vs, b.open_time, o, h, l, c)
        # 2) funding
        while fptr < len(funding_ts) and funding_ts[fptr] <= ts:
            for sig in tracked:
                tracker.apply_funding(sig, funding_rates[fptr], c)
            for vt, vs in vact:
                vt.apply_funding(vs, funding_rates[fptr], c)
            fptr += 1
        # 3) time based
        for sig in list(tracked) + list(pending.values()):
            tracker.on_time(sig, ts, c)
        for vt, vs in vact:
            vt.on_time(vs, ts, c)
        # 4) publication of pending setups
        for k, sig in list(pending.items()):
            if not sig.is_active:
                finished.append(sig)
                del pending[k]
                continue
            chased = pipe.gates.chased(c, sig.plan.entry, sig.plan.stop, sig.plan.targets)

            def micro_ok(sig=sig) -> bool:
                mc = builder.micro.confirm(sd.series[Timeframe.M1].view(120), sig.d, sig.plan.setup.poi)
                return mc.confirmed

            ok, why = tracker.ready_to_publish(sig, c, ts, chased, micro_ok)
            if ok:
                tracker.publish(sig, ts, why)
                tracked.append(sig)
                del pending[k]
                if shadows is not None:
                    shadows.fork(sig)
        # 5) 5m evaluation
        day_active = date_str(ts - 1) in active_days
        if Timeframe.M5 in closed and (day_active or tracked or pending):
            try:
                btc = ctx_syms.get(cfg.market_risk.btc_symbol, (None, None))[0]
                eth = ctx_syms.get(cfg.market_risk.eth_symbol, (None, None))[0]
                ctx = builder.build(sd, btc, eth)
            except Exception:
                errors += 1
                log.exception("context build failed %s", sym)
                ctx = None
            if ctx is not None:
                close5 = float(ctx.v5.c[-1])
                for sig in list(tracked) + list(pending.values()):
                    fit = regime_fit(sig.plan.setup.strategy, sig.d, ctx.regime)
                    tracker.on_structure(sig, ts, close5, _opposite_shift(ctx, sig.d), fit)
                if shadows is not None:
                    for vt, vs in list(shadows.active()):
                        fit = regime_fit(vs.plan.setup.strategy, vs.d, ctx.regime)
                        vt.on_structure(vs, ts, close5, _opposite_shift(ctx, vs.d), fit)
                if day_active:
                    n_eval += 1
                    indep = cfg.backtest.independent_strategies
                    res = pipe.evaluate(ctx, score_floor=floor, independent=indep)
                    for plan in res.plans:
                        plan.setup.meta["regime"] = ctx.regime.regime.value
                        plan.setup.meta["vol_regime"] = ctx.regime.vol_regime.value
                        key = f"{plan.setup.strategy}:{plan.direction.value}" if indep else plan.direction.value
                        cur = pending.get(key)
                        if cur is not None and cur.is_active:
                            if plan.score.total <= cur.plan.score.total:
                                continue
                            cur.transition(SignalState.CANCELLED, ts, "replaced by a better setup")
                            finished.append(cur)
                        sig = tracker.create(plan, ts)
                        if plan.entry.execution is ExecutionType.MARKET:
                            tracker.publish(sig, ts, "market execution")
                            tracked.append(sig)
                            pending.pop(key, None)
                            if shadows is not None:
                                shadows.fork(sig)
                        else:
                            pending[key] = sig
        for sig in list(tracked):
            if not sig.is_active:
                finished.append(sig)
                tracked.remove(sig)
    finished.extend(tracked)
    finished.extend(pending.values())
    recs = []
    for s in finished:
        r = asdict(record_from_signal(s))
        if shadows is not None and s.id in shadows.shadows:
            r["variants"] = shadows.result(s.id)
        recs.append(r)
    return {"symbol": sym, "records": recs, "evals": n_eval, "errors": errors, "seconds": time.time() - t_start, "tick": tick}


# ---------------------------------------------------------------------------
# Phase 2 — portfolio simulation
# ---------------------------------------------------------------------------


@dataclass
class TradeResult:
    rec: CandidateRecord
    risk_mult: float
    r: float  # realised R scaled by risk multiplier (0 for unfilled)


class PortfolioSimulator:
    def __init__(self, cfg: AppConfig, closes_5m: dict[str, tuple[np.ndarray, np.ndarray]] | None = None) -> None:
        self.cfg = cfg
        self.closes = closes_5m or {}

    def _returns(self, sym: str, ts: int) -> np.ndarray | None:
        tc = self.closes.get(sym)
        if tc is None:
            return None
        t, c = tc
        k = int(np.searchsorted(t, ts))
        seg = c[max(0, k - self.cfg.portfolio.corr_window_bars - 1) : k]
        return np.diff(np.log(seg)) if seg.size > 30 else None

    def run(self, records: list[CandidateRecord], threshold: float | None = None, min_rr: float | None = None,
            model: ProbabilityModel | None = None, start: int = 0, end: int = 2**62, use_record_threshold: bool = True) -> list[TradeResult]:
        cfg = self.cfg
        pm = PortfolioManager(cfg.portfolio, self._returns)
        recs = sorted((r for r in records if r.published_ts is not None and start <= r.published_ts < end), key=lambda r: r.published_ts)
        active: dict[str, tuple[CandidateRecord, float]] = {}
        out: list[TradeResult] = []

        def settle(until: int) -> None:
            for rid, (rec, mult) in list(active.items()):
                if rec.close_ts is not None and rec.close_ts <= until:
                    if rec.filled:
                        pm.mark_filled(rid)
                    pm.close(rid, rec.close_ts, rec.realized_r, rec.state)
                    del active[rid]

        for rec in recs:
            t = rec.published_ts
            settle(t)
            thr = (rec.threshold if use_record_threshold else cfg.scoring.grade_thresholds["B"]) if threshold is None else threshold
            mult, bump = pm.throttle()
            if rec.score < thr + bump:
                continue
            if min_rr is not None and (not rec.rr_net or rec.rr_net[0] < min_rr):
                continue
            if model is not None:
                p1, pn, n = model.predict(features_from_record(rec), rec.p_tp1_prior, list(rec.p_next_prior))
                if n > 0:
                    g1 = rec.rr_gross[0] if rec.rr_gross else 0.0
                    npg = (rec.rr_net[0] - rec.be_r) / g1 if (g1 > 0 and rec.rr_net) else 1.0
                    prot = protection_from_config(cfg.planning.risk, g1, npg, rec.be_r, rec.be_r)
                    ev, _ = expected_value(rec.rr_net, rec.fractions, p1, pn, rec.be_r, prot)
                    if ev < cfg.planning.risk.min_ev_r:
                        continue
            # same symbol handling
            clash = [(rid, r) for rid, (r, _) in active.items() if r.symbol == rec.symbol]
            skip = False
            for rid, other in clash:
                if other.direction == rec.direction:
                    skip = True
                    break
                filled_now = other.fill_ts is not None and other.fill_ts <= t
                if filled_now or rec.score < other.score + cfg.portfolio.opposite_replace_margin:
                    skip = True
                    break
                # cancel the unfilled opposite signal (it never contributed risk)
                pm.close(rid, t, None, "CANCELLED")
                del active[rid]
                for tr in out:
                    if tr.rec.id == rid:
                        tr.r = 0.0
                        tr.rec = _cancelled(tr.rec, t)
            if skip:
                continue
            dec = pm.check(rec.symbol, 1 if rec.direction == "LONG" else -1, t)
            if not dec.ok:
                continue
            pm.open(rec.id, rec.symbol, 1 if rec.direction == "LONG" else -1, dec.risk_multiplier, t)
            active[rec.id] = (rec, dec.risk_multiplier)
            r = (rec.realized_r or 0.0) * dec.risk_multiplier if rec.filled else 0.0
            out.append(TradeResult(rec, dec.risk_multiplier, r))
        return out


def _cancelled(rec: CandidateRecord, ts: int) -> CandidateRecord:
    d = asdict(rec)
    d.update(state="CANCELLED", close_reason="replaced by opposite signal", fill_ts=None, realized_r=None, close_ts=ts)
    return CandidateRecord(**d)


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------


def run_phase1(cfg: AppConfig, start_ms: int, end_ms: int, symbols: list[str] | None = None, workers: int = 0,
               progress: bool = True, variants: dict[str, dict[str, Any]] | None = None) -> tuple[list[CandidateRecord], dict[str, Any]]:
    bc = cfg.backtest
    ac = ArchiveClient(bc.cache_dir, bc.archive_base_url, bc.archive_list_url)
    t0 = time.time()
    if symbols:
        pool = list(dict.fromkeys(symbols + cfg.scanner.context_symbols))
    else:
        pool, _ = build_universe(ac, cfg, start_ms, end_ms)
    log.info("backtest universe pool", extra={"data": {"n": len(pool), "symbols": pool}})
    prefetch(ac, pool, start_ms, end_ms, with_book=bc.use_book_depth)
    hists = {}
    for s in pool:
        h = load_history(ac, s, start_ms, end_ms)
        if h is not None:
            hists[s] = h
    tops = daily_top(hists, cfg, start_ms, end_ms)
    del hists
    days_by_sym: dict[str, list[str]] = {}
    for day, syms in tops.items():
        for s in syms:
            days_by_sym.setdefault(s, []).append(day)
    jobs = [{"cfg": cfg.model_dump(), "symbol": s, "start": start_ms, "end": end_ms, "active_days": days, "variants": variants}
            for s, days in days_by_sym.items()]
    n_workers = workers or bc.workers or (1 if is_android() else (os.cpu_count() or 2))
    records: list[CandidateRecord] = []
    stats: dict[str, Any] = {"symbols": {}, "pool": pool, "daily_top": {k: sorted(v) for k, v in tops.items()}}
    def collect(sym: str, res: dict[str, Any] | None, err: Exception | None) -> None:
        if err is not None:
            log.error("symbol simulation failed: %s (%r)", sym, err)
            stats["symbols"][sym] = {"error": repr(err)}
            return
        assert res is not None
        records.extend(CandidateRecord(**r) for r in res["records"])
        stats["symbols"][sym] = {k: res.get(k) for k in ("evals", "errors", "seconds", "tick")} | {"records": len(res["records"])}
        if progress:
            log.info("symbol done", extra={"data": {"symbol": sym, **stats["symbols"][sym]}})

    pool = None
    if n_workers > 1 and len(jobs) > 1:
        try:
            pool = cf.ProcessPoolExecutor(n_workers)
        except (ImportError, OSError, NotImplementedError) as e:
            # e.g. Android: no working sem_open -> multiprocessing is unavailable
            log.warning("process pool unavailable (%r): running symbols sequentially", e)
    if pool is None:
        for j in jobs:
            try:
                collect(j["symbol"], simulate_symbol(j), None)
            except Exception as e:
                log.exception("symbol simulation failed: %s", j["symbol"])
                collect(j["symbol"], None, e)
    else:
        with pool as ex:
            futs = {ex.submit(simulate_symbol, j): j["symbol"] for j in jobs}
            for fut in cf.as_completed(futs):
                try:
                    collect(futs[fut], fut.result(), None)
                except Exception as e:
                    collect(futs[fut], None, e)
    stats["elapsed_s"] = time.time() - t0
    return records, stats


def load_closes(cfg: AppConfig, symbols: list[str], start_ms: int, end_ms: int) -> dict[str, tuple[np.ndarray, np.ndarray]]:
    ac = ArchiveClient(cfg.backtest.cache_dir, cfg.backtest.archive_base_url, cfg.backtest.archive_list_url)
    out = {}
    for s in symbols:
        arr = ac.klines(s, Timeframe.M5, start_ms - 2 * DAY_MS, end_ms)
        if arr.size:
            out[s] = (arr[:, 0] + 300_000, arr[:, 4])
    return out
