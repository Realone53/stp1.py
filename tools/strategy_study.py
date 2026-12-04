"""Independent strategy study on Binance archive data (same code path as live signals).

Phase 1 replays every bar through ContextBuilder -> SignalPipeline -> SignalTracker with
``backtest.independent_strategies`` on, so each strategy keeps its own pending slot and does not compete
with the others. Each strategy is then replayed alone through the portfolio rules (one signal per symbol
and direction at a time, cooldowns, limits) as if it were the only strategy traded.

usage:
  python tools/strategy_study.py --start 2026-08-01 --end 2026-11-25 --out reports/strategy_study [--workers 4]
  python tools/strategy_study.py --records reports/strategy_study/records.jsonl.gz --start ... --end ... --out ...

Everything reported is measured: fees (maker/taker), slippage, funding, trade-through limit fills and
conservative intra-bar ordering are those of the backtest engine. Order book (L2) history does not exist in
the public archive, so book-based evidence is absent here (it is used live only).
"""

from __future__ import annotations

import argparse
import json
import pprint
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from qse.analytics.performance import summarize  # noqa: E402
from qse.analytics.report import load_records, save_records  # noqa: E402
from qse.backtest.engine import PortfolioSimulator, load_closes, run_phase1  # noqa: E402
from qse.backtest.walkforward import to_trades  # noqa: E402
from qse.config import AppConfig  # noqa: E402
from qse.logging_setup import setup_logging  # noqa: E402
from qse.utils.timeutil import parse_date  # noqa: E402

DAY = 86_400_000
KEYS = ("signals", "filled", "fill_rate", "win_rate", "profit_factor", "expectancy_r", "net_r", "max_drawdown_r",
        "tp1_hit_rate", "tp2_hit_rate", "tp3_hit_rate", "stop_hit_rate", "avg_minutes_to_tp1", "avg_minutes_to_sl")

# the user's three core strategies, each split into the variants its label records
FAMILIES: dict[str, tuple[str, ...]] = {
    "1. Liquidity sweep + reclaim (+ MSS)": ("liquidity_sweep_reclaim",),
    "2. Breakout + retest (+ order flow)": ("breakout_retest",),
    "3a. Harmonic Bat / Alt Bat + PRZ": ("harmonic_bat",),
    "3b. Harmonic AB=CD + PRZ": ("harmonic_abcd",),
    "3c. Harmonic Gartley + PRZ": ("harmonic_gartley",),
    "3d. Harmonic Butterfly / Crab / Deep Crab": ("harmonic_butterfly_crab",),
    "Flag continuation": ("flag_continuation",),
    "Hikkake": ("hikkake",),
}


def day_cluster_ci(trades, n_boot: int = 2000, seed: int = 11) -> tuple[float, float] | None:
    fil = [t for t in trades if t.filled and t.close_ts is not None]
    if len(fil) < 10:
        return None
    days = np.array([(t.fill_ts or t.published_ts) // DAY for t in fil])
    r = np.array([t.r for t in fil])
    ud, inv = np.unique(days, return_inverse=True)
    sums, cnts = np.bincount(inv, weights=r), np.bincount(inv)
    rng = np.random.default_rng(seed)
    bs = []
    for _ in range(n_boot):
        k = rng.integers(0, ud.size, ud.size)
        c = cnts[k].sum()
        if c:
            bs.append(sums[k].sum() / c)
    return float(np.percentile(bs, 2.5)), float(np.percentile(bs, 97.5))


def metrics(trades, days: float) -> dict[str, Any]:
    m = summarize(trades, 1.0)
    out = {k: m.get(k) for k in KEYS}
    out["signals_per_day"] = m["signals"] / days if days > 0 else 0.0
    out["ci95"] = day_cluster_ci(trades)
    fil = [t for t in trades if t.filled and t.close_ts is not None and t.fill_ts is not None]
    out["avg_hold_min"] = float(np.mean([(t.close_ts - t.fill_ts) / 60000 for t in fil])) if fil else None
    # stop before TP1 (the trade never paid anything)
    out["stop_first_rate"] = float(np.mean([t.state == "STOPPED" and t.tp_hit == 0 for t in fil])) if fil else None
    return out


def run_group(sim: PortfolioSimulator, recs, start: int, end: int, threshold: float | None) -> list:
    return to_trades(sim.run(recs, threshold=threshold, start=start, end=end + 1))


def costs(recs) -> dict[str, float | None]:
    fil = [r for r in recs if r.fill_ts is not None and r.realized_r is not None]
    if not fil:
        return {"entry_cost_r": None, "tp1_cost_r": None, "funding_r": None}
    tp1_cost = [r.rr_gross[0] - r.rr_net[0] for r in fil if r.rr_gross and r.rr_net]
    return {"entry_cost_r": float(np.mean([-r.be_r for r in fil])),
            "tp1_cost_r": float(np.mean(tp1_cost)) if tp1_cost else None,
            "funding_r": float(np.mean([r.funding_r for r in fil]))}


def fmt(v: Any, pct: bool = False) -> str:
    if v is None:
        return "–"
    if isinstance(v, (list, tuple)):
        return f"[{v[0]:+.3f}, {v[1]:+.3f}]"
    if isinstance(v, float):
        if pct:
            return f"{100 * v:.0f}%"
        return f"{v:+.3f}" if abs(v) < 100 else f"{v:+.0f}"
    return str(v)


def row(name: str, m: dict[str, Any]) -> str:
    return (f"| {name} | {m['signals']} | {m['signals_per_day']:.1f} | {m['filled']} | {fmt(m.get('win_rate'), True)} | "
            f"{fmt(m.get('expectancy_r'))} | {fmt(m.get('ci95'))} | {m['profit_factor']:.2f} | {fmt(m.get('net_r'))} | "
            f"{fmt(m.get('max_drawdown_r'))} | {fmt(m.get('tp1_hit_rate'), True)} | {fmt(m.get('tp2_hit_rate'), True)} | "
            f"{fmt(m.get('tp3_hit_rate'), True)} | {fmt(m.get('stop_first_rate'), True)} | "
            f"{m['avg_hold_min']:.0f} |" if m.get("filled") else f"| {name} | {m['signals']} | {m['signals_per_day']:.1f} | 0 | – | – | – | – | – | – | – | – | – | – | – |")


HDR = ("| group | signals | /day | filled | win | avg R | 95% CI (day-clustered) | PF | net R | max DD R | TP1 | TP2 | TP3 | "
       "stop first | hold min |\n|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|")


def analyse(cfg: AppConfig, records, start: int, end: int, out_dir: Path) -> dict[str, Any]:
    days = (end - start) / DAY
    syms = sorted({r.symbol for r in records})
    sim = PortfolioSimulator(cfg, load_closes(cfg, syms, start, end))
    mid = start + (end - start) // 2
    thr_b = cfg.scoring.grade_thresholds["B"]
    by_strat: dict[str, list] = defaultdict(list)
    for r in records:
        by_strat[r.strategy].append(r)
    res: dict[str, Any] = {"period_days": days, "strategies": {}, "labels": {}, "families": {}}
    for level, thr in (("all", 0.0), ("tradable", None)):
        for s, recs in sorted(by_strat.items()):
            tr = run_group(sim, recs, start, end, thr)
            m = metrics(tr, days)
            m.update(costs([t_rec for t_rec in recs if t_rec.id in {t.id for t in tr}]))
            halves = {}
            for hname, a, b in (("first_half", start, mid), ("second_half", mid, end)):
                halves[hname] = metrics(run_group(sim, recs, a, b, thr), (b - a) / DAY)
            dirs = {d: metrics([t for t in tr if t.direction == d], days) for d in ("LONG", "SHORT")}
            reg = defaultdict(list)
            for t in tr:
                reg[t.regime].append(t)
            vol_of = {r.id: r.vol_regime for r in recs}
            vol = defaultdict(list)
            for t in tr:
                vol[vol_of.get(t.id, "")].append(t)
            res["strategies"].setdefault(level, {})[s] = {
                **m, "halves": halves, "direction": dirs,
                "regime": {k: metrics(v, days) for k, v in sorted(reg.items())},
                "vol_regime": {k: metrics(v, days) for k, v in sorted(vol.items())},
            }
            if level == "all":
                lab = defaultdict(list)
                lab_of = {r.id: r.label for r in recs}
                for t in tr:
                    lab[lab_of.get(t.id, "")].append(t)
                res["labels"][s] = {k: metrics(v, days) for k, v in sorted(lab.items())}
        # every strategy together, one signal per symbol/direction at a time (first come)
        res["strategies"][level]["*ALL (combined)"] = metrics(run_group(sim, records, start, end, thr), days)
    (out_dir / "results.json").write_text(json.dumps(res, indent=1, default=str))
    return res


def write_md(res: dict[str, Any], out_dir: Path, meta: dict[str, Any]) -> Path:
    L = ["# Independent strategy study (5m, Binance USDT-M archive)", "",
         "> Measured on historical data with fees, slippage, funding, trade-through limit fills and conservative intra-bar "
         "ordering. Every strategy is tested **alone** (own signal slot, own portfolio replay). Past results do not guarantee "
         "future results.", ""]
    L += [f"- **{k}**: {v}" for k, v in meta.items()]
    for level, title in (("all", "All published candidates (score ≥ research floor)"),
                         ("tradable", "Tradable threshold (grade B and above, regime-adjusted)")):
        L += ["", f"## {title}", "", HDR]
        st = res["strategies"][level]
        for s in sorted(st, key=lambda k: (k.startswith("*"), -(st[k].get("expectancy_r") or -9))):
            L.append(row(s, st[s]))
    L += ["", "## Pre-registered verdict (reports/strategy_study/preregistration.md)", "",
          "| strategy | filled | avg R | 95% CI | proven | failed criteria |", "|---|---:|---:|---|---|---|"]
    st = res["strategies"]["all"]
    for s in sorted((k for k in st if not k.startswith("*") and st[k].get("filled")), key=lambda k: -(st[k].get("expectancy_r") or -9)):
        ok, fails = verdict(res, s)
        L.append(f"| {s} | {st[s]['filled']} | {fmt(st[s].get('expectancy_r'))} | {fmt(st[s].get('ci95'))} | "
                 f"{'**YES**' if ok else 'no'} | {'; '.join(fails) or '–'} |")
    if not any(verdict(res, s)[0] for s in st if not s.startswith("*") and st[s].get("filled")):
        L += ["", "**No strategy meets the pre-registered criteria.** No 5m strategy is labelled proven, so there is nothing "
                  "proven to combine; 5m signals stay marked as unproven / observation."]
    L += ["", "## The three core strategies and the pattern strategies (all candidates)", ""]
    for fam, names in FAMILIES.items():
        for s in names:
            if s not in st:
                L += [f"### {fam}", "", "no signals in the period", ""]
                continue
            m = st[s]
            L += [f"### {fam} — `{s}`", "", HDR, row("all", m), row("first half", m["halves"]["first_half"]),
                  row("second half", m["halves"]["second_half"]), row("LONG", m["direction"]["LONG"]),
                  row("SHORT", m["direction"]["SHORT"])]
            for k, v in m["regime"].items():
                L.append(row(f"regime {k}", v))
            for k, v in m["vol_regime"].items():
                L.append(row(f"volatility {k}", v))
            for k, v in res["labels"].get(s, {}).items():
                L.append(row(f"label: {k}", v))
            L += ["", f"Costs per filled trade: entry {fmt(m.get('entry_cost_r'))}R, round trip to TP1 {fmt(m.get('tp1_cost_r'))}R, "
                      f"funding {fmt(m.get('funding_r'))}R.", ""]
    p = out_dir / "strategy_study.md"
    p.write_text("\n".join(L) + "\n")
    return p


def verdict(res: dict[str, Any], s: str) -> tuple[bool, list[str]]:
    """Pre-registered criteria (reports/strategy_study/preregistration.md)."""
    m = res["strategies"]["all"][s]
    t = res["strategies"].get("tradable", {}).get(s, {})
    fails = []
    if (m.get("filled") or 0) < 100:
        fails.append(f"only {m.get('filled') or 0} filled trades (< 100)")
    if not (m.get("expectancy_r") or -1) > 0:
        fails.append(f"mean {m.get('expectancy_r') or 0:+.3f}R <= 0")
    ci = m.get("ci95")
    if not ci or ci[0] <= -0.05:
        fails.append("CI lower bound <= -0.05R" if ci else "no CI")
    for h in ("first_half", "second_half"):
        e = m["halves"][h].get("expectancy_r")
        if e is None or e <= 0:
            fails.append(f"{h.replace('_', ' ')} {e if e is not None else float('nan'):+.3f}R")
    if (t.get("filled") or 0) >= 30 and (t.get("expectancy_r") or 0) < -0.05:
        fails.append(f"tradable-threshold subset {t['expectancy_r']:+.3f}R")
    return not fails, fails


def write_record(res: dict[str, Any], period: str, path: Path) -> None:
    rec = {}
    for s, m in res["strategies"]["all"].items():
        if s.startswith("*") or not m.get("filled"):
            continue
        ok, fails = verdict(res, s)
        rec[s] = {"n": m["filled"], "win": round(m["win_rate"], 4), "avg_r": round(m["expectancy_r"], 4),
                  "ci": [round(x, 4) for x in m["ci95"]] if m.get("ci95") else None,
                  "halves": [round(m["halves"][h].get("expectancy_r") or 0.0, 4) for h in ("first_half", "second_half")],
                  "proven": ok, "fails": fails}
    src = path.read_text()
    head = src[: src.index("STUDY_PERIOD = ")]
    tail = src[src.index("\n\ndef strategy_record"):]
    body = f"STUDY_PERIOD = {period!r}\nSTRATEGY_RECORD: dict[str, dict[str, Any]] = {pprint.pformat(rec, sort_dicts=False, width=110)}\n"
    path.write_text(head + body + tail)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--out", default="reports/strategy_study")
    ap.add_argument("--records", default="")
    ap.add_argument("--symbols", default="")
    ap.add_argument("--workers", type=int, default=0)
    ap.add_argument("--pool", type=int, default=30)
    ap.add_argument("--top", type=int, default=20)
    ap.add_argument("--write-record", action="store_true", help="regenerate qse/notify/strategy_record.py from the results")
    a = ap.parse_args()
    cfg = AppConfig()
    cfg.logging.json_format = False
    cfg.backtest.pool_size, cfg.backtest.top_n, cfg.backtest.score_floor = a.pool, a.top, 0.0
    cfg.backtest.independent_strategies = True
    cfg.telegram.enabled = False
    setup_logging("WARNING", json_format=False)
    start, end = parse_date(a.start), parse_date(a.end)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    if a.records:
        records = load_records(a.records)
        stats: dict[str, Any] = {"loaded_from": a.records}
    else:
        syms = [s for s in a.symbols.split(",") if s] or None
        records, stats = run_phase1(cfg, start, end, syms, a.workers, progress=False)
        save_records(str(out), records)
    res = analyse(cfg, records, start, end, out)
    meta = {"period": f"{a.start} .. {a.end}", "symbols (pool)": ", ".join(stats.get("pool", sorted({r.symbol for r in records}))),
            "universe": f"each day the top {a.top} of the pool by the previous day's statistics (survivorship-aware)",
            "candidates recorded": len(records), "phase-1 seconds": round(float(stats.get("elapsed_s", 0.0)), 1),
            "order-flow data": "kline taker-buy volume (real, bar level); no L2 / tick history in the archive"}
    p = write_md(res, out, meta)
    if a.write_record:
        write_record(res, f"{a.start} .. {a.end}", ROOT / "qse" / "notify" / "strategy_record.py")
    print(p)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
