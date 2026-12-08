"""Build the untouched confirmation period H0 (2025-01-01 .. 2025-06-30): daily top-20 universe, archive download and
the pattern-detector replay records (same code path as `stp5m.py adaptive`). Prints counts only, never outcomes.

    python tools/combo/h0_build.py <out dir>          # writes <out>/universe.json and <out>/records.jsonl.gz
"""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import stp5m as m  # noqa: E402


def main() -> None:
    out = Path(sys.argv[1])
    S = m.Settings()
    S.research.strategies = list(m.STRATEGY_NAMES)
    rs = S.research
    a, b = m.parse_day("2025-01-01"), m.parse_day("2025-07-01")
    store = m.ArchiveStore(rs.cache_dir, rs.archive_url)

    def say(msg: str) -> None:
        print(f"{time.strftime('%H:%M:%S')} {msg}", flush=True)
    u = m.research_universe(store, S, a, b, out, say)
    jobs = m.make_jobs(u, S, str(store.root), rs.use_book_depth)
    say(f"H0: {len(jobs)} jobs over {len({j.symbol for j in jobs})} symbols")
    m.prefetch(store, jobs, S, say)
    store.klines(S.universe.context_symbol, "1m", a - rs.warmup_days * m.DAY, b + m.DAY)
    res = m.run_phase1(jobs, os.cpu_count() or 4, out / "records.jsonl.gz", say)
    say(f"done: {len(res)} jobs, {sum(len(r['records']) for r in res)} setups")


if __name__ == "__main__":
    main()
