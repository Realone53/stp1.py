"""Universe + archive download for one period (no detector replay). Prints counts only.

    python tools/levels/build_period.py 2024-07-01 2025-01-01 <out dir>    # writes <out>/universe.json
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import stp5m as m  # noqa: E402


def main() -> None:
    a, b, out = m.parse_day(sys.argv[1]), m.parse_day(sys.argv[2]), Path(sys.argv[3])
    S = m.Settings()
    rs = S.research
    store = m.ArchiveStore(rs.cache_dir, rs.archive_url)

    def say(msg: str) -> None:
        print(f"{time.strftime('%H:%M:%S')} {msg}", flush=True)
    u = m.research_universe(store, S, a, b, out, say)
    jobs = m.make_jobs(u, S, str(store.root), rs.use_book_depth)
    say(f"{len(jobs)} jobs over {len({j.symbol for j in jobs})} symbols")
    m.prefetch(store, jobs, S, say)
    store.klines(S.universe.context_symbol, "1m", a - rs.warmup_days * m.DAY, b + m.DAY)
    say("download done")


if __name__ == "__main__":
    main()
