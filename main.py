#!/usr/bin/env python3
"""QSE command line.

  python main.py live      --config config/config.yaml
  python main.py backtest  --start 2026-10-01 --end 2026-11-25 [--symbols BTCUSDT,ETHUSDT] [--out reports/run1]
  python main.py report    --records reports/run1/records.jsonl.gz --start ... --end ... --out reports/run1b
  python main.py model     list | rollback | activate <version> | prior
  python main.py scan      (one-off TOP-N scan against the live exchange)
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys

from qse.config import load_config
from qse.logging_setup import setup_logging


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="qse", description="Binance USDT-M Futures 5m Quant Signal Engine")
    ap.add_argument("--config", default=None, help="YAML config file (defaults: built-in)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("live", help="run the live signal engine")
    b = sub.add_parser("backtest", help="historical replay + walk-forward + calibration report")
    b.add_argument("--start", required=True)
    b.add_argument("--end", required=True)
    b.add_argument("--symbols", default="", help="comma separated fixed universe (default: survivorship-aware archive TOP)")
    b.add_argument("--out", default="reports/latest")
    b.add_argument("--workers", type=int, default=0)
    r = sub.add_parser("report", help="re-run portfolio phase / walk-forward from saved records")
    r.add_argument("--records", required=True)
    r.add_argument("--start", required=True)
    r.add_argument("--end", required=True)
    r.add_argument("--out", default="reports/rerun")
    m = sub.add_parser("model", help="calibration model registry")
    m.add_argument("action", choices=["list", "rollback", "activate", "prior"])
    m.add_argument("version", nargs="?")
    sub.add_parser("scan", help="one-off dynamic TOP-N scan (needs exchange access)")
    args = ap.parse_args(argv)

    cfg = load_config(args.config)
    lc = cfg.logging
    setup_logging(lc.level, lc.json_format, lc.file if args.cmd == "live" else None, lc.max_bytes, lc.backup_count)

    if args.cmd == "backtest":
        from qse.backtest.runner import run

        syms = [s.strip().upper() for s in args.symbols.split(",") if s.strip()] or None
        path = run(cfg, args.start, args.end, syms, args.out, args.workers)
        print(f"report: {path}")
        return 0
    if args.cmd == "report":
        from qse.backtest.runner import run

        path = run(cfg, args.start, args.end, None, args.out, records_path=args.records)
        print(f"report: {path}")
        return 0
    if args.cmd == "model":
        from qse.learning.registry import ModelRegistry

        reg = ModelRegistry(cfg.learning.models_dir)
        if args.action == "list":
            print(json.dumps(reg._read(), indent=1))
        elif args.action == "rollback":
            print("active:", reg.rollback("manual rollback"))
        elif args.action == "activate":
            reg.set_active(args.version)
            print("active:", args.version)
        else:
            reg.set_active(None)
            print("active: prior (uncalibrated)")
        return 0
    if args.cmd == "scan":
        from qse.core.app import run_scan_once

        return asyncio.run(run_scan_once(cfg))
    if args.cmd == "live":
        from qse.core.app import LiveApp

        app = LiveApp(cfg)
        try:
            asyncio.run(app.run())
        except KeyboardInterrupt:
            pass
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
