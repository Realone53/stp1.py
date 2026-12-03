#!/usr/bin/env python3
"""QSE command line.

  python main.py                       (no arguments: interactive Turkish menu — e.g. Pydroid 3 "Run" button)
  python main.py live      [--config config/config.yaml]
  python main.py scan      (one-off TOP-N scan against the live exchange)
  python main.py swing-scan  (one-off 4h swing scan: last closed 4h bar + watchlist)
  python main.py setup     (Telegram token / chat id wizard -> .env)
  python main.py test-telegram
  python main.py backtest  --start 2026-10-01 --end 2026-11-25 [--symbols BTCUSDT,ETHUSDT] [--out reports/run1]
  python main.py report    --records reports/run1/records.jsonl.gz --start ... --end ... --out reports/run1b
  python main.py model     list | rollback | activate <version> | prior

The program works in its *home* directory (default: the folder that contains this file), where it
reads .env / config/ / models/ and writes data/, logs/ and reports/. Override with --home.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from pathlib import Path

from qse.config import load_config
from qse.interactive import run_menu, send_test_message, setup_telegram
from qse.logging_setup import setup_logging

CONFIG_CANDIDATES = ("config/config.yaml", "config/config.json", "config.yaml", "config.json")


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="qse", description="Binance USDT-M Futures 5m Quant Signal Engine")
    ap.add_argument("--config", default=None, help="YAML/JSON config file (default: auto-detect, else built-in defaults)")
    ap.add_argument("--home", default=None, help="working directory (default: the folder of this file)")
    sub = ap.add_subparsers(dest="cmd")
    sub.add_parser("live", help="run the live signal engine")
    sub.add_parser("scan", help="one-off dynamic TOP-N scan (needs exchange access)")
    sub.add_parser("swing-scan", help="one-off 4h swing scan: signals on the last closed 4h bar + watchlist")
    sub.add_parser("setup", help="Telegram setup wizard (writes .env)")
    sub.add_parser("test-telegram", help="send a Telegram test message")
    sub.add_parser("menu", help="interactive menu")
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
    return ap


def run_command(args: argparse.Namespace) -> int:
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
            print(f"active model: {reg.active_version() or 'none (prior, uncalibrated)'}")
            for h in reg._read().get("history", []):
                val = h.get("validation", {})
                print(f"  {h.get('version')}  activated={h.get('activated')}  holdout_passed={val.get('passed')}"
                      f"  train_n={val.get('train', {}).get('n')}")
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
    if args.cmd == "swing-scan":
        from qse.swing.engine import run_swing_scan

        return asyncio.run(run_swing_scan(cfg))
    if args.cmd == "setup":
        setup_telegram(cfg)
        return 0
    if args.cmd == "test-telegram":
        return 0 if send_test_message(cfg) else 1
    if args.cmd == "live":
        from qse.core.app import LiveApp

        app = LiveApp(cfg)
        try:
            asyncio.run(app.run())
        except KeyboardInterrupt:
            pass
        return 0
    return 1


def main(argv: list[str] | None = None) -> int:
    ap = build_parser()
    args = ap.parse_args(argv)
    home = Path(args.home) if args.home else Path(sys.argv[0] or __file__).resolve().parent
    if home.is_dir():
        os.chdir(home)
    if args.config is None:
        args.config = next((c for c in CONFIG_CANDIDATES if Path(c).is_file()), None)
    if args.cmd in (None, "menu"):
        interactive = bool(sys.stdin) and sys.stdin.isatty()
        if args.cmd is None and not interactive and not hasattr(sys, "getandroidapilevel"):
            ap.print_help()  # no terminal attached and no command: print usage instead of waiting for input
            return 0

        def sub_command(argv_list: list[str]) -> int:
            sub_args = ap.parse_args((["--config", args.config] if args.config else []) + argv_list)
            return run_command(sub_args)

        return run_menu(args.config, sub_command)
    return run_command(args)


if __name__ == "__main__":
    sys.exit(main())
