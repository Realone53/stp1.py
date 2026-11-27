"""Structured logging (JSON lines) with rotation and secret masking."""

from __future__ import annotations

import json
import logging
import logging.handlers
import re
import sys
import time
from pathlib import Path
from typing import Any

_SECRET_RE = re.compile(r"(bot\d{6,}:[A-Za-z0-9_-]{20,})")


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)) + f".{int(record.msecs):03d}Z",
            "level": record.levelname,
            "logger": record.name,
            "msg": _mask(record.getMessage()),
        }
        extra = getattr(record, "data", None)
        if isinstance(extra, dict):
            payload.update({k: _mask_obj(v) for k, v in extra.items()})
        if record.exc_info:
            payload["exc"] = _mask(self.formatException(record.exc_info))
        return json.dumps(payload, default=str, ensure_ascii=False)


class TextFormatter(logging.Formatter):
    def __init__(self) -> None:
        super().__init__("%(asctime)s %(levelname)-7s %(name)s: %(message)s", "%Y-%m-%d %H:%M:%S")

    def format(self, record: logging.LogRecord) -> str:
        s = super().format(record)
        extra = getattr(record, "data", None)
        if isinstance(extra, dict) and extra:
            s += " " + json.dumps({k: _mask_obj(v) for k, v in extra.items()}, default=str, ensure_ascii=False)
        return _mask(s)


def _mask(s: str) -> str:
    return _SECRET_RE.sub("bot***", s)


def _mask_obj(v: Any) -> Any:
    if isinstance(v, str):
        return _mask(v)
    return v


def setup_logging(level: str = "INFO", json_format: bool = True, file: str | None = None,
                  max_bytes: int = 20_000_000, backup_count: int = 5) -> None:
    root = logging.getLogger()
    for h in list(root.handlers):
        root.removeHandler(h)
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    fmt: logging.Formatter = JsonFormatter() if json_format else TextFormatter()
    try:  # Windows consoles (cp1254 etc.) cannot encode every symbol used in messages
        sys.stdout.reconfigure(errors="backslashreplace")  # type: ignore[attr-defined]
    except (AttributeError, ValueError):
        pass
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    root.addHandler(sh)
    if file:
        Path(file).parent.mkdir(parents=True, exist_ok=True)
        fh = logging.handlers.RotatingFileHandler(file, maxBytes=max_bytes, backupCount=backup_count, encoding="utf-8")
        fh.setFormatter(JsonFormatter())
        root.addHandler(fh)
    for noisy in ("websockets", "aiohttp.access", "asyncio"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def log_event(logger: logging.Logger, level: int, msg: str, **data: Any) -> None:
    logger.log(level, msg, extra={"data": data})
