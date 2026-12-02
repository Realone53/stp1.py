"""Platform detection."""

from __future__ import annotations

import os
import sys


def is_android() -> bool:
    """True on Android (e.g. Pydroid 3): no multiprocessing semaphores, limited CPU / battery / data."""
    return hasattr(sys, "getandroidapilevel") or "ANDROID_ROOT" in os.environ
