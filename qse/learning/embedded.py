"""Calibration model embedded in the single-file build.

In the package this stays ``None`` and models are read from ``models/``. The single-file
build (tools/build_single_file.py) replaces it with the JSON of the currently active,
validated model, so ``stp1.py`` works without a ``models/`` directory. It is only used when no
``models/registry.json`` exists; an explicit registry (including ``model prior``) always wins.
"""

EMBEDDED_MODEL_JSON: str | None = None
