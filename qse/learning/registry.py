"""Model registry: versioning, validation-gated activation, rollback.

models/
  calibration-<version>.json   immutable model files
  registry.json                {"active": version|null, "history": [...]}
"""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path

from qse.learning.embedded import EMBEDDED_MODEL_JSON
from qse.learning.model import CalibratedModel
from qse.planning.risk import PriorModel, ProbabilityModel

log = logging.getLogger(__name__)


class ModelRegistry:
    def __init__(self, models_dir: str = "models") -> None:
        self.dir = Path(models_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.path = self.dir / "registry.json"

    def _read(self) -> dict:
        if self.path.is_file():
            return json.loads(self.path.read_text(encoding="utf-8"))
        return {"active": None, "history": []}

    def _write(self, d: dict) -> None:
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(d, indent=1), encoding="utf-8")
        tmp.replace(self.path)

    def _materialize_embedded(self) -> None:
        """Before the first write, persist the embedded model as an ordinary, active version so that
        creating models/registry.json (e.g. by a quick backtest) never silently drops it."""
        if self.path.is_file() or not EMBEDDED_MODEL_JSON:
            return
        m = CalibratedModel.from_json(EMBEDDED_MODEL_JSON)
        (self.dir / f"calibration-{m.version}.json").write_text(EMBEDDED_MODEL_JSON, encoding="utf-8")
        self._write({"active": m.version, "history": [{"version": m.version, "created": int(time.time()), "source": "embedded",
                                                       "activated": True, "previous_active": None,
                                                       "validation": m.meta.get("validation", {})}]})

    def save(self, model: CalibratedModel, validation: dict, activate: bool) -> Path:
        self._materialize_embedded()
        p = self.dir / f"calibration-{model.version}.json"
        model.meta["validation"] = validation
        p.write_text(model.to_json(), encoding="utf-8")
        reg = self._read()
        reg["history"].append({"version": model.version, "created": int(time.time()), "validation": validation,
                               "activated": bool(activate), "previous_active": reg.get("active")})
        if activate:
            reg["active"] = model.version
        self._write(reg)
        log.info("model saved", extra={"data": {"version": model.version, "activated": activate, **validation}})
        return p

    def active_version(self) -> str | None:
        if not self.path.is_file() and EMBEDDED_MODEL_JSON:
            return "embedded:" + str(CalibratedModel.from_json(EMBEDDED_MODEL_JSON).version)
        return self._read().get("active")

    def load(self, version: str) -> CalibratedModel:
        return CalibratedModel.from_json((self.dir / f"calibration-{version}.json").read_text(encoding="utf-8"))

    def load_active(self) -> ProbabilityModel:
        if not self.path.is_file() and EMBEDDED_MODEL_JSON:
            try:
                return CalibratedModel.from_json(EMBEDDED_MODEL_JSON)
            except Exception:
                log.exception("embedded model failed to load; falling back to prior")
                return PriorModel()
        v = self.active_version()
        if not v:
            return PriorModel()
        try:
            return self.load(v)
        except Exception:
            log.exception("active model %s failed to load; falling back to prior", v)
            return PriorModel()

    def rollback(self, reason: str) -> str | None:
        """Re-activate the previously active version (or the prior if none)."""
        self._materialize_embedded()
        reg = self._read()
        cur = reg.get("active")
        prev = None
        for h in reversed(reg["history"]):
            if h["version"] == cur:
                prev = h.get("previous_active")
                break
        reg["active"] = prev
        reg["history"].append({"version": prev, "created": int(time.time()), "rollback_from": cur, "reason": reason})
        self._write(reg)
        log.warning("model rollback", extra={"data": {"from": cur, "to": prev, "reason": reason}})
        return prev

    def set_active(self, version: str | None) -> None:
        self._materialize_embedded()
        reg = self._read()
        if version is not None and not (self.dir / f"calibration-{version}.json").is_file():
            raise FileNotFoundError(version)
        reg["history"].append({"version": version, "created": int(time.time()), "manual_from": reg.get("active")})
        reg["active"] = version
        self._write(reg)
