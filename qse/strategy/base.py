"""Strategy base class and direction-aware helpers.

Every strategy is instantiated *per direction* by the LONG and SHORT engines. The logic is
written once in direction-agnostic form (``d = +1`` long, ``-1`` short) so that both sides
are exact mirror images, while each engine keeps its own enabled list, thresholds and
statistics.
"""

from __future__ import annotations

import math
from abc import ABC, abstractmethod

from qse.config import AppConfig
from qse.core.context import AnalysisContext
from qse.models import ConfirmationPolicy, DataQuality, Direction, Evidence, ExecutionType, Setup, TargetHint, Zone


class Strategy(ABC):
    name: str = "base"
    long_label: str = ""
    short_label: str = ""
    default_confirmation: ConfirmationPolicy = ConfirmationPolicy.PREFERRED
    default_expiry_bars: int = 6
    reversal: bool = False  # counter-trend capable (stricter in strong trends)

    def __init__(self, direction: Direction, cfg: AppConfig) -> None:
        self.direction = direction
        self.d = direction.sign
        self.cfg = cfg
        sc = cfg.strategies
        self.expiry = sc.expiry_bars.get(self.name, self.default_expiry_bars)
        ov = sc.confirmation_override.get(self.name)
        self.confirmation = ConfirmationPolicy(ov) if ov else self.default_confirmation

    @property
    def label(self) -> str:
        return self.long_label if self.d > 0 else self.short_label

    @abstractmethod
    def detect(self, ctx: AnalysisContext) -> Setup | None:  # pragma: no cover - interface
        ...

    # ------------------------------------------------------------------ helpers
    def ev(self, group: str, key: str, score: float, text: str, quality: DataQuality = DataQuality.REAL_BAR,
           features: tuple[str, ...] = ()) -> Evidence:
        return Evidence(group, f"{key}", score, text, quality, features)

    def beyond(self, a: float, b: float) -> float:
        """Signed distance of a beyond b in trade direction (positive = a is 'better side')."""
        return (a - b) * self.d

    def zone(self, p1: float, p2: float, kind: str, tf: str = "5m", strength: float = 0.0, idx: int = -1) -> Zone:
        return Zone(min(p1, p2), max(p1, p2), kind, tf, strength, [kind], idx)

    def proximal(self, z: Zone) -> float:
        """Edge of the zone price meets first coming from the trade side (long: top of demand)."""
        return z.high if self.d > 0 else z.low

    def distal(self, z: Zone) -> float:
        return z.low if self.d > 0 else z.high

    def too_far(self, ctx: AnalysisContext, z: Zone, max_atr: float = 2.0) -> bool:
        """Price already far beyond the zone in trade direction (chasing) or through it the wrong way."""
        a = ctx.atr5
        beyond_prox = self.beyond(ctx.price, self.proximal(z))
        through = self.beyond(self.distal(z), ctx.price)  # >0 when price is past the distal edge (wrong side)
        return beyond_prox > max_atr * a or through > 0.25 * a

    def make_setup(self, ctx: AnalysisContext, poi: Zone, invalidation: float, inv_reason: str, trigger: str,
                   evidence: list[Evidence], *, label: str | None = None, entry_style: str = "level",
                   execution: ExecutionType = ExecutionType.LIMIT, confirmation: ConfirmationPolicy | None = None,
                   stop_anchors: list[tuple[float, str]] | None = None, target_hints: list[TargetHint] | None = None,
                   expiry: int | None = None, meta: dict | None = None) -> Setup | None:
        if not (math.isfinite(invalidation) and math.isfinite(poi.low) and math.isfinite(poi.high)):
            return None
        # invalidation must lie on the losing side of the POI
        if self.beyond(self.distal(poi), invalidation) < 0:
            invalidation = self.distal(poi) - self.d * 0.05 * ctx.atr5
        return Setup(
            symbol=ctx.symbol, direction=self.direction, strategy=self.name, label=label or self.label,
            ts=ctx.ts, bar_index=ctx.now_idx, poi=poi, structural_invalidation=float(invalidation),
            invalidation_reason=inv_reason, trigger=trigger, confirmation=confirmation or self.confirmation,
            evidence=evidence, execution_hint=execution, expiry_bars=expiry or self.expiry, entry_style=entry_style,
            target_hints=target_hints or [], stop_anchors=stop_anchors or [], meta=meta or {},
        )
