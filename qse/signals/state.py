"""Signal state machine.

RAW_CANDIDATE -> ANALYZING -> SETUP_VALIDATED -> ENTRY_ARMED -> ENTRY_TRIGGERED -> ENTRY_FILLED
-> TP1_HIT -> TP2_HIT -> TP3_HIT / CLOSED, with INVALIDATED, EXPIRED, CANCELLED, MISSED, STOPPED,
PARTIAL_EXIT as alternative states. Every transition is validated and recorded.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from qse.models import SignalState as S
from qse.models import TradePlan

ALLOWED: dict[S, frozenset[S]] = {
    S.RAW_CANDIDATE: frozenset({S.ANALYZING, S.CANCELLED}),
    S.ANALYZING: frozenset({S.SETUP_VALIDATED, S.CANCELLED, S.INVALIDATED}),
    S.SETUP_VALIDATED: frozenset({S.ENTRY_ARMED, S.ENTRY_TRIGGERED, S.EXPIRED, S.INVALIDATED, S.CANCELLED, S.MISSED}),
    S.ENTRY_ARMED: frozenset({S.ENTRY_TRIGGERED, S.ENTRY_FILLED, S.EXPIRED, S.INVALIDATED, S.CANCELLED, S.MISSED}),
    S.ENTRY_TRIGGERED: frozenset({S.ENTRY_FILLED, S.EXPIRED, S.INVALIDATED, S.CANCELLED, S.MISSED}),
    S.ENTRY_FILLED: frozenset({S.TP1_HIT, S.STOPPED, S.CLOSED, S.PARTIAL_EXIT}),
    S.PARTIAL_EXIT: frozenset({S.TP1_HIT, S.STOPPED, S.CLOSED}),
    S.TP1_HIT: frozenset({S.TP2_HIT, S.CLOSED, S.STOPPED}),
    S.TP2_HIT: frozenset({S.TP3_HIT, S.CLOSED, S.STOPPED}),
    S.TP3_HIT: frozenset(),
    S.CLOSED: frozenset(),
    S.STOPPED: frozenset(),
    S.INVALIDATED: frozenset(),
    S.EXPIRED: frozenset(),
    S.CANCELLED: frozenset(),
    S.MISSED: frozenset(),
}


class InvalidTransition(Exception):
    pass


@dataclass(slots=True)
class Exit:
    ts: int
    price: float
    fraction: float
    reason: str
    pnl: float  # price units per 1 unit position for this fraction (net of exit fee/slippage)


@dataclass(slots=True)
class StateEvent:
    ts: int
    old: S
    new: S
    reason: str
    data: dict[str, Any] = field(default_factory=dict)


@dataclass
class Signal:
    id: str
    plan: TradePlan
    state: S
    created_ts: int
    expiry_ts: int
    updated_ts: int = 0
    published_ts: int | None = None
    armed_ts: int | None = None
    zone_touch_ts: int | None = None
    fill_ts: int | None = None
    fill_price: float | None = None
    current_stop: float = 0.0
    remaining: float = 1.0
    tp_hit: int = 0
    exits: list[Exit] = field(default_factory=list)
    mae_r: float = 0.0
    mfe_r: float = 0.0
    funding_paid: float = 0.0
    realized_r: float | None = None
    close_ts: int | None = None
    close_reason: str = ""
    telegram_msg_id: int | None = None
    events: list[StateEvent] = field(default_factory=list)
    version: int = 0
    meta: dict[str, Any] = field(default_factory=dict)

    @property
    def symbol(self) -> str:
        return self.plan.symbol

    @property
    def direction(self):
        return self.plan.direction

    @property
    def d(self) -> int:
        return self.plan.direction.sign

    @property
    def published(self) -> bool:
        return self.published_ts is not None

    @property
    def is_open_position(self) -> bool:
        return self.state.is_filled

    @property
    def is_active(self) -> bool:
        return not self.state.is_terminal

    def transition(self, new: S, ts: int, reason: str, **data: Any) -> StateEvent:
        if new not in ALLOWED[self.state]:
            raise InvalidTransition(f"{self.id}: {self.state.value} -> {new.value} not allowed ({reason})")
        ev = StateEvent(ts, self.state, new, reason, dict(data))
        self.state = new
        self.updated_ts = ts
        self.version += 1
        self.events.append(ev)
        if new.is_terminal:
            self.close_ts = ts
            self.close_reason = reason
        return ev
