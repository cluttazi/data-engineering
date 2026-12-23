"""Turns domain mutations into delivered Salesforce change events.

Beyond the plain create/update/delete mix it injects the delivery problems a
real subscriber has to survive: duplicate deliveries (reconnect from an earlier
replay position), late arrival (an event shows up after newer ones), partial
UPDATE images (only changed fields), nulled fields, header-only DELETEs,
UNDELETEs and GAP_UPDATE events (the diff was lost; the record must be
re-fetched). Corrupt lines exercise the bronze quarantine.
"""

from __future__ import annotations

import random
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from types import TracebackType
from typing import Protocol

from ingestion.salesforce_simulator.domain import SOBJECTS, Row, SalesforceDomain
from ingestion.salesforce_simulator.events import (
    ChangeType,
    SalesforceEvent,
    build_event,
    serialize,
)

# (sobject, action, weight)
ACTION_WEIGHTS: list[tuple[str, str, int]] = [
    ("Account", "create", 6),
    ("Account", "update", 8),
    ("Account", "delete", 1),
    ("Account", "undelete", 1),
    ("Account", "gap", 1),
    ("Contact", "create", 10),
    ("Contact", "update", 10),
    ("Contact", "delete", 2),
    ("Contact", "undelete", 1),
    ("Opportunity", "create", 10),
    ("Opportunity", "update", 16),
    ("Opportunity", "delete", 1),
    ("Opportunity", "gap", 1),
    ("Lead", "create", 8),
    ("Lead", "update", 8),
    ("Lead", "delete", 2),
]

# Seed the world first so updates have targets.
BOOTSTRAP: list[tuple[str, int]] = [("Account", 6), ("Contact", 6), ("Opportunity", 6), ("Lead", 4)]


class Sink(Protocol):
    def emit(self, event: SalesforceEvent) -> None: ...

    def close(self) -> None: ...


class NdjsonSink:
    """NDJSON per table under ``landing_dir`` (``<table>/events_00001.ndjson``)."""

    def __init__(self, landing_dir: Path, rotate_every: int = 500) -> None:
        self._landing_dir = landing_dir
        self._rotate_every = rotate_every
        self._counts: dict[str, int] = {}

    def emit(self, event: SalesforceEvent) -> None:
        count = self._counts.get(event.table, 0)
        path = (
            self._landing_dir / event.table / f"events_{count // self._rotate_every + 1:05d}.ndjson"
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as fh:
            fh.write(event.line + "\n")
        self._counts[event.table] = count + 1

    def close(self) -> None:
        return None

    def __enter__(self) -> NdjsonSink:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()


@dataclass
class SimulationConfig:
    events: int = 600
    seed: int = 42
    corrupt_pct: float = 0.0
    duplicate_pct: float = 2.0
    late_pct: float = 3.0
    landing_dir: Path = Path("data/landing/salesforce")
    rotate_every: int = 500


@dataclass
class SimulationSummary:
    events_committed: int = 0
    events_delivered: int = 0
    corrupt_events: int = 0
    duplicates: int = 0
    late: int = 0
    by_table_type: Counter[tuple[str, str]] = field(default_factory=Counter)
    # Ground truth after the run, for tests: live records and recycle-bin ids.
    final_records: dict[str, dict[str, Row]] = field(default_factory=dict)
    deleted_ids: dict[str, set[str]] = field(default_factory=dict)


def _corrupt_line(line: str, rng: random.Random) -> str:
    variant = rng.choice(["truncate", "no_header", "not_json"])
    if variant == "truncate":
        return line[: max(10, len(line) // 2)]
    if variant == "no_header":
        return line.replace('"ChangeEventHeader"', '"Header"', 1)
    return "GARBAGE " + line[:40]


def _plan(config: SimulationConfig, domain: SalesforceDomain) -> list[tuple[str, str]]:
    plan: list[tuple[str, str]] = []
    for sobject, count in BOOTSTRAP:
        plan += [(sobject, "create")] * count
    plan = plan[: config.events]
    actions = [(s, a) for s, a, _ in ACTION_WEIGHTS]
    weights = [w for _, _, w in ACTION_WEIGHTS]
    while len(plan) < config.events:
        plan.append(domain.rng.choices(actions, weights=weights, k=1)[0])
    return plan


@dataclass(frozen=True)
class Change:
    """One committed change, ready to be wrapped into an event."""

    sobject: str
    change_type: ChangeType
    record_id: str
    ts_ms: int
    fields: Row
    nulled: list[str]


def _make(domain: SalesforceDomain, sobject: str, action: str) -> Change | None:
    """Run one domain mutation; None when its preconditions are unmet."""
    record_id: str | None = None
    fields: Row = {}
    nulled: list[str] = []
    change_type: ChangeType
    if action == "create":
        change_type, made = "CREATE", domain.create(sobject)
        record_id, fields = made if made else (None, {})
    elif action == "update":
        change_type, updated = "UPDATE", domain.update(sobject)
        if updated:
            record_id, fields, nulled = updated
    elif action == "undelete":
        change_type, restored = "UNDELETE", domain.undelete(sobject)
        record_id, fields = restored if restored else (None, {})
    elif action == "delete":
        change_type, record_id = "DELETE", domain.delete(sobject)
    else:
        change_type, record_id = "GAP_UPDATE", domain.gap(sobject)
    if record_id is None:
        return None
    return Change(sobject, change_type, record_id, domain.clock.now_ms, fields, nulled)


def run_simulation(config: SimulationConfig, sink: Sink | None = None) -> SimulationSummary:
    """Commit ``config.events`` changes, then deliver them (with perturbations)."""
    domain = SalesforceDomain(config.seed)
    sink = sink if sink is not None else NdjsonSink(config.landing_dir, config.rotate_every)
    summary = SimulationSummary()
    rng = domain.rng

    committed: list[SalesforceEvent] = []
    corrupt_flags: list[bool] = []
    for planned_sobject, action in _plan(config, domain):
        made = _make(domain, planned_sobject, action)
        if made is None:  # preconditions unmet: create an Account instead
            made = _make(domain, "Account", "create")
            assert made is not None
        replay_id = len(committed) + 1
        line = serialize(
            build_event(
                sobject=made.sobject,
                change_type=made.change_type,
                record_id=made.record_id,
                ts_ms=made.ts_ms,
                replay_id=replay_id,
                fields=made.fields,
                nulled=made.nulled,
            )
        )
        is_corrupt = config.corrupt_pct > 0 and rng.random() < config.corrupt_pct / 100
        if is_corrupt:
            line = _corrupt_line(line, rng)
            summary.corrupt_events += 1
        table = SOBJECTS[made.sobject][1]
        committed.append(
            SalesforceEvent(table=table, record_id=made.record_id, line=line, ts_ms=made.ts_ms)
        )
        corrupt_flags.append(is_corrupt)
        summary.by_table_type[(table, made.change_type)] += 1
    summary.events_committed = len(committed)

    # Delivery: (slot, order, event). Late events slide back; duplicates re-appear.
    deliveries: list[tuple[int, int, SalesforceEvent]] = []
    for index, event in enumerate(committed):
        slot = index
        if rng.random() < config.late_pct / 100:
            slot += rng.randint(5, 40)
            summary.late += 1
        deliveries.append((slot, len(deliveries), event))
        if not corrupt_flags[index] and rng.random() < config.duplicate_pct / 100:
            deliveries.append((index + rng.randint(1, 20), len(deliveries), event))
            summary.duplicates += 1
    deliveries.sort(key=lambda d: (d[0], d[1]))

    try:
        for _, _, event in deliveries:
            sink.emit(event)
            summary.events_delivered += 1
    finally:
        sink.close()

    summary.final_records = {name: dict(rows) for name, rows in domain.records.items()}
    summary.deleted_ids = {name: set(rows) for name, rows in domain.recycle_bin.items()}
    return summary
