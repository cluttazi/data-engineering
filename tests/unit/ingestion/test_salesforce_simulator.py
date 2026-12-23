"""Salesforce CDC simulator: determinism, event shapes and injected delivery faults."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from ingestion.salesforce_simulator.simulator import (
    SimulationConfig,
    SimulationSummary,
    run_simulation,
)
from pipelines.common.config import load_config


def _run(tmp_path: Path, **kwargs: Any) -> tuple[Path, SimulationSummary]:
    return tmp_path, run_simulation(SimulationConfig(landing_dir=tmp_path, **kwargs))


def _events(root: Path) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for path in sorted(root.rglob("*.ndjson")):
        out += [json.loads(line) for line in path.read_text().splitlines()]
    return out


def _tree(root: Path) -> dict[str, str]:
    return {str(p.relative_to(root)): p.read_text() for p in sorted(root.rglob("*.ndjson"))}


def test_same_seed_is_byte_identical(tmp_path: Path) -> None:
    a, _ = _run(tmp_path / "a", events=400, seed=7, corrupt_pct=2)
    b, _ = _run(tmp_path / "b", events=400, seed=7, corrupt_pct=2)
    c, _ = _run(tmp_path / "c", events=400, seed=8, corrupt_pct=2)
    assert _tree(a) == _tree(b)
    assert _tree(a) != _tree(c)


def test_event_shapes_follow_change_types(tmp_path: Path) -> None:
    root, summary = _run(tmp_path, events=800, seed=42, duplicate_pct=0, late_pct=0)
    types = {t for (_, t) in summary.by_table_type}
    assert {"CREATE", "UPDATE", "DELETE", "UNDELETE", "GAP_UPDATE"} <= types
    seen_nulled = False
    for event in _events(root):
        payload = event["payload"]
        header = payload["ChangeEventHeader"]
        record_id = header["recordIds"][0]
        assert len(record_id) == 18 and record_id[:3] in {"001", "003", "006", "00Q"}
        assert "Id" not in payload
        fields = {k for k in payload if k != "ChangeEventHeader"}
        if header["changeType"] in {"DELETE", "GAP_UPDATE"}:
            assert not fields, "DELETE/GAP events are header-only"
        if header["changeType"] == "UPDATE":
            assert fields == set(header["changedFields"]) - set(header["nulledFields"])
            seen_nulled = seen_nulled or bool(header["nulledFields"])
        if header["changeType"] in {"CREATE", "UNDELETE"}:
            assert "LastModifiedDate" in fields and "CreatedDate" in fields
    assert seen_nulled, "the mix must exercise nulledFields"


def test_replay_ids_unique_and_duplicates_identical(tmp_path: Path) -> None:
    root, summary = _run(tmp_path, events=600, seed=3, duplicate_pct=10, late_pct=10)
    events = _events(root)
    assert summary.duplicates > 0 and summary.late > 0
    assert len(events) == summary.events_delivered
    ids = [e["replayId"] for e in events]
    assert len(set(ids)) == summary.events_committed
    assert ids != sorted(ids), "late arrival must break delivery order"
    by_id: dict[object, dict[str, Any]] = {}
    for event in events:
        assert by_id.setdefault(event["replayId"], event) == event


def test_corrupt_lines_are_counted_and_unparseable_or_headerless(tmp_path: Path) -> None:
    root, summary = _run(tmp_path, events=500, seed=5, corrupt_pct=4, duplicate_pct=0)
    bad = 0
    for path in root.rglob("*.ndjson"):
        for line in path.read_text().splitlines():
            try:
                ok = "ChangeEventHeader" in json.loads(line)["payload"]
            except (ValueError, KeyError, TypeError):
                ok = False
            bad += not ok
    assert bad == summary.corrupt_events > 0


def test_ground_truth_matches_replayed_stream(tmp_path: Path) -> None:
    """Replaying CREATE/UPDATE/DELETE/UNDELETE in commit order rebuilds the live
    records, except for records touched by a GAP (the diff was lost on purpose)."""
    root, summary = _run(tmp_path, events=700, seed=11, duplicate_pct=0, late_pct=0)
    state: dict[str, dict[str, Any]] = {}
    gapped: set[str] = set()
    for event in sorted(_events(root), key=lambda e: e["replayId"]):
        payload = event["payload"]
        header = payload["ChangeEventHeader"]
        rid = header["recordIds"][0]
        kind = header["changeType"]
        fields = {k: v for k, v in payload.items() if k != "ChangeEventHeader"}
        if kind in {"CREATE", "UNDELETE"}:
            state[rid] = fields
        elif kind == "UPDATE" and rid in state:
            state[rid].update(fields)
            for name in header["nulledFields"]:
                state[rid].pop(name, None)
        elif kind == "DELETE":
            state.pop(rid, None)
        elif kind == "GAP_UPDATE":
            gapped.add(rid)
    truth = {
        rid: {k: v for k, v in row.items() if v is not None and k != "Id"}
        for rows in summary.final_records.values()
        for rid, row in rows.items()
    }
    assert set(state) == set(truth)
    for rid, row in truth.items():
        if rid not in gapped:
            assert state[rid] == row, rid


def test_config_declares_salesforce_entities_apart_from_commerce() -> None:
    config = load_config()
    assert config.salesforce is not None
    assert {e.name for e in config.salesforce.entities} == {
        "sf_accounts",
        "sf_contacts",
        "sf_opportunities",
        "sf_leads",
    }
    assert not {e.name for e in config.entities} & {e.name for e in config.salesforce.entities}
