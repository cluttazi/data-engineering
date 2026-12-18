"""The four report views, run in DuckDB over hand-made Parquet (no JVM).

The same SQL runs on Spark in ``tests/integration/test_lineage_reports.py``; this
file pins the semantics (what counts as a finding, what each verdict means)
without starting a SparkSession.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb
import pytest

from lineage.reports import RELATIONS, VIEWS, duckdb_connection, view_sql

T = "2026-01-01 00:00:0{}"
SILVER = "silver/customers"
GOLD = "gold/subscription_daily_metrics"

EVENT_COLS = {
    "event_id": "VARCHAR",
    "key_hash": "VARCHAR",
    "op": "VARCHAR",
    "status": "VARCHAR",
    "event_ts": "TIMESTAMP",
    "run_id": "VARCHAR",
    "source_position": "BIGINT",
    "source_file": "VARCHAR",
}
EDGE_COLS = {
    "target_table": "VARCHAR",
    "target_row_id": "VARCHAR",
    "target_row_commit_version": "BIGINT",
    "source_event_id": "VARCHAR",
    "edge_role": "VARCHAR",
    "edge_type": "VARCHAR",
    "source_table": "VARCHAR",
    "source_row_id": "VARCHAR",
    "pipeline_id": "VARCHAR",
    "update_id": "VARCHAR",
    "contrib_count": "BIGINT",
    "contrib_min_event_ts": "TIMESTAMP",
    "contrib_max_event_ts": "TIMESTAMP",
    "contrib_ids_hash": "VARCHAR",
}
PURGED_COLS = {
    "target_table": "VARCHAR",
    "key_hash": "VARCHAR",
    "source_event_id": "VARCHAR",
    "closed_by_event_id": "VARCHAR",
    "delete_commit_version": "BIGINT",
    "update_id": "VARCHAR",
}
SV_COLS = {
    "target_table": "VARCHAR",
    "target_row_id": "VARCHAR",
    "commit_version": "BIGINT",
    "key_hash": "VARCHAR",
    "event_id": "VARCHAR",
    "closed_by_event_id": "VARCHAR",
    "valid_from": "TIMESTAMP",
    "valid_to": "TIMESTAMP",
    "is_current": "BOOLEAN",
    "is_deleted": "BOOLEAN",
}
COLS = {
    "events": EVENT_COLS,
    "row_edges": EDGE_COLS,
    "purged_rows": PURGED_COLS,
    "silver_versions": SV_COLS,
}


def ev(eid: str, key: str, op: str, sec: int, status: str = "applied") -> dict[str, Any]:
    return {
        "event_id": eid,
        "key_hash": key,
        "op": op,
        "status": status,
        "event_ts": T.format(sec),
        "run_id": "r1",
        "source_position": sec,
    }


def edge(table: str, row: str, version: int, event: str, role: str) -> dict[str, Any]:
    return {
        "target_table": table,
        "target_row_id": row,
        "target_row_commit_version": version,
        "source_event_id": event,
        "edge_role": role,
        "edge_type": "direct",
        "update_id": "r1",
    }


def sv(row: str, key: str, event: str, **kw: Any) -> dict[str, Any]:
    base = {
        "target_table": SILVER,
        "target_row_id": row,
        "commit_version": 1,
        "key_hash": key,
        "event_id": event,
        "is_current": False,
        "is_deleted": False,
    }
    return {**base, **kw}


def clean_world() -> dict[str, list[dict[str, Any]]]:
    """kA: insert, update, delete.  kB: live.  kQ: quarantined.  Gold cites kA and kB."""
    return {
        "events": [
            ev("ev1", "kA", "I", 1),
            ev("ev2", "kA", "U", 2),
            ev("ev3", "kA", "D", 3),
            ev("ev4", "kB", "I", 4),
            ev("ev5", "kQ", "I", 5, status="quarantined"),
        ],
        "silver_versions": [
            sv("10", "kA", "ev1", closed_by_event_id="ev2", valid_from=T.format(1)),
            sv(
                "11",
                "kA",
                "ev2",
                closed_by_event_id="ev3",
                valid_from=T.format(2),
                valid_to=T.format(3),
                is_deleted=True,
            ),
            sv("12", "kB", "ev4", is_current=True, valid_from=T.format(4)),
        ],
        "row_edges": [
            edge(SILVER, "10", 1, "ev1", "created_by"),
            edge(SILVER, "10", 2, "ev2", "closed_by"),
            edge(SILVER, "11", 1, "ev2", "created_by"),
            edge(SILVER, "11", 2, "ev3", "closed_by"),
            edge(SILVER, "12", 1, "ev4", "created_by"),
            edge(GOLD, "G1", 0, "ev4", "joined_customer"),
            edge(GOLD, "G2", 0, "ev2", "joined_customer"),
        ],
        "purged_rows": [],
    }


@pytest.fixture
def connect(tmp_path: Path) -> Callable[[dict[str, list[dict[str, Any]]]], Any]:
    def build(world: dict[str, list[dict[str, Any]]]) -> Any:
        writer = duckdb.connect()
        for name in RELATIONS:
            cols = COLS[name]
            out = tmp_path / name
            out.mkdir(exist_ok=True)
            for old in out.glob("*.parquet"):
                old.unlink()
            writer.execute(
                f"CREATE OR REPLACE TABLE t ({', '.join(f'{c} {t}' for c, t in cols.items())})"
            )
            for row in world[name]:
                names = list(cols)
                writer.execute(
                    f"INSERT INTO t ({', '.join(names)}) VALUES ({', '.join('?' * len(names))})",
                    [row.get(c) for c in names],
                )
            writer.execute(f"COPY t TO '{(out / 'part.parquet').as_posix()}' (FORMAT PARQUET)")
        return duckdb_connection(tmp_path)

    return build


def rows(con: Any, sql: str, *params: Any) -> list[dict[str, Any]]:
    cur = con.execute(sql, list(params))
    names = [d[0] for d in cur.description]
    return [dict(zip(names, r, strict=True)) for r in cur.fetchall()]


def findings(con: Any) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    for r in rows(con, "SELECT * FROM lineage_reconciliation"):
        out.setdefault(r["check_name"], []).append(r)
    return out


def verdict(con: Any, key: str) -> dict[str, Any]:
    (row,) = rows(con, "SELECT * FROM lineage_deletion_proof WHERE key_hash = ?", key)
    return row


def test_every_view_has_sql() -> None:
    for name in VIEWS:
        assert view_sql(name).strip().upper().startswith(("--", "SELECT", "WITH"))
    with pytest.raises(KeyError):
        view_sql("nope")


def test_clean_world_has_no_findings(connect: Any) -> None:
    assert findings(connect(clean_world())) == {}


@pytest.mark.parametrize(
    ("check", "severity", "event", "mutate"),
    [
        (
            "event_not_in_silver",
            "error",
            "ev4",
            lambda w: w["row_edges"].remove(edge(SILVER, "12", 1, "ev4", "created_by")),
        ),
        (
            "event_not_in_silver",
            "warn",  # a delete that closed nothing is tolerated
            "ev3",
            lambda w: w["row_edges"].remove(edge(SILVER, "11", 2, "ev3", "closed_by")),
        ),
        (
            "orphan_edge",
            "error",
            "ghost",
            lambda w: w["row_edges"].append(edge(SILVER, "12", 1, "ghost", "created_by")),
        ),
        (
            "duplicate_event_rows",
            "error",
            "ev4",
            lambda w: w["silver_versions"].append(sv("13", "kB", "ev4")),
        ),
        (
            "silver_row_without_edge",
            "error",
            "ev4",
            lambda w: w["silver_versions"].append(sv("13", "kB", "ev4")),
        ),
        (
            "quarantined_but_in_silver",
            "error",
            "ev5",
            lambda w: w["silver_versions"].append(sv("14", "kQ", "ev5")),
        ),
        (
            "edge_target_missing",
            "error",
            "ev4",
            lambda w: w["silver_versions"].remove(w["silver_versions"][2]),
        ),
        (
            "event_not_applied",
            "warn",
            "ev6",
            lambda w: w["events"].append(ev("ev6", "kB", "U", 6, status="ingested")),
        ),
    ],
)
def test_fault_is_reported(
    connect: Any, check: str, severity: str, event: str, mutate: Callable[[Any], None]
) -> None:
    world = clean_world()
    mutate(world)
    found = findings(connect(world))
    assert check in found, found.keys()
    assert any(f["event_id"] == event and f["severity"] == severity for f in found[check])


def test_trace_back_lists_creating_and_closing_events(connect: Any) -> None:
    con = connect(clean_world())
    got = rows(
        con,
        "SELECT edge_role, source_event_id, event_op FROM lineage_trace_back "
        "WHERE target_table = ? AND target_row_id = ? ORDER BY target_row_commit_version",
        SILVER,
        "11",
    )
    assert got == [
        {"edge_role": "created_by", "source_event_id": "ev2", "event_op": "U"},
        {"edge_role": "closed_by", "source_event_id": "ev3", "event_op": "D"},
    ]


def test_entity_history_spans_layers(connect: Any) -> None:
    con = connect(clean_world())
    got = rows(
        con,
        "SELECT kind, event_id, target_table FROM lineage_entity_history WHERE key_hash = ? "
        "ORDER BY ts NULLS LAST, kind, event_id",
        "kA",
    )
    kinds = [g["kind"] for g in got]
    assert kinds.count("event") == 3
    assert kinds.count("silver_version") == 2
    derived = [g for g in got if g["kind"] == "derived_edge"]
    assert derived == [{"kind": "derived_edge", "event_id": "ev2", "target_table": GOLD}]
    assert not rows(con, "SELECT 1 FROM lineage_entity_history WHERE key_hash = ?", "nobody")


def test_deletion_proof_verdicts(connect: Any) -> None:
    world = clean_world()
    con = connect(world)
    tomb = verdict(con, "kA")
    assert tomb["verdict"] == "tombstoned"
    assert (tomb["delete_events"], tomb["silver_active"], tomb["gold_rows_referencing"]) == (
        1,
        0,
        1,
    )
    assert verdict(con, "kB")["verdict"] == "active"
    assert verdict(con, "kQ")["verdict"] == "not_found"
    assert not rows(con, "SELECT 1 FROM lineage_deletion_proof WHERE key_hash = ?", "unknown")

    # kA physically purged: its silver rows are gone and the change feed recorded it
    world["silver_versions"] = [s for s in world["silver_versions"] if s["key_hash"] != "kA"]
    world["purged_rows"].append(
        {
            "target_table": SILVER,
            "key_hash": "kA",
            "source_event_id": "ev2",
            "closed_by_event_id": "ev3",
            "delete_commit_version": 5,
            "update_id": "r2",
        }
    )
    con = connect(world)
    purged = verdict(con, "kA")
    assert purged["verdict"] == "purged"
    # gold still cites kA's event until gold is rebuilt: reported, not hidden
    assert purged["gold_rows_referencing"] == 1
    # a purge is not a reconciliation failure
    assert findings(con) == {}


def test_purge_without_record_is_flagged(connect: Any) -> None:
    world = clean_world()
    world["silver_versions"] = [s for s in world["silver_versions"] if s["key_hash"] != "kA"]
    found = findings(connect(world))
    assert {f["event_id"] for f in found["edge_target_missing"]} == {"ev1", "ev2"}
