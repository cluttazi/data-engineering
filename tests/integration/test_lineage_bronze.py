"""Phase 2: bronze capture + ``lineage/events``.

Properties under test: every event read is accounted for (valid or
quarantined), duplicate deliveries collapse to one event but stay visible in
bronze, re-running is a no-op, and no raw business key reaches lineage tables.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from lineage import LineageConfig, lineage_events_path
from lineage.config import ENV_PEPPER, ENV_SWITCH
from lineage.schemas import STAMP_COLUMNS
from pipelines.bronze.job import events_table_path, quarantine_table_path, run_bronze_stream
from tests.conftest import make_config

pytestmark = [pytest.mark.spark, pytest.mark.integration]


def _event(key: str, lsn: int, op: str = "c") -> str:
    row = {"customer_id": key, "segment": "consumer"}
    return json.dumps(
        {
            "before": row if op == "d" else None,
            "after": None if op == "d" else row,
            "op": op,
            "ts_ms": 1_767_225_600_000 + lsn,
            "source": {"table": "customers", "lsn": lsn, "connector": "commerce", "db": "commerce"},
        }
    )


def _drop(landing: Path, name: str, lines: list[str]) -> None:
    out_dir = landing / "customers"
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / name).write_text("\n".join(lines) + "\n", encoding="utf-8")


def test_events_are_complete_idempotent_and_pii_free(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(ENV_SWITCH, "on")
    monkeypatch.setenv(ENV_PEPPER, "integration-pepper-0123456789-abcdefghijk")
    config = make_config(tmp_path_factory.mktemp("lineage-bronze"))
    landing = config.source.cdc_landing_dir
    # CUST-1: create, update, delete. CUST-2: create delivered twice (resend in a 2nd file).
    _drop(
        landing,
        "part-0.ndjson",
        [
            _event("CUST-1", 1),
            _event("CUST-1", 2, "u"),
            _event("CUST-1", 3, "d"),
            _event("CUST-2", 4),
        ],
    )
    _drop(landing, "part-1.ndjson", [_event("CUST-2", 4), "{not json"])

    counts = run_bronze_stream(config, spark)
    assert (counts.rows_read, counts.rows_written, counts.rows_quarantined) == (6, 5, 1)

    events = spark.read.format("delta").load(lineage_events_path(config.storage.lakehouse_root))
    by_status = {
        r["status"]: r["n"]
        for r in events.groupBy("status").count().withColumnRenamed("count", "n").collect()
    }
    # 5 valid deliveries, one a duplicate -> 4 distinct events; plus 1 quarantined.
    assert by_status == {"ingested": 4, "quarantined": 1}
    assert events.select("event_id").distinct().count() == events.count()
    assert {r["op"] for r in events.filter("status = 'ingested'").collect()} == {"I", "U", "D"}
    quarantined = events.filter("status = 'quarantined'").first()
    bronze_q = spark.read.format("delta").load(quarantine_table_path(config)).first()
    assert quarantined is not None and bronze_q is not None
    # The lineage event carries the same named reason and id as the quarantine row.
    assert quarantined["quarantine_reason"] == bronze_q["error_reason"]
    assert quarantined["event_id"] == bronze_q["_lin_event_id"]

    # Bronze keeps every delivery, stamped; the duplicate shares one event id.
    bronze = spark.read.format("delta").load(events_table_path(config, "customers"))
    assert set(STAMP_COLUMNS) <= set(bronze.columns)
    assert bronze.count() == 5 and bronze.select("_lin_event_id").distinct().count() == 4
    assert set(bronze.select("_lin_event_id").rdd.flatMap(list).collect()) <= set(
        events.select("event_id").rdd.flatMap(list).collect()
    )
    assert spark.read.format("delta").load(quarantine_table_path(config)).count() == 1

    # No raw key anywhere in lineage data.
    blob = json.dumps([r.asDict() for r in events.collect()], default=str)
    assert "CUST-1" not in blob and "CUST-2" not in blob
    assert events.filter("key_hash IS NOT NULL").count() == 4

    # Re-running bronze (nothing new to read) leaves lineage untouched.
    before = sorted(r["event_id"] for r in events.collect())
    run_bronze_stream(config, spark)
    after = spark.read.format("delta").load(lineage_events_path(config.storage.lakehouse_root))
    assert sorted(r["event_id"] for r in after.collect()) == before


def test_lineage_off_leaves_bronze_unchanged(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv(ENV_SWITCH, raising=False)
    assert LineageConfig.from_env() is None
    config = make_config(tmp_path_factory.mktemp("lineage-off"))
    _drop(config.source.cdc_landing_dir, "part-0.ndjson", [_event("CUST-1", 1)])
    run_bronze_stream(config, spark)
    bronze = spark.read.format("delta").load(events_table_path(config, "customers"))
    assert not any(c.startswith("_lin_") for c in bronze.columns)
    assert not Path(lineage_events_path(config.storage.lakehouse_root)).exists()
