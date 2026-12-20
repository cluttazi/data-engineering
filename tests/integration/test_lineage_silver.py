"""Phase 3: lineage through silver (SCD2, append-only, and SCD1 applier).

Covers deletes, late events, duplicate deliveries, contract violations and
replay idempotency, plus the row tracking + CDF table properties the edge
builder (phase 4) relies on.
"""

from __future__ import annotations

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lineage import lineage_events_path
from lineage.config import ENV_PEPPER, ENV_SWITCH
from pipelines.bronze.job import run_bronze_stream
from pipelines.silver.applier import Scd1Applier
from pipelines.silver.job import run_silver, silver_table_path
from tests.conftest import DEFAULT_ENTITIES, make_config
from tests.lineage_helpers import drop as _drop
from tests.lineage_helpers import event as _event
from tests.lineage_helpers import event_id as _event_id

pytestmark = [pytest.mark.spark, pytest.mark.integration]


def test_scd2_lineage_with_delete_late_duplicate_and_violation(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(ENV_SWITCH, "on")
    monkeypatch.setenv(ENV_PEPPER, "integration-pepper-0123456789-abcdefghijk")
    base = make_config(tmp_path_factory.mktemp("lineage-silver"))
    config = base.model_copy(
        update={"entities": [e for e in DEFAULT_ENTITIES if e.name == "customers"]}
    )
    landing = config.source.cdc_landing_dir

    # Run 1: CUST-1 created then deleted (lsn 2 update has not arrived yet);
    # CUST-2 violates the contract; CUST-3 is a normal create.
    _drop(
        landing,
        "part-0.ndjson",
        [
            _event("CUST-1", 1),
            _event("CUST-1", 3, "d"),
            _event("CUST-2", 4, segment="alien"),
            _event("CUST-3", 5),
        ],
    )
    run_bronze_stream(config, spark)
    run_silver(config, spark)

    silver = silver_table_path(config, "customers")
    versions = spark.read.format("delta").load(silver)
    c1 = versions.filter(F.col("business_key") == "CUST-1")
    assert c1.count() == 1
    row = c1.first()
    assert row is not None
    assert row["_lin_event_id"] == _event_id(spark, config, "CUST-1", 1, "c")
    assert row["_lin_closed_by_event_id"] == _event_id(spark, config, "CUST-1", 3, "d")
    assert row["is_deleted"] is True

    # Run 2: the lsn-2 update arrives late, and CUST-3's create is re-delivered.
    _drop(landing, "part-1.ndjson", [_event("CUST-1", 2, "u"), _event("CUST-3", 5)])
    run_bronze_stream(config, spark)
    run_silver(config, spark)

    versions = spark.read.format("delta").load(silver)
    chain = versions.filter(F.col("business_key") == "CUST-1").orderBy("valid_from").collect()
    u_id = _event_id(spark, config, "CUST-1", 2, "u")
    assert [r["_lin_event_id"] for r in chain] == [
        _event_id(spark, config, "CUST-1", 1, "c"),
        u_id,
    ]
    # The late event repaired the previous version's closer and took over the delete.
    assert chain[0]["_lin_closed_by_event_id"] == u_id
    assert chain[1]["_lin_closed_by_event_id"] == _event_id(spark, config, "CUST-1", 3, "d")
    assert chain[1]["is_deleted"] is True
    assert versions.filter(F.col("business_key") == "CUST-3").count() == 1  # duplicate collapsed

    events = spark.read.format("delta").load(lineage_events_path(config.storage.lakehouse_root))
    status = {r["event_id"]: (r["status"], r["quarantine_reason"]) for r in events.collect()}
    assert status[u_id][0] == "late_applied"
    assert status[_event_id(spark, config, "CUST-1", 1, "c")][0] == "applied"
    assert status[_event_id(spark, config, "CUST-1", 3, "d")][0] == "applied"
    bad = _event_id(spark, config, "CUST-2", 4, "c")
    assert status[bad][0] == "quarantined" and str(status[bad][1]).startswith("silver:")
    # Every distinct event has left the 'ingested' limbo.
    assert "ingested" not in {s for s, _ in status.values()}

    # Every silver version names an event that exists in lineage/events.
    ids = {r["event_id"] for r in events.collect()}
    assert {r["_lin_event_id"] for r in versions.collect()} <= ids

    # Row tracking + CDF are on, and replaying silver changes nothing.
    props = {
        r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES delta.`{silver}`").collect()
    }
    assert props["delta.enableRowTracking"] == "true"
    assert props["delta.enableChangeDataFeed"] == "true"
    snapshot = sorted(tuple(r) for r in versions.drop("_run_id").collect())
    run_silver(config, spark)
    again = spark.read.format("delta").load(silver)
    assert sorted(tuple(r) for r in again.drop("_run_id").collect()) == snapshot
    assert {
        r["event_id"]: r["status"]
        for r in spark.read.format("delta")
        .load(lineage_events_path(config.storage.lakehouse_root))
        .collect()
    } == {k: v[0] for k, v in status.items()}

    # No raw key leaked into silver lineage columns.
    assert not any("CUST-" in str(r["_lin_key_hash"]) for r in versions.collect())


def test_scd1_applier_keeps_latest_event_and_ignores_late_and_duplicate(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory
) -> None:
    path = str(tmp_path_factory.mktemp("scd1") / "t")

    def batch(rows: list[tuple[str, int, int, str, str | None]]):  # type: ignore[no-untyped-def]
        # (key, ts_ms, lsn, op, name) -> envelope-shaped frame
        df = spark.createDataFrame(rows, "k string, ts_ms long, lsn long, op string, name string")
        payload = F.struct(F.col("k").alias("id"), F.col("name"))
        return df.select(
            "op",
            "ts_ms",
            "lsn",
            F.when(F.col("op") != "d", payload).alias("after"),
            F.when(F.col("op") == "d", payload).alias("before"),
            F.concat(F.lit("evt-"), F.col("lsn").cast("string")).alias("_lin_event_id"),
        )

    applier = Scd1Applier("id")
    applier.apply(spark, batch([("a", 10, 1, "c", "v1"), ("b", 10, 2, "c", "b1")]), path)
    # update, a duplicate of it, a late (older) update, and a delete of b
    applier.apply(
        spark,
        batch(
            [
                ("a", 20, 3, "u", "v2"),
                ("a", 20, 3, "u", "v2"),
                ("a", 15, 4, "u", "stale"),
                ("b", 30, 5, "d", "b1"),
            ]
        ),
        path,
    )
    # a late update for the deleted key must not resurrect it
    applier.apply(spark, batch([("b", 25, 6, "u", "zombie")]), path)

    rows = {r["id"]: r for r in spark.read.format("delta").load(path).collect()}
    assert rows["a"]["name"] == "v2" and rows["a"]["_lin_event_id"] == "evt-3"
    assert rows["a"]["is_deleted"] is False
    assert rows["b"]["is_deleted"] is True and rows["b"]["_lin_event_id"] == "evt-5"
