"""Phase 4: row edges from row tracking (+ CDF for physical deletes)."""

from __future__ import annotations

from pathlib import Path

import pytest
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lineage import build_all_edges, lineage_events_path
from lineage.config import ENV_PEPPER, ENV_SWITCH
from lineage.edges import purged_rows_path, row_edges_path, state_path
from pipelines.bronze.job import run_bronze_stream
from pipelines.common.config import LakehouseConfig
from pipelines.silver.job import run_silver, silver_table_path
from tests.conftest import DEFAULT_ENTITIES, make_config
from tests.lineage_helpers import drop, event, event_id

pytestmark = [pytest.mark.spark, pytest.mark.integration]


@pytest.fixture()
def config(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> LakehouseConfig:
    monkeypatch.setenv(ENV_SWITCH, "on")
    monkeypatch.setenv(ENV_PEPPER, "integration-pepper-0123456789-abcdefghijk")
    base = make_config(tmp_path_factory.mktemp("lineage-edges"))
    return base.model_copy(
        update={"entities": [e for e in DEFAULT_ENTITIES if e.name == "customers"]}
    )


def _pipeline(spark: SparkSession, config: LakehouseConfig) -> None:
    run_bronze_stream(config, spark)
    run_silver(config, spark)


def _edges(spark: SparkSession, config: LakehouseConfig) -> DataFrame:
    return spark.read.format("delta").load(row_edges_path(config.storage.lakehouse_root))


def _build(spark: SparkSession, config: LakehouseConfig) -> int:
    results = build_all_edges(spark, ["customers"], config.storage.lakehouse_root, "run-1")
    return sum(r.edges_added for r in results)


def _edge_set(df: DataFrame) -> set[tuple[object, ...]]:
    cols = ["target_row_id", "target_row_commit_version", "source_event_id", "edge_role"]
    return {tuple(r) for r in df.select(*cols).collect()}


def test_edges_cover_every_row_and_are_replay_safe(
    spark: SparkSession, config: LakehouseConfig
) -> None:
    landing = config.source.cdc_landing_dir
    drop(
        landing, "part-0.ndjson", [event("CUST-1", 1), event("CUST-1", 3, "d"), event("CUST-3", 5)]
    )
    _pipeline(spark, config)
    root = config.storage.lakehouse_root

    assert _build(spark, config) > 0
    silver = spark.read.format("delta").load(silver_table_path(config, "customers"))
    edges = _edges(spark, config)

    # Every silver row has a created_by edge, and its event exists in lineage/events.
    rows = silver.select(
        F.col("_metadata.row_id").cast("string").alias("rid"), "_lin_event_id"
    ).collect()
    created = {
        (r["target_row_id"], r["source_event_id"])
        for r in edges.filter("edge_role = 'created_by'").collect()
    }
    assert {(r["rid"], r["_lin_event_id"]) for r in rows} == created
    events = spark.read.format("delta").load(lineage_events_path(root))
    assert edges.join(events, edges.source_event_id == events.event_id, "left_anti").count() == 0
    # The delete-closed CUST-1 version also has a closed_by edge to the delete event.
    assert edges.filter("edge_role = 'closed_by'").count() == 1
    assert edges.filter("edge_role = 'closed_by'").first()["source_event_id"] == event_id(  # type: ignore[index]
        spark, config, "CUST-1", 3, "d"
    )

    # Replay: nothing new, edge set unchanged; losing the watermark rebuilds the same set.
    before = _edge_set(edges)
    assert _build(spark, config) == 0
    assert _edge_set(_edges(spark, config)) == before
    DeltaTable.forPath(spark, state_path(root)).delete()
    assert _build(spark, config) == 0
    assert _edge_set(_edges(spark, config)) == before


def test_late_event_adds_edges_at_new_commit_version_and_keeps_history(
    spark: SparkSession, config: LakehouseConfig
) -> None:
    landing = config.source.cdc_landing_dir
    drop(landing, "part-0.ndjson", [event("CUST-1", 1), event("CUST-1", 3, "d")])
    _pipeline(spark, config)
    _build(spark, config)
    old = _edge_set(_edges(spark, config))

    drop(landing, "part-1.ndjson", [event("CUST-1", 2, "u")])  # arrives late
    _pipeline(spark, config)
    added = _build(spark, config)
    assert added > 0
    new = _edge_set(_edges(spark, config))
    assert old < new  # history kept, nothing rewritten

    u_id = event_id(spark, config, "CUST-1", 2, "u")
    c_id = event_id(spark, config, "CUST-1", 1, "c")
    # The first version's closer is now the late update, at a newer commit version.
    closers = {(e[1], e[2]) for e in new if e[3] == "closed_by" and e[2] == u_id}
    assert closers
    # The repaired row is described at two commit versions (before/after the repair);
    # the earlier state's edges were kept, not rewritten.
    first_version_created = {e for e in new if e[2] == c_id and e[3] == "created_by"}
    assert len({e[1] for e in first_version_created}) == 2
    assert len({e[0] for e in first_version_created}) == 1  # same row id throughout


def test_edges_resolve_back_to_the_business_row(
    spark: SparkSession, config: LakehouseConfig
) -> None:
    drop(config.source.cdc_landing_dir, "part-0.ndjson", [event("CUST-1", 1), event("CUST-3", 5)])
    _pipeline(spark, config)
    _build(spark, config)
    silver = (
        spark.read.format("delta")
        .load(silver_table_path(config, "customers"))
        .select(F.col("_metadata.row_id").cast("string").alias("target_row_id"), "business_key")
    )
    joined = _edges(spark, config).join(silver, "target_row_id").collect()
    by_event = {r["source_event_id"]: r["business_key"] for r in joined}
    assert by_event[event_id(spark, config, "CUST-1", 1, "c")] == "CUST-1"
    assert by_event[event_id(spark, config, "CUST-3", 5, "c")] == "CUST-3"


def test_physical_delete_is_recorded_without_raw_keys(
    spark: SparkSession, config: LakehouseConfig
) -> None:
    drop(config.source.cdc_landing_dir, "part-0.ndjson", [event("CUST-1", 1), event("CUST-3", 5)])
    _pipeline(spark, config)
    _build(spark, config)
    root = config.storage.lakehouse_root
    DeltaTable.forPath(spark, silver_table_path(config, "customers")).delete(
        "business_key = 'CUST-1'"
    )
    results = build_all_edges(spark, ["customers"], root, "run-2")
    assert sum(r.purged_added for r in results) == 1
    purged = spark.read.format("delta").load(purged_rows_path(root)).collect()
    assert len(purged) == 1
    assert purged[0]["source_event_id"] == event_id(spark, config, "CUST-1", 1, "c")
    assert purged[0]["key_hash"] and "CUST-" not in str(purged[0])
    # Replay does not re-record it.
    assert sum(r.purged_added for r in build_all_edges(spark, ["customers"], root, "run-3")) == 0


def test_rows_without_lineage_are_skipped_not_fatal(
    spark: SparkSession, config: LakehouseConfig, tmp_path: Path
) -> None:
    path = tmp_path / "silver" / "customers"
    df = spark.createDataFrame([("CUST-9", 1)], "business_key string, v int")
    (
        df.write.format("delta")
        .option("delta.enableRowTracking", "true")
        .option("delta.enableChangeDataFeed", "true")
        .save(str(path))
    )
    results = build_all_edges(spark, ["customers"], tmp_path, "run-1")
    assert results[0].rows_without_lineage == 1 and results[0].edges_added == 0
