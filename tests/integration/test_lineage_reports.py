"""Phase 6: trace back, entity history, reconciliation, deletion proof, purge.

Gold comes from ``tests.gold_reference.aggregate_py`` (a tested port of the
Scala job). The same SQL runs on Spark here and on DuckDB in the unit tests; one
test checks the two engines agree on identical exported data.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F

from lineage import (
    LineageConfig,
    LineageReports,
    build_all_edges,
    build_gold_edges,
    duckdb_connection,
    purge_key,
    write_report,
)
from lineage.config import ENV_PEPPER, ENV_SWITCH
from lineage.gold import GOLD_TABLE
from lineage.reports import RETENTION_CHECK, hash_key
from pipelines.bronze.job import run_bronze_stream
from pipelines.common.config import LakehouseConfig
from pipelines.silver.job import run_silver
from tests.conftest import DEFAULT_ENTITIES, make_config
from tests.lineage_helpers import (
    drop,
    event,
    event_id,
    order_event,
    subscription_event,
    write_fx,
    write_gold,
)

pytestmark = [pytest.mark.spark, pytest.mark.integration]

PEPPER = "integration-pepper-0123456789-abcdefghijk"
NAMES = ["customers", "subscriptions", "orders"]
DAY1 = "2026-01-05"


def _cfg(strategy: str = "summary") -> LineageConfig:
    return LineageConfig(pepper=PEPPER, agg_strategy=strategy)  # type: ignore[arg-type]


def _pipeline(spark: SparkSession, config: LakehouseConfig, strategy: str = "summary") -> None:
    run_bronze_stream(config, spark)
    run_silver(config, spark)
    build_all_edges(spark, NAMES, config.storage.lakehouse_root, "run-1")
    write_gold(spark, config)
    build_gold_edges(spark, config.storage.lakehouse_root, _cfg(strategy), "run-1")


def build_world(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory, name: str, strategy: str
) -> LakehouseConfig:
    """CUST-1 (insert, update) with a subscription and orders feeding gold;
    CUST-2 (insert, delete); CUST-3 (insert)."""
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv(ENV_SWITCH, "on")
        mp.setenv(ENV_PEPPER, PEPPER)
        base = make_config(tmp_path_factory.mktemp(name))
        config = base.model_copy(
            update={"entities": [e for e in DEFAULT_ENTITIES if e.name in NAMES]}
        )
        landing = config.source.cdc_landing_dir
        drop(
            landing,
            "p0.ndjson",
            [
                event("CUST-1", 1),
                event("CUST-2", 2),
                event("CUST-3", 3),
                event("CUST-1", 8, "u", segment="business"),
                event("CUST-2", 9, "d"),
            ],
        )
        drop(
            landing,
            "p0.ndjson",
            [subscription_event("SUB-1", "CUST-1", "basic", 4)],
            "subscriptions",
        )
        drop(
            landing,
            "p0.ndjson",
            [
                order_event("ORD-1", "SUB-1", 1000.0, 10),
                order_event("ORD-2", "SUB-1", 400.0, 11, order_type="refund"),
                order_event("ORD-3", "SUB-1", 999999.0, 12, status="cancelled"),
                order_event("ORD-4", "SUB-1", 10.0, 13, currency="USD"),
            ],
            "orders",
        )
        write_fx(spark, config)
        _pipeline(spark, config, strategy)
        return config


@pytest.fixture(scope="module")
def world(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> LakehouseConfig:
    return build_world(spark, tmp_path_factory, "lineage-reports", "full")


@pytest.fixture(scope="module")
def reports(spark: SparkSession, world: LakehouseConfig) -> LineageReports:
    r = LineageReports(spark, world, _cfg("full"))
    r.install()
    return r


def _records(df: DataFrame) -> list[dict[str, object]]:
    return [r.asDict() for r in df.collect()]


def _silver_row(spark: SparkSession, config: LakehouseConfig, key: str, first: bool) -> Row:
    root = config.storage.lakehouse_root
    order = F.col("valid_from").asc() if first else F.col("valid_from").desc()
    row = (
        spark.read.format("delta")
        .load(str(root / "silver" / "customers"))
        .filter(F.col("business_key") == key)
        .orderBy(order)
        .select(F.col("_metadata.row_id").cast("string").alias("rid"))
        .first()
    )
    assert row is not None
    return row


def test_clean_world_reconciles(reports: LineageReports) -> None:
    assert _records(reports.reconciliation()) == []


def test_trace_back_names_the_creating_and_closing_events(
    spark: SparkSession, world: LakehouseConfig, reports: LineageReports
) -> None:
    first = _silver_row(spark, world, "CUST-1", first=True)["rid"]
    got = _records(reports.trace_back("silver/customers", first))
    by_role = {g["edge_role"]: g for g in got}
    assert by_role["created_by"]["source_event_id"] == event_id(spark, world, "CUST-1", 1, "c")
    assert by_role["closed_by"]["source_event_id"] == event_id(spark, world, "CUST-1", 8, "u")
    assert by_role["created_by"]["event_status"] == "applied"
    assert by_role["closed_by"]["event_op"] == "U"


def test_entity_history_is_one_cross_layer_timeline(
    spark: SparkSession, world: LakehouseConfig, reports: LineageReports
) -> None:
    def kinds(key: str) -> list[object]:
        return [r["kind"] for r in _records(reports.entity_history(key))]

    one = kinds("CUST-1")
    assert (one.count("event"), one.count("silver_version")) == (2, 2)
    assert one.count("derived_edge") >= 1  # gold cites the current customer version
    two = kinds("CUST-2")
    assert (two.count("event"), two.count("silver_version"), two.count("derived_edge")) == (2, 1, 0)
    assert kinds("CUST-NOBODY") == []


def test_deletion_proof_active_tombstoned_unknown(reports: LineageReports) -> None:
    (active,) = _records(reports.deletion_proof("CUST-1"))
    assert active["verdict"] == "active"
    assert active["gold_rows_referencing"] >= 1  # type: ignore[operator]
    (tomb,) = _records(reports.deletion_proof("CUST-2"))
    assert tomb["verdict"] == "tombstoned"
    assert (tomb["delete_events"], tomb["silver_active"], tomb["purged_entries"]) == (1, 0, 0)
    assert _records(reports.deletion_proof("CUST-NOBODY")) == []


def test_spark_and_duckdb_agree_on_exported_relations(
    spark: SparkSession, world: LakehouseConfig, reports: LineageReports, tmp_path: Path
) -> None:
    reports.export(tmp_path)
    con = duckdb_connection(tmp_path)
    for key in ("CUST-1", "CUST-2", "CUST-3"):
        h = hash_key(spark, reports.lineage, key)
        (spark_row,) = _records(reports.proof_for_hash(h))
        cur = con.execute("SELECT * FROM lineage_deletion_proof WHERE key_hash = ?", [h])
        names = [d[0] for d in cur.description]
        (duck_row,) = [dict(zip(names, r, strict=True)) for r in cur.fetchall()]
        assert {k: int(v) if isinstance(v, int) else v for k, v in duck_row.items()} == spark_row
    n_events = con.execute("SELECT COUNT(*) FROM lineage_entity_history").fetchone()
    assert n_events is not None and n_events[0] > 0
    assert con.execute("SELECT COUNT(*) FROM lineage_reconciliation").fetchone() == (0,)


def test_report_files_and_exports_hold_no_raw_keys(
    spark: SparkSession, world: LakehouseConfig, reports: LineageReports
) -> None:
    out, errors, export_dir = write_report(reports, key="CUST-2")
    assert errors == 0
    page = out.read_text(encoding="utf-8")
    assert "tombstoned" in page
    assert hash_key(spark, reports.lineage, "CUST-2") in page
    assert "CUST-" not in page
    assert {p.name for p in export_dir.iterdir()} >= {"events", "row_edges", "silver_versions"}
    for rel in ("events", "row_edges", "purged_rows", "silver_versions"):
        df = spark.read.parquet(str(export_dir / rel))
        strings = [f.name for f in df.schema.fields if f.dataType.simpleString() == "string"]
        for col in strings:
            assert df.filter(F.col(col).contains("CUST-")).count() == 0, (rel, col)


def test_summary_members_are_recomputed_and_verified(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory
) -> None:
    config = build_world(spark, tmp_path_factory, "lineage-members", "summary")
    r = LineageReports(spark, config, _cfg("summary"))
    r.install()
    rid = _gold_rid(spark, r)
    check = r.verify_gold_members(rid)
    assert check.matches is True
    assert set(check.members) == {
        event_id(spark, config, k, lsn, "c", entity="orders")
        for k, lsn in (("ORD-1", 10), ("ORD-2", 11), ("ORD-4", 13))  # ORD-3 is cancelled
    }
    assert check.recorded_count == 3

    # a new contributing order lands after the edges were recorded: the recorded
    # summary no longer describes the true member set, and the check says so
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv(ENV_SWITCH, "on")
        mp.setenv(ENV_PEPPER, PEPPER)
        drop(
            config.source.cdc_landing_dir,
            "p1.ndjson",
            [order_event("ORD-6", "SUB-1", 5.0, 20)],
            "orders",
        )
        run_bronze_stream(config, spark)
        run_silver(config, spark)
    r.install()
    after = r.verify_gold_members(rid)
    assert len(after.members) == 4
    assert after.matches is False


def _gold_rid(spark: SparkSession, r: LineageReports) -> str:
    row = (
        spark.table("lineage_row_edges")
        .filter((F.col("target_table") == GOLD_TABLE) & F.col("contrib_ids_hash").isNotNull())
        .select("target_row_id", "contrib_count")
        .orderBy(F.col("contrib_count").desc())
        .first()
    )
    assert row is not None
    return str(row[0])


def test_purge_removes_rows_records_it_and_keeps_others(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory
) -> None:
    config = build_world(spark, tmp_path_factory, "lineage-purge", "full")
    lineage = _cfg("full")
    root = config.storage.lakehouse_root
    before_check = spark.conf.get(RETENTION_CHECK, "true")

    gone2 = purge_key(spark, config, lineage, "customers", "CUST-2", "run-2", 0)
    gone1 = purge_key(spark, config, lineage, "customers", "CUST-1", "run-2", 0)
    assert (gone2.rows_deleted, gone1.rows_deleted) == (1, 2)
    assert (gone2.purges_recorded, gone1.purges_recorded) == (1, 2)
    assert spark.conf.get(RETENTION_CHECK, "true") == before_check  # override was scoped

    keys = {
        r[0]
        for r in spark.read.format("delta")
        .load(str(root / "silver/customers"))
        .select("business_key")
        .collect()
    }
    assert keys == {"CUST-3"}  # others untouched

    r = LineageReports(spark, config, lineage)
    r.install()
    (p1,) = _records(r.deletion_proof("CUST-1"))
    (p2,) = _records(r.deletion_proof("CUST-2"))
    assert (p1["verdict"], p2["verdict"]) == ("purged", "purged")
    assert p1["silver_versions"] == 0 and p1["purged_entries"] == 2
    # gold still cites CUST-1's events until the gold job reruns: reported, not hidden
    assert p1["gold_rows_referencing"] >= 1  # type: ignore[operator]
    assert _records(r.reconciliation()) == []  # a recorded purge is not a failure
    (live,) = _records(r.deletion_proof("CUST-3"))
    assert live["verdict"] == "active"

    # idempotent: purging again deletes nothing and records nothing new
    again = purge_key(spark, config, lineage, "customers", "CUST-1", "run-3", 0)
    assert (again.rows_deleted, again.purges_recorded) == (0, 0)
    r.install()
    (p1b,) = _records(r.deletion_proof("CUST-1"))
    assert p1b["purged_entries"] == 2


def test_purge_rejects_unknown_entity(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory
) -> None:
    config = make_config(tmp_path_factory.mktemp("lineage-purge-bad"))
    with pytest.raises(KeyError):
        purge_key(spark, config, _cfg(), "nope", "X", "run-1")
