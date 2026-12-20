"""The gold job end to end: reads silver + FX, overwrites gold, records metrics."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from observability.metrics.writer import metrics_table_path
from pipelines.bronze.job import run_bronze_stream
from pipelines.common.config import LakehouseConfig
from pipelines.gold.job import PIPELINE, STEP, gold_table_path, run_gold
from pipelines.silver.job import run_silver
from tests.conftest import DEFAULT_ENTITIES, make_config
from tests.lineage_helpers import drop, event, order_event, subscription_event, write_fx

pytestmark = [pytest.mark.spark, pytest.mark.integration]

EXPECTED_COLUMNS = [
    "subscription_id",
    "order_date",
    "customer_id",
    "plan",
    "currency",
    "segment",
    "loyalty_tier",
    "order_count",
    "total_sales",
    "total_refunds",
    "net_sales",
    "max_order_amount",
    "distinct_channels",
    "unconverted_order_count",
    "large_order_flag",
    "high_velocity_flag",
    "split_order_flag",
    "computed_at",
    "run_id",
]


@pytest.fixture
def world(spark: SparkSession, tmp_path: Path) -> LakehouseConfig:
    names = {"customers", "subscriptions", "orders"}
    config = make_config(tmp_path).model_copy(
        update={"entities": [e for e in DEFAULT_ENTITIES if e.name in names]}
    )
    landing = config.source.cdc_landing_dir
    drop(landing, "p0.ndjson", [event("CUST-1", 1)])
    drop(landing, "p0.ndjson", [subscription_event("SUB-1", "CUST-1", "basic", 2)], "subscriptions")
    drop(
        landing,
        "p0.ndjson",
        [
            order_event("ORD-1", "SUB-1", 1000.0, 10),
            order_event("ORD-2", "SUB-1", 400.0, 11, order_type="refund"),
            order_event("ORD-3", "SUB-1", 999999.0, 12, status="cancelled"),
        ],
        "orders",
    )
    run_bronze_stream(config, spark)
    run_silver(config, spark)
    write_fx(spark, config)
    return config


def _gold(spark: SparkSession, config: LakehouseConfig) -> DataFrame:
    return spark.read.format("delta").load(gold_table_path(config))


def _metrics(spark: SparkSession, config: LakehouseConfig) -> DataFrame:
    return spark.read.format("delta").load(str(metrics_table_path(config)))


def test_job_writes_gold_with_the_documented_schema_and_metrics(
    spark: SparkSession, world: LakehouseConfig
) -> None:
    written = run_gold(world, spark, "run-a")
    gold = _gold(spark, world)
    assert gold.columns == EXPECTED_COLUMNS
    assert written == gold.count() == 1
    row = gold.first()
    assert row is not None
    assert (row["order_count"], row["total_sales"], row["total_refunds"]) == (2, 1000.0, 400.0)
    assert row["net_sales"] == 600.0 and row["run_id"] == "run-a"

    metric = _metrics(spark, world).filter(F.col("step") == STEP).first()
    assert metric is not None
    assert (metric["pipeline"], metric["layer"], metric["status"]) == (PIPELINE, "gold", "success")
    assert metric["rows_written"] == 1 and metric["run_id"] == "run-a"
    assert metric["rows_read"] == 3  # every silver order, cancelled included


def test_rerun_is_idempotent(spark: SparkSession, world: LakehouseConfig) -> None:
    run_gold(world, spark, "run-a")
    first = _gold(spark, world).drop("computed_at", "run_id").collect()
    run_gold(world, spark, "run-b")
    second = _gold(spark, world).drop("computed_at", "run_id").collect()
    assert first == second
    assert _gold(spark, world).first()["run_id"] == "run-b"  # type: ignore[index]


def test_failure_is_recorded_and_reraised(spark: SparkSession, tmp_path: Path) -> None:
    config = make_config(tmp_path)  # no silver tables exist
    with pytest.raises(Exception):  # noqa: B017 - any Spark read error will do
        run_gold(config, spark, "run-x")
    metric = _metrics(spark, config).filter(F.col("step") == STEP).first()
    assert metric is not None and metric["status"] == "failed" and metric["error"]
