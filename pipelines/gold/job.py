"""Gold job: silver + FX feed -> ``gold/subscription_daily_metrics``.

The gold table is a full deterministic recompute from silver, so it is written with
``overwrite``: derived marts don't need MERGE machinery, and reproducibility beats
incrementality at this layer (re-running on unchanged silver yields the same rows).
The transformation itself lives in :mod:`pipelines.gold.aggregates`.
"""

from __future__ import annotations

import sys

from pyspark.sql import SparkSession

from observability.metrics.writer import current_run_id, track_step
from pipelines.common.config import LakehouseConfig, load_config
from pipelines.common.session import get_spark
from pipelines.gold.aggregates import aggregate

PIPELINE = "gold"
STEP = "daily_subscription_aggregates"


def gold_table_path(config: LakehouseConfig) -> str:
    """Path of the gold ``subscription_daily_metrics`` Delta table."""
    return str(config.storage.lakehouse_root / "gold" / "subscription_daily_metrics")


def run_gold(
    config: LakehouseConfig | None = None,
    spark: SparkSession | None = None,
    run_id: str | None = None,
) -> int:
    """Recompute gold from silver; returns the number of rows written."""
    config = config or load_config()
    spark = spark or get_spark("gold", config)
    run_id = run_id or current_run_id()
    root = config.storage.lakehouse_root

    with track_step(
        spark, config, run_id=run_id, pipeline=PIPELINE, step=STEP, layer="gold"
    ) as metric:
        silver = root / "silver"
        subscriptions = spark.read.format("delta").load(str(silver / "subscriptions"))
        customers = spark.read.format("delta").load(str(silver / "customers"))
        orders = spark.read.format("delta").load(str(silver / "orders"))
        fx_rates = spark.read.format("delta").load(str(root / "bronze" / "batch" / "fx_rates"))

        result = aggregate(subscriptions, customers, orders, fx_rates, run_id)
        path = gold_table_path(config)
        (
            result.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(path)
        )

        metric.rows_read = orders.count()
        metric.rows_written = spark.read.format("delta").load(path).count()
    return int(metric.rows_written or 0)


def main() -> int:
    config = load_config()
    rows = run_gold(config)
    print(f"gold: wrote {rows} subscription-day rows -> {gold_table_path(config)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
