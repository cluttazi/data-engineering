"""Shared builders for the lineage integration tests (customers CDC events)."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lineage.gold import GOLD_TABLE
from pipelines.bronze.job import events_table_path
from pipelines.common.config import LakehouseConfig
from tests.gold_reference import aggregate_py

TS = "2026-01-01T00:00:00.000+00:00"


def event(key: str, lsn: int, op: str = "c", segment: str = "consumer") -> str:
    row = {
        "customer_id": key,
        "full_name": "Test Person",
        "email": f"{key.lower()}@example.com",
        "phone": None,
        "address": None,
        "segment": segment,
        "loyalty_tier": "standard",
        "created_at": TS,
        "updated_at": TS,
    }
    return json.dumps(
        {
            "before": row if op == "d" else None,
            "after": None if op == "d" else row,
            "op": op,
            "ts_ms": 1_767_225_600_000 + lsn * 1000,
            "source": {"table": "customers", "lsn": lsn, "connector": "commerce", "db": "commerce"},
        }
    )


def drop(landing: Path, name: str, lines: list[str], entity: str = "customers") -> None:
    out_dir = landing / entity
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / name).write_text("\n".join(lines) + "\n", encoding="utf-8")


def event_id(
    spark: SparkSession,
    config: LakehouseConfig,
    key: str,
    lsn: int,
    op: str,
    entity: str = "customers",
) -> str:
    bronze = spark.read.format("delta").load(events_table_path(config, entity))
    row = (
        bronze.filter((F.col("lsn") == lsn) & (F.col("op") == op))
        .filter(F.col("raw_value").contains(key))
        .select("_lin_event_id")
        .first()
    )
    assert row is not None
    return str(row[0])


def _envelope(table: str, after: dict[str, object] | None, lsn: int, op: str) -> str:
    return json.dumps(
        {
            "before": after if op == "d" else None,
            "after": None if op == "d" else after,
            "op": op,
            "ts_ms": 1_767_225_600_000 + lsn * 1000,
            "source": {"table": table, "lsn": lsn, "connector": "commerce", "db": "commerce"},
        }
    )


def subscription_event(
    sub: str, customer: str, plan: str, lsn: int, op: str = "c", currency: str = "JPY"
) -> str:
    row: dict[str, object] = {
        "subscription_id": sub,
        "customer_id": customer,
        "plan": plan,
        "currency": currency,
        "store_credit": 0,
        "status": "active",
        "started_at": TS,
        "updated_at": TS,
    }
    return _envelope("subscriptions", row, lsn, op)


def order_event(
    order: str,
    sub: str,
    amount: float,
    lsn: int,
    order_type: str = "purchase",
    status: str = "completed",
    ordered_at: str = "2026-01-05T10:00:00.000+00:00",
    currency: str = "JPY",
) -> str:
    row: dict[str, object] = {
        "order_id": order,
        "subscription_id": sub,
        "amount": amount,
        "currency": currency,
        "order_type": order_type,
        "ship_to_city": None,
        "channel": "mobile_app",
        "status": status,
        "ordered_at": ordered_at,
    }
    return _envelope("orders", row, lsn, "c")


def write_fx(spark: SparkSession, config: LakehouseConfig) -> None:
    """The tiny fx table the gold port joins (JPY -> USD)."""
    fx = spark.createDataFrame(
        [("JPY", "USD", 0.008, "2026-01-01"), ("JPY", "USD", 0.5, "2025-12-31")],
        "base_currency string, quote_currency string, rate double, business_date string",
    )
    root = config.storage.lakehouse_root
    fx.write.format("delta").mode("overwrite").save(str(root / "bronze/batch/fx_rates"))


def write_gold(spark: SparkSession, config: LakehouseConfig, run_id: str = "run-1") -> None:
    """Produce gold with the tested Python port of the Scala aggregate."""
    root = config.storage.lakehouse_root

    def silver(name: str) -> DataFrame:
        return spark.read.format("delta").load(str(root / "silver" / name))

    gold = aggregate_py(
        silver("subscriptions"),
        silver("customers"),
        silver("orders"),
        spark.read.format("delta").load(str(root / "bronze/batch/fx_rates")),
        run_id,
    )
    (
        gold.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(root / GOLD_TABLE))
    )
