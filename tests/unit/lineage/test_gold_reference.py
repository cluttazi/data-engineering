"""The Python port of the gold aggregation must agree with the Scala spec.

Each test mirrors a case of ``DailySubscriptionAggregatesSpec.scala`` with the
same fixtures and assertions; if one fails, the port (or the Scala job) drifted.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import pytest
from pyspark.sql import DataFrame, Row, SparkSession

from tests.gold_reference import HIGH_VELOCITY_COUNT, SPLIT_ORDER_LOW, aggregate_py

pytestmark = pytest.mark.spark


def _subscriptions(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [
            ("SUB-1", "CUST-1", "basic", "JPY", "active", True),
            ("SUB-1", "CUST-1", "basic", "JPY", "paused", False),  # stale SCD2 version
            ("SUB-2", "CUST-2", "premium", "JPY", "active", True),
        ],
        "subscription_id string, customer_id string, plan string, currency string, "
        "status string, is_current boolean",
    )


def _customers(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [("CUST-1", "consumer", "standard", True), ("CUST-2", "enterprise", "vip", True)],
        "customer_id string, segment string, loyalty_tier string, is_current boolean",
    )


def _order(
    oid: str,
    sub: str,
    amount: float,
    order_type: str,
    status: str = "completed",
    ordered_at: str = "2026-01-05 10:00:00",
    currency: str = "JPY",
) -> tuple[object, ...]:
    return (
        oid,
        sub,
        Decimal(str(amount)),
        currency,
        order_type,
        "mobile_app",
        status,
        datetime.fromisoformat(ordered_at),
    )


def _orders(spark: SparkSession, rows: list[tuple[object, ...]]) -> DataFrame:
    return spark.createDataFrame(
        rows,
        "order_id string, subscription_id string, amount decimal(18,2), currency string, "
        "order_type string, channel string, status string, ordered_at timestamp",
    )


def _fx(spark: SparkSession) -> DataFrame:
    # Units of quote currency per 1 JPY; USD has two dates: only the latest may be used.
    return spark.createDataFrame(
        [
            ("JPY", "USD", 0.008, "2026-01-01"),
            ("JPY", "USD", 0.5, "2025-12-31"),
            ("JPY", "EUR", 0.0, "2026-01-01"),
        ],
        "base_currency string, quote_currency string, rate double, business_date string",
    )


def _run(spark: SparkSession, rows: list[tuple[object, ...]]) -> list[Row]:
    return aggregate_py(
        _subscriptions(spark), _customers(spark), _orders(spark, rows), _fx(spark), "run-test"
    ).collect()


def test_aggregates_sales_and_refunds_using_current_versions_only(spark: SparkSession) -> None:
    result = _run(
        spark,
        [
            _order("O1", "SUB-1", 1000.0, "refund"),
            _order("O2", "SUB-1", 400.0, "purchase"),
            _order("O3", "SUB-2", 250.0, "purchase"),
        ],
    )
    assert len(result) == 2
    sub1 = next(r for r in result if r["subscription_id"] == "SUB-1")
    assert sub1["order_count"] == 2
    assert sub1["total_refunds"] == 1000.0
    assert sub1["total_sales"] == 400.0
    assert sub1["net_sales"] == -600.0
    assert sub1["segment"] == "consumer"
    assert sub1["loyalty_tier"] == "standard"
    assert sub1["plan"] == "basic"


def test_cancelled_orders_are_excluded(spark: SparkSession) -> None:
    result = _run(
        spark,
        [
            _order("O1", "SUB-1", 1000.0, "refund"),
            _order("O2", "SUB-1", 999999.0, "purchase", status="cancelled"),
        ],
    )
    sub1 = next(r for r in result if r["subscription_id"] == "SUB-1")
    assert sub1["order_count"] == 1
    assert not sub1["large_order_flag"]


def test_large_order_raises_the_flag(spark: SparkSession) -> None:
    result = _run(spark, [_order("O1", "SUB-1", 750000.0, "purchase")])
    assert result[0]["large_order_flag"]
    assert not result[0]["split_order_flag"]


def test_repeated_just_below_threshold_orders_raise_the_split_flag(spark: SparkSession) -> None:
    near = SPLIT_ORDER_LOW + 1000.0
    result = _run(spark, [_order(f"O{i}", "SUB-1", near, "purchase") for i in (1, 2, 3)])
    assert result[0]["split_order_flag"]
    assert not result[0]["large_order_flag"]


def test_high_daily_velocity_raises_the_flag(spark: SparkSession) -> None:
    result = _run(
        spark,
        [_order(f"O{i}", "SUB-2", 100.0, "purchase") for i in range(1, HIGH_VELOCITY_COUNT + 1)],
    )
    assert result[0]["high_velocity_flag"]


def test_orders_split_across_days_aggregate_separately(spark: SparkSession) -> None:
    result = _run(
        spark,
        [
            _order("O1", "SUB-1", 100.0, "refund", ordered_at="2026-01-05 23:59:00"),
            _order("O2", "SUB-1", 100.0, "refund", ordered_at="2026-01-06 00:01:00"),
        ],
    )
    assert len(result) == 2
    assert all(r["order_count"] == 1 for r in result)


def test_other_currencies_are_converted_before_sums_and_thresholds(spark: SparkSession) -> None:
    result = _run(
        spark,
        [
            _order("O1", "SUB-1", 1000.0, "purchase"),
            _order("O2", "SUB-1", 10.0, "purchase", currency="USD"),  # 10 / 0.008 = 1,250 JPY
            _order("O3", "SUB-1", 6000.0, "purchase", currency="USD"),  # 750,000 JPY: large
            _order("O4", "SUB-1", 50.0, "purchase", currency="EUR"),  # rate 0: cannot convert
        ],
    )
    sub1 = result[0]
    assert abs(sub1["total_sales"] - 752250.0) < 1e-6
    assert sub1["large_order_flag"]
    assert sub1["order_count"] == 4
    assert sub1["unconverted_order_count"] == 1
