"""Gold aggregation: per-subscription daily order metrics with fraud-screening flags.

Reads the silver layer (current SCD2 versions only), converts every order to JPY with the
latest ``fx_rates`` batch feed, aggregates per subscription and order date, and derives three
screening flags modeled on common order-fraud rules:

* ``large_order_flag``: any single order at or above the manual-review threshold;
* ``high_velocity_flag``: unusually many orders in one day;
* ``split_order_flag``: repeated just-below-threshold orders in one day (a basket split to
  dodge manual review).

``aggregate`` is a pure transformation (unit-tested against in-memory frames). It was
ported line by line from the former Scala job (ADR 009); ``tests/unit/gold`` replays every
case of that job's spec.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

LARGE_ORDER_THRESHOLD = 700000.0
SPLIT_ORDER_LOW = 0.85 * LARGE_ORDER_THRESHOLD
HIGH_VELOCITY_COUNT = 6
SPLIT_ORDER_MIN_ORDERS = 3
BASE_CURRENCY = "JPY"
REFUND_TYPES = ["refund"]


def aggregate(
    subscriptions: DataFrame,
    customers: DataFrame,
    orders: DataFrame,
    fx_rates: DataFrame,
    run_id: str,
) -> DataFrame:
    current_subscriptions = subscriptions.filter(F.col("is_current")).select(
        "subscription_id", "customer_id", "plan", "currency", "status"
    )
    current_customers = customers.filter(F.col("is_current")).select(
        "customer_id", "segment", "loyalty_tier"
    )
    latest_rates = (
        fx_rates.filter(F.col("base_currency") == BASE_CURRENCY)
        .groupBy("quote_currency")
        .agg(F.max_by(F.col("rate"), F.col("business_date")).alias("fx_rate"))
    )
    live = (
        orders.filter(F.col("status") != "cancelled")
        .withColumn("order_date", F.to_date(F.col("ordered_at")))
        .join(latest_rates, F.col("currency") == F.col("quote_currency"), "left")
        .withColumn(
            "amount_d",
            F.when(F.col("currency") == BASE_CURRENCY, F.col("amount").cast("double")).otherwise(
                F.try_divide(F.col("amount").cast("double"), F.col("fx_rate"))
            ),
        )
    )
    is_refund = F.col("order_type").isin(*REFUND_TYPES)
    daily = (
        live.groupBy("subscription_id", "order_date")
        .agg(
            F.count(F.lit(1)).alias("order_count"),
            F.sum(F.when(~is_refund, F.col("amount_d")).otherwise(0.0)).alias("total_sales"),
            F.sum(F.when(is_refund, F.col("amount_d")).otherwise(0.0)).alias("total_refunds"),
            F.max("amount_d").alias("max_order_amount"),
            F.countDistinct("channel").alias("distinct_channels"),
            F.sum(F.when(F.col("amount_d").isNull(), 1).otherwise(0)).alias(
                "unconverted_order_count"
            ),
            F.sum(F.when(F.col("amount_d") >= LARGE_ORDER_THRESHOLD, 1).otherwise(0)).alias(
                "large_order_count"
            ),
            F.sum(
                F.when(
                    (F.col("amount_d") >= SPLIT_ORDER_LOW)
                    & (F.col("amount_d") < LARGE_ORDER_THRESHOLD),
                    1,
                ).otherwise(0)
            ).alias("near_threshold_count"),
        )
        .withColumn("net_sales", F.col("total_sales") - F.col("total_refunds"))
        .withColumn("large_order_flag", F.col("large_order_count") > 0)
        .withColumn("high_velocity_flag", F.col("order_count") >= HIGH_VELOCITY_COUNT)
        .withColumn("split_order_flag", F.col("near_threshold_count") >= SPLIT_ORDER_MIN_ORDERS)
    )
    return (
        daily.join(current_subscriptions, ["subscription_id"], "left")
        .join(current_customers, ["customer_id"], "left")
        .select(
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
            F.current_timestamp().alias("computed_at"),
            F.lit(run_id).alias("run_id"),
        )
    )
