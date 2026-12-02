package com.lakehouse.gold

import java.sql.Timestamp

import org.apache.spark.sql.DataFrame

/** Unit tests for the pure aggregation transform over hand-built frames. */
class DailySubscriptionAggregatesSpec extends SparkTestBase {

  import spark.implicits._

  private def subscriptions: DataFrame =
    Seq(
      ("SUB-1", "CUST-1", "basic", "JPY", "active", true),
      ("SUB-1", "CUST-1", "basic", "JPY", "paused", false), // stale SCD2 version
      ("SUB-2", "CUST-2", "premium", "JPY", "active", true)
    ).toDF("subscription_id", "customer_id", "plan", "currency", "status", "is_current")

  private def customers: DataFrame =
    Seq(
      ("CUST-1", "consumer", "standard", true),
      ("CUST-2", "enterprise", "vip", true)
    ).toDF("customer_id", "segment", "loyalty_tier", "is_current")

  private type OrderRow =
    (String, String, java.math.BigDecimal, String, String, String, String, Timestamp)

  private def order(
      id: String,
      subscription: String,
      amount: Double,
      orderType: String,
      status: String = "completed",
      orderedAt: String = "2026-01-05 10:00:00",
      currency: String = "JPY"
  ): OrderRow =
    (
      id,
      subscription,
      java.math.BigDecimal.valueOf(amount),
      currency,
      orderType,
      "mobile_app",
      status,
      Timestamp.valueOf(orderedAt)
    )

  private def toOrderDf(rows: Seq[OrderRow]): DataFrame =
    rows.toDF(
      "order_id",
      "subscription_id",
      "amount",
      "currency",
      "order_type",
      "channel",
      "status",
      "ordered_at"
    )

  /** Units of quote currency per 1 JPY. USD has two business dates: only the latest may be used. */
  private def fx: DataFrame =
    Seq(
      ("JPY", "USD", 0.008, "2026-01-01"),
      ("JPY", "USD", 0.5, "2025-12-31"),
      ("JPY", "EUR", 0.0, "2026-01-01")
    ).toDF("base_currency", "quote_currency", "rate", "business_date")

  test("aggregates sales and refunds per subscription-day using current versions only") {
    val orders = toOrderDf(
      Seq(
        order("O1", "SUB-1", 1000.0, "refund"),
        order("O2", "SUB-1", 400.0, "purchase"),
        order("O3", "SUB-2", 250.0, "purchase")
      )
    )
    val result = DailySubscriptionAggregates.aggregate(subscriptions, customers, orders, fx, "run-test").collect()

    assert(result.length == 2)
    val sub1 = result.find(_.getAs[String]("subscription_id") == "SUB-1").get
    assert(sub1.getAs[Long]("order_count") == 2)
    assert(sub1.getAs[Double]("total_refunds") == 1000.0)
    assert(sub1.getAs[Double]("total_sales") == 400.0)
    assert(sub1.getAs[Double]("net_sales") == -600.0)
    assert(sub1.getAs[String]("segment") == "consumer")
    assert(sub1.getAs[String]("loyalty_tier") == "standard")
    assert(sub1.getAs[String]("plan") == "basic") // current version, not the stale one
  }

  test("cancelled orders are excluded") {
    val orders = toOrderDf(
      Seq(
        order("O1", "SUB-1", 1000.0, "refund"),
        order("O2", "SUB-1", 999999.0, "purchase", status = "cancelled")
      )
    )
    val result = DailySubscriptionAggregates.aggregate(subscriptions, customers, orders, fx, "run-test").collect()
    val sub1  = result.find(_.getAs[String]("subscription_id") == "SUB-1").get
    assert(sub1.getAs[Long]("order_count") == 1)
    assert(!sub1.getAs[Boolean]("large_order_flag"))
  }

  test("large order raises the flag") {
    val orders   = toOrderDf(Seq(order("O1", "SUB-1", 750000.0, "purchase")))
    val result = DailySubscriptionAggregates.aggregate(subscriptions, customers, orders, fx, "run-test").collect()
    assert(result.head.getAs[Boolean]("large_order_flag"))
    assert(!result.head.getAs[Boolean]("split_order_flag"))
  }

  test("repeated just-below-threshold orders raise the split-order flag") {
    val nearThreshold = DailySubscriptionAggregates.SplitOrderLow + 1000.0
    val orders = toOrderDf(
      (1 to 3).map(i => order(s"O$i", "SUB-1", nearThreshold, "purchase"))
    )
    val result = DailySubscriptionAggregates.aggregate(subscriptions, customers, orders, fx, "run-test").collect()
    val sub1  = result.head
    assert(sub1.getAs[Boolean]("split_order_flag"))
    assert(!sub1.getAs[Boolean]("large_order_flag"))
  }

  test("high daily velocity raises the flag") {
    val orders = toOrderDf(
      (1 to DailySubscriptionAggregates.HighVelocityCount).map(i =>
        order(s"O$i", "SUB-2", 100.0, "purchase")
      )
    )
    val result = DailySubscriptionAggregates.aggregate(subscriptions, customers, orders, fx, "run-test").collect()
    assert(result.head.getAs[Boolean]("high_velocity_flag"))
  }

  test("orders split across days aggregate separately") {
    val orders = toOrderDf(
      Seq(
        order("O1", "SUB-1", 100.0, "refund", orderedAt = "2026-01-05 23:59:00"),
        order("O2", "SUB-1", 100.0, "refund", orderedAt = "2026-01-06 00:01:00")
      )
    )
    val result = DailySubscriptionAggregates.aggregate(subscriptions, customers, orders, fx, "run-test").collect()
    assert(result.length == 2)
    assert(result.forall(_.getAs[Long]("order_count") == 1))
  }

  test("orders in other currencies are converted to JPY before sums and thresholds") {
    val orders = toOrderDf(
      Seq(
        order("O1", "SUB-1", 1000.0, "purchase"),
        order("O2", "SUB-1", 10.0, "purchase", currency = "USD"), // 10 / 0.008 = 1,250 JPY
        order("O3", "SUB-1", 6000.0, "purchase", currency = "USD"), // 750,000 JPY: large order
        order("O4", "SUB-1", 50.0, "purchase", currency = "EUR") // rate 0: cannot convert
      )
    )
    val sub1 =
      DailySubscriptionAggregates.aggregate(subscriptions, customers, orders, fx, "run-test").collect().head
    assert(math.abs(sub1.getAs[Double]("total_sales") - 752250.0) < 1e-6)
    assert(sub1.getAs[Boolean]("large_order_flag"))
    assert(sub1.getAs[Long]("order_count") == 4)
    assert(sub1.getAs[Long]("unconverted_order_count") == 1)
  }
}
