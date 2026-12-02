package com.lakehouse.gold

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

/** Gold aggregation: per-subscription daily order metrics with fraud-screening flags.
  *
  * Reads the silver layer (current SCD2 versions only), converts every order to JPY with the latest
  * `fx_rates` batch feed, aggregates per subscription and order date, and derives three screening
  * flags modeled on common order-fraud rules:
  *
  *   - `large_order_flag`: any single order at or above the manual-review threshold
  *   - `high_velocity_flag`: unusually many orders in one day
  *   - `split_order_flag`: repeated just-below-threshold orders in one day (a basket split to
  *     dodge manual review — the interesting one to show reviewers)
  *
  * The gold table is a full deterministic recompute from silver, so it is written with `overwrite`
  * — derived marts don't need MERGE machinery; reproducibility beats incrementality at this layer.
  */
object DailySubscriptionAggregates {

  /** Manual-review threshold in JPY. Orders arrive in their own currency (JPY/USD/EUR), so amounts
    * are converted to JPY here before any sum or threshold; a single cutoff is then meaningful.
    */
  val LargeOrderThreshold: Double = 700000.0
  val SplitOrderLow: Double       = 0.85 * LargeOrderThreshold
  val HighVelocityCount: Int      = 6
  val SplitOrderMinOrders: Int    = 3

  /** Reporting currency; `fx_rates` quotes every other currency against it. */
  val BaseCurrency: String = "JPY"

  /** Order types that move money back to the customer. */
  val RefundTypes: Seq[String] = Seq("refund")

  val StepName = "daily_subscription_aggregates"

  final case class Args(lakehouseRoot: String, runId: String)

  def main(rawArgs: Array[String]): Unit = {
    val args = parseArgs(rawArgs)
    val spark = SparkSession
      .builder()
      .appName("gold-daily-subscription-aggregates")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
      )
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    val startedAt = java.time.Instant.now()
    try {
      val silver        = s"${args.lakehouseRoot}/silver"
      val subscriptions = spark.read.format("delta").load(s"$silver/subscriptions")
      val customers     = spark.read.format("delta").load(s"$silver/customers")
      val orders        = spark.read.format("delta").load(s"$silver/orders")
      val fxRates = spark.read.format("delta").load(s"${args.lakehouseRoot}/bronze/batch/fx_rates")

      val result   = aggregate(subscriptions, customers, orders, fxRates, args.runId)
      val goldPath = s"${args.lakehouseRoot}/gold/subscription_daily_metrics"
      result.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(goldPath)

      val rowsWritten = spark.read.format("delta").load(goldPath).count()
      MetricsWriter.recordSuccess(
        spark,
        lakehouseRoot = args.lakehouseRoot,
        runId = args.runId,
        step = StepName,
        startedAt = startedAt,
        rowsRead = orders.count(),
        rowsWritten = rowsWritten
      )
      println(s"gold: wrote $rowsWritten subscription-day rows -> $goldPath")
    } catch {
      case e: Exception =>
        // Best effort: never let a metrics-write failure mask the original error.
        try MetricsWriter.recordFailure(spark, args.lakehouseRoot, args.runId, StepName, startedAt, e)
        catch { case _: Exception => () }
        throw e
    } finally spark.stop()
  }

  /** Pure transformation — unit-tested against in-memory frames. */
  def aggregate(
      subscriptions: DataFrame,
      customers: DataFrame,
      orders: DataFrame,
      fxRates: DataFrame,
      runId: String
  ): DataFrame = {
    val currentSubscriptions = subscriptions
      .filter(col("is_current"))
      .select("subscription_id", "customer_id", "plan", "currency", "status")

    val currentCustomers = customers
      .filter(col("is_current"))
      .select(col("customer_id"), col("segment"), col("loyalty_tier"))

    // Latest quote per currency (the batch feed may hold several business dates).
    val latestRates = fxRates
      .filter(col("base_currency") === BaseCurrency)
      .groupBy(col("quote_currency"))
      .agg(max_by(col("rate"), col("business_date")).as("fx_rate"))

    // rate = units of quote currency per 1 JPY, so JPY = amount / rate. try_divide keeps ANSI mode
    // from failing the job on a zero rate; an order with no usable rate gets a null amount and is
    // counted in `unconverted_order_count` instead of silently vanishing from the totals.
    val live = orders
      .filter(col("status") =!= "cancelled")
      .withColumn("order_date", to_date(col("ordered_at")))
      .join(latestRates, col("currency") === col("quote_currency"), "left")
      .withColumn(
        "amount_d",
        when(col("currency") === BaseCurrency, col("amount").cast("double"))
          .otherwise(try_divide(col("amount").cast("double"), col("fx_rate")))
      )

    val isRefund = col("order_type").isin(RefundTypes: _*)

    val daily = live
      .groupBy(col("subscription_id"), col("order_date"))
      .agg(
        count(lit(1)).as("order_count"),
        sum(when(!isRefund, col("amount_d")).otherwise(0.0)).as("total_sales"),
        sum(when(isRefund, col("amount_d")).otherwise(0.0)).as("total_refunds"),
        max(col("amount_d")).as("max_order_amount"),
        countDistinct(col("channel")).as("distinct_channels"),
        sum(when(col("amount_d").isNull, 1).otherwise(0)).as("unconverted_order_count"),
        sum(when(col("amount_d") >= LargeOrderThreshold, 1).otherwise(0)).as("large_order_count"),
        sum(
          when(col("amount_d") >= SplitOrderLow && col("amount_d") < LargeOrderThreshold, 1)
            .otherwise(0)
        ).as("near_threshold_count")
      )
      .withColumn("net_sales", col("total_sales") - col("total_refunds"))
      .withColumn("large_order_flag", col("large_order_count") > 0)
      .withColumn("high_velocity_flag", col("order_count") >= HighVelocityCount)
      .withColumn("split_order_flag", col("near_threshold_count") >= SplitOrderMinOrders)

    daily
      .join(currentSubscriptions, Seq("subscription_id"), "left")
      .join(currentCustomers, Seq("customer_id"), "left")
      .select(
        col("subscription_id"),
        col("order_date"),
        col("customer_id"),
        col("plan"),
        col("currency"),
        col("segment"),
        col("loyalty_tier"),
        col("order_count"),
        col("total_sales"),
        col("total_refunds"),
        col("net_sales"),
        col("max_order_amount"),
        col("distinct_channels"),
        col("unconverted_order_count"),
        col("large_order_flag"),
        col("high_velocity_flag"),
        col("split_order_flag"),
        current_timestamp().as("computed_at"),
        lit(runId).as("run_id")
      )
  }

  private def parseArgs(args: Array[String]): Args = {
    val parsed = args.sliding(2, 2).collect { case Array(k, v) => k -> v }.toMap
    Args(
      lakehouseRoot = parsed.getOrElse(
        "--lakehouse-root",
        sys.error("missing required argument --lakehouse-root")
      ),
      runId = parsed.getOrElse("--run-id", "adhoc-scala")
    )
  }
}
