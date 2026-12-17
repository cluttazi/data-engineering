"""``lineage/events``: one row per distinct source change event.

Insert-only MERGE on ``event_id``: replaying a micro-batch, or receiving the
same event twice, never changes an existing row (AGENTS.md rule 7). Duplicate
*deliveries* stay visible in bronze, which keeps every delivery under the same
``_lin_event_id``; this table answers "which events exist and what became of
them".
"""

from __future__ import annotations

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lineage.schemas import (
    EVENTS_SCHEMA,
    STATUS_APPLIED,
    STATUS_INGESTED,
    STATUS_LATE_APPLIED,
    STATUS_QUARANTINED,
)


def lineage_events_path(lakehouse_root: Path) -> str:
    return str(lakehouse_root / "lineage" / "events")


def events_from_stamped(stamped: DataFrame, *, bronze_table: str) -> DataFrame:
    """Project stamped valid bronze rows (needs ``ts_ms`` and ``run_id``) to events."""
    return stamped.select(
        F.col("_lin_event_id").alias("event_id"),
        F.col("_lin_source_system").alias("source_system"),
        F.col("_lin_source_object").alias("source_object"),
        F.col("_lin_key_hash").alias("key_hash"),
        F.col("_lin_source_position").alias("source_position"),
        F.col("_lin_source_offset").alias("source_offset"),
        F.col("_lin_source_file").alias("source_file"),
        F.col("_lin_op").alias("op"),
        F.timestamp_millis(F.col("ts_ms")).alias("event_ts"),
        F.col("_lin_ingest_ts").alias("ingest_ts"),
        F.col("_lin_batch_id").alias("batch_id"),
        F.col("run_id"),
        F.lit(STATUS_INGESTED).alias("status"),
        F.lit(None).cast("string").alias("quarantine_reason"),
        F.lit(bronze_table).alias("bronze_table"),
    )


def events_from_quarantine(
    quarantined: DataFrame, *, source_system: str, batch_id: int, transport: str
) -> DataFrame:
    """Project the bronze quarantine split (needs ``_lin_event_id``) to events.

    Broken events carry no trustworthy op/position/key, so those stay null; the
    named reason is what makes them *accounted for* in reconciliation.
    """
    is_file = transport == "file"
    return quarantined.select(
        F.col("_lin_event_id").alias("event_id"),
        F.lit(source_system).alias("source_system"),
        F.col("entity").alias("source_object"),
        F.lit(None).cast("string").alias("key_hash"),
        F.lit(None).cast("long").alias("source_position"),
        (F.lit(None) if is_file else F.col("source_ref")).cast("string").alias("source_offset"),
        (F.col("source_ref") if is_file else F.lit(None)).cast("string").alias("source_file"),
        F.lit(None).cast("string").alias("op"),
        F.lit(None).cast("timestamp").alias("event_ts"),
        F.col("ingest_ts"),
        F.lit(batch_id).cast("long").alias("batch_id"),
        F.col("run_id"),
        F.lit(STATUS_QUARANTINED).alias("status"),
        F.col("error_reason").alias("quarantine_reason"),
        F.lit("bronze/quarantine").alias("bronze_table"),
    )


def record_events(spark: SparkSession, events: DataFrame, target_path: str) -> int:
    """Idempotently add ``events`` to ``lineage/events``; returns new-row count.

    Rows already present (same ``event_id``) are left untouched, and rows that
    repeat inside ``events`` collapse to one (earliest delivery wins, which is
    deterministic on ``ingest_ts, batch_id``).
    """
    first_delivery = Window.partitionBy("event_id").orderBy("ingest_ts", "batch_id")
    deduped = (
        events.select(*EVENTS_SCHEMA.fieldNames())
        .withColumn("_rn", F.row_number().over(first_delivery))
        .filter("_rn = 1")
        .drop("_rn")
    )
    if not DeltaTable.isDeltaTable(spark, target_path):
        spark.createDataFrame([], EVENTS_SCHEMA).write.format("delta").save(target_path)
    table = DeltaTable.forPath(spark, target_path)
    (
        table.alias("t")
        .merge(deduped.alias("s"), "t.event_id = s.event_id")
        .whenNotMatchedInsertAll()
        .execute()
    )
    metrics = table.history(1).select("operationMetrics").first()
    return int(metrics["operationMetrics"].get("numTargetRowsInserted", 0)) if metrics else 0


def applied_statuses(valid: DataFrame) -> DataFrame:
    """Status per event that silver accepted: ``applied`` or ``late_applied``.

    An event is *late* when an event that sorts after it in the source order
    ``(ts_ms, lsn)`` for the same key was ingested strictly earlier: the chain
    had to be repaired around it. ``valid`` needs the ``_lin_*`` stamp columns
    plus ``ts_ms`` and ``lsn``.
    """
    following = (
        Window.partitionBy("_lin_key_hash")
        .orderBy("ts_ms", "lsn")
        .rowsBetween(1, Window.unboundedFollowing)
    )
    return (
        valid.filter(F.col("_lin_event_id").isNotNull())
        .withColumn("_next_ingest", F.min("_lin_ingest_ts").over(following))
        .select(
            F.col("_lin_event_id").alias("event_id"),
            F.when(F.col("_next_ingest") < F.col("_lin_ingest_ts"), F.lit(STATUS_LATE_APPLIED))
            .otherwise(F.lit(STATUS_APPLIED))
            .alias("status"),
            F.lit(None).cast("string").alias("quarantine_reason"),
        )
        .dropDuplicates(["event_id"])
    )


def quarantined_statuses(quarantined: DataFrame) -> DataFrame:
    """Status for events silver rejected (needs ``_lin_event_id``, ``violations``)."""
    return (
        quarantined.filter(F.col("_lin_event_id").isNotNull())
        .select(
            F.col("_lin_event_id").alias("event_id"),
            F.lit(STATUS_QUARANTINED).alias("status"),
            F.concat(F.lit("silver:"), F.col("violations")[0]).alias("quarantine_reason"),
        )
        .dropDuplicates(["event_id"])
    )


def refine_status(spark: SparkSession, statuses: DataFrame, target_path: str) -> None:
    """Idempotently move events to their silver outcome (re-running is a no-op)."""
    if not DeltaTable.isDeltaTable(spark, target_path):
        return
    (
        DeltaTable.forPath(spark, target_path)
        .alias("t")
        .merge(
            statuses.alias("s"),
            "t.event_id = s.event_id AND "
            "(t.status <> s.status OR NOT (t.quarantine_reason <=> s.quarantine_reason))",
        )
        .whenMatchedUpdate(set={"status": "s.status", "quarantine_reason": "s.quarantine_reason"})
        .execute()
    )
