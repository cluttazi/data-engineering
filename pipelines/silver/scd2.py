"""SCD Type 2 historization via Delta ``MERGE INTO``.

Approach: **recompute version chains from full bronze history, then merge.**

Each entity's contract-valid events are ordered per business key by
``(ts_ms, lsn)`` and turned into version rows: ``valid_from`` is the event
time, ``valid_to`` is the next event's time (null while open), and
``is_current`` marks the last version — unless the chain ends in a delete,
which closes it (``is_deleted`` on the final version records the erasure).

The computed rows are then MERGEd into the silver table keyed on
``(business_key, valid_from)``: existing versions get their ``valid_to`` /
``is_current`` refreshed, new versions are inserted. The whole operation is
idempotent — replaying the same bronze events is a no-op, and late events
slot into the chain and repair ``valid_to`` on the previously-open version.

Trade-off (docs/adr/002-scd2-merge-vs-overwrite.md): recompute-then-merge is
O(history) per run, which is the honest choice at demo/reference scale and
keeps the logic testable in one pass. The Databricks-scale variant keeps the
same MERGE and narrows the recompute window to keys touched since the last
run; ``overwrite`` was rejected because it destroys the audit history that
regulated environments exist to keep.
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from quality.contracts.models import Contract


def _create_table(rows: DataFrame, target_path: str, lineage_on: bool) -> None:
    """First write. With lineage on, the table is born with row tracking + CDF,
    which the edge builder needs and which cannot be added retroactively to
    row ids already handed out."""
    writer = rows.write.format("delta").mode("overwrite")
    if lineage_on:
        writer = writer.option("delta.enableRowTracking", "true").option(
            "delta.enableChangeDataFeed", "true"
        )
    writer.save(target_path)


def build_version_rows(events: DataFrame, contract: Contract) -> DataFrame:
    """Turn ordered change events into SCD2 version rows.

    ``events`` must carry typed ``after``/``before`` structs plus
    ``op``/``ts_ms``/``lsn`` (contract-valid rows from enforcement).
    """
    key = contract.primary_key[0]
    business_key = F.coalesce(F.col(f"after.{key}"), F.col(f"before.{key}"))
    window = Window.partitionBy("business_key").orderBy("ts_ms", "lsn")

    ordered = (
        events.withColumn("business_key", business_key)
        # Exact-duplicate delivery (kafka at-least-once, file resends): one
        # event per (key, lsn, op) survives.
        .dropDuplicates(["business_key", "lsn", "op"])
        .withColumn("next_op", F.lead("op").over(window))
        .withColumn("next_ts_ms", F.lead("ts_ms").over(window))
    )
    lineage_on = "_lin_event_id" in events.columns
    if lineage_on:
        # The event that closes a version (next version, or a delete) is the
        # second half of "which events explain this row".
        ordered = ordered.withColumn(
            "_lin_closed_by_event_id", F.lead("_lin_event_id").over(window)
        )

    versions = ordered.filter(F.col("op").isin("c", "u", "r"))
    lineage_cols = (
        [F.col("_lin_event_id"), F.col("_lin_closed_by_event_id"), F.col("_lin_key_hash")]
        if lineage_on
        else []
    )
    return (
        versions.select(
            F.col("business_key"),
            F.col("after.*"),
            F.timestamp_millis(F.col("ts_ms")).alias("valid_from"),
            F.timestamp_millis(F.col("next_ts_ms")).alias("valid_to"),
            (F.col("next_ts_ms").isNull()).alias("is_current"),
            (F.col("next_op") == "d").alias("closed_by_delete"),
            F.col("run_id").alias("_run_id"),
            *lineage_cols,
        )
        .withColumn("is_deleted", F.coalesce(F.col("closed_by_delete"), F.lit(False)))
        .drop("closed_by_delete")
    )


def merge_scd2(
    spark: SparkSession,
    version_rows: DataFrame,
    target_path: str,
    contract: Contract,
    *,
    refresh_content: bool = False,
) -> int:
    """MERGE computed version rows into the silver SCD2 table; returns row count.

    Match on ``(business_key, valid_from)`` — a version identity, not a row
    identity — so re-merging refreshed chains updates closure columns in
    place and never duplicates versions.

    ``refresh_content`` is for sources whose versions are *rebuilt* from partial
    events (Salesforce): a late event can change the content of later versions,
    so matched rows are rewritten when any column differs. Commerce versions are
    full images and never need it. Rows that did not change are left untouched,
    so reruns stay no-ops (no new Delta versions, no CDF churn).
    """
    n_versions = version_rows.count()
    lineage_on = "_lin_event_id" in version_rows.columns
    if not DeltaTable.isDeltaTable(spark, target_path):
        _create_table(version_rows, target_path, lineage_on)
        return n_versions

    refreshed: dict[str, str | Column] = {
        "valid_to": "s.valid_to",
        "is_current": "s.is_current",
        "is_deleted": "s.is_deleted",
    }
    if lineage_on:
        # A late event can change which event closes an existing version.
        refreshed["_lin_closed_by_event_id"] = "s._lin_closed_by_event_id"
    target = DeltaTable.forPath(spark, target_path)
    merge = target.alias("t").merge(
        version_rows.alias("s"),
        "t.business_key = s.business_key AND t.valid_from = s.valid_from",
    )
    if refresh_content:
        changed = " OR ".join(f"NOT (t.`{c}` <=> s.`{c}`)" for c in version_rows.columns)
        merge = merge.whenMatchedUpdateAll(condition=changed)
    else:
        merge = merge.whenMatchedUpdate(set=refreshed)
    merge.whenNotMatchedInsertAll().execute()
    return n_versions


def append_only_merge(
    spark: SparkSession, rows: DataFrame, target_path: str, contract: Contract
) -> int:
    """Idempotent append for immutable facts: insert-if-absent by primary key.

    ``whenNotMatchedInsertAll`` with no matched clause turns replayed events
    into no-ops — the MERGE equivalent of exactly-once for append-only data.
    """
    key = contract.primary_key[0]
    deduped = rows.dropDuplicates([key])
    n_rows = deduped.count()
    if not DeltaTable.isDeltaTable(spark, target_path):
        _create_table(deduped, target_path, "_lin_event_id" in deduped.columns)
        return n_rows

    target = DeltaTable.forPath(spark, target_path)
    (
        target.alias("t")
        .merge(deduped.alias("s"), f"t.{key} = s.{key}")
        .whenNotMatchedInsertAll()
        .execute()
    )
    return n_rows
