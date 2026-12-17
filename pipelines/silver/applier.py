"""The CDC-apply seam: how ordered change events become a silver table.

``scd2.merge_scd2`` and ``scd2.append_only_merge`` are the appliers the
pipeline uses today. ``Scd1Applier`` is the third strategy (latest value wins)
and exists so lineage is proven against all three shapes Databricks AUTO CDC
offers; a Databricks adapter would be one more implementation of this
Protocol (its row-tracking/CDF behaviour is unverified — see ADR 008).

Sequencing mirrors AUTO CDC's ``sequence_by``: an event only wins if its
``(ts_ms, lsn)`` is strictly greater than the stored one, so late and
duplicate events are no-ops and a delete is a tombstone that a late update
cannot resurrect.
"""

from __future__ import annotations

from typing import Protocol

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F


class CdcApplier(Protocol):
    def apply(self, spark: SparkSession, events: DataFrame, target_path: str) -> int:
        """Apply ordered change events to ``target_path``; return rows considered."""


class Scd1Applier:
    """Latest-wins upsert keyed on one column, with delete tombstones.

    ``events`` needs ``op``, ``ts_ms``, ``lsn``, typed ``after``/``before``
    structs and optionally ``_lin_event_id`` (carried onto the surviving row,
    so the row always names the event that produced its current value).
    """

    def __init__(self, key: str) -> None:
        self.key = key

    def apply(self, spark: SparkSession, events: DataFrame, target_path: str) -> int:
        key = self.key
        latest_first = Window.partitionBy("_key").orderBy(
            F.col("ts_ms").desc(), F.col("lsn").desc()
        )
        lineage_cols = ["_lin_event_id"] if "_lin_event_id" in events.columns else []
        latest = (
            events.withColumn("_key", F.coalesce(F.col(f"after.{key}"), F.col(f"before.{key}")))
            .filter(F.col("_key").isNotNull())
            .withColumn("_rn", F.row_number().over(latest_first))
            .filter("_rn = 1")
            .select(
                F.col("after.*"),
                F.col("_key"),
                (F.col("op") == "d").alias("is_deleted"),
                F.col("ts_ms").alias("_seq_ts_ms"),
                F.col("lsn").alias("_seq_lsn"),
                *lineage_cols,
            )
            .withColumn(key, F.col("_key"))  # deletes carry the key only in ``before``
            .drop("_key")
        )
        n_rows = latest.count()
        if not DeltaTable.isDeltaTable(spark, target_path):
            writer = latest.write.format("delta").mode("overwrite")
            if lineage_cols:
                writer = writer.option("delta.enableRowTracking", "true").option(
                    "delta.enableChangeDataFeed", "true"
                )
            writer.save(target_path)
            return n_rows

        newer = (
            "(s._seq_ts_ms > t._seq_ts_ms OR "
            "(s._seq_ts_ms = t._seq_ts_ms AND s._seq_lsn > t._seq_lsn))"
        )
        tombstone: dict[str, str | Column] = {
            "is_deleted": "s.is_deleted",
            "_seq_ts_ms": "s._seq_ts_ms",
            "_seq_lsn": "s._seq_lsn",
            **{c: f"s.{c}" for c in lineage_cols},
        }
        (
            DeltaTable.forPath(spark, target_path)
            .alias("t")
            .merge(latest.alias("s"), f"t.{key} = s.{key}")
            .whenMatchedUpdate(condition=f"{newer} AND s.is_deleted", set=tombstone)
            .whenMatchedUpdateAll(condition=f"{newer} AND NOT s.is_deleted")
            .whenNotMatchedInsertAll()
            .execute()
        )
        return n_rows
