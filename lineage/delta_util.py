"""Small Delta helpers shared by the lineage tables."""

from __future__ import annotations

from collections.abc import Sequence

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType


def ensure_table(spark: SparkSession, path: str, schema: StructType) -> DeltaTable:
    """Create an empty Delta table with ``schema`` if absent; return it."""
    if not DeltaTable.isDeltaTable(spark, path):
        spark.createDataFrame([], schema).write.format("delta").save(path)
    return DeltaTable.forPath(spark, path)


def merge_insert_only(
    spark: SparkSession, rows: DataFrame, path: str, schema: StructType, key: Sequence[str]
) -> int:
    """Insert ``rows`` whose ``key`` is absent; existing rows are never touched.

    Returns the number of rows inserted (from the MERGE's own metrics). Because
    nothing is ever updated, replaying the same input is a no-op (rule 7).
    ``<=>`` keeps null key parts comparable (e.g. a purge of a null-key row).
    """
    table = ensure_table(spark, path, schema)
    version_before = _latest_version(table)
    condition = " AND ".join(f"t.{c} <=> s.{c}" for c in key)
    (
        table.alias("t")
        .merge(rows.select(*schema.fieldNames()).dropDuplicates(list(key)).alias("s"), condition)
        .whenNotMatchedInsertAll()
        .execute()
    )
    # A MERGE that changes nothing may not commit at all; then ``history(1)`` is
    # still the *previous* operation and its metrics must not be reported.
    if _latest_version(table) == version_before:
        return 0
    last = table.history(1).select("operationMetrics").first()
    return int(last["operationMetrics"].get("numTargetRowsInserted", 0)) if last else 0


def _latest_version(table: DeltaTable) -> int:
    row = table.history(1).select("version").first()
    return int(row[0]) if row else -1
