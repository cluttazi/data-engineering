"""Edge builder: link silver rows (at a Delta commit version) to source events.

Row tracking gives every silver row a stable ``row_id`` and the commit version
that last touched it (``row_commit_version``). A row touched after the stored
watermark gets edges to the event that created it and the event that closed it;
the edge key includes the commit version, so a row whose closer is later
repaired by a late event gains new edges while the old ones stay as audit
history. Change Data Feed is used only for rows that were *physically deleted*
(CDF cannot expose their row id, so they land in ``lineage/purged_rows``).

Idempotent (rule 7): edges are insert-only MERGEs, and the watermark is
advanced only after they succeed, so a crash re-derives the same edges and
deleting the watermark rebuilds the same edge set.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from lineage.delta_util import ensure_table, merge_insert_only
from lineage.schemas import (
    EDGE_ROLE_CLOSED_BY,
    EDGE_ROLE_CREATED_BY,
    PURGED_KEY,
    PURGED_SCHEMA,
    ROW_EDGES_KEY,
    ROW_EDGES_SCHEMA,
    STATE_SCHEMA,
)

NO_WATERMARK = -1


@dataclass
class EdgeResult:
    """What one ``build_edges`` call did (for step metrics and tests)."""

    target_table: str
    edges_added: int = 0
    rows_without_lineage: int = 0
    purged_added: int = 0
    from_version: int = NO_WATERMARK
    to_version: int = NO_WATERMARK


def row_edges_path(lakehouse_root: Path) -> str:
    """Path of the ``lineage/row_edges`` Delta table."""
    return str(lakehouse_root / "lineage" / "row_edges")


def state_path(lakehouse_root: Path) -> str:
    """Path of the ``lineage/_state`` table holding per-target edge watermarks."""
    return str(lakehouse_root / "lineage" / "_state")


def purged_rows_path(lakehouse_root: Path) -> str:
    """Path of ``lineage/purged_rows`` (physical deletes, by hashed key)."""
    return str(lakehouse_root / "lineage" / "purged_rows")


def get_watermark(spark: SparkSession, lakehouse_root: Path, target_table: str) -> int:
    path = state_path(lakehouse_root)
    if not DeltaTable.isDeltaTable(spark, path):
        return NO_WATERMARK
    row = (
        spark.read.format("delta")
        .load(path)
        .filter(F.col("target_table") == target_table)
        .select("last_commit_version")
        .first()
    )
    return int(row[0]) if row else NO_WATERMARK


def set_watermark(
    spark: SparkSession, lakehouse_root: Path, target_table: str, version: int
) -> None:
    table = ensure_table(spark, state_path(lakehouse_root), STATE_SCHEMA)
    row = spark.createDataFrame(
        [(target_table, version, datetime.now(UTC).replace(tzinfo=None))], STATE_SCHEMA
    )
    (
        table.alias("t")
        .merge(row.alias("s"), "t.target_table = s.target_table")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def _edge_rows(
    changed: DataFrame,
    *,
    role: str,
    event_col: str,
    target_table: str,
    source_table: str,
    pipeline_id: str,
    update_id: str,
) -> DataFrame:
    return changed.filter(F.col(event_col).isNotNull()).select(
        F.lit(target_table).alias("target_table"),
        F.col("_row_id").cast("string").alias("target_row_id"),
        F.col("_row_commit_version").alias("target_row_commit_version"),
        F.lit(source_table).alias("source_table"),
        F.lit(None).cast("string").alias("source_row_id"),
        F.col(event_col).alias("source_event_id"),
        F.lit(role).alias("edge_role"),
        F.lit(pipeline_id).alias("pipeline_id"),
        F.lit(update_id).alias("update_id"),
        F.lit("direct").alias("edge_type"),
        F.lit(datetime.now(UTC).replace(tzinfo=None)).cast("timestamp").alias("created_ts"),
        F.lit(None).cast("long").alias("contrib_count"),
        F.lit(None).cast("timestamp").alias("contrib_min_event_ts"),
        F.lit(None).cast("timestamp").alias("contrib_max_event_ts"),
        F.lit(None).cast("string").alias("contrib_ids_hash"),
    )


def _cdf_enabled(table: DeltaTable) -> bool:
    detail = table.detail().select("properties").first()
    return bool(detail and detail["properties"].get("delta.enableChangeDataFeed") == "true")


def build_edges(
    spark: SparkSession,
    lakehouse_root: Path,
    *,
    target_table: str,
    source_table: str,
    pipeline_id: str,
    update_id: str,
) -> EdgeResult:
    """Build edges (and purge records) for one silver table; see module docstring."""
    result = EdgeResult(target_table=target_table)
    path = str(lakehouse_root / target_table)
    if not DeltaTable.isDeltaTable(spark, path):
        return result
    table = DeltaTable.forPath(spark, path)
    latest = int(table.history(1).select("version").first()[0])  # type: ignore[index]
    watermark = get_watermark(spark, lakehouse_root, target_table)
    result.from_version, result.to_version = watermark, latest
    if latest <= watermark:
        return result

    # Pin the snapshot so a concurrent writer cannot move it under us.
    snap = spark.read.format("delta").option("versionAsOf", latest).load(path)
    changed = snap.select(
        F.col("_metadata.row_id").alias("_row_id"),
        F.col("_metadata.row_commit_version").alias("_row_commit_version"),
        *[F.col(c) for c in ("_lin_event_id", "_lin_closed_by_event_id") if c in snap.columns],
    ).filter(F.col("_row_commit_version") > watermark)
    if "_lin_event_id" not in snap.columns:
        result.rows_without_lineage = changed.count()
    else:
        result.rows_without_lineage = changed.filter(F.col("_lin_event_id").isNull()).count()
        common = {
            "target_table": target_table,
            "source_table": source_table,
            "pipeline_id": pipeline_id,
            "update_id": update_id,
        }
        edges = _edge_rows(changed, role=EDGE_ROLE_CREATED_BY, event_col="_lin_event_id", **common)
        if "_lin_closed_by_event_id" in changed.columns:
            edges = edges.unionByName(
                _edge_rows(
                    changed, role=EDGE_ROLE_CLOSED_BY, event_col="_lin_closed_by_event_id", **common
                )
            )
        result.edges_added = merge_insert_only(
            spark,
            edges,
            row_edges_path(lakehouse_root),
            ROW_EDGES_SCHEMA,
            ROW_EDGES_KEY,
        )

    if _cdf_enabled(table):
        result.purged_added = _record_purges(
            spark, lakehouse_root, path, target_table, watermark, latest, update_id
        )

    set_watermark(spark, lakehouse_root, target_table, latest)
    return result


def _record_purges(
    spark: SparkSession,
    lakehouse_root: Path,
    path: str,
    target_table: str,
    watermark: int,
    latest: int,
    update_id: str,
) -> int:
    changes = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", watermark + 1)
        .option("endingVersion", latest)
        .load(path)
        .filter(F.col("_change_type") == "delete")
    )
    cols = set(changes.columns)

    def col_or_null(name: str) -> Column:
        return F.col(name).cast("string") if name in cols else F.lit(None).cast("string")

    purged = changes.select(
        F.lit(target_table).alias("target_table"),
        col_or_null("_lin_key_hash").alias("key_hash"),
        col_or_null("_lin_event_id").alias("source_event_id"),
        col_or_null("_lin_closed_by_event_id").alias("closed_by_event_id"),
        F.col("_commit_version").alias("delete_commit_version"),
        F.lit(update_id).alias("update_id"),
    )
    return merge_insert_only(
        spark, purged, purged_rows_path(lakehouse_root), PURGED_SCHEMA, PURGED_KEY
    )


def build_all_edges(
    spark: SparkSession, entities: list[str], lakehouse_root: Path, update_id: str
) -> list[EdgeResult]:
    """Run ``build_edges`` for every configured entity's silver table."""
    return [
        build_edges(
            spark,
            lakehouse_root,
            target_table=f"silver/{name}",
            source_table=f"bronze/{name}_events",
            pipeline_id=f"silver.{name}",
            update_id=update_id,
        )
        for name in entities
    ]
