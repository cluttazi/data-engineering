"""Bronze capture: stamp every change event with lineage metadata.

Transport-agnostic like the rest of bronze: the caller passes columns, and the
transport only decides whether ``source_ref`` is a file path or a
``topic:partition:offset`` triple.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from lineage.config import LineageConfig
from lineage.ids import event_id, key_hash, lineage_op

Transport = Literal["file", "kafka"]


@dataclass(frozen=True)
class SourceColumns:
    """Where the event's identity lives in the incoming DataFrame."""

    source_object: Column  # source table / topic the event came from
    key: Column  # raw business key (hashed on stamping, never stored)
    position: Column  # source log position (Debezium lsn)
    op: Column  # Debezium op code: c / r / u / d
    source_ref: Column  # file path (file mode) or topic:partition:offset (kafka)


def stamp_lineage(
    df: DataFrame,
    cfg: LineageConfig,
    *,
    transport: Transport,
    batch_id: int,
    src: SourceColumns,
    ingest_ts: Column | None = None,
) -> DataFrame:
    """Append the ``_lin_*`` columns to ``df`` (see ``schemas.STAMP_COLUMNS``).

    ``src.key`` is the raw business key; it is hashed here and never stored.
    ``src.position`` is the source log position (Debezium ``lsn``); for Kafka the
    broker coordinates go to ``_lin_source_offset`` instead of the file column.
    Pure and deterministic apart from ``_lin_ingest_ts`` (operational time,
    excluded from every identifier); pass one ``ingest_ts`` per micro-batch so
    the bronze row and its ``lineage/events`` row carry the identical value.
    """
    hashed = key_hash(src.key, cfg)
    lin_op = lineage_op(src.op)
    source_ref = src.source_ref
    return (
        df.withColumn("_lin_key_hash", hashed)
        .withColumn("_lin_op", lin_op)
        .withColumn("_lin_source_system", F.lit(cfg.source_system))
        .withColumn("_lin_source_object", src.source_object)
        .withColumn("_lin_source_position", src.position.cast("long"))
        .withColumn(
            "_lin_source_offset", source_ref if transport == "kafka" else F.lit(None).cast("string")
        )
        .withColumn(
            "_lin_source_file", source_ref if transport == "file" else F.lit(None).cast("string")
        )
        .withColumn("_lin_batch_id", F.lit(batch_id).cast("long"))
        .withColumn("_lin_ingest_ts", ingest_ts if ingest_ts is not None else F.current_timestamp())
        .withColumn(
            "_lin_event_id",
            event_id(cfg, src.source_object, src.position, F.col("_lin_op"), hashed),
        )
    )
