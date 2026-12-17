"""Lineage table schemas — the single source of truth.

Anything that reads or writes ``lineage/events`` (capture, edge builder, SQL
views, tests) must go through these definitions.
"""

from __future__ import annotations

from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Columns stamped onto bronze (and carried to silver) rows. All ``_lin_*``.
STAMP_COLUMNS = (
    "_lin_event_id",
    "_lin_source_system",
    "_lin_source_object",
    "_lin_source_position",
    "_lin_source_offset",
    "_lin_source_file",
    "_lin_batch_id",
    "_lin_ingest_ts",
    "_lin_op",
    "_lin_key_hash",
)

STATUS_INGESTED = "ingested"
STATUS_QUARANTINED = "quarantined"
STATUS_APPLIED = "applied"  # landed in silver (version, fact or tombstone)
STATUS_LATE_APPLIED = "late_applied"  # applied, but arrived after a later event of its key

EVENTS_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=False),
        StructField("source_system", StringType(), nullable=False),
        StructField("source_object", StringType(), nullable=True),
        StructField("key_hash", StringType(), nullable=True),
        StructField("source_position", LongType(), nullable=True),
        StructField("source_offset", StringType(), nullable=True),
        StructField("source_file", StringType(), nullable=True),
        StructField("op", StringType(), nullable=True),
        StructField("event_ts", TimestampType(), nullable=True),
        StructField("ingest_ts", TimestampType(), nullable=False),
        StructField("batch_id", LongType(), nullable=False),
        StructField("run_id", StringType(), nullable=False),
        # Bronze writes ingested|quarantined; silver refines ingested to
        # applied|late_applied (or quarantined with a silver:<violation> reason).
        StructField("status", StringType(), nullable=False),
        StructField("quarantine_reason", StringType(), nullable=True),
        StructField("bronze_table", StringType(), nullable=False),
    ]
)
