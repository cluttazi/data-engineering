"""Lineage table schemas — the single source of truth.

Anything that reads or writes ``lineage/events`` (capture, edge builder, SQL
views, tests) must go through these definitions.
"""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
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

EDGE_ROLE_CREATED_BY = "created_by"
EDGE_ROLE_CLOSED_BY = "closed_by"
EDGE_ROLE_CONTRIBUTOR = "contributor"  # gold: an order inside an aggregate (full | sampled)
EDGE_ROLE_SUMMARY = "summary"  # gold: one edge summarising all contributors
EDGE_ROLE_JOINED_SUBSCRIPTION = "joined_subscription"
EDGE_ROLE_JOINED_CUSTOMER = "joined_customer"

# Edges between a target row (as of a Delta commit version) and a source event.
# ``edge_role`` and the ``contrib_*`` summary columns go beyond the original
# brief: the role tells the creating event from the closing one, and the
# summary columns are filled by gold aggregation edges (phase 5).
ROW_EDGES_SCHEMA = StructType(
    [
        StructField("target_table", StringType(), nullable=False),
        StructField("target_row_id", StringType(), nullable=False),
        StructField("target_row_commit_version", LongType(), nullable=False),
        StructField("source_table", StringType(), nullable=False),
        StructField("source_row_id", StringType(), nullable=True),
        StructField("source_event_id", StringType(), nullable=True),
        StructField("edge_role", StringType(), nullable=False),
        StructField("pipeline_id", StringType(), nullable=False),
        StructField("update_id", StringType(), nullable=False),
        StructField("edge_type", StringType(), nullable=False),  # direct|aggregate|sampled
        StructField("created_ts", TimestampType(), nullable=False),
        StructField("contrib_count", LongType(), nullable=True),
        StructField("contrib_min_event_ts", TimestampType(), nullable=True),
        StructField("contrib_max_event_ts", TimestampType(), nullable=True),
        StructField("contrib_ids_hash", StringType(), nullable=True),
    ]
)
ROW_EDGES_KEY = (
    "target_table",
    "target_row_id",
    "target_row_commit_version",
    "source_event_id",
    "edge_role",
)

# Per-target-table watermark: the last Delta commit version already processed.
STATE_SCHEMA = StructType(
    [
        StructField("target_table", StringType(), nullable=False),
        StructField("last_commit_version", LongType(), nullable=False),
        StructField("updated_ts", TimestampType(), nullable=False),
    ]
)

# Rows physically deleted from a target table (seen through the change feed).
# Deleted rows have no row id in CDF, so they are recorded by hashed key.
PURGED_SCHEMA = StructType(
    [
        StructField("target_table", StringType(), nullable=False),
        StructField("key_hash", StringType(), nullable=True),
        StructField("source_event_id", StringType(), nullable=True),
        StructField("closed_by_event_id", StringType(), nullable=True),
        StructField("delete_commit_version", LongType(), nullable=False),
        StructField("update_id", StringType(), nullable=False),
    ]
)
PURGED_KEY = ("target_table", "key_hash", "source_event_id", "delete_commit_version")

# Report-only relation: one row per silver row, keyed by hash (never the raw key).
SILVER_VERSIONS_SCHEMA = StructType(
    [
        StructField("target_table", StringType(), nullable=False),
        StructField("target_row_id", StringType(), nullable=True),
        StructField("commit_version", LongType(), nullable=True),
        StructField("key_hash", StringType(), nullable=True),
        StructField("event_id", StringType(), nullable=True),
        StructField("closed_by_event_id", StringType(), nullable=True),
        StructField("valid_from", TimestampType(), nullable=True),
        StructField("valid_to", TimestampType(), nullable=True),
        StructField("is_current", BooleanType(), nullable=True),
        StructField("is_deleted", BooleanType(), nullable=True),
    ]
)
