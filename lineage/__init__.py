"""Row-level lineage: trace every silver/gold row back to the source events and
pipeline runs that produced it. See ``lineage/README.md`` and ADR 008."""

from lineage.capture import SourceColumns, stamp_lineage
from lineage.config import LineageConfig, LineageConfigError, check_crypto_marker
from lineage.edges import EdgeResult, build_all_edges, build_edges
from lineage.events import (
    applied_statuses,
    events_from_quarantine,
    events_from_stamped,
    lineage_events_path,
    quarantined_statuses,
    record_events,
    refine_status,
)
from lineage.gold import (
    GoldEdgeResult,
    LineageParityError,
    build_gold_edges,
    check_gold_parity,
    gold_row_id,
)
from lineage.ids import quarantine_event_id
from lineage.reports import (
    LineageReports,
    MembersCheck,
    PurgeResult,
    duckdb_connection,
    purge_key,
    write_report,
)

__all__ = [
    "EdgeResult",
    "GoldEdgeResult",
    "LineageConfig",
    "LineageConfigError",
    "LineageParityError",
    "LineageReports",
    "MembersCheck",
    "PurgeResult",
    "SourceColumns",
    "applied_statuses",
    "build_all_edges",
    "build_edges",
    "build_gold_edges",
    "check_crypto_marker",
    "check_gold_parity",
    "duckdb_connection",
    "events_from_quarantine",
    "events_from_stamped",
    "gold_row_id",
    "lineage_events_path",
    "purge_key",
    "quarantine_event_id",
    "quarantined_statuses",
    "record_events",
    "refine_status",
    "stamp_lineage",
    "write_report",
]
