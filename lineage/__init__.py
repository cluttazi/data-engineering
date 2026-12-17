"""Row-level lineage: trace every silver/gold row back to the source events and
pipeline runs that produced it. See ``lineage/README.md`` and ADR 008."""

from lineage.capture import SourceColumns, stamp_lineage
from lineage.config import LineageConfig, LineageConfigError
from lineage.events import (
    events_from_quarantine,
    events_from_stamped,
    lineage_events_path,
    record_events,
)
from lineage.ids import quarantine_event_id

__all__ = [
    "LineageConfig",
    "LineageConfigError",
    "SourceColumns",
    "events_from_quarantine",
    "events_from_stamped",
    "lineage_events_path",
    "quarantine_event_id",
    "record_events",
    "stamp_lineage",
]
