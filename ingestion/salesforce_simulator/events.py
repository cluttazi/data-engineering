"""Change-event envelope in the shape Salesforce's Pub/Sub API delivers.

UNVERIFIED against live Salesforce (its documentation is not reachable from the
build sandbox): this is the shape as recalled — a ``ChangeEventHeader`` plus the
changed field values at the top level, and a ``replayId`` from the subscription.
Simplifications: ``changedFields`` is a list of names (the real header encodes
nested/compound fields as bitmaps), and ``replayId`` is an integer here (it is
an opaque byte string on the wire). See the module README.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Literal

ChangeType = Literal["CREATE", "UPDATE", "DELETE", "UNDELETE", "GAP_UPDATE"]

COMMIT_USER = "005000000000001AAA"  # synthetic integration user


@dataclass(frozen=True)
class SalesforceEvent:
    """One serialized event bound for a landing file (``table`` picks the dir)."""

    table: str
    record_id: str
    line: str
    ts_ms: int


def build_event(
    *,
    sobject: str,
    change_type: ChangeType,
    record_id: str,
    ts_ms: int,
    replay_id: int,
    fields: dict[str, Any],
    nulled: list[str],
) -> dict[str, Any]:
    """Assemble one decoded change event (header + changed values + replayId).

    ``changedFields`` is every field carried plus every nulled field; DELETE and
    GAP_UPDATE carry neither, so their list is empty.
    """
    header = {
        "entityName": sobject,
        "recordIds": [record_id],
        "changeType": change_type,
        "changedFields": sorted([*fields, *nulled]),
        "nulledFields": nulled,
        "commitTimestamp": ts_ms,
        "commitNumber": replay_id,
        "commitUser": COMMIT_USER,
        "transactionKey": f"{replay_id:016x}",
        "sequenceNumber": 1,
    }
    return {"replayId": replay_id, "payload": {"ChangeEventHeader": header, **fields}}


def serialize(event: dict[str, Any]) -> str:
    """Canonical single-line JSON; sorted keys keep output byte-reproducible."""
    return json.dumps(event, sort_keys=True, separators=(",", ":"))
