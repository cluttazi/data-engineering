-- One cross-layer timeline per hashed business key: the source events, the
-- silver versions they created, and the gold rows that reference those events.
-- Filter on key_hash; order by ts (gold edges carry no timestamp of their own).
SELECT key_hash, 'event' AS kind, event_ts AS ts, event_id, op, status,
       NULL AS target_table, NULL AS target_row_id, NULL AS commit_version,
       NULL AS valid_to, NULL AS is_current, NULL AS is_deleted, NULL AS edge_role
FROM lineage_events
WHERE key_hash IS NOT NULL
UNION ALL
SELECT key_hash, 'silver_version', valid_from, event_id, NULL, NULL,
       target_table, target_row_id, commit_version, valid_to, is_current, is_deleted, NULL
FROM lineage_silver_versions
WHERE key_hash IS NOT NULL
UNION ALL
SELECT ev.key_hash, 'derived_edge', NULL, ev.event_id, ev.op, NULL,
       e.target_table, e.target_row_id, e.target_row_commit_version, NULL, NULL, NULL, e.edge_role
FROM lineage_row_edges e
JOIN lineage_events ev ON ev.event_id = e.source_event_id
WHERE ev.key_hash IS NOT NULL AND e.target_table NOT LIKE 'silver/%'
