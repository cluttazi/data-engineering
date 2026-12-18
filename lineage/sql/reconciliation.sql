-- Findings only: an empty result means every event is accounted for.
-- severity `error` fails the demo; `warn` is reported but tolerated.
SELECT 'event_not_in_silver' AS check_name,
       CASE WHEN ev.op = 'D' THEN 'warn' ELSE 'error' END AS severity,
       CAST(NULL AS STRING) AS target_table, ev.event_id AS event_id,
       'applied event has no silver edge' AS detail
FROM lineage_events ev
WHERE ev.status IN ('applied', 'late_applied')
  AND NOT EXISTS (
      SELECT 1 FROM lineage_row_edges e
      WHERE e.source_event_id = ev.event_id AND e.target_table LIKE 'silver/%')
UNION ALL
SELECT 'event_not_applied', 'warn', NULL, ev.event_id,
       'event is still ingested: silver has not processed it'
FROM lineage_events ev
WHERE ev.status = 'ingested'
UNION ALL
SELECT 'orphan_edge', 'error', e.target_table, e.source_event_id,
       'edge points at an event that is not in lineage/events'
FROM lineage_row_edges e
WHERE e.source_event_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM lineage_events ev WHERE ev.event_id = e.source_event_id)
UNION ALL
SELECT 'duplicate_event_rows', 'error', v.target_table, v.event_id,
       'one event created more than one silver row'
FROM (
    SELECT target_table, event_id
    FROM lineage_silver_versions
    WHERE event_id IS NOT NULL
    GROUP BY target_table, event_id
    HAVING COUNT(*) > 1
) v
UNION ALL
SELECT 'silver_row_without_edge', 'error', s.target_table, s.event_id,
       'silver row has no created_by edge (edges not built since it changed?)'
FROM lineage_silver_versions s
WHERE s.event_id IS NOT NULL
  AND NOT EXISTS (
      SELECT 1 FROM lineage_row_edges e
      WHERE e.target_table = s.target_table AND e.target_row_id = s.target_row_id
        AND e.edge_role = 'created_by')
UNION ALL
SELECT 'quarantined_but_in_silver', 'error', s.target_table, s.event_id,
       'event is quarantined yet a silver row cites it'
FROM lineage_silver_versions s
JOIN lineage_events ev ON ev.event_id = s.event_id
WHERE ev.status = 'quarantined'
UNION ALL
SELECT 'edge_target_missing', 'error', e.target_table, e.source_event_id,
       'created_by edge names a silver row that no longer exists and was not purged'
FROM lineage_row_edges e
JOIN lineage_events ev ON ev.event_id = e.source_event_id
WHERE e.edge_role = 'created_by' AND e.target_table LIKE 'silver/%'
  AND NOT EXISTS (
      SELECT 1 FROM lineage_silver_versions s
      WHERE s.target_table = e.target_table AND s.target_row_id = e.target_row_id)
  AND NOT EXISTS (
      SELECT 1 FROM lineage_purged_rows p
      WHERE p.target_table = e.target_table AND p.key_hash = ev.key_hash)
