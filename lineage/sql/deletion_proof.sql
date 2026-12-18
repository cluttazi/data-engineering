-- Per hashed key: what is left in each layer, and a verdict.
--   active      a live silver row exists
--   tombstoned  silver history remains but the key was deleted (SCD2 keeps history)
--   purged      no silver row, and a purge was recorded from the change feed
--   not_found   events only (never reached silver), or an unknown key
-- gold_rows_referencing counts gold rows whose direct/full edges cite the key's
-- events; they stay stale until gold is rebuilt. Summary-strategy aggregate edges
-- cite no events, so they cannot be attributed to a key from edges alone.
WITH keys AS (
    SELECT key_hash FROM lineage_events WHERE key_hash IS NOT NULL
    UNION
    SELECT key_hash FROM lineage_silver_versions WHERE key_hash IS NOT NULL
    UNION
    SELECT key_hash FROM lineage_purged_rows WHERE key_hash IS NOT NULL
),
ev AS (
    SELECT key_hash, COUNT(*) AS events_total,
           SUM(CASE WHEN op = 'D' THEN 1 ELSE 0 END) AS delete_events
    FROM lineage_events WHERE key_hash IS NOT NULL GROUP BY key_hash
),
sv AS (
    SELECT key_hash, COUNT(*) AS silver_versions,
           SUM(CASE WHEN COALESCE(is_current, TRUE) AND NOT COALESCE(is_deleted, FALSE)
                    THEN 1 ELSE 0 END) AS silver_active,
           SUM(CASE WHEN COALESCE(is_deleted, FALSE) THEN 1 ELSE 0 END) AS silver_deleted_versions
    FROM lineage_silver_versions WHERE key_hash IS NOT NULL GROUP BY key_hash
),
pg AS (
    SELECT key_hash, COUNT(*) AS purged_entries
    FROM lineage_purged_rows WHERE key_hash IS NOT NULL GROUP BY key_hash
),
gd AS (
    SELECT ev.key_hash AS key_hash,
           COUNT(DISTINCT e.target_table || '/' || e.target_row_id) AS gold_rows_referencing
    FROM lineage_row_edges e
    JOIN lineage_events ev ON ev.event_id = e.source_event_id
    WHERE e.target_table NOT LIKE 'silver/%' AND ev.key_hash IS NOT NULL
    GROUP BY ev.key_hash
)
SELECT k.key_hash,
       COALESCE(ev.events_total, 0) AS events_total,
       COALESCE(ev.delete_events, 0) AS delete_events,
       COALESCE(sv.silver_versions, 0) AS silver_versions,
       COALESCE(sv.silver_active, 0) AS silver_active,
       COALESCE(sv.silver_deleted_versions, 0) AS silver_deleted_versions,
       COALESCE(pg.purged_entries, 0) AS purged_entries,
       COALESCE(gd.gold_rows_referencing, 0) AS gold_rows_referencing,
       CASE
           WHEN COALESCE(sv.silver_versions, 0) = 0 AND COALESCE(pg.purged_entries, 0) > 0
               THEN 'purged'
           WHEN COALESCE(sv.silver_versions, 0) = 0 THEN 'not_found'
           WHEN COALESCE(sv.silver_active, 0) > 0 THEN 'active'
           ELSE 'tombstoned'
       END AS verdict
FROM keys k
LEFT JOIN ev ON ev.key_hash = k.key_hash
LEFT JOIN sv ON sv.key_hash = k.key_hash
LEFT JOIN pg ON pg.key_hash = k.key_hash
LEFT JOIN gd ON gd.key_hash = k.key_hash
