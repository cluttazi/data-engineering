-- Every edge into a row, with the source event behind it. Filter on
-- (target_table, target_row_id). Gold `summary` rows carry one aggregate edge
-- (contrib_* columns) instead of per-order edges; see reports.verify_gold_members.
SELECT
    e.target_table,
    e.target_row_id,
    e.target_row_commit_version,
    e.edge_role,
    e.edge_type,
    e.source_table,
    e.source_row_id,
    e.source_event_id,
    ev.op AS event_op,
    ev.event_ts,
    ev.source_position,
    ev.source_file,
    ev.status AS event_status,
    ev.run_id AS event_run_id,
    e.pipeline_id,
    e.update_id,
    e.contrib_count,
    e.contrib_min_event_ts,
    e.contrib_max_event_ts,
    e.contrib_ids_hash
FROM lineage_row_edges e
LEFT JOIN lineage_events ev ON ev.event_id = e.source_event_id
