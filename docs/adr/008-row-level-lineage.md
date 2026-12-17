# ADR 008: Row-level lineage via event ids, Delta row tracking and CDF

Status: proposed (phases 2-5 of 7 implemented) · Date: 2026-12

## Context

Table/column lineage cannot answer "which source change events produced this
silver version or gold number, in which run?". Audit, reconciliation and
deletion proof need a per-row layer that complements — not replaces — the
existing `MERGE`-based SCD2.

## Decision

1. Every change event gets a deterministic `_lin_event_id`
   (`sha2(system|object|lsn|op|key_hash)[:32]`). It is a function of what the
   source said, so a duplicate delivery maps to the same id. It matches the
   identity silver already dedups on.
2. `lineage/events` holds one row per distinct event (insert-only `MERGE` on
   `event_id`, so replays are no-ops). Bronze keeps every *delivery*, each
   stamped with the same id, so duplicates stay measurable.
3. Business keys are stored only as `sha2(pepper:key)`; the pepper comes from
   `LINEAGE_PEPPER`. Spark has no native HMAC; keyed-prefix SHA-256 over a
   fixed-format string is used instead (no length-extension exposure).
4. Lineage is opt-in (`LAKEHOUSE_LINEAGE=on`); when on, a missing pepper
   raises rather than falling back to weaker hashing.
5. Target-row identity and edges use Delta row tracking + CDF (phases 3-4).

## Spike results (local Spark 4.1.1 + Delta 4.3.1, measured)

| Question | Result |
|---|---|
| `_metadata.row_id` stable across `MERGE ... UPDATE`? | **Yes**; `row_commit_version` advances to the updating commit |
| Row tracking and CDF enabled together? | **Yes** |
| CDF rows expose `_metadata.row_id`? | **No** (`UNRESOLVED_COLUMN`); only `_commit_version`, `_change_type` |
| `OPTIMIZE` changes row ids? | **No** |
| `RESTORE` | Restores the old ids and commit versions |
| `SHALLOW CLONE` | Keeps the same ids, so ids collide across tables; edges are keyed on `target_table` too |
| Row-id gaps | Yes (id 3 skipped after a MERGE insert); never assume density |
| `VACUUM` | Not tested yet |

Consequence for phase 4: inserts/updates since a watermark are
`snapshot WHERE row_commit_version > watermark` (no CDF needed); CDF is used
only for **deletes**, which no longer exist in the snapshot.

## Deviations from the original brief

* No AUTO CDC wrapper: that API only exists on Databricks. `CdcApplier` is the
  seam where it would plug in. Behaviour of row tracking/CDF on AUTO CDC
  targets is **unverified** and nothing here depends on it.
* `lineage/events` has no `duplicate_count` (non-idempotent under replay);
  duplicates are derived by counting bronze rows per `_lin_event_id`.
* `bronze_commit_version` was replaced by `bronze_table` (the commit version is
  not known inside `foreachBatch` before the write).
* `_lin_ingest_ts` is operational wall time, like bronze's existing
  `ingest_ts`; it is excluded from every identifier.

## Phase 3 notes

* Event statuses are `ingested -> applied | late_applied | quarantined`.
  `superseded` was dropped: whether a version is still current is already
  `is_current`, and every superseded version stays in silver. *Late* means an
  event that sorts after this one for the same key was ingested strictly earlier.
* `pipelines/silver/applier.py` defines the `CdcApplier` seam and a
  latest-wins `Scd1Applier` (sequenced by `(ts_ms, lsn)`, delete tombstones that
  late updates cannot resurrect). The pipeline itself still uses SCD2 and
  append-only entities; SCD1 is exercised by tests only.
* Enabling lineage on an existing silver table is unsupported (row ids and the
  `_lin_*` columns need a table born with them): `make clean` first.

## Phase 4 notes

* `lineage/row_edges`: one edge per (silver row at a commit version, event,
  role). `edge_role` (`created_by` / `closed_by`) is an addition to the brief.
  `source_row_id` is null for silver edges: bronze is append-only raw and is
  identified by `_lin_event_id`, so it does not carry row tracking.
* Edges are found by `row_commit_version > watermark` on a snapshot pinned with
  `versionAsOf`; CDF is only read for physical deletes, which land in
  `lineage/purged_rows` by hashed key (CDF cannot expose a deleted row's id).
* A row repaired by a late event has its edges re-emitted at the new commit
  version; edges at older versions stay as audit history. If a row is changed
  twice between runs, only its latest commit is recorded.
* Bug found while testing: a MERGE that changes nothing may not commit, so
  reading `history(1)` metrics afterwards reports the *previous* operation.
  `delta_util.merge_insert_only` now only reports metrics when the table
  version advanced.

## Phase 5 notes

* Gold is overwritten by Scala without row tracking, so a gold row is
  `key_hash(subscription_id|order_date)` at the gold table's Delta version; one
  set of edges is written per gold run (O(runs x rows); retention is roadmap).
* Strategy trade-offs: `summary` cannot enumerate contributors, so a deletion
  proof through gold recomputes membership from silver instead of reading edges;
  `full` can answer it directly but costs O(orders) per run; `sampled` is in between
  and states its coverage (`contrib_count`) on every edge.
* The parity guard (recomputed contributor groups == gold groups, by count) runs
  before any edge is written and raises `LineageParityError`: untrustworthy
  lineage is worse than none. It guards against drift between the Scala job and
  the Python grouping.
* `tests/gold_reference.py` ports the Scala `aggregate` to PySpark; all 7
  ScalaTest cases are replayed against it. It is a test double and must change
  with the Scala logic. The real Scala gold run is verified only where sbt works.
* Gap: `fx_rates` influences gold values but has no event ids.

## Consequences

* The pepper appears as a literal in Spark query plans; restrict Spark UI and
  event-log access.
* Hash-by-pepper means rotating the pepper changes every `key_hash` and
  `event_id`; plan a rebuild (`make clean && make demo`) if it must rotate.
