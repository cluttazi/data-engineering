# lineage — row-level lineage for the lakehouse

Why: table/column lineage cannot say *which events* produced a row. This
package stamps every change event with a deterministic id at bronze, records
it in `lineage/events`, and (phases 3-6) links silver/gold rows back to those
events. Design and spike results: `docs/adr/008-row-level-lineage.md`.

## Status

| Phase | State |
|---|---|
| 2 Bronze capture + `lineage/events` | **done** |
| 3 Silver lineage (SCD2, append-only, SCD1 applier) | **done** |
| 4 Edge builder (`row_edges`, `purged_rows`) | **done** |
| 5 Gold lineage (`full`/`summary`/`sampled`) + parity guard | **done** |
| 6 Reports (trace, history, reconciliation, deletion proof) + `purge_key` | **done** |
| 7 Benchmarks, docs, packaging | **done** (see Benchmark) |

## Architecture

```mermaid
flowchart LR
    SRC["CDC events<br/>file / Kafka"] --> STAMP["bronze: stamp _lin_*<br/>event_id, key_hash, position, op"]
    STAMP --> BR["bronze events<br/>+ quarantine"]
    STAMP --> EV[("lineage/events<br/>one row per event")]
    BR --> SV["silver SCD2 / append-only<br/>row tracking + CDF on<br/>_lin_event_id, _lin_closed_by_event_id"]
    SV -->|status: applied / late_applied / quarantined| EV
    SV --> ED["edge builder<br/>row_id + commit version"]
    ED --> RE[("lineage/row_edges")]
    ED -->|"CDF: physical deletes"| PR[("lineage/purged_rows")]
    SV --> GD["gold (Scala job)"]
    GD --> GE["gold edges<br/>full / summary / sampled<br/>+ parity guard"]
    GE --> RE
    EV & RE & PR & SV --> REL["reports: trace back, entity history,<br/>reconciliation, deletion proof"]
    REL --> SPARK["Spark temp views"]
    REL --> DUCK["Parquet export -> DuckDB<br/>+ lineage.html"]
    PURGE["purge_key()"] --> SV
    PURGE -.->|recorded via CDF, then VACUUM| PR
```

Every box keys on the pepper-hashed `key_hash`; the raw business key never enters a
lineage table, an export or the HTML report.

## Quickstart

```bash
uv sync --group dev
export LAKEHOUSE_LINEAGE=on LINEAGE_PEPPER=change-me-8-chars-or-more
make clean && make demo            # or: make cdc batch bronze copy-into silver lineage
make lineage-report                # reconciliation + data/reports/lineage.html
make lineage-proof KEY=<business key>
```

With lineage off (the default) nothing above changes and no lineage table is written.
Use the library from Python: `from lineage import LineageConfig, LineageReports, purge_key`.

## Use

```bash
export LAKEHOUSE_LINEAGE=on LINEAGE_PEPPER=<secret, >= 32 chars; python -c "import secrets; print(secrets.token_urlsafe(32))">
make bronze silver lineage # stamps bronze rows (_lin_*), fills lineage/events, carries ids into silver
```

Silver versions carry `_lin_event_id` (the event that created the version) and
`_lin_closed_by_event_id` (the next version's or delete's event). Events move
from `ingested` to `applied`, `late_applied`, or `quarantined` (`silver:<violation>`).
`make lineage` then links every silver row (by Delta row id + commit version) to the
events that created and closed it in `lineage/row_edges`; rows physically deleted
from silver are recorded by hashed key in `lineage/purged_rows`. Both are
idempotent; the demo runs the step automatically when lineage is on.

### Gold

`make lineage-gold` (right after `make gold`; the demo does this) checks that gold
agrees with the contributor groups derived from silver, then links each
`gold/subscription_daily_metrics` row to its inputs. A disagreement raises
`LineageParityError` and writes nothing. A gold row is identified by
`key_hash(subscription_id|order_date)` and the gold table's Delta version.

| `LINEAGE_AGG_STRATEGY` | Edges per gold row | Can list contributors | Storage |
|---|---|---|---|
| `summary` (default) | 1 (count, min/max event time, order-independent id hash) | no, but can *verify* a claimed set | O(gold rows) |
| `sampled` (`LINEAGE_SAMPLE_N`, default 5) | N deterministic contributors + coverage columns | partially | O(N x gold rows) |
| `full` | one per contributing order | yes | O(orders) |

The current silver subscription and customer rows joined onto a gold row are always
recorded in full. `fx_rates` (batch files, no event ids) is not covered.
`tests/gold_reference.py` is a tested Python port of the Scala job, used where sbt
cannot run; the runtime parity guard checks the real Scala output.

### Reports

`make lineage-report` (the demo does this last) exports the lineage relations to
`data/exports/lineage/` as Parquet, writes `data/reports/lineage.html`, and fails the
run when reconciliation has `error` findings. The four reports are plain SQL in
`lineage/sql/*.sql` and run unchanged on Spark (temp views) and DuckDB
(`lineage.duckdb_connection(export_dir)`); everything is keyed by the *hashed*
business key, so a raw key is hashed in Python and never enters SQL, exports or HTML.

| Report | View | Question |
|---|---|---|
| Trace back | `lineage_trace_back` | Which events (op, position, file, run) built this row? |
| Entity history | `lineage_entity_history` | One timeline for a key: events, silver versions, gold rows citing them |
| Reconciliation | `lineage_reconciliation` | Findings: `event_not_in_silver`, `orphan_edge`, `duplicate_event_rows`, `silver_row_without_edge`, `quarantined_but_in_silver`, `edge_target_missing` (a recorded purge is exempt) |
| Deletion proof | `lineage_deletion_proof` | Verdict `active` / `tombstoned` / `purged` / `not_found` and what still references the key |

```bash
python -m lineage trace   --table silver/customers --row 12
python -m lineage history --key CUST-0001
python -m lineage proof   --key CUST-0001
python -m lineage purge   --entity customers --key CUST-0001 --yes [--retention-hours 0]
```

`purge` physically deletes one key from one silver table. It builds edges before the
delete, again after it (the purge is recorded from the change feed), and only then
runs `VACUUM`, because VACUUM removes the change-data files the record is read from.
With no `--retention-hours`, Delta's default retention applies, so old files stay on
disk until it elapses; the proof reads table state (no rows + a `purged_rows` entry).
It does not touch bronze (raw events keep the key) or gold (rebuilt by its own job);
the proof reports gold rows that still cite the key.

A `summary` gold edge cites no events, so edges alone cannot attribute it to a key.
`LineageReports.verify_gold_members(row_id)` recomputes the member events from silver
and checks them against the recorded count and hash (it fails once a member is added).

Silver tables are created with row tracking + CDF, so enable lineage on a
fresh lakehouse (`make clean`), not on tables that already exist.

Off by default; with it on, a missing pepper fails the run.

## Benchmark

Overhead versus the same pipeline without lineage is measured by `make bench-lineage`;
the methodology, numbers and what is excluded are in
[`docs/benchmarks/lineage-overhead.md`](../docs/benchmarks/lineage-overhead.md).
**Measured overhead misses both targets** (about +110% runtime, +300% to +450% storage at
2,000 to 20,000 events; the analysis names the causes and candidate mitigations).

## Limitations

* **Databricks / AUTO CDC is unverified.** Nothing here was run on Databricks. The repo's
  SCD2 `MERGE INTO` is the CDC step; `pipelines/silver/applier.py` is the seam for an
  AUTO CDC adapter. Whether row tracking and CDF work on AUTO CDC targets, and how
  `except_column_list` / sequencing interact with `_lin_*`, still has to be validated there.
* **Gold is verified against a Python port**, not the Scala job, in this environment (sbt
  cannot download here). The runtime parity guard checks the real output when it runs.
* **`fx_rates` is not covered**: it changes gold values but is loaded from files with no
  event ids.
* **`summary` gold edges cannot list or attribute contributors** from edges alone;
  `verify_gold_members` recomputes them. `full` lists them at O(orders) storage.
* **Edges record the latest commit per run**: two updates to one row between edge runs
  collapse to the later commit. Run the edge builder after every silver run.
* **Edge growth**: gold edges are re-emitted once per gold run; there is no retention yet.
* **Purge scope**: one silver table. Bronze keeps raw events (and the key); gold is
  rebuilt by its own job. Default Delta retention keeps old files until it elapses.
* **`_lin_ingest_ts` is wall-clock**, like bronze's `ingest_ts`; it is excluded from every id.
* **The pepper is a literal in Spark query plans**: restrict Spark UI and event-log access,
  and rebuild (`make clean`) if the pepper rotates (every hash changes).
* **Lineage must be on from the first run**: silver tables are created with row tracking
  and CDF; existing tables are not migrated.
* Streamlit dashboard tab and the Kafka transport path are not exercised by lineage tests.

## Roadmap

0. Cut the measured overhead: stop rewriting `lineage/events`, slim the `_lin_*` columns on
   data rows, run the edge builder inside the silver job (see the benchmark analysis).
1. Validate on Databricks: row tracking / CDF on AUTO CDC targets, then an AUTO CDC adapter
   behind `CdcApplier` (SCD1 and SCD2).
2. Edge retention / compaction for per-run gold edges.
3. `fx_rates` lineage through the batch file ledger.
4. Capture every intermediate update between edge runs (CDF-driven edges).
5. A Streamlit tab over the same SQL views; a Kafka-transport lineage test.

## Rules of this module

* Business keys never appear in `lineage/*` (only `key_hash`).
* Schemas live in `schemas.py`; change them there first.
* Every write is a MERGE keyed on the event/edge identity (idempotent).
