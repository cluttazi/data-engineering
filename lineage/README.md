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
| 5 gold, 6 reports, 7 benchmarks | not started |

## Use

```bash
export LAKEHOUSE_LINEAGE=on LINEAGE_PEPPER=<secret, >= 8 chars>
make bronze silver lineage # stamps bronze rows (_lin_*), fills lineage/events, carries ids into silver
```

Silver versions carry `_lin_event_id` (the event that created the version) and
`_lin_closed_by_event_id` (the next version's or delete's event). Events move
from `ingested` to `applied`, `late_applied`, or `quarantined` (`silver:<violation>`).
`make lineage` then links every silver row (by Delta row id + commit version) to the
events that created and closed it in `lineage/row_edges`; rows physically deleted
from silver are recorded by hashed key in `lineage/purged_rows`. Both are
idempotent; the demo runs the step automatically when lineage is on.

Silver tables are created with row tracking + CDF, so enable lineage on a
fresh lakehouse (`make clean`), not on tables that already exist.

Off by default; with it on, a missing pepper fails the run.

## Rules of this module

* Business keys never appear in `lineage/*` (only `key_hash`).
* Schemas live in `schemas.py`; change them there first.
* Every write is a MERGE keyed on the event/edge identity (idempotent).
