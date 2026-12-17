# lineage — row-level lineage for the lakehouse

Why: table/column lineage cannot say *which events* produced a row. This
package stamps every change event with a deterministic id at bronze, records
it in `lineage/events`, and (phases 3-6) links silver/gold rows back to those
events. Design and spike results: `docs/adr/008-row-level-lineage.md`.

## Status

| Phase | State |
|---|---|
| 2 Bronze capture + `lineage/events` | **done** |
| 3 Silver lineage, 4 edges, 5 gold, 6 reports, 7 benchmarks | not started |

## Use

```bash
export LAKEHOUSE_LINEAGE=on LINEAGE_PEPPER=<secret, >= 8 chars>
make bronze        # stamps bronze rows (_lin_*) and fills data/lakehouse/lineage/events
```

Off by default; with it on, a missing pepper fails the run.

## Rules of this module

* Business keys never appear in `lineage/*` (only `key_hash`).
* Schemas live in `schemas.py`; change them there first.
* Every write is a MERGE keyed on the event/edge identity (idempotent).
