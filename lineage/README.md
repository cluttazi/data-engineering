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
| 6 reports, 7 benchmarks | not started |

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

Silver tables are created with row tracking + CDF, so enable lineage on a
fresh lakehouse (`make clean`), not on tables that already exist.

Off by default; with it on, a missing pepper fails the run.

## Rules of this module

* Business keys never appear in `lineage/*` (only `key_hash`).
* Schemas live in `schemas.py`; change them there first.
* Every write is a MERGE keyed on the event/edge identity (idempotent).
