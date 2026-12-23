# ADR 009: Gold is a PySpark job; the Scala module is removed

Status: accepted · Date: 2026-12 · Supersedes the "why a Scala module" rationale of the
former `pipelines/gold_scala/README.md`

## Context

Gold (`subscription_daily_metrics`) was a Scala Spark job (182 lines of logic, a 111-line
metrics writer, a ScalaTest spec, `build.sbt`, an sbt bootstrap script and a
`spark-submit` wrapper). It was chosen to demonstrate JVM Spark and cross-language
platform contracts. It carried real costs:

- a second toolchain and a downloaded build launcher (a supply-chain surface; the crypto
  audit found it was fetched without any integrity check);
- two more version pins to keep in lockstep with `pyproject.toml` (`build.sbt`,
  `DELTA_PACKAGE`), and a jar that goes stale after edits;
- a metrics schema duplicated in Scala and Python;
- it could not run in restricted-network environments, so gold, the demo and `make
  check` could not be verified there.

Nothing in the job needs the JVM: it is a pure DataFrame transformation.

## Decision

Replace it with `pipelines/gold` (`aggregates.py`, `job.py`). The transformation is the
line-by-line PySpark port that the lineage work already used as a test double, promoted to
production; every case of the old ScalaTest spec lives on in `tests/unit/gold`. The job
reads the same inputs, writes the same table (same columns, overwrite with
`overwriteSchema`) and records metrics through `track_step` under the same pipeline and
step names. `pipelines/gold_scala`, `scripts/sbt`, `scripts/run_gold.sh` and the sbt
checksum helper were deleted.

## Consequences

- One language and one toolchain. Hard rule 1 now covers only the `pyspark`/`delta-spark`
  pins; hard rule 4 became "one owner for the metrics schema".
- `make check` and `make demo` run end to end anywhere the Python pipeline runs. The first
  full green demo (with and without lineage) was run when this landed.
- Given up: compile-time typed Datasets and the demonstration of a JVM module. The
  contract, DQ and parity checks (`lineage gold`) guard gold's shape instead.
- **Equivalence, checked after the fact:** the original Scala sources (taken from the commit
  before deletion) were compiled with the Scala compiler bundled in PySpark (2.13.17, not
  sbt's 2.13.16) and run on the same seeded data (`EVENTS=2000 SEED=42 CORRUPT_PCT=2`).
  Schema identical, 178 rows each, no row present on only one side (ignoring `computed_at`
  and `run_id`), and matching metrics rows. That is one seeded dataset, not every edge case.
- Databricks mapping changes from a jar task to a Python task.
