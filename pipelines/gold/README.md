# Gold layer

`aggregates.aggregate` builds per-subscription daily order metrics with fraud-style
screening flags; `job.py` reads silver and the FX feed, overwrites
`gold/subscription_daily_metrics` and records a metrics row (success or failure).

```bash
make gold                      # python -m pipelines.gold.job
uv run pytest tests/unit/gold  # the aggregation, on in-memory frames
```

## Why PySpark (and not the Scala job it replaced)

Gold started life as a Scala module to show the JVM side of a Spark estate. In
practice it cost more than it gave: a second build system (sbt) and a downloaded
launcher, a jar to keep fresh, two version pins to keep in lockstep with
`pyproject.toml`, a metrics schema duplicated across languages, and it was the one step
that could not run in locked-down environments. Nothing in it needed the JVM. See
ADR 009 for the decision and what was given up.

## Design notes

- **Pure core**: `aggregate()` takes DataFrames in and returns a DataFrame, so it is
  unit-tested without Delta or disk. IO lives only in `job.py`.
- **Overwrite, not MERGE**: gold is a deterministic full recompute from silver;
  reproducibility beats incrementality at this layer (the MERGE machinery lives in
  silver where it earns its complexity). Re-running on unchanged silver gives the same
  rows (only `computed_at` and `run_id` change).
- **Screening flags**: `large_order_flag` (threshold), `high_velocity_flag` (daily
  count) and `split_order_flag`: 3+ orders in the 85%-to-100%-of-threshold band in one
  day, a basket split to dodge manual review. Thresholds are JPY constants here;
  production would source them from reference data.
- **One currency before any arithmetic**: orders arrive in JPY, USD or EUR, so every
  amount is converted to JPY with the latest `fx_rates` quote (`bronze/batch/fx_rates`)
  before sums and thresholds. Division uses `try_divide` so ANSI mode (ADR 007) cannot
  fail the job on a zero rate; orders without a usable rate are counted in
  `unconverted_order_count`, never silently dropped.
- **Metrics**: recorded through `track_step` like every other step (pipeline `gold`,
  step `daily_subscription_aggregates`); failures are recorded and re-raised.
- **Lineage**: `lineage gold` recomputes the contributor groups from silver and refuses
  to write edges if they disagree with this job's output (`lineage/README.md`).
