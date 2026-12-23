# AGENTS.md — guide for AI agents working in this repo

This is the canonical instruction file for any AI coding agent (Claude Code,
Codex, Cursor, Copilot, Gemini, …). `CLAUDE.md` imports it. Human-facing
docs start at `README.md`.

## What this repo is

`lakehouse-platform`: a local-first data-pipelines reference project. A
seeded simulator emits Debezium-style CDC events for a synthetic e-commerce
domain. They flow through bronze (raw + quarantine, Spark Structured
Streaming), silver (contract-enforced, SCD2 via Delta `MERGE INTO`), gold
(PySpark job), and dbt marts on DuckDB, with data quality,
governance-as-code, run metrics, an offline RAG pipeline and a deterministic
incident agent around them. Everything runs on one machine: no Docker, no
cloud credentials, no network after the first run.

## Environment and setup

- Python **3.11** (pinned in `.python-version`), managed by **uv**.
- **Java 21** must be on `PATH` with `JAVA_HOME` set (Spark 4 requires it).
  On macOS: `brew install uv openjdk@21` and
  `export JAVA_HOME=/opt/homebrew/opt/openjdk@21 PATH="$JAVA_HOME/bin:$PATH"`.
- `uv sync --group dev` installs everything. Always run Python through
  `uv run …` (or `make`); never `pip install` into the system interpreter.
- First run downloads Delta jars from Maven Central (Ivy cache). Later runs are
  offline.

## Commands (run from the repo root)

| Command | Purpose | Typical time |
|---|---|---|
| `make test-fast` | Tests that need no JVM (133 tests) | ~15 s |
| `make test` | All pytest, incl. Spark integration (203 tests) | ~25 min |
| `make lint` | `ruff check` + `ruff format --check` + `mypy` (strict) | ~20 s |
| `make compat` | Contract version compatibility check | ~1 s |
| `make governance` | Re-render governance artifacts; fails if they drift from git | ~1 s |
| `make dbt-fixtures` | Hermetic dbt build over tiny fixtures (no Spark) | ~10 s |
| `make check` | **All gates above**: run before declaring work done | ~3–5 min |
| `make demo` | Full end-to-end pipeline run with summary; `LAKEHOUSE_SALESFORCE=on` adds the Salesforce simulate/bronze/silver/write-back steps | ~3 min |
| `make lineage` / `lineage-gold` / `lineage-report` | Row-level lineage steps (need `LAKEHOUSE_LINEAGE=on`, `LINEAGE_PEPPER`); the demo runs them when on | ~10-40 s each |
| `make crypto-doctor` | Offline report of which TLS stacks can negotiate hybrid PQC (ML-KEM); informational | ~2 s |
| `make bench-lineage` | Lineage overhead benchmark (off vs on); rewrites `docs/benchmarks/lineage-overhead.md` | 30+ min |
| `make clean` | Delete all generated data (`data/`, `.dbt_fixtures/`) | instant |
| `make fmt` | Auto-format + autofix lint | ~2 s |

There is **no hosted CI**. `make check` is the gate; never add GitHub
Actions or other hosted CI.

## Repository map

| Path | What lives there | Language |
|---|---|---|
| `config/lakehouse.yaml` | Storage paths, the entity list (PK + SCD strategy), Spark settings | YAML |
| `pipelines/common/` | Config loader + Spark session factory (the only shared import) | Python |
| `ingestion/cdc_simulator/` | Seeded domain model (`domain.py`), event mix (`simulator.py`), envelope, file/Kafka sinks | Python |
| `ingestion/salesforce_simulator/` | Seeded Salesforce CDC simulator (partial updates, GAP/duplicate/late events); `make salesforce-cdc`; opt-in second source, see its README | Python |
| `ingestion/batch_landing/` | Generators for `stores` (CSV), `products` (JSON), `fx_rates` (Parquet) | Python |
| `pipelines/bronze/` | `job.py` CDC streaming + quarantine; `copy_into.py` batch file ledger; `sources.py` file/Kafka transport | Python |
| `pipelines/bronze/salesforce.py`, `pipelines/silver/salesforce.py` | Opt-in Salesforce CDC: bronze (replayId, gap/entity quarantine) and silver (rebuild full records from partial updates, then the shared contract/SCD2 path); `make salesforce-bronze` / `salesforce-silver` | Python |
| `pipelines/reverse_etl/` | Gold -> Salesforce write-back: local sink by default, live only with `--live --yes`; `make salesforce-writeback` | Python |
| `pipelines/silver/` | `enforcement.py` contract checks, `scd2.py` MERGE logic, `job.py`, `export_for_dbt.py` | Python |
| `pipelines/gold/` | `aggregates.py` (pure `aggregate`), `job.py` (read silver + FX, overwrite gold, record metrics) | Python |
| `quality/contracts/definitions/` | **Source of truth** for every entity schema (`<entity>.v<N>.yaml`) | YAML |
| `quality/contracts/` | Pydantic contract models, Spark schema compiler, `compat.py` | Python |
| `quality/expectations/` | DQ framework (`checks.py`, `runner.py`) and `suites/*.yaml` | Python/YAML |
| `transform/dbt_project/` | dbt `staging/` + `marts/` models over Parquet exports | SQL |
| `governance/unity_catalog/` | `grants.yaml` (source) → `generated/` (derived; never hand-edit) | YAML/Python |
| `config/crypto.yaml`, `pipelines/common/{crypto,envelope}.py` | Central crypto policy (allow-listed algorithms, pepper source) and versioned AEAD payloads; see `docs/crypto-agility.md` | YAML/Python |
| `lineage/` | Row-level lineage: event ids, `_lin_*` stamping, `lineage/events`, `row_edges`, gold edges, SQL reports, `purge_key` (phases 2-7; see its README) | Python |
| `observability/metrics/` | Metrics table writer, HTML report, Streamlit dashboard | Python |
| `ai/rag_pipeline/` | Synthetic governance corpus, chunker, hashing embedder, retrieval | Python |
| `ai/agents/incident_reporter/` | Deterministic detectors + template/Claude narration | Python |
| `orchestration/demo.py` | Runs every stage as a subprocess with one shared `run_id` | Python |
| `scripts/` | `make_dbt_fixtures.py`, `bench_lineage.py`, `crypto_doctor.py` | Python |
| `platform/` | Optional docker compose (Kafka path) and Terraform (Databricks on AWS); never needed locally | YAML/HCL/SQL |
| `tests/unit/<module>/`, `tests/integration/` | pytest suites | Python |
| `docs/architecture.md`, `docs/adr/` | Architecture narrative and 10 ADRs | Markdown |
| `data/` | **Generated output only**; disposable, git-ignored | — |

Modules communicate through data (Delta tables, Parquet exports, JSON
results), not imports. The single intentional shared import is
`pipelines/common`.

## Data model (sample domain)

| Entity | PK | Kind | SCD | Key fields / enums |
|---|---|---|---|---|
| `customers` | `customer_id` (`CUST-*`) | CDC | type2 | `segment`: consumer/business/enterprise; `loyalty_tier`: standard/plus/vip; v2 adds `preferred_language` |
| `subscriptions` | `subscription_id` (`SUB-*`) | CDC | type2 | `customer_id` FK; `plan`: basic/standard/premium; `status`: active/paused/cancelled; `store_credit` |
| `orders` | `order_id` (`ORD-*`) | CDC | append_only | `subscription_id` FK; `order_type`: purchase/renewal/add_on/shipping_fee/refund; `status`: completed/pending/cancelled |
| `return_requests` | `return_id` (`RET-*`) | CDC | type2 | `customer_id` FK; `reason`; workflow submitted → under_review → approved/rejected; rejected may be deleted (`op=d`) |
| `stores`, `products`, `fx_rates` | — | batch files | — | Loaded by `copy_into.py`; `stores` includes a duplicate resend |

Lakehouse tables (under `data/lakehouse/`): `bronze/<entity>_events`,
`bronze/quarantine`, `bronze/batch/<dataset>`, `bronze/ops/file_ledger`,
`silver/<entity>`, `silver/quarantine`, `gold/subscription_daily_metrics`,
`observability/pipeline_run_metrics`. SCD2 tables carry `business_key`,
`valid_from`, `valid_to`, `is_current`, `is_deleted`, `_run_id`.

With the defaults (`EVENTS=2000 SEED=42 CORRUPT_PCT=2`) a demo run is fully
deterministic: bronze reads 2000 events, writes 1958, quarantines 42; all 4
DQ suites pass with 0 warnings.

## Hard rules (invariants — breaking one is a bug)

1. **Version lockstep.** `pyspark==4.1.1` + `delta-spark==4.3.1`
   (`pyproject.toml`) move together. Never downgrade to Spark 3.5
   (incompatible with Java 21).
2. **ANSI mode stays on** (ADR 007). Parse untrusted data with permissive
   `from_json` / `try_cast`; never set `spark.sql.ansi.enabled=false`.
3. **Contracts are the source of truth.** Schema changes need a new contract
   version that passes `make compat` (only additive nullable fields and enum
   widening are compatible). After changing contracts or `grants.yaml`, run
   `make governance` and commit `governance/unity_catalog/generated/`.
4. **One owner for the metrics schema.** `observability/metrics/writer.py`
   `METRICS_SCHEMA` defines the table; every step records through `track_step` /
   `write_metric`, never by writing the metrics table directly.
5. **Quarantine over fail-fast** (ADR 004). Bad *records* go to a quarantine
   table with a named reason; bad *systems* raise.
6. **Determinism.** Generators use only the seeded `rng`/`faker` and the
   logical clock; never wall time or module-level `random` in data paths.
7. **Idempotency.** Every write must be safe to re-run (MERGE keys,
   checkpoints, file ledger).
8. **No real data.** Everything is Faker-generated; never add real personal
   or company data.
9. **No hosted CI**, and never publish repo content to online services. The one exception is
   the explicit `--live --yes` Salesforce write-back (ADR 010); demo and tests never use it.
10. **Lineage schemas and keys.** `lineage/` tables and `_lin_*` columns change together
    with `lineage/schemas.py` (and the SQL in `lineage/sql/`); never write a raw business
    key to anything under `lineage/` or its exports, only the pepper-hashed `key_hash`.
11. **Crypto policy.** Algorithms come from `config/crypto.yaml` via `pipelines/common/crypto.py`;
    never implement a primitive, never use MD5/SHA-1 for security, never commit a key or
    pepper. Changing the key-hash algorithm or pepper alters stored data: it needs a
    migration (`docs/crypto-agility.md`), not a config edit.

## Recipes

**Add an entity:** contract → `config/lakehouse.yaml` → simulator
(`domain.py`, `ACTION_WEIGHTS`, `_make_event`) → dbt source + staging model +
schema tests → `scripts/make_dbt_fixtures.py` → DQ suite → `make governance`
→ `make check` → `make clean && make demo`. Full checklist:
`.claude/skills/pipeline-scaffolder/SKILL.md`.

**Change a field:** add `<entity>.v<N+1>.yaml` (don't edit the old version),
`make compat`, `make governance`, update dbt models, fixtures and DQ suites
that reference it.

**Investigate a DQ warning or failure:** `make dq`, read
`data/run/dq/*.json`, then `make report && make agent`. Playbook:
`.claude/skills/dq-auditor/SKILL.md`.

**Change gold logic:** edit `pipelines/gold/aggregates.py::aggregate` (pure
function), update `tests/unit/gold/test_aggregates.py`, then `make gold`.

## Verifying your work

1. `make check` passes (no skipped gates).
2. For pipeline changes: `make clean && make demo` ends with "all steps
   green"; inspect `data/run/<run_id>/logs/<step>.log` for any step.
3. Report exactly what you ran and the results; if something was not run,
   say so.

## Gotchas

- **Bronze reads 0 rows** after manual edits under `data/`: stale streaming
  checkpoint. Run `make clean`; never delete checkpoints selectively.
- **Freshness warnings** when running `make dq` standalone: data uses a
  2026-01-01 logical clock. Set
  `LAKEHOUSE_DQ_REFERENCE_TIME=2026-01-02T00:00:00+00:00` (the demo does this).
- **Spark tests are slow** to start (one shared session per pytest run);
  use `make test-fast` while iterating on non-Spark code.
- `LAKEHOUSE_ROOT` relocates all storage; the demo passes the matching
  `LAKEHOUSE_EXPORTS`/`LAKEHOUSE_WAREHOUSE` to dbt automatically.

## Conventions

- Conventional commits (`feat(bronze): …`, `fix(silver): …`, `docs: …`).
- Type hints everywhere; mypy strict. Untyped third-party deps get a
  targeted override in `pyproject.toml`, never a blanket ignore.
- Ruff, line length 100.
- Tests: unit tests in `tests/unit/<module>/`; anything that starts a
  SparkSession is marked `@pytest.mark.spark` (or module-level
  `pytestmark`); cross-layer flows in `tests/integration/`.
- Module READMEs explain *why*; significant design trade-offs get an ADR in
  `docs/adr/` (next number: 011).
