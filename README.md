# lakehouse-platform

A **local-first data-pipelines reference project**: change-data-capture
ingestion, a Medallion lakehouse on Delta Lake (bronze → silver → gold),
data contracts and data quality as code, dbt analytics, governance, and
observability, all running on one laptop with **no Docker, no cloud
account, and no paid services**.

It ships with a small synthetic e-commerce domain so every stage has real
data flowing through it, but the machinery is domain-agnostic: entities are
declared in config and YAML contracts, not hard-coded
([swap in your own](#adapting-to-your-own-domain)).

## Highlights

| Problem | What is here | How you can check it |
|---|---|---|
| Dirty CDC data | Bronze quarantine with named reasons; silver enforces versioned YAML contracts | `make demo`: 2,000 events in, 42 quarantined, 1,958 kept, every time |
| History that survives late, duplicate and deleted rows | SCD2 via Delta `MERGE INTO`, safe to re-run | `tests/integration/test_bronze_silver.py` |
| A second system that sends only changed fields | [Salesforce CDC](ingestion/salesforce_simulator/README.md): full records rebuilt from partial updates; same-millisecond and late events handled | `tests/integration/test_salesforce_pipeline.py`, including a seeded run compared with the simulator's ground truth |
| Writing back without leaking or clobbering | [Guarded reverse ETL](pipelines/reverse_etl/README.md): field allow-list, existing records only, ledger, live mode behind two flags | `tests/unit/reverse_etl/` |
| "Which events produced this number?" | [Row-level lineage](lineage/README.md) with audit reports and key purge | `LAKEHOUSE_LINEAGE=on`; overhead [measured](docs/benchmarks/lineage-overhead.md): +113% runtime and +301% storage, missing the <10% / <20% targets |
| Replacing a component without changing results | Scala gold job rewritten in PySpark, outputs compared row by row | [ADR 009](docs/adr/009-python-gold-job.md) |
| Cryptography and post-quantum readiness | [Inventory](docs/crypto-inventory.md), [crypto agility](docs/crypto-agility.md), secret-scan test | `make crypto-doctor` |
| Governance as code | PII tags and access matrix generated from contracts and grants | `make governance` fails on drift |

**Scope, plainly:** this is a reference project that runs on one machine with
synthetic data. It has not been deployed to Databricks or run against a real
Salesforce org; those parts are marked UNVERIFIED where they appear. Design
trade-offs, including the ones that did not work out, are in the
[ADRs](docs/adr).

> **Using an AI coding agent?** Point it at [`AGENTS.md`](AGENTS.md): the
> commands, repository map, data model, invariants and change recipes, kept
> in sync with the code. [`llms.txt`](llms.txt) is an index of the docs for
> LLMs, and `CLAUDE.md` imports `AGENTS.md` for Claude Code.

## Quickstart

Requirements: **Python 3.11**, **Java 21**, and [`uv`](https://docs.astral.sh/uv/).
On macOS:

```bash
brew install uv openjdk@21
export JAVA_HOME=/opt/homebrew/opt/openjdk@21 PATH="$JAVA_HOME/bin:$PATH"

uv sync --group dev   # create the Python environment
make demo             # run the whole pipeline end-to-end (~3 min)
```

The first run also downloads the Delta Lake jars from Maven Central. They are
cached, so later runs are faster and work offline.

A successful run ends with:

```
  [     ok] cdc_simulate                 0.4s
  [     ok] batch_landing                0.5s
  [     ok] bronze_stream               15.1s
  [     ok] bronze_copy_into            16.9s
  [     ok] silver_historize            25.5s
  [     ok] silver_export               20.4s
  [     ok] gold                        17.9s
  [     ok] dbt_build                    4.1s
  [     ok] data_quality                21.9s
  [     ok] observability_report        11.3s
  [     ok] rag_demo                     0.2s
  [     ok] incident_agent               0.4s
--------------------------------------------------------------------------
  all steps green
```

Everything it produces lands under `data/` (safe to delete: `make clean`):
Delta tables in `data/lakehouse`, a DuckDB warehouse with the dbt marts in
`data/warehouse.duckdb`, an HTML run report and an incident report in
`data/reports`, and per-step logs in `data/run/<run_id>/logs`.

## What happens in a run

```mermaid
flowchart LR
    SIM["CDC simulator<br/>Debezium envelopes"] --> T{"transport<br/>file / kafka"}
    BATCH["batch file drops<br/>CSV/JSON/Parquet"] --> LEDGER["COPY INTO ledger"]
    T --> BR["BRONZE<br/>raw events + quarantine<br/>Structured Streaming"]
    LEDGER --> BR
    BR --> SV["SILVER<br/>contracts enforced<br/>SCD2 MERGE INTO"]
    SV --> GD["GOLD<br/>PySpark job<br/>fraud screening flags"]
    SV --> EX["Parquet export"] --> DBT["dbt + DuckDB<br/>staging → marts"]
    SV & GD --> DQ["DQ suites"]
    BR & SV & GD & DQ -.-> M["pipeline_run_metrics<br/>one Delta table, both languages"]
    M --> AGENT["incident agent<br/>deterministic detectors"]
    M --> DASH["report + Streamlit"]
    DOCS["governance corpus"] --> RAG["RAG query CLI<br/>offline embedder"]
```

1. **Generate.** A seeded simulator emits Debezium-style change events
   (`c`/`u`/`d` with before/after images). 2% are deliberately corrupted.
   Reference data arrives as CSV, JSON and Parquet drops, including a
   byte-identical resend.
2. **Bronze.** A checkpointed Structured Streaming job stores every event
   raw, per entity, and routes the corrupt ones to a quarantine table with a
   named reason (2,000 events in, 42 quarantined, 1,958 kept). Batch files
   load exactly once through an auditable file ledger.
3. **Silver.** Payloads are parsed against versioned YAML contracts. Rule
   violations are quarantined, duplicates dropped, and history is kept as
   **SCD Type 2** via Delta `MERGE INTO`. Deletes close a record's history
   instead of erasing it.
4. **Gold.** A PySpark job builds per-subscription daily order metrics
   with fraud-screening flags (large orders, high velocity, split orders).
5. **Analytics.** Silver is exported to Parquet and dbt builds staging
   views and PII-minimized marts in DuckDB.
6. **Quality and operations.** DQ suites check silver and gold. Every step
   writes to one metrics table. A rule-based incident agent
   turns failures and anomalies into a Markdown report.

Full narrative and the local → production mapping are in
[`docs/architecture.md`](docs/architecture.md); design trade-offs are in
[`docs/adr/`](docs/adr) (10 ADRs).

### Add the Salesforce source and write-back

```bash
LAKEHOUSE_SALESFORCE=on make demo    # adds CRM ingest, link mart and local-sink write-back
make salesforce-writeback            # run again: nothing changed, so nothing is "sent"
```

```mermaid
flowchart LR
    CRM["Salesforce CDC<br/>(seeded simulator)"] --> BR["bronze + quarantine"] --> SV["silver sf_*<br/>rebuilt records, SCD2"]
    SV --> MART["mart_crm_links"]
    GOLD["gold metrics"] --> WB["write-back<br/>allow-list + ledger"]
    SV --> WB --> OUT["data/outbound/<br/>(live only with --live --yes)"]
```

## The sample domain

A small subscription e-commerce shop, all Faker-generated from a seed (same
seed, byte-identical output):

| Entity | Kind | History | Notes |
|---|---|---|---|
| `customers` | CDC | SCD2 | PII-heavy master data; contract v2 adds `preferred_language` |
| `subscriptions` | CDC | SCD2 | plan, status, store credit |
| `orders` | CDC | append-only | the volume driver; purchases, renewals, refunds… |
| `return_requests` | CDC | SCD2 | `submitted → under_review → approved/rejected`; rejected ones may be erased |
| `stores` | batch CSV | — | includes a duplicate resend that silver collapses |
| `products` | batch JSON | — | product catalog |
| `fx_rates` | batch Parquet | — | used to normalize order amounts to JPY |

dbt marts: `dim_customers`, `fct_orders`, `mart_returns_funnel` (plus `mart_crm_links` with
Salesforce on).

## Languages

Share of the hand-written code, by non-blank lines (12,196 lines total;
`uv.lock`, YAML config/contracts and Markdown docs excluded):

| Language | Lines | Share | Used for |
|---|---:|---:|---|
| Python | 11,329 | 92.9% | Ingestion, bronze/silver/gold Spark pipelines (PySpark), contracts, DQ framework, governance rendering, row-level lineage, observability, RAG + incident agent, orchestration, tests |
| SQL | 476 | 3.9% | dbt staging and mart models (DuckDB), the Postgres source schema and the lineage report views |
| HCL (Terraform) | 299 | 2.5% | Optional Databricks + Unity Catalog deployment on AWS (`platform/terraform`) |
| Makefile | 92 | 0.8% | Task runner: demo, individual stages, quality gates |

Declarative YAML (pipeline config, data contracts, DQ suites, grants, dbt
schemas) adds about 700 more lines, and the Markdown docs about 1,800.

## Common commands

| Command | What it does |
|---|---|
| `make help` | List every target |
| `make demo` | Full end-to-end run with a summary (`EVENTS=`, `SEED=`, `CORRUPT_PCT=` to tune) |
| `make cdc batch bronze copy-into silver export gold dbt dq` | Run individual stages |
| `make report` / `make agent` | Observability report / incident report for the latest run |
| `make rag` | Build the offline RAG index over the governance docs and run sample questions |
| `make dashboard` | Streamlit dashboard over run metrics (`uv sync --extra dashboard` first) |
| `make test` | pytest: unit + Spark integration (SCD2 invariants, exact quarantine counts) |
| `make test-fast` | Only the tests that need no JVM |
| `make lint` / `make fmt` | ruff + strict mypy / auto-format |
| `make check` | **Every quality gate**: lint, contract compatibility, governance drift, tests, hermetic dbt build |
| `make clean` | Delete all generated data |

There is no hosted CI; `make check` is the gate to run before committing.

### Optional: the Kafka path

The default transport reads NDJSON files, so nothing extra is needed. To
exercise the same pipeline over a real broker, use Docker:

```bash
make up                                        # Postgres (logical replication), Redpanda, MinIO
LAKEHOUSE_SOURCE_MODE=kafka make cdc bronze    # same envelopes, Kafka transport
make down
```

### Configuration

All paths and entities live in [`config/lakehouse.yaml`](config/lakehouse.yaml).
Environment overrides:

| Variable | Effect |
|---|---|
| `LAKEHOUSE_SOURCE_MODE` | `file` (default), `kafka`, or `auto` (probe the broker, fall back to file) |
| `LAKEHOUSE_ROOT` | Move all storage (lakehouse, checkpoints, exports, warehouse) to another directory |
| `LAKEHOUSE_DQ_REFERENCE_TIME` | Pin the freshness clock (the demo pins it to the simulated business day) |
| `ANTHROPIC_API_KEY` | Optional: `python -m ai.agents.incident_reporter --narrator claude` rewrites the report summary with Claude. Detection never depends on it |

## Adapting to your own domain

The pipeline code never names an entity. To swap the sample domain for your
own:

1. Declare the entity in `config/lakehouse.yaml` (primary key, plus `type2`
   or `append_only`).
2. Write its contract in `quality/contracts/definitions/<entity>.v1.yaml`
   (types, nullability, allowed values, PII flags).
3. Emit events for it: extend `ingestion/cdc_simulator/domain.py` and
   `ACTION_WEIGHTS` in `simulator.py`, or point bronze at a real
   Debezium/Kafka feed (`LAKEHOUSE_SOURCE_MODE=kafka`).
4. Add a DQ suite (`quality/expectations/suites/`), dbt staging and mart
   models, and a gold aggregate if you need one.
5. Run `make governance` to re-derive PII tags from the contracts, then
   `make check`.

Schema changes go through a new contract version (`<entity>.v2.yaml`);
`make compat` rejects breaking changes such as removed fields, type changes,
or new required fields. The `pipeline-scaffolder` Claude Code skill in
`.claude/skills/` walks through these steps.

## Design choices worth knowing

- **One envelope, two transports.** Bronze normalizes NDJSON files and
  Kafka topics into one schema before any logic runs, so the demo needs no
  infrastructure yet the Kafka path is code-complete
  ([ADR 006](docs/adr/006-file-vs-kafka-dual-mode-transport.md)).
- **Contracts are executable.** The same reviewed YAML drives silver's
  parsing schema, quarantine rules, Unity Catalog PII tags, and the audit
  inventory. A compatible v1 → v2 change flows through the SCD2 MERGE with
  no DDL.
- **Quarantine over fail-fast.** Bad *records* are isolated with named
  reasons; bad *systems* fail loudly into the metrics table
  ([ADR 004](docs/adr/004-quarantine-vs-fail-fast.md)).
- **ANSI mode stays on.** Dirty data is handled at explicit edges with
  permissive parsing and `try_cast`, never by globally disabling Spark's
  correctness checks ([ADR 007](docs/adr/007-ansi-mode-on.md)).
- **The LLM is never load-bearing.** Incident detection is deterministic
  and unit-tested; the optional Claude narrator only rewrites prose. The
  RAG pipeline uses a dependency-free hashing embedder by default, with
  sentence-transformers available behind the same interface
  (`uv sync --extra rag-st`).

## Repository layout

```
config/         lakehouse.yaml: storage paths, entities, Spark settings
ingestion/      CDC simulators (Debezium, Salesforce) + batch landing generator
pipelines/      bronze (streaming + COPY INTO) · silver (contracts, SCD2) · gold (PySpark) · reverse_etl
transform/      dbt project on DuckDB over exported silver snapshots
quality/        versioned data contracts + DQ framework and suites
governance/     Unity Catalog grants-as-code, generated PII tags, compliance mapping
observability/  cross-language metrics table, HTML report, Streamlit dashboard
ai/             offline RAG pipeline + incident-report agent
orchestration/  the end-to-end demo driver
platform/       optional docker compose (Postgres/Redpanda/MinIO) + Terraform for Databricks on AWS
scripts/        lineage benchmark, crypto doctor, dbt fixtures
docs/           architecture + ADRs
```

Most modules have their own README explaining *why* it is built the way it is.
[`platform/terraform`](platform/terraform) holds a deploy-ready Databricks
workspace + Unity Catalog setup on AWS; it is never needed for the local run.

## Troubleshooting

- **`Unable to locate a Java Runtime` / Spark fails to start**: Java 21
  must be on `PATH` with `JAVA_HOME` set (see Quickstart). Spark 4 does not
  run on Java 8 or 11.
- **Bronze reads 0 rows after you edited files under `data/`**: the
  streaming checkpoint still remembers the old files. Run `make clean`
  instead of deleting parts of `data/` by hand.
- **First run is slow or fails offline**: the Delta jars come from
  Maven Central on first use. Run once with network access; afterwards they
  are cached in `~/.ivy2*`.

## Row-level lineage (optional)

Table and column lineage says which tables feed which; it cannot say which exact change
events produced a given silver version or gold number. Turn on `LAKEHOUSE_LINEAGE=on`
(with a `LINEAGE_PEPPER`) and every event gets a deterministic id at bronze, every silver
row links back to the events that created and closed it, gold rows link to their inputs,
and four audit reports (trace back, entity history, reconciliation, deletion proof) plus a
`purge_key` helper answer audit questions. Keys are stored only as pepper-hashed values.
It is off by default and adds no tables when off. See
[`lineage/README.md`](lineage/README.md), [ADR 008](docs/adr/008-row-level-lineage.md) and the
[overhead benchmark](docs/benchmarks/lineage-overhead.md).

## License

Apache License 2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE). All data in this repository is synthetic
(seeded Faker); no real personal or financial data exists anywhere in it.
