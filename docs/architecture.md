# Architecture

## System overview

```mermaid
flowchart LR
    subgraph SOURCES["Sources (simulated)"]
        SIM["CDC simulator<br/>(Debezium envelopes)"]
        BATCH["Batch file drops<br/>(CSV / JSON / Parquet)"]
    end

    subgraph TRANSPORT["Transport (dual-mode)"]
        LZ["NDJSON landing zone<br/>(default, zero infra)"]
        KAFKA["Redpanda / Kafka<br/>(make up)"]
    end

    subgraph BRONZE["Bronze — raw, immutable"]
        BSTREAM["Structured Streaming<br/>availableNow, checkpointed"]
        BCOPY["COPY INTO-style loader<br/>Delta file ledger"]
        BQUAR["quarantine<br/>(reasoned rejects)"]
    end

    subgraph SILVER["Silver — validated, historized"]
        ENF["Contract enforcement<br/>(pydantic YAML → StructType)"]
        SCD["SCD2 MERGE INTO<br/>dedup, delete-aware"]
        SQUAR["quarantine<br/>(named violations)"]
        EXPORT["Parquet export"]
    end

    subgraph GOLD["Gold — business aggregates"]
        GOLD["PySpark gold job<br/>fraud screening flags"]
    end

    subgraph ANALYTICS["Analytics (dbt + DuckDB)"]
        STG["staging views"]
        MARTS["marts: dim / fct / funnel<br/>PII-minimized"]
    end

    subgraph QUALITY["Quality & Observability"]
        DQ["DQ suites<br/>(error/warn)"]
        METRICS["pipeline_run_metrics<br/>(Delta, cross-language)"]
        AGENT["incident agent<br/>(deterministic detectors)"]
        DASH["report + dashboard"]
    end

    RAG["RAG over governance docs<br/>(offline embedder)"]

    SIM --> LZ & KAFKA
    BATCH --> BCOPY
    LZ --> BSTREAM
    KAFKA --> BSTREAM
    BSTREAM --> BQUAR
    BSTREAM --> ENF
    BCOPY --> EXPORT
    ENF --> SQUAR
    ENF --> SCD
    SCD --> GOLD
    SCD --> EXPORT
    EXPORT --> STG --> MARTS
    GOLD --> DQ
    SCD --> DQ
    BSTREAM -.metrics.-> METRICS
    BCOPY -.metrics.-> METRICS
    SCD -.metrics.-> METRICS
    GOLD -.metrics.-> METRICS
    DQ --> METRICS
    METRICS --> AGENT
    DQ --> AGENT
    METRICS --> DASH
```

## Data flow narrative

1. **Sources.** A seeded simulator plays the role of a Debezium Postgres
   connector over the commerce schema (`platform/docker/initdb`), emitting
   `before/after/op/ts_ms/source` envelopes — including a configurable
   fraction of deliberately corrupt events. Reference data lands as
   heterogeneous file drops, including byte-identical resends.
2. **Transport is swappable; the payload is the contract** (ADR 006). The
   same bytes flow via NDJSON files (default) or Kafka; bronze normalizes
   both to one envelope schema before any logic runs.
3. **Bronze keeps everything, raw** (ADR 004). A checkpointed streaming job
   splits structurally-valid events into per-entity Delta tables (payloads
   stay as raw JSON) and routes broken lines to quarantine with reasons.
   Batch files load exactly once through an explicit Delta ledger (ADR 001).
4. **Silver makes data trustworthy.** Payloads are parsed against
   contract-compiled schemas (permissive parse, explicit enforcement — ADR
   007); violations quarantine with named rules; version chains are
   recomputed and MERGEd as SCD Type 2 (ADR 002); deletes close chains,
   satisfying erasure without destroying audit history.
5. **Gold aggregates in PySpark** — per-subscription daily order metrics with
   fraud-screening flags, a pure function over silver (ADR 009) that writes to
   the same metrics table as every other step.
6. **Analytics runs on dbt + DuckDB over explicit Parquet exports** (ADR
   003): staging narrows SCD2 to current state; marts are PII-minimized by
   construction, mirroring the Unity Catalog grant model.
7. **Quality and observability are data.** DQ suites (ADR 005) and every
   pipeline step write to one metrics Delta table; the static report,
   Streamlit dashboard, and the deterministic incident agent are all just
   readers. The RAG pipeline answers questions over the governance corpus
   that documents all of the above.
8. **Row-level lineage is opt-in** (ADR 008). With `LAKEHOUSE_LINEAGE=on`,
   bronze stamps a deterministic event id, silver rows cite the events that
   created and closed them, and `lineage/row_edges` links silver and gold rows
   to those events. Audit reports run as SQL on Spark or DuckDB; keys are
   stored only as pepper-hashed values. See `lineage/README.md`.

## Second source: Salesforce (opt-in)

With `LAKEHOUSE_SALESFORCE=on`, CRM change events take their own bronze and
silver path (full records rebuilt from partial updates), join commerce in a dbt
link mart, and receive gold results back
([ADR 010](adr/010-salesforce-integration.md)).

```mermaid
flowchart LR
    CRM["Salesforce CDC<br/>(seeded simulator)"] --> BR["bronze<br/>quarantine: gap, corrupt,<br/>wrong entity"]
    BR --> SV["silver sf_*<br/>rebuild partial updates<br/>contracts + SCD2"]
    SV --> MART["mart_crm_links<br/>matched / orphan / unlinked"]
    GOLD["gold metrics"] --> WB["write-back planner<br/>allow-list + ledger"]
    SV --> WB
    WB --> LOCAL["local sink (default)"]
    WB -. "--live --yes" .-> ORG["Salesforce org<br/>(UNVERIFIED)"]
```

## Production mapping

| Local | Production (Terraform-provisioned) |
|---|---|
| `data/lakehouse/{bronze,silver,gold}` paths | Unity Catalog catalogs on S3 external locations |
| Directory conventions | Catalog/schema grants, `ISOLATED` catalogs |
| File landing zone / Redpanda | Debezium → Kafka/MSK, or Auto Loader on S3 drops |
| `python -m pipelines.gold.job` | Databricks Jobs (Python task) |
| dbt-duckdb over exports | dbt-databricks over UC tables |
| Metrics Delta table | Same table, UC-governed; feeds real alerting |

The Terraform under `platform/terraform` provisions the right-hand column
(workspace, metastore, catalogs, grants) and can be checked with `terraform validate`; applying it
is a deliberate, credentialed act outside this repo's demo path.
