# lakehouse-platform — local-first demo targets.
# Everything runs without Docker by default (file transport); `make up` starts
# the optional Postgres/Redpanda/MinIO stack for the kafka path.

.DEFAULT_GOAL := help
SHELL := /bin/bash

UV ?= uv
COMPOSE := docker compose -f platform/docker/docker-compose.yml
EVENTS ?= 2000
SEED ?= 42
CORRUPT_PCT ?= 2
SF_EVENTS ?= 600

.PHONY: help sync up down cdc salesforce-cdc salesforce-bronze salesforce-silver salesforce-writeback batch bronze copy-into silver lineage lineage-gold lineage-report lineage-proof bench-lineage export gold dbt dbt-fixtures dq rag agent report dashboard demo test test-fast lint fmt compat governance crypto-doctor check clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

sync: ## Install/refresh the Python environment (uv)
	$(UV) sync --group dev

up: ## Start optional infra (Postgres CDC source, Redpanda, MinIO)
	$(COMPOSE) up -d --wait

down: ## Stop optional infra
	$(COMPOSE) down -v

salesforce-cdc: ## Generate Salesforce Change Data Capture events (simulator; no org needed)
	$(UV) run python -m ingestion.salesforce_simulator --events $(SF_EVENTS) --seed $(SEED) --corrupt-pct $(CORRUPT_PCT)

salesforce-bronze: ## Salesforce CDC lines -> bronze (needs `make salesforce-cdc`)
	$(UV) run python -m pipelines.bronze.salesforce

salesforce-silver: ## Rebuild Salesforce records, enforce contracts, SCD2 into silver
	$(UV) run python -m pipelines.silver.salesforce

salesforce-writeback: ## Gold -> Salesforce upserts, written locally (needs silver + gold)
	$(UV) run python -m pipelines.reverse_etl.salesforce

cdc: ## Generate Debezium-style CDC events (file sink by default)
	$(UV) run python -m ingestion.cdc_simulator --events $(EVENTS) --seed $(SEED) --corrupt-pct $(CORRUPT_PCT)

batch: ## Drop batch reference files (CSV/JSON/Parquet) into the landing zone
	$(UV) run python -m ingestion.batch_landing --seed $(SEED)

bronze: ## Bronze: stream CDC events into Delta (+ quarantine)
	$(UV) run python -m pipelines.bronze.job

copy-into: ## Bronze: COPY INTO-style batch load with exactly-once file ledger
	$(UV) run python -m pipelines.bronze.copy_into

silver: ## Silver: contract enforcement, dedup, SCD2 merge
	$(UV) run python -m pipelines.silver.job

lineage: ## Lineage: build row edges for silver (needs LAKEHOUSE_LINEAGE=on, LINEAGE_PEPPER)
	$(UV) run python -m lineage edges

lineage-gold: ## Lineage: parity-check gold and build its edges (run right after `make gold`)
	$(UV) run python -m lineage gold

lineage-report: ## Lineage: export relations, write reports/lineage.html, fail on reconciliation errors
	$(UV) run python -m lineage report

lineage-proof: ## Lineage: deletion proof for one key (KEY=CUST-0001)
	$(UV) run python -m lineage proof --key $(KEY)

bench-lineage: ## Benchmark lineage overhead (off vs on; ~30+ min) and write docs/benchmarks/lineage-overhead.md
	$(UV) run python -m scripts.bench_lineage --write-doc docs/benchmarks/lineage-overhead.md

export: ## Export silver snapshots to Parquet for dbt
	$(UV) run python -m pipelines.silver.export_for_dbt

gold: ## Gold: recompute subscription_daily_metrics from silver
	$(UV) run python -m pipelines.gold.job

dbt: ## dbt build (DuckDB) over exported silver data
	$(UV) run dbt build --project-dir transform/dbt_project --profiles-dir transform/dbt_project

dq: ## Run data-quality suites over silver/gold and print a report
	$(UV) run python -m quality.expectations.runner

rag: ## Build the RAG index over synthetic governance docs and run sample queries
	$(UV) run python -m ai.rag_pipeline --demo

agent: ## Generate an incident report from pipeline metrics + DQ results
	$(UV) run python -m ai.agents.incident_reporter

report: ## Render the static observability report (text + HTML)
	$(UV) run python -m observability.metrics.report

dashboard: ## Launch the Streamlit metrics dashboard (needs `uv sync --extra dashboard`)
	$(UV) run streamlit run observability/metrics/dashboard.py

demo: ## End-to-end: cdc -> bronze -> silver -> gold -> dbt -> dq -> rag -> agent -> summary
	EVENTS=$(EVENTS) SEED=$(SEED) CORRUPT_PCT=$(CORRUPT_PCT) $(UV) run python -m orchestration.demo

test: ## Run the Python test suite (unit + Spark integration)
	$(UV) run pytest

test-fast: ## Run only the tests that need no JVM
	$(UV) run pytest -m "not spark"

compat: ## Verify every contract version lineage is backward compatible
	$(UV) run python -m quality.contracts.compat

crypto-doctor: ## Report whether the TLS stacks in this env can do hybrid PQC (offline, informational)
	$(UV) run python -m scripts.crypto_doctor

governance: ## Re-render governance artifacts and fail if they drifted from git
	$(UV) run python -m governance.unity_catalog.render
	git diff --exit-code -- governance/unity_catalog/generated

dbt-fixtures: ## Hermetic dbt build over tiny committed-shape fixtures (no Spark)
	rm -rf .dbt_fixtures
	$(UV) run python scripts/make_dbt_fixtures.py --out .dbt_fixtures
	LAKEHOUSE_SALESFORCE=on LAKEHOUSE_EXPORTS=.dbt_fixtures/exports LAKEHOUSE_WAREHOUSE=.dbt_fixtures/warehouse.duckdb \
		$(UV) run dbt build --project-dir transform/dbt_project --profiles-dir transform/dbt_project

check: lint compat governance test dbt-fixtures ## All local quality gates (what CI would run)

lint: ## Lint + type-check (ruff, mypy)
	$(UV) run ruff check .
	$(UV) run ruff format --check .
	$(UV) run mypy .

fmt: ## Auto-format Python code
	$(UV) run ruff format .
	$(UV) run ruff check --fix .

clean: ## Remove all generated data (Delta tables, checkpoints, exports, warehouse)
	rm -rf data spark-warehouse metastore_db derby.log .dbt_fixtures
