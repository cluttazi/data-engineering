"""Salesforce CDC through bronze and silver: reconstruction, quarantine, lineage."""

from __future__ import annotations

import json
from datetime import UTC
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ingestion.salesforce_simulator.simulator import SimulationConfig, run_simulation
from lineage import lineage_events_path
from lineage.config import ENV_PEPPER, ENV_SWITCH, LineageConfig
from lineage.edges import build_all_edges
from lineage.reports import LineageReports, purge_key
from pipelines.bronze.job import BronzeCounts, events_table_path, quarantine_table_path
from pipelines.bronze.salesforce import run_salesforce_bronze
from pipelines.common.config import LakehouseConfig
from pipelines.silver.job import silver_quarantine_path, silver_table_path
from pipelines.silver.salesforce import FIELD_MAP, run_salesforce_silver
from tests.conftest import make_config
from tests.salesforce_helpers import account_full, account_id, drop, sf_event, with_salesforce

pytestmark = [pytest.mark.spark, pytest.mark.integration]

A1, A2, A3, A4 = (account_id(n) for n in (1, 2, 3, 4))
PEPPER = "integration-pepper-0123456789-abcdefghijk"


def _first_run(
    spark: SparkSession, root: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[LakehouseConfig, list[str], BronzeCounts]:
    """Lineage on; one landing file through bronze and silver."""
    monkeypatch.setenv(ENV_SWITCH, "on")
    monkeypatch.setenv(ENV_PEPPER, PEPPER)
    config = with_salesforce(make_config(root), root)

    # A1: create, partial update (Industry only), update that nulls Phone, delete,
    #     undelete. A2: stage violation. A3: update whose CREATE never arrived.
    run1 = [
        sf_event("Account", A1, "CREATE", 1, fields=account_full()),
        sf_event("Account", A1, "UPDATE", 2, fields={"Industry": "Media"}),
        sf_event("Account", A1, "UPDATE", 3, nulled=["Phone"]),
        sf_event("Account", A1, "DELETE", 4),
        sf_event("Account", A1, "UNDELETE", 5, fields=account_full("Acme Restored")),
        sf_event("Account", A2, "CREATE", 6, fields=account_full("Bad Type", Type="alien")),
        sf_event("Account", A3, "UPDATE", 7, fields={"Industry": "Media"}),
        sf_event("Account", A1, "GAP_UPDATE", 8),
        "GARBAGE not json",
        sf_event("Contact", A1, "CREATE", 9, fields={"LastName": "X"}),  # wrong directory
    ]
    drop(config, "sf_accounts", "part-0.ndjson", run1)
    counts = run_salesforce_bronze(config, spark)
    run_salesforce_silver(config, spark)
    return config, run1, counts


def test_reconstruction_and_quarantine(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    config, _, counts = _first_run(spark, tmp_path_factory.mktemp("sf-first"), monkeypatch)
    assert counts.rows_read == 10
    assert counts.rows_by_entity == {"sf_accounts": 7}
    quarantine = spark.read.format("delta").load(quarantine_table_path(config))
    reasons = {r["error_reason"] for r in quarantine.collect()}
    assert reasons == {"gap_event", "corrupt_envelope", "entity_mismatch"}

    versions = spark.read.format("delta").load(silver_table_path(config, "sf_accounts"))
    chain = versions.filter(F.col("business_key") == A1).orderBy("valid_from").collect()
    assert len(chain) == 4  # create, update, update, undelete
    assert [r["industry"] for r in chain] == ["Retail", "Media", "Media", "Retail"]
    assert [r["phone"] for r in chain] == ["555-0100", "555-0100", None, "555-0100"]
    assert chain[0]["name"] == "Acme Test" and chain[3]["name"] == "Acme Restored"
    assert chain[2]["name"] == "Acme Test", "untouched fields are carried through updates"
    assert chain[2]["is_deleted"] is True and chain[2]["is_current"] is False
    assert chain[3]["is_current"] is True and chain[3]["is_deleted"] is False
    assert chain[3]["annual_revenue"] == Decimal("1000.50")

    assert versions.filter(F.col("business_key") == A2).count() == 0
    assert versions.filter(F.col("business_key") == A3).count() == 0
    silver_q = spark.read.format("delta").load(silver_quarantine_path(config)).collect()
    by_reason = {tuple(r["violations"]) for r in silver_q}
    assert ("enum_violation:account_type",) in by_reason
    assert any(v[0].startswith("null_violation:") for v in by_reason), "update-before-create"

    # Lineage: every record change has an event; statuses reflect silver outcomes.
    events = spark.read.format("delta").load(lineage_events_path(config.storage.lakehouse_root))
    assert events.filter(F.col("source_system") != "salesforce").count() == 0
    status = {r["quarantine_reason"] or r["status"] for r in events.collect()}
    assert {"applied", "gap_event", "corrupt_envelope", "entity_mismatch"} <= status
    assert events.filter(F.col("key_hash").contains(A1)).count() == 0, "no raw record ids"
    bronze = spark.read.format("delta").load(events_table_path(config, "sf_accounts"))
    chain_ids = {r["_lin_event_id"] for r in chain}
    assert chain_ids <= {r["_lin_event_id"] for r in bronze.collect()}


def test_late_duplicate_and_same_millisecond_events(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    config, run1, _ = _first_run(spark, tmp_path_factory.mktemp("sf-second"), monkeypatch)
    # Run 2: a late older update (commit time before A1's undelete) plus a duplicate
    # delivery of an existing event. Reruns must repair, not duplicate.
    drop(
        config,
        "sf_accounts",
        "part-1.ndjson",
        [
            sf_event("Account", A1, "UPDATE", 10, at_s=1.5, fields={"BillingCity": "Late City"}),
            run1[0],
            # A4: two events committed in the same millisecond (replayId breaks the tie).
            sf_event("Account", A4, "CREATE", 20, fields=account_full("Tie Test")),
            sf_event("Account", A4, "UPDATE", 21, at_s=21, fields={"Industry": "First"}),
            sf_event("Account", A4, "UPDATE", 22, at_s=21, fields={"Industry": "Second"}),
        ],
    )
    run_salesforce_bronze(config, spark)
    run_salesforce_silver(config, spark)
    after = spark.read.format("delta").load(silver_table_path(config, "sf_accounts"))
    chain2 = after.filter(F.col("business_key") == A1).orderBy("valid_from").collect()
    assert len(chain2) == 5, "late event slots into the chain; the duplicate create collapses"
    assert [r["billing_city"] for r in chain2] == [
        "Testville",
        "Late City",
        "Late City",
        "Late City",
        "Testville",
    ]
    tie = after.filter(F.col("business_key") == A4).orderBy("valid_from").collect()
    assert [r["industry"] for r in tie] == ["Retail", "Second"], (
        "same-ms events: highest replayId wins"
    )
    events2 = spark.read.format("delta").load(lineage_events_path(config.storage.lakehouse_root))
    superseded = [
        r for r in events2.collect() if r["quarantine_reason"] == "silver:superseded_same_commit_ms"
    ]
    assert len(superseded) == 1 and superseded[0]["status"] == "quarantined"
    rerun = run_salesforce_silver(config, spark)
    assert sum(r.rows_written for r in rerun) >= 0
    again = spark.read.format("delta").load(silver_table_path(config, "sf_accounts"))
    assert again.count() == after.count(), "silver rerun is a no-op"
    late = spark.read.format("delta").load(lineage_events_path(config.storage.lakehouse_root))
    assert late.filter(F.col("status") == "late_applied").count() >= 1


def test_seeded_simulation_rebuilds_ground_truth(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory
) -> None:
    root = tmp_path_factory.mktemp("sf-seeded")
    config = with_salesforce(make_config(root), root)
    assert config.salesforce is not None
    summary = run_simulation(
        SimulationConfig(
            events=500,
            seed=42,
            corrupt_pct=0,
            duplicate_pct=5,
            late_pct=5,
            landing_dir=config.salesforce.landing_dir,
        )
    )
    counts = run_salesforce_bronze(config, spark)
    assert counts.rows_read == summary.events_delivered
    assert counts.rows_written + counts.rows_quarantined == counts.rows_read

    quarantine = spark.read.format("delta").load(quarantine_table_path(config)).collect()
    assert {r["error_reason"] for r in quarantine} <= {"gap_event"}
    gapped = {
        json.loads(r["raw_line"])["payload"]["ChangeEventHeader"]["recordIds"][0]
        for r in quarantine
    }
    run_salesforce_silver(config, spark)

    truth_live = {
        rid: (sobject, row)
        for sobject, rows in summary.final_records.items()
        for rid, row in rows.items()
    }
    sobject_table = {"Account": "sf_accounts", "Contact": "sf_contacts"}
    sobject_table |= {"Opportunity": "sf_opportunities", "Lead": "sf_leads"}
    current_ids: set[str] = set()
    for table in FIELD_MAP:
        df = spark.read.format("delta").load(silver_table_path(config, table))
        for row in df.filter("is_current").collect():
            current_ids.add(row["sf_id"])
            if row["sf_id"] in gapped:
                continue
            sobject, truth = truth_live[row["sf_id"]]
            assert sobject_table[sobject] == table
            for contract_field, wire in FIELD_MAP[table].items():
                got, want = row[contract_field], truth[wire]
                if contract_field == "last_modified_at":
                    assert got.replace(tzinfo=UTC).isoformat(timespec="milliseconds") == want
                elif contract_field in {"created_at", "close_date"}:
                    continue
                elif isinstance(want, float):
                    assert got == Decimal(str(want)).quantize(Decimal("0.01")), (row["sf_id"], wire)
                else:
                    assert got == want, (row["sf_id"], wire)
    assert current_ids == set(truth_live)


def test_lineage_reports_and_purge_cover_salesforce_keys(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    config, _, _ = _first_run(spark, tmp_path_factory.mktemp("sf-reports"), monkeypatch)
    lineage = LineageConfig(pepper=PEPPER)
    names = [e.name for e in config.silver_entities()]
    build_all_edges(spark, names, config.storage.lakehouse_root, "run-1")
    reports = LineageReports(spark, config, lineage)
    reports.install()

    assert reports.reconciliation().filter("severity = 'error'").count() == 0
    kinds = {r["kind"] for r in reports.entity_history(A1).collect()}
    assert {"event", "silver_version"} <= kinds
    version = (
        reports.relations()["silver_versions"]
        .filter("target_table = 'silver/sf_accounts' AND is_current")
        .first()
    )
    assert version is not None
    trace = reports.trace_back("silver/sf_accounts", version["target_row_id"]).collect()
    assert {r["edge_role"] for r in trace} == {"created_by"}
    (before,) = reports.deletion_proof(A1).collect()
    assert before["verdict"] == "active" and before["silver_versions"] == 4

    gone = purge_key(spark, config, lineage, "sf_accounts", A1, "run-2", 0)
    assert (gone.rows_deleted, gone.purges_recorded) == (4, 4)
    reports.install()
    (after,) = reports.deletion_proof(A1).collect()
    assert after["verdict"] == "purged" and after["silver_versions"] == 0
