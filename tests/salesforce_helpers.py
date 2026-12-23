"""Builders for the Salesforce integration tests (hand-written change events)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from ingestion.salesforce_simulator.domain import SOBJECTS
from ingestion.salesforce_simulator.events import ChangeType, build_event, serialize
from pipelines.common.config import LakehouseConfig, SalesforceConfig, SalesforceEntityConfig

EPOCH_MS = 1_767_225_600_000
SF_TABLES = {"Account": "sf_accounts", "Contact": "sf_contacts", "Opportunity": "sf_opportunities"}


def with_salesforce(config: LakehouseConfig, root: Path) -> LakehouseConfig:
    """Attach the four Salesforce tables to a test config (landing under ``root``)."""
    sf = SalesforceConfig(
        landing_dir=root / "landing" / "salesforce",
        entities=[
            SalesforceEntityConfig(name=table, sobject=sobject, primary_key="sf_id", scd="type2")
            for sobject, (_, table) in SOBJECTS.items()
        ],
    )
    return config.model_copy(update={"salesforce": sf})


def account_id(n: int) -> str:
    return f"001{n:012d}AAA"


def sf_event(
    sobject: str,
    record_id: str,
    change_type: ChangeType,
    replay_id: int,
    *,
    at_s: float | None = None,
    fields: dict[str, Any] | None = None,
    nulled: list[str] | None = None,
) -> str:
    """One serialized change event; ``at_s`` is the commit time (default: replay id)."""
    ts_ms = EPOCH_MS + int((replay_id if at_s is None else at_s) * 1000)
    return serialize(
        build_event(
            sobject=sobject,
            change_type=change_type,
            record_id=record_id,
            ts_ms=ts_ms,
            replay_id=replay_id,
            fields=fields or {},
            nulled=nulled or [],
        )
    )


def account_full(name: str = "Acme Test", **overrides: Any) -> dict[str, Any]:
    stamp = "2026-01-01T00:00:00.000+00:00"
    return {
        "Name": name,
        "Industry": "Retail",
        "BillingCity": "Testville",
        "Phone": "555-0100",
        "Type": "customer",
        "AnnualRevenue": 1000.5,
        "Customer_Id__c": "CUST-0000001",
        "CreatedDate": stamp,
        "LastModifiedDate": stamp,
        **overrides,
    }


def drop(config: LakehouseConfig, table: str, name: str, lines: list[str]) -> None:
    assert config.salesforce is not None
    out_dir = config.salesforce.landing_dir / table
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / name).write_text("\n".join(lines) + "\n", encoding="utf-8")
