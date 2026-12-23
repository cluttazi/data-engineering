"""Tiny Parquet fixtures so `make dbt-fixtures` can `dbt build` with no Spark and no pipelines.

Writes a minimal-but-referentially-consistent copy of every source table the
dbt project reads, in the exact export layout
(``<out>/exports/silver/<table>/*.parquet``). ``make dbt-fixtures`` runs::

    uv run python scripts/make_dbt_fixtures.py --out .dbt_fixtures
    LAKEHOUSE_EXPORTS=.dbt_fixtures/exports \
    LAKEHOUSE_WAREHOUSE=.dbt_fixtures/warehouse.duckdb \
    uv run dbt build --project-dir transform/dbt_project --profiles-dir transform/dbt_project

Keep the columns in lockstep with what the silver export produces — the
integration tests cover the real path; this covers the dbt SQL hermetically.
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

TS = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
TS2 = datetime(2026, 1, 2, 12, 0, 0, tzinfo=UTC)


def _write(out_root: Path, table: str, rows: list[dict[str, object]]) -> None:
    out_dir = out_root / "exports" / "silver" / table
    out_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(  # type: ignore[no-untyped-call]  # pyarrow io is unannotated
        pa.Table.from_pylist(rows), out_dir / "part-0.parquet"
    )


def build_fixtures(out_root: Path) -> None:
    _write(
        out_root,
        "customers",
        [
            {
                "business_key": "CUST-1",
                "customer_id": "CUST-1",
                "full_name": "Taro Fixture",
                "email": "taro@example.com",
                "phone": None,
                "address": None,
                "segment": "consumer",
                "loyalty_tier": "standard",
                "preferred_language": None,
                "created_at": TS,
                "updated_at": TS,
                "valid_from": TS,
                "valid_to": TS2,
                "is_current": False,
                "is_deleted": False,
                "_run_id": "fixture",
            },
            {
                "business_key": "CUST-1",
                "customer_id": "CUST-1",
                "full_name": "Taro Fixture",
                "email": "taro@example.com",
                "phone": None,
                "address": None,
                "segment": "business",
                "loyalty_tier": "standard",
                "preferred_language": "ja",
                "created_at": TS,
                "updated_at": TS2,
                "valid_from": TS2,
                "valid_to": None,
                "is_current": True,
                "is_deleted": False,
                "_run_id": "fixture",
            },
            {
                "business_key": "CUST-2",
                "customer_id": "CUST-2",
                "full_name": "Hanako Fixture",
                "email": "hanako@example.com",
                "phone": None,
                "address": None,
                "segment": "enterprise",
                "loyalty_tier": "vip",
                "preferred_language": None,
                "created_at": TS,
                "updated_at": TS,
                "valid_from": TS,
                "valid_to": None,
                "is_current": True,
                "is_deleted": False,
                "_run_id": "fixture",
            },
        ],
    )
    _write(
        out_root,
        "subscriptions",
        [
            {
                "business_key": "SUB-1",
                "subscription_id": "SUB-1",
                "customer_id": "CUST-1",
                "plan": "basic",
                "currency": "JPY",
                "store_credit": Decimal("150000.00"),
                "status": "active",
                "started_at": TS,
                "updated_at": TS,
                "valid_from": TS,
                "valid_to": None,
                "is_current": True,
                "is_deleted": False,
                "_run_id": "fixture",
            },
            {
                "business_key": "SUB-2",
                "subscription_id": "SUB-2",
                "customer_id": "CUST-2",
                "plan": "premium",
                "currency": "USD",
                "store_credit": Decimal("980.55"),
                "status": "active",
                "started_at": TS,
                "updated_at": TS,
                "valid_from": TS,
                "valid_to": None,
                "is_current": True,
                "is_deleted": False,
                "_run_id": "fixture",
            },
        ],
    )
    _write(
        out_root,
        "orders",
        [
            {
                "order_id": f"ORD-{i}",
                "subscription_id": "SUB-1" if i % 2 else "SUB-2",
                "amount": Decimal(f"{1000 + i}.00"),
                "currency": "JPY" if i % 2 else "USD",
                "order_type": "purchase",
                "ship_to_city": "Fixture City",
                "channel": "mobile_app",
                "status": "completed",
                "ordered_at": TS,
                "_run_id": "fixture",
            }
            for i in range(1, 5)
        ],
    )
    _write(
        out_root,
        "return_requests",
        [
            {
                "business_key": "RET-1",
                "return_id": "RET-1",
                "customer_id": "CUST-1",
                "reason": "damaged",
                "amount": Decimal("12000.00"),
                "item_count": 1,
                "status": "approved",
                "fraud_score": 12,
                "submitted_at": TS,
                "updated_at": TS2,
                "valid_from": TS2,
                "valid_to": None,
                "is_current": True,
                "is_deleted": False,
                "_run_id": "fixture",
            },
            {
                "business_key": "RET-2",
                "return_id": "RET-2",
                "customer_id": "CUST-2",
                "reason": "changed_mind",
                "amount": Decimal("4500.00"),
                "item_count": 2,
                "status": "rejected",
                "fraud_score": 81,
                "submitted_at": TS,
                "updated_at": TS2,
                "valid_from": TS2,
                "valid_to": None,
                "is_current": True,
                "is_deleted": False,
                "_run_id": "fixture",
            },
        ],
    )
    _write(
        out_root,
        "stores",
        [
            {
                "store_id": "ST-001",
                "store_name": "Fixture Store",
                "region": "east",
                "opened_date": "2001-04-01",
                "business_date": "2026-01-01",
                "_source_file": "fixture.csv",
                "_run_id": "fixture",
                "_ingest_ts": TS,
            },
        ],
    )
    _write(
        out_root,
        "products",
        [
            {
                "product_code": "ELC-HDP",
                "name": "Wireless Headphones",
                "category": "electronics",
                "unit_price": 12800.0,
                "active": True,
                "business_date": "2026-01-01",
                "_source_file": "fixture.json",
                "_run_id": "fixture",
                "_ingest_ts": TS,
            },
        ],
    )
    _write(
        out_root,
        "fx_rates",
        [
            {
                "base_currency": "JPY",
                "quote_currency": quote,
                "rate": rate,
                "business_date": business_date,
                "_source_file": "fixture.parquet",
                "_run_id": "fixture",
                "_ingest_ts": TS,
            }
            # Two business dates for USD, as a daily feed produces: models must
            # pick one rate per currency, not fan orders out per date.
            for quote, rate, business_date in [
                ("USD", 0.0064, "2026-01-01"),
                ("USD", 0.0062, "2025-12-31"),
                ("EUR", 0.0059, "2026-01-01"),
            ]
        ],
    )


def build_salesforce_fixtures(out_root: Path) -> None:
    """One row per link outcome: matched, orphan and unlinked."""
    stamps = {"created_at": TS, "last_modified_at": TS2}
    scd = {"valid_from": TS2, "valid_to": None, "is_current": True, "is_deleted": False}
    accounts = [("001A", "CUST-1"), ("001B", "CUST-9999999"), ("001C", None)]
    _write(
        out_root,
        "sf_accounts",
        [
            {
                "sf_id": sf_id,
                "account_type": "customer",
                "industry": "Retail",
                "customer_id": customer_id,
                **stamps,
                **scd,
            }
            for sf_id, customer_id in accounts
        ],
    )
    _write(out_root, "sf_contacts", [{"sf_id": "003A", "account_id": "001A", **stamps, **scd}])
    _write(
        out_root,
        "sf_opportunities",
        [
            {
                "sf_id": "006A",
                "account_id": "001A",
                "stage_name": "Closed Won",
                "amount": Decimal("10.00"),
                "close_date": TS.date(),
                "subscription_id": "SUB-1",
                **stamps,
                **scd,
            }
        ],
    )
    _write(
        out_root,
        "sf_leads",
        [{"sf_id": "00QA", "status": "Open", "lead_source": "Web", **stamps, **scd}],
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    build_salesforce_fixtures(Path(args.out))
    build_fixtures(args.out)
    print(f"dbt fixtures written under {args.out}/exports/silver")
    return 0


if __name__ == "__main__":
    sys.exit(main())
