"""Write gold results back to Salesforce Accounts (reverse ETL).

What is sent, and why it is safe to send:

* Per customer: net sales (JPY), order count, last order date and one review
  flag, all from gold, which holds no names, emails or addresses.
  ``ALLOWED_FIELDS`` is enforced on every record before it reaches a sink.
* Only Accounts that already exist in silver are updated. An upsert by external
  id would otherwise create records, so unmatched customers are never sent, and
  a ``customer_id`` held by several Accounts is skipped (Salesforce would reject
  it, and picking one would be a guess).
* A ledger remembers the last payload each sink accepted, so a rerun sends only
  what changed (AGENTS.md rule 7). Failed records are not remembered and retry.

The default sink writes the requests to ``data/outbound/`` and simulates the
response; nothing leaves the machine. The live sink (``salesforce_live.py``)
needs ``--live --yes``. See ``docs/adr/010-salesforce-integration.md``.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from observability.metrics.writer import current_run_id, track_step
from pipelines.common.config import LakehouseConfig, load_config
from pipelines.common.session import get_spark
from pipelines.gold.job import gold_table_path
from pipelines.silver.job import silver_table_path

logger = logging.getLogger(__name__)

SOBJECT = "Account"
EXTERNAL_ID = "Customer_Id__c"
ALLOWED_FIELDS = frozenset(
    {
        EXTERNAL_ID,
        "Net_Sales_JPY__c",
        "Order_Count__c",
        "Last_Order_Date__c",
        "Review_Flag__c",
    }
)
BATCH_SIZE = 200  # composite sObject collections limit
DEFAULT_RECORD_CAP = 1000

Record = dict[str, Any]


@dataclass(frozen=True)
class RecordResult:
    success: bool
    error: str = ""


class Sink(Protocol):
    """Destination for one batch of upserts; ``name`` keys the ledger."""

    @property
    def name(self) -> str: ...

    def send(self, batch: Sequence[Record]) -> list[RecordResult]: ...


def request_body(batch: Sequence[Record]) -> dict[str, Any]:
    """Body of ``PATCH /composite/sobjects/Account/Customer_Id__c``."""
    return {
        "allOrNone": False,
        "records": [{"attributes": {"type": SOBJECT}, **record} for record in batch],
    }


class LocalSink:
    """Writes each request and a simulated all-success response to disk."""

    name = "local"

    def __init__(self, out_dir: Path) -> None:
        self._out_dir = out_dir
        self._batches = 0

    def send(self, batch: Sequence[Record]) -> list[RecordResult]:
        self._batches += 1
        self._out_dir.mkdir(parents=True, exist_ok=True)
        suffix = f"{self._batches:04d}.json"
        response = [{"success": True, "created": False, "errors": []} for _ in batch]
        for stem, payload in (("request", request_body(batch)), ("response", response)):
            (self._out_dir / f"{stem}_{suffix}").write_text(
                json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8"
            )
        return [RecordResult(success=True) for _ in batch]


@dataclass(frozen=True)
class Plan:
    records: list[Record]
    unmatched: int = 0  # customers with sales but no Account
    ambiguous: int = 0  # customer_id held by more than one Account


def build_plan(totals: Iterable[Mapping[str, Any]], account_ids: Iterable[str]) -> Plan:
    """Turn per-customer totals into upsert records, in ``customer_id`` order.

    ``account_ids`` is the ``customer_id`` of every live Account (with repeats).
    """
    accounts = Counter(account_ids)
    records: list[Record] = []
    unmatched = ambiguous = 0
    for row in sorted(totals, key=lambda r: str(r["customer_id"])):
        customer_id = str(row["customer_id"])
        if accounts[customer_id] == 0:
            unmatched += 1
        elif accounts[customer_id] > 1:
            ambiguous += 1
        else:
            records.append(
                {
                    EXTERNAL_ID: customer_id,
                    "Net_Sales_JPY__c": round(float(row["net_sales"]), 2),
                    "Order_Count__c": int(row["order_count"]),
                    "Last_Order_Date__c": row["last_order_date"].isoformat(),
                    "Review_Flag__c": bool(row["review_flag"]),
                }
            )
    return Plan(records=records, unmatched=unmatched, ambiguous=ambiguous)


class Ledger:
    """Last payload accepted per external id, one JSON file per sink."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._entries: dict[str, Record] = (
            json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        )

    def changed(self, record: Record) -> bool:
        return self._entries.get(str(record[EXTERNAL_ID])) != record

    def remember(self, record: Record) -> None:
        self._entries[str(record[EXTERNAL_ID])] = record

    def save(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self._entries, indent=1, sort_keys=True), encoding="utf-8")
        os.replace(tmp, self._path)


@dataclass
class SyncResult:
    sent: int = 0
    failed: int = 0
    unchanged: int = 0
    deferred: int = 0  # over the per-run cap; picked up by the next run
    errors: list[str] = field(default_factory=list)


def sync(
    records: Sequence[Record], sink: Sink, ledger: Ledger, cap: int = DEFAULT_RECORD_CAP
) -> SyncResult:
    """Send changed records in batches; the ledger is saved after every batch."""
    for record in records:
        extra = set(record) - ALLOWED_FIELDS
        if extra:
            raise ValueError(f"fields not allowed to leave the lakehouse: {sorted(extra)}")
    pending = [r for r in records if ledger.changed(r)]
    result = SyncResult(unchanged=len(records) - len(pending), deferred=max(0, len(pending) - cap))
    for start in range(0, min(len(pending), cap), BATCH_SIZE):
        batch = pending[start : min(start + BATCH_SIZE, cap)]
        outcomes = sink.send(batch)
        if len(outcomes) != len(batch):
            raise RuntimeError(f"sink returned {len(outcomes)} results for {len(batch)} records")
        for record, outcome in zip(batch, outcomes, strict=True):
            if outcome.success:
                ledger.remember(record)
                result.sent += 1
            else:
                result.failed += 1
                result.errors.append(f"{record[EXTERNAL_ID]}: {outcome.error}")
        ledger.save()
    return result


def outbound_dir(config: LakehouseConfig) -> Path:
    return config.storage.run_dir.parent / "outbound" / "salesforce"


def read_plan(spark: SparkSession, config: LakehouseConfig) -> Plan:
    """Per-customer totals from gold, matched against live silver Accounts."""
    totals = (
        spark.read.format("delta")
        .load(gold_table_path(config))
        .filter(F.col("customer_id").isNotNull())
        .groupBy("customer_id")
        .agg(
            F.sum("net_sales").alias("net_sales"),
            F.sum("order_count").alias("order_count"),
            F.max("order_date").alias("last_order_date"),
            F.max(
                F.col("large_order_flag") | F.col("high_velocity_flag") | F.col("split_order_flag")
            ).alias("review_flag"),
        )
    )
    accounts = (
        spark.read.format("delta")
        .load(silver_table_path(config, "sf_accounts"))
        .filter("is_current AND NOT is_deleted AND customer_id IS NOT NULL")
        .select("customer_id")
    )
    return build_plan(
        [row.asDict() for row in totals.collect()],
        [row["customer_id"] for row in accounts.collect()],
    )


def run_writeback(
    sink: Sink,
    config: LakehouseConfig | None = None,
    spark: SparkSession | None = None,
    cap: int = DEFAULT_RECORD_CAP,
) -> tuple[Plan, SyncResult]:
    config = config or load_config()
    spark = spark or get_spark("salesforce-writeback", config)
    with track_step(
        spark,
        config,
        run_id=current_run_id(),
        pipeline="reverse_etl",
        step="salesforce_writeback",
        layer="gold",
    ) as metric:
        plan = read_plan(spark, config)
        ledger = Ledger(outbound_dir(config) / f"ledger_{sink.name}.json")
        result = sync(plan.records, sink, ledger, cap)
        metric.rows_read = len(plan.records)
        metric.rows_written = result.sent
        metric.extra = {
            "sink": sink.name,
            "unchanged": str(result.unchanged),
            "failed": str(result.failed),
            "deferred": str(result.deferred),
            "unmatched": str(plan.unmatched),
            "ambiguous": str(plan.ambiguous),
        }
    return plan, result


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(
        prog="salesforce_writeback",
        description="Upsert gold metrics onto Salesforce Accounts (local sink by default).",
    )
    parser.add_argument("--cap", type=int, default=DEFAULT_RECORD_CAP, help="max records per run")
    parser.add_argument("--live", action="store_true", help="send to a real Salesforce org")
    parser.add_argument("--yes", action="store_true", help="confirm --live")
    args = parser.parse_args(argv)
    if args.cap < 1:
        parser.error("--cap must be at least 1")
    if args.live and not args.yes:
        parser.error("--live sends data to an external service; add --yes to confirm")

    config = load_config()
    sink: Sink
    if args.live:
        from pipelines.reverse_etl.salesforce_live import LiveSink  # noqa: PLC0415

        sink = LiveSink.from_env()
    else:
        sink = LocalSink(outbound_dir(config) / current_run_id())
    plan, result = run_writeback(sink, config, cap=args.cap)
    print(
        f"salesforce write-back [{sink.name}]: sent={result.sent} unchanged={result.unchanged} "
        f"failed={result.failed} deferred={result.deferred} "
        f"unmatched={plan.unmatched} ambiguous={plan.ambiguous}"
    )
    for error in result.errors[:20]:
        print(f"  failed {error}")
    return 1 if result.failed else 0


if __name__ == "__main__":
    sys.exit(main())
