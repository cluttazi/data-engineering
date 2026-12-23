"""Silver for Salesforce: rebuild full records from partial change events.

Salesforce CDC UPDATE events carry only the fields that changed (plus
``nulledFields`` for fields set to null), so a row cannot be read off one event
the way a Debezium ``after`` image can. For each record, in
``(commitTimestamp, replayId)`` order, a field's value is the latest event that
*set* it: a non-null value in the payload, a mention in ``nulledFields``, or a
full image (CREATE / UNDELETE, where an absent field means null).

The rebuilt image is typed against the data contract and then flows through the
unchanged commerce machinery: ``enforce_contract`` (violations -> quarantine),
``build_version_rows`` and ``merge_scd2``. Like the commerce silver job it
recomputes from full bronze history and MERGEs, so reruns are no-ops and a late
event repairs the chain around it. A record whose CREATE never arrived (e.g. the
line was corrupt) rebuilds with its required fields null and is quarantined by
the contract, rather than becoming a half-empty silver row.
"""

from __future__ import annotations

import logging
import sys

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lineage import (
    LineageConfig,
    applied_statuses,
    check_crypto_marker,
    lineage_events_path,
    quarantined_statuses,
    refine_status,
)
from observability.metrics.writer import current_run_id, track_step
from pipelines.common.config import LakehouseConfig, SalesforceEntityConfig, load_config
from pipelines.common.session import get_spark
from pipelines.silver.enforcement import enforce_contract
from pipelines.silver.job import (
    SilverEntityResult,
    record_quarantine,
    silver_quarantine_path,
    silver_table_path,
)
from pipelines.silver.scd2 import build_version_rows, merge_scd2
from quality.contracts.loader import load_contracts
from quality.contracts.models import Contract
from quality.contracts.spark_schema import to_struct_type

logger = logging.getLogger(__name__)

# silver table -> {contract field: Salesforce wire field}. ``sf_id`` is not
# listed: it is the record Id from the change header, not a payload field.
FIELD_MAP: dict[str, dict[str, str]] = {
    "sf_accounts": {
        "name": "Name",
        "industry": "Industry",
        "billing_city": "BillingCity",
        "phone": "Phone",
        "account_type": "Type",
        "annual_revenue": "AnnualRevenue",
        "customer_id": "Customer_Id__c",
        "created_at": "CreatedDate",
        "last_modified_at": "LastModifiedDate",
    },
    "sf_contacts": {
        "account_id": "AccountId",
        "first_name": "FirstName",
        "last_name": "LastName",
        "email": "Email",
        "phone": "Phone",
        "title": "Title",
        "created_at": "CreatedDate",
        "last_modified_at": "LastModifiedDate",
    },
    "sf_opportunities": {
        "account_id": "AccountId",
        "name": "Name",
        "stage_name": "StageName",
        "amount": "Amount",
        "close_date": "CloseDate",
        "subscription_id": "Subscription_Id__c",
        "created_at": "CreatedDate",
        "last_modified_at": "LastModifiedDate",
    },
    "sf_leads": {
        "first_name": "FirstName",
        "last_name": "LastName",
        "company": "Company",
        "email": "Email",
        "status": "Status",
        "lead_source": "LeadSource",
        "created_at": "CreatedDate",
        "last_modified_at": "LastModifiedDate",
    },
}

ID_FIELD = "sf_id"
FULL_IMAGE_TYPES = ("CREATE", "UNDELETE")


def reconstruct_images(events: DataFrame, table: str, contract: Contract) -> DataFrame:
    """Add typed full-record ``after`` / ``before`` structs to Salesforce bronze rows.

    Needs ``record_id``, ``change_type``, ``nulled_fields``, ``op``, ``ts_ms``,
    ``lsn`` and ``raw_value``. ``after`` is set for CREATE/UPDATE/UNDELETE rows,
    ``before`` (the image as of the previous event) for DELETE rows, which carry
    no fields of their own. Casts use ``try_cast``: untrusted data never raises
    (ANSI stays on), a bad value becomes null and the contract names the violation.
    """
    wire_of = FIELD_MAP[table]
    payload_schema = ",".join(f"`{w}` STRING" for w in sorted(set(wire_of.values())))
    parsed = events.withColumn(
        "_payload", F.from_json(F.get_json_object("raw_value", "$.payload"), payload_schema)
    )
    history = (
        Window.partitionBy("record_id")
        .orderBy("ts_ms", "lsn")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    is_full = F.col("change_type").isin(*FULL_IMAGE_TYPES)
    carried_cols = []
    for field_name, wire in wire_of.items():
        value = F.col(f"_payload.{wire}")
        is_set = is_full | value.isNotNull() | F.array_contains(F.col("nulled_fields"), wire)
        # Wrapping in a struct lets ``last(..., ignorenulls)`` skip *events that did
        # not set the field* while still carrying a legitimately-null value.
        carried = F.last(F.when(is_set, F.struct(value.alias("v"))), ignorenulls=True).over(history)
        parsed = parsed.withColumn(f"_c_{field_name}", carried["v"])
        carried_cols.append(field_name)

    types = {f.name: f.dataType for f in to_struct_type(contract).fields}
    image = F.struct(
        *[
            (
                F.col("record_id")
                if spec.name == ID_FIELD
                else F.col(f"_c_{spec.name}").try_cast(types[spec.name])
            ).alias(spec.name)
            for spec in contract.fields
        ]
    )
    return (
        parsed.withColumn("after", F.when(F.col("op") != "d", image))
        .withColumn("before", F.when(F.col("op") == "d", image))
        .drop("_payload", *[f"_c_{name}" for name in carried_cols])
    )


SUPERSEDED_REASON = "superseded_same_commit_ms"


def split_same_millisecond(rebuilt: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Separate events that share a commit millisecond with a later event.

    SCD2 versions are keyed on ``(business_key, valid_from)`` at millisecond
    resolution, so two events for one record in the same millisecond cannot both
    become versions. The highest ``replayId`` wins; its image already includes the
    earlier event's changes (reconstruction is cumulative), so no data is lost,
    only a version boundary. The earlier events are returned separately so lineage
    can account for them with a named reason instead of leaving them "applied"
    with no silver row.
    """
    rank = F.row_number().over(
        Window.partitionBy("record_id", "ts_ms").orderBy(F.col("lsn").desc(), "_lin_event_id")
        if "_lin_event_id" in rebuilt.columns
        else Window.partitionBy("record_id", "ts_ms").orderBy(F.col("lsn").desc())
    )
    # A duplicate *delivery* (same replayId) is one event, not a same-ms rival.
    ranked = rebuilt.dropDuplicates(["record_id", "lsn", "op"]).withColumn("_same_ms_rank", rank)
    kept = ranked.filter("_same_ms_rank = 1").drop("_same_ms_rank")
    dropped = ranked.filter("_same_ms_rank > 1").drop("_same_ms_rank")
    if "_lin_event_id" in rebuilt.columns:
        dropped = dropped.select(
            "_lin_event_id", F.array(F.lit(SUPERSEDED_REASON)).alias("violations")
        )
    return kept, dropped


def _process_entity(
    spark: SparkSession,
    config: LakehouseConfig,
    entity: SalesforceEntityConfig,
    contract: Contract,
    lineage_on: bool,
) -> SilverEntityResult:
    bronze_path = config.storage.lakehouse_root / "bronze" / f"{entity.name}_events"
    if not DeltaTable.isDeltaTable(spark, str(bronze_path)):
        # A table that has received no events yet (CRM objects are independent):
        # nothing to historize, and no silver table is created for it.
        return SilverEntityResult(entity.name, 0, 0, 0)
    events = spark.read.format("delta").load(str(bronze_path))
    rows_read = events.count()

    rebuilt = reconstruct_images(events, entity.name, contract)
    kept, superseded = split_same_millisecond(rebuilt)
    result = enforce_contract(kept, contract)
    quarantined = result.quarantined.count()
    if quarantined:
        record_quarantine(spark, result.quarantined, silver_quarantine_path(config))

    if lineage_on:
        events_path = lineage_events_path(config.storage.lakehouse_root)
        refine_status(spark, applied_statuses(result.valid), events_path)
        refine_status(spark, quarantined_statuses(result.quarantined), events_path)
        if "_lin_event_id" in superseded.columns:
            refine_status(spark, quarantined_statuses(superseded), events_path)

    versions = build_version_rows(result.valid, contract)
    rows_written = merge_scd2(
        spark, versions, silver_table_path(config, entity.name), contract, refresh_content=True
    )
    return SilverEntityResult(entity.name, rows_read, rows_written, quarantined)


def run_salesforce_silver(
    config: LakehouseConfig | None = None, spark: SparkSession | None = None
) -> list[SilverEntityResult]:
    """Historize every configured Salesforce table; returns per-table results."""
    config = config or load_config()
    if config.salesforce is None:
        raise RuntimeError("no `salesforce:` section in the lakehouse config")
    spark = spark or get_spark("silver-salesforce", config)
    run_id = current_run_id()
    contracts = load_contracts()
    lineage = LineageConfig.from_env()
    if lineage is not None:
        check_crypto_marker(config.storage.lakehouse_root, lineage)
    results: list[SilverEntityResult] = []
    for entity in config.salesforce.entities:
        contract = contracts[entity.name]
        with track_step(
            spark,
            config,
            run_id=run_id,
            pipeline="silver",
            step=f"historize[{entity.name}]",
            layer="silver",
        ) as metric:
            result = _process_entity(spark, config, entity, contract, lineage is not None)
            metric.rows_read = result.rows_read
            metric.rows_written = result.rows_written
            metric.rows_quarantined = result.rows_quarantined
            metric.extra = {"scd": entity.scd, "contract_version": str(contract.version)}
        results.append(result)
    return results


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    results = run_salesforce_silver()
    print("salesforce silver: record reconstruction + contract enforcement + SCD2")
    for r in results:
        print(
            f"  {r.entity:18s} read={r.rows_read:5d} versions={r.rows_written:5d} "
            f"quarantined={r.rows_quarantined}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
