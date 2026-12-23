"""Bronze ingestion of Salesforce Change Data Capture events.

Same shape as the commerce CDC job (``pipelines/bronze/job.py``): a real
Structured Streaming query drained with ``trigger(availableNow=True)``, a
permissive parse, a quarantine split with a named reason per rejected line, and
per-table append-only Delta writes of the *raw* payload. Business typing stays
silver's job.

It is a separate module rather than a flag on the Debezium job because the
classification differs: the envelope is ``{replayId, payload:{ChangeEventHeader,
...fields}}``, one event can name several records (it is exploded to one bronze
row per record so every record change has its own lineage event id), and
``GAP_UPDATE`` events carry no diff and are quarantined as ``gap_event``.

Transport is the NDJSON landing zone only. A live Pub/Sub API (gRPC)
subscriber would write the same lines; none exists in this repo (UNVERIFIED
against a real org, see ``ingestion/salesforce_simulator/README.md``).
"""

from __future__ import annotations

import logging
import sys
from dataclasses import replace
from datetime import UTC, datetime

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, LongType, StringType, StructField, StructType

from lineage import (
    LineageConfig,
    SourceColumns,
    check_crypto_marker,
    events_from_quarantine,
    events_from_stamped,
    lineage_events_path,
    quarantine_event_id,
    record_events,
    stamp_lineage,
)
from observability.metrics.writer import current_run_id, track_step
from pipelines.bronze.job import (
    BatchContext,
    BronzeCounts,
    events_table_path,
    quarantine_table_path,
)
from pipelines.common.config import LakehouseConfig, SalesforceConfig, load_config
from pipelines.common.session import get_spark

logger = logging.getLogger(__name__)

SOURCE_SYSTEM = "salesforce"

# changeType -> Debezium-style op, so silver's SCD2 machinery is reused as is.
# UNDELETE restores a record from the recycle bin: a fresh full image, i.e. "c".
CHANGE_TO_OP = {"CREATE": "c", "UPDATE": "u", "DELETE": "d", "UNDELETE": "c"}

HEADER_SCHEMA = StructType(
    [
        StructField("entityName", StringType()),
        StructField("recordIds", ArrayType(StringType())),
        StructField("changeType", StringType()),
        StructField("nulledFields", ArrayType(StringType())),
        StructField("commitTimestamp", LongType()),
    ]
)

# Envelope metadata only; field values stay in the raw line for silver.
ENVELOPE_SCHEMA = StructType(
    [
        StructField("replayId", LongType()),
        StructField("payload", StructType([StructField("ChangeEventHeader", HEADER_SCHEMA)])),
        StructField("_corrupt_record", StringType()),
    ]
)


def build_salesforce_stream(spark: SparkSession, sf: SalesforceConfig) -> DataFrame:
    """Streaming DataFrame of raw lines: entity (table dir), raw_value, source_ref."""
    return (
        spark.readStream.format("text")
        .option("pathGlobFilter", "*.ndjson")
        .load(f"{sf.landing_dir}/*")
        .select(
            F.regexp_extract(F.col("_metadata.file_path"), r"/([^/]+)/[^/]+$", 1).alias("entity"),
            F.lit(None).cast("string").alias("event_key"),
            F.col("value").alias("raw_value"),
            F.col("_metadata.file_path").alias("source_ref"),
        )
    )


def classify(raw: DataFrame, sf: SalesforceConfig) -> DataFrame:
    """Parse the envelope permissively and attach ``envelope`` + ``error_reason``.

    First matching reason wins, so a line is quarantined for exactly one named
    cause. ``gap_event`` is deliberate: the diff was lost upstream, so the record
    must be re-fetched from Salesforce, which this pipeline cannot do.
    """
    sobject_of = F.create_map(*[x for e in sf.entities for x in (F.lit(e.name), F.lit(e.sobject))])
    parsed = raw.withColumn(
        "envelope",
        F.from_json(
            "raw_value",
            ENVELOPE_SCHEMA,
            {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"},
        ),
    )
    header = F.col("envelope.payload.ChangeEventHeader")
    change_type = header["changeType"]
    reason: Column = (
        F.when(F.col("envelope").isNull(), F.lit("unparseable_json"))
        .when(F.col("envelope._corrupt_record").isNotNull(), F.lit("corrupt_envelope"))
        .when(F.col("envelope.replayId").isNull(), F.lit("missing_replay_id"))
        .when(header.isNull(), F.lit("missing_header"))
        .when(change_type.isNull(), F.lit("missing_change_type"))
        .when(change_type == "GAP_UPDATE", F.lit("gap_event"))
        .when(~change_type.isin(*CHANGE_TO_OP), F.lit("unknown_change_type"))
        .when(header["commitTimestamp"].isNull(), F.lit("missing_or_invalid_commit_timestamp"))
        .when(F.coalesce(F.size(header["recordIds"]), F.lit(0)) <= 0, F.lit("missing_record_id"))
        .when(sobject_of[F.col("entity")].isNull(), F.lit("unknown_entity"))
        .when(header["entityName"] != sobject_of[F.col("entity")], F.lit("entity_mismatch"))
        .otherwise(F.lit(None).cast("string"))
    )
    return parsed.withColumn("error_reason", reason)


def _valid_rows(valid: DataFrame, entity: str, run_id: str) -> DataFrame:
    """One bronze row per (event, record): the record id is the business key."""
    header = F.col("envelope.payload.ChangeEventHeader")
    change_map = F.create_map(*[x for k, v in CHANGE_TO_OP.items() for x in (F.lit(k), F.lit(v))])
    return valid.filter(F.col("entity") == entity).select(
        F.col("event_key"),
        F.col("raw_value"),
        change_map[header["changeType"]].alias("op"),
        header["changeType"].alias("change_type"),
        header["commitTimestamp"].alias("ts_ms"),
        F.col("envelope.replayId").alias("lsn"),
        F.explode(header["recordIds"]).alias("record_id"),
        header["nulledFields"].alias("nulled_fields"),
        F.col("source_ref"),
        F.lit(run_id).alias("run_id"),
        F.current_timestamp().alias("ingest_ts"),
        F.current_date().alias("ingest_date"),
    )


def _write_batch(
    raw_batch: DataFrame,
    config: LakehouseConfig,
    run_id: str,
    counts: BronzeCounts,
    batch: BatchContext,
) -> None:
    """foreachBatch body: quarantine split, then per-table append (+ lineage events)."""
    sf = config.salesforce
    assert sf is not None
    lineage = replace(batch.lineage, source_system=SOURCE_SYSTEM) if batch.lineage else None
    batch_ts = F.lit(datetime.now(UTC).replace(tzinfo=None)).cast("timestamp")
    lineage_events: list[DataFrame] = []
    classified = classify(raw_batch, sf).persist()
    try:
        counts.rows_read += classified.count()
        quarantined = classified.filter(F.col("error_reason").isNotNull()).select(
            F.col("entity"),
            F.col("raw_value").alias("raw_line"),
            F.col("error_reason"),
            F.col("source_ref"),
            F.lit(run_id).alias("run_id"),
            F.current_timestamp().alias("ingest_ts"),
            F.current_date().alias("ingest_date"),
        )
        if lineage is not None:
            quarantined = quarantined.withColumn(
                "_lin_event_id", quarantine_event_id(F.col("source_ref"), F.col("raw_line"))
            )
        n_quarantined = quarantined.count()
        if n_quarantined:
            (
                quarantined.write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .partitionBy("ingest_date")
                .save(quarantine_table_path(config))
            )
            counts.rows_quarantined += n_quarantined
            if lineage is not None:
                lineage_events.append(
                    events_from_quarantine(
                        quarantined.withColumn("ingest_ts", batch_ts),
                        source_system=SOURCE_SYSTEM,
                        batch_id=batch.batch_id,
                        transport="file",
                    )
                )

        valid = classified.filter(F.col("error_reason").isNull())
        for entity in (e.name for e in sf.entities):
            rows = _valid_rows(valid, entity, run_id)
            if lineage is not None:
                rows = stamp_lineage(
                    rows,
                    lineage,
                    transport="file",
                    batch_id=batch.batch_id,
                    src=SourceColumns(
                        source_object=F.lit(entity),
                        key=F.col("record_id"),
                        position=F.col("lsn"),
                        op=F.col("op"),
                        source_ref=F.col("source_ref"),
                    ),
                    ingest_ts=batch_ts,
                )
            n_rows = rows.count()
            if not n_rows:
                continue
            (
                rows.write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .partitionBy("ingest_date")
                .save(events_table_path(config, entity))
            )
            counts.rows_by_entity[entity] = counts.rows_by_entity.get(entity, 0) + n_rows
            if lineage is not None:
                lineage_events.append(
                    events_from_stamped(rows, bronze_table=f"bronze/{entity}_events")
                )
        if lineage_events:
            all_events = lineage_events[0]
            for more in lineage_events[1:]:
                all_events = all_events.unionByName(more)
            record_events(
                classified.sparkSession,
                all_events,
                lineage_events_path(config.storage.lakehouse_root),
            )
    finally:
        classified.unpersist()


def run_salesforce_bronze(
    config: LakehouseConfig | None = None, spark: SparkSession | None = None
) -> BronzeCounts:
    """Drain all available Salesforce change events into bronze; returns write counts."""
    config = config or load_config()
    if config.salesforce is None:
        raise RuntimeError("no `salesforce:` section in the lakehouse config")
    spark = spark or get_spark("bronze-salesforce", config)
    run_id = current_run_id()
    counts = BronzeCounts()
    lineage = LineageConfig.from_env()
    if lineage is not None:
        check_crypto_marker(config.storage.lakehouse_root, lineage)

    with track_step(
        spark, config, run_id=run_id, pipeline="bronze", step="salesforce_stream", layer="bronze"
    ) as metric:
        query = (
            build_salesforce_stream(spark, config.salesforce)
            .writeStream.foreachBatch(
                lambda batch, epoch: _write_batch(
                    batch,
                    config,
                    run_id,
                    counts,
                    BatchContext(batch_id=epoch, transport="file", lineage=lineage),
                )
            )
            .option("checkpointLocation", str(config.storage.checkpoints_dir / "bronze_salesforce"))
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        metric.rows_read = counts.rows_read
        metric.rows_written = counts.rows_written
        metric.rows_quarantined = counts.rows_quarantined
        metric.extra = {f"rows[{k}]": str(v) for k, v in sorted(counts.rows_by_entity.items())}
    return counts


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    counts = run_salesforce_bronze()
    print(
        f"salesforce bronze: read={counts.rows_read} written={counts.rows_written} "
        f"quarantined={counts.rows_quarantined}"
    )
    for entity, n_rows in sorted(counts.rows_by_entity.items()):
        print(f"  {entity:18s} +{n_rows}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
