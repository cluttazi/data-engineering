"""Gold lineage: edges from ``gold/subscription_daily_metrics`` rows to their inputs.

A gold row (grain: subscription x order date) is built from

* **aggregate sources** — silver ``orders`` that are not cancelled, grouped by
  ``(subscription_id, to_date(ordered_at))``. How much of this set is recorded
  is the *aggregation strategy* (``full`` | ``summary`` | ``sampled``);
* **direct sources** — the *current* silver ``subscriptions`` and ``customers``
  rows joined onto it. Always recorded in full, whatever the strategy.

Gold is written by ``pipelines/gold/job.py`` with ``overwrite`` and no row tracking, so a
gold row's identity is ``key_hash(subscription_id|order_date)`` and its
"version" is the gold table's Delta version (one set of edges per gold run).

Before any edge is written, the grouping is recomputed from silver and compared
with gold itself. If they disagree the lineage logic and the gold job
have drifted, and lineage that cannot be trusted is worse than none: the build
raises (rule 5, bad *systems* raise) and writes nothing.

``fx_rates`` also influences gold values but arrives as batch files without
event ids, so it is not part of the edges (documented gap).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lineage.config import LineageConfig
from lineage.delta_util import merge_insert_only
from lineage.edges import get_watermark, row_edges_path, set_watermark
from lineage.events import lineage_events_path
from lineage.ids import key_hash
from lineage.schemas import (
    EDGE_ROLE_CONTRIBUTOR,
    EDGE_ROLE_JOINED_CUSTOMER,
    EDGE_ROLE_JOINED_SUBSCRIPTION,
    EDGE_ROLE_SUMMARY,
    ROW_EDGES_KEY,
    ROW_EDGES_SCHEMA,
)

GOLD_TABLE = "gold/subscription_daily_metrics"
GOLD_PIPELINE = "gold.subscription_daily_metrics"
_GRAIN = ["subscription_id", "order_date"]


class LineageParityError(RuntimeError):
    """Gold and the silver-derived contributor groups disagree."""


@dataclass
class GoldEdgeResult:
    gold_rows: int = 0
    edges_added: int = 0
    contributors_without_lineage: int = 0
    version: int = -1
    skipped: bool = False


def gold_row_id(cfg: LineageConfig, subscription_id: Column, order_date: Column) -> Column:
    """PII-safe identity of a gold row (stable across gold overwrites)."""
    return key_hash(F.concat_ws("|", subscription_id, order_date.cast("string")), cfg)


def _contributors(spark: SparkSession, root: Path) -> DataFrame:
    """Silver orders that gold counts: same filter and date derivation as the gold job."""
    orders = spark.read.format("delta").load(str(root / "silver" / "orders"))
    return orders.filter(F.col("status") != "cancelled").select(
        "subscription_id",
        F.to_date("ordered_at").alias("order_date"),
        F.col("_lin_event_id").alias("event_id"),
        F.col("_metadata.row_id").cast("string").alias("source_row_id"),
    )


def check_gold_parity(
    spark: SparkSession, root: Path, cfg: LineageConfig, gold: DataFrame | None = None
) -> None:
    """Raise ``LineageParityError`` unless contributor groups == gold groups."""
    gold = gold if gold is not None else spark.read.format("delta").load(str(root / GOLD_TABLE))
    groups = _contributors(spark, root).groupBy(*_GRAIN).agg(F.count("*").alias("n_contrib"))
    joined = groups.join(gold.select(*_GRAIN, "order_count"), _GRAIN, "full_outer")
    bad = joined.filter(
        F.col("n_contrib").isNull()
        | F.col("order_count").isNull()
        | (F.col("n_contrib") != F.col("order_count"))
    )
    n_bad = bad.count()
    if n_bad:
        examples = [
            f"{r['rid']}: contributors={r['n_contrib']} gold={r['order_count']}"
            for r in bad.select(
                gold_row_id(cfg, F.col("subscription_id"), F.col("order_date")).alias("rid"),
                "n_contrib",
                "order_count",
            )
            .limit(5)
            .collect()
        ]
        raise LineageParityError(
            f"{n_bad} gold group(s) disagree with silver-derived contributors "
            f"(hashed ids): {examples}"
        )


def _edges(  # noqa: PLR0913 - one place that fixes the edge row layout
    df: DataFrame,
    *,
    role: str,
    edge_type: str,
    source_table: str,
    version: int,
    update_id: str,
    cfg: LineageConfig,
    source_row_id: Column | None = None,
    source_event_id: Column | None = None,
    contrib: bool = False,
) -> DataFrame:
    null = F.lit(None)
    now = F.lit(datetime.now(UTC).replace(tzinfo=None)).cast("timestamp")
    return df.select(
        F.lit(GOLD_TABLE).alias("target_table"),
        gold_row_id(cfg, F.col("subscription_id"), F.col("order_date")).alias("target_row_id"),
        F.lit(version).cast("long").alias("target_row_commit_version"),
        F.lit(source_table).alias("source_table"),
        (source_row_id if source_row_id is not None else null.cast("string")).alias(
            "source_row_id"
        ),
        (source_event_id if source_event_id is not None else null.cast("string")).alias(
            "source_event_id"
        ),
        F.lit(role).alias("edge_role"),
        F.lit(GOLD_PIPELINE).alias("pipeline_id"),
        F.lit(update_id).alias("update_id"),
        F.lit(edge_type).alias("edge_type"),
        now.alias("created_ts"),
        (F.col("contrib_count") if contrib else null.cast("long")).alias("contrib_count"),
        (F.col("contrib_min_event_ts") if contrib else null.cast("timestamp")).alias(
            "contrib_min_event_ts"
        ),
        (F.col("contrib_max_event_ts") if contrib else null.cast("timestamp")).alias(
            "contrib_max_event_ts"
        ),
        (F.col("contrib_ids_hash") if contrib else null.cast("string")).alias("contrib_ids_hash"),
    )


def _aggregate_edges(
    spark: SparkSession, root: Path, cfg: LineageConfig, **common: object
) -> tuple[DataFrame, int]:
    """Edges for the order contributors under ``cfg.agg_strategy``; also the count
    of contributors that carry no lineage (written before lineage was on)."""
    events = spark.read.format("delta").load(lineage_events_path(root))
    contrib = (
        _contributors(spark, root)
        .join(events.select("event_id", "event_ts"), "event_id", "left")
        .persist()
    )
    without = contrib.filter(F.col("event_id").isNull()).count()
    stats = contrib.groupBy(*_GRAIN).agg(
        F.count("*").alias("contrib_count"),
        F.min("event_ts").alias("contrib_min_event_ts"),
        F.max("event_ts").alias("contrib_max_event_ts"),
        # sort first: the hash must not depend on row order
        F.sha2(F.concat_ws(",", F.sort_array(F.collect_list("event_id"))), 256).alias(
            "contrib_ids_hash"
        ),
    )
    strategy = cfg.agg_strategy
    kw = {"source_table": "silver/orders", **common}
    if strategy == "summary":
        return (
            _edges(
                stats,
                role=EDGE_ROLE_SUMMARY,
                edge_type="aggregate",
                contrib=True,
                cfg=cfg,
                **kw,  # type: ignore[arg-type]
            ),
            without,
        )
    with_event = contrib.filter(F.col("event_id").isNotNull())
    if strategy == "sampled":
        rank = Window.partitionBy(*_GRAIN).orderBy(F.xxhash64("event_id"), "event_id")
        with_event = (
            with_event.withColumn("_rank", F.row_number().over(rank))
            .filter(F.col("_rank") <= cfg.sample_n)
            .join(stats, _GRAIN)
        )
        return (
            _edges(
                with_event,
                role=EDGE_ROLE_CONTRIBUTOR,
                edge_type="sampled",
                source_row_id=F.col("source_row_id"),
                source_event_id=F.col("event_id"),
                contrib=True,
                cfg=cfg,
                **kw,  # type: ignore[arg-type]
            ),
            without,
        )
    return (
        _edges(
            with_event,
            role=EDGE_ROLE_CONTRIBUTOR,
            edge_type="aggregate",
            source_row_id=F.col("source_row_id"),
            source_event_id=F.col("event_id"),
            cfg=cfg,
            **kw,  # type: ignore[arg-type]
        ),
        without,
    )


def _current_dimension(spark: SparkSession, root: Path, name: str, key: str) -> DataFrame:
    return (
        spark.read.format("delta")
        .load(str(root / "silver" / name))
        .filter(F.col("is_current"))
        .select(
            F.col(key).alias("_dim_key"),
            F.col("_metadata.row_id").cast("string").alias("_dim_row_id"),
            F.col("_lin_event_id").alias("_dim_event_id"),
        )
    )


def build_gold_edges(
    spark: SparkSession, root: Path, cfg: LineageConfig, update_id: str
) -> GoldEdgeResult:
    """Parity-check gold, then write its edges for the table's current version."""
    result = GoldEdgeResult()
    path = str(root / GOLD_TABLE)
    if not DeltaTable.isDeltaTable(spark, path):
        result.skipped = True
        return result
    latest = int(DeltaTable.forPath(spark, path).history(1).select("version").first()[0])  # type: ignore[index]
    result.version = latest
    if latest <= get_watermark(spark, root, GOLD_TABLE):
        result.skipped = True
        return result

    gold = spark.read.format("delta").option("versionAsOf", latest).load(path)
    check_gold_parity(spark, root, cfg, gold)  # raises before anything is written
    result.gold_rows = gold.count()

    common = {"version": latest, "update_id": update_id}
    frames: list[DataFrame] = []
    agg, result.contributors_without_lineage = _aggregate_edges(spark, root, cfg, **common)
    frames.append(agg)
    for name, key, gold_col, role in (
        ("subscriptions", "subscription_id", "subscription_id", EDGE_ROLE_JOINED_SUBSCRIPTION),
        ("customers", "customer_id", "customer_id", EDGE_ROLE_JOINED_CUSTOMER),
    ):
        dim = _current_dimension(spark, root, name, key)
        joined = gold.join(dim, gold[gold_col] == dim["_dim_key"]).filter(
            F.col("_dim_event_id").isNotNull()
        )
        frames.append(
            _edges(
                joined,
                role=role,
                edge_type="direct",
                source_table=f"silver/{name}",
                source_row_id=F.col("_dim_row_id"),
                source_event_id=F.col("_dim_event_id"),
                cfg=cfg,
                **common,  # type: ignore[arg-type]
            )
        )
    edges = frames[0]
    for more in frames[1:]:
        edges = edges.unionByName(more)
    result.edges_added = merge_insert_only(
        spark, edges, row_edges_path(root), ROW_EDGES_SCHEMA, ROW_EDGES_KEY
    )
    set_watermark(spark, root, GOLD_TABLE, latest)
    return result
