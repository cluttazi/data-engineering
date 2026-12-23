"""Audit reports over the lineage tables: trace back, entity history,
reconciliation and deletion proof.

The report logic is plain ANSI SQL kept in ``lineage/sql/*.sql`` and runs on two
engines from one source: Spark (temp views over the Delta tables) and DuckDB
(views over the Parquet files ``export`` writes). Every view is keyed by the
*hashed* business key; the raw key is hashed with the pepper in Python and only
the hash is ever queried, exported or rendered, so the pepper never enters SQL
and no raw key reaches a lineage artifact.
"""

from __future__ import annotations

import html
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from lineage.config import LineageConfig
from lineage.edges import build_edges, purged_rows_path, row_edges_path
from lineage.events import lineage_events_path
from lineage.gold import GOLD_TABLE, _contributors, gold_row_id
from lineage.ids import key_hash
from lineage.schemas import (
    EVENTS_SCHEMA,
    PURGED_SCHEMA,
    ROW_EDGES_SCHEMA,
    SILVER_VERSIONS_SCHEMA,
)
from pipelines.common.config import EntityConfig, LakehouseConfig

RELATIONS = ("events", "row_edges", "purged_rows", "silver_versions")
VIEWS = ("trace_back", "entity_history", "reconciliation", "deletion_proof")
SQL_DIR = Path(__file__).parent / "sql"
REPORT_ROW_CAP = 200


def relation_name(name: str) -> str:
    """Name of a lineage relation as the report SQL sees it (``lineage_<name>``)."""
    return f"lineage_{name}"


def view_name(name: str) -> str:
    """Name of a report view (``lineage_<name>``)."""
    return f"lineage_{name}"


def view_sql(name: str) -> str:
    """The SELECT behind a report view (engine-neutral SQL)."""
    if name not in VIEWS:
        raise KeyError(f"unknown lineage view {name!r}; expected one of {VIEWS}")
    return (SQL_DIR / f"{name}.sql").read_text(encoding="utf-8")


def create_view_statement(name: str) -> str:
    """``CREATE OR REPLACE TEMP VIEW`` text valid on both Spark and DuckDB."""
    return f"CREATE OR REPLACE TEMP VIEW {view_name(name)} AS\n{view_sql(name)}"


def _load(spark: SparkSession, path: str, schema: StructType) -> DataFrame:
    if DeltaTable.isDeltaTable(spark, path):
        return spark.read.format("delta").load(path)
    return spark.createDataFrame([], schema)


def _row_tracking_on(spark: SparkSession, path: str) -> bool:
    props = DeltaTable.forPath(spark, path).detail().select("properties").first()
    return bool(props and (props[0] or {}).get("delta.enableRowTracking") == "true")


def silver_versions(spark: SparkSession, root: Path, entities: list[str]) -> DataFrame:
    """One row per silver row with ids, event ids and validity, hashed keys only."""
    frames: list[DataFrame] = []
    for name in entities:
        path = str(root / "silver" / name)
        if not DeltaTable.isDeltaTable(spark, path):
            continue
        df = spark.read.format("delta").load(path)
        cols = set(df.columns)

        def col(c: str, cast: str, cols: set[str] = cols) -> Column:
            return F.col(c).cast(cast) if c in cols else F.lit(None).cast(cast)

        tracked = _row_tracking_on(spark, path)
        frames.append(
            df.select(
                F.lit(f"silver/{name}").alias("target_table"),
                (
                    F.col("_metadata.row_id").cast("string")
                    if tracked
                    else F.lit(None).cast("string")
                ).alias("target_row_id"),
                (
                    F.col("_metadata.row_commit_version").cast("long")
                    if tracked
                    else F.lit(None).cast("long")
                ).alias("commit_version"),
                col("_lin_key_hash", "string").alias("key_hash"),
                col("_lin_event_id", "string").alias("event_id"),
                col("_lin_closed_by_event_id", "string").alias("closed_by_event_id"),
                col("valid_from", "timestamp").alias("valid_from"),
                col("valid_to", "timestamp").alias("valid_to"),
                col("is_current", "boolean").alias("is_current"),
                col("is_deleted", "boolean").alias("is_deleted"),
            )
        )
    if not frames:
        return spark.createDataFrame([], SILVER_VERSIONS_SCHEMA)
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)
    return out


def hash_key(spark: SparkSession, cfg: LineageConfig, key: str) -> str:
    """Hash a raw business key exactly as capture does (pepper stays in Python)."""
    row = spark.range(1).select(key_hash(F.lit(key), cfg).alias("h")).first()
    return str(row[0]) if row and row[0] is not None else ""


@dataclass(frozen=True)
class MembersCheck:
    """Recomputed members of a gold row against what its summary edge recorded."""

    target_row_id: str
    members: list[str]
    recorded_count: int | None
    recorded_hash: str | None
    ids_hash: str

    @property
    def matches(self) -> bool | None:
        """None when no summary edge exists (``full``/``sampled`` strategies)."""
        if self.recorded_hash is None:
            return None
        return self.recorded_hash == self.ids_hash and self.recorded_count == len(self.members)


class LineageReports:
    """Spark-side access to the four reports for one lakehouse."""

    def __init__(self, spark: SparkSession, config: LakehouseConfig, lineage: LineageConfig):
        self.spark = spark
        self.config = config
        self.lineage = lineage
        self.root = config.storage.lakehouse_root
        self.entities = [e.name for e in config.silver_entities()]

    # -- relations and views ------------------------------------------------
    def relations(self) -> dict[str, DataFrame]:
        return {
            "events": _load(self.spark, lineage_events_path(self.root), EVENTS_SCHEMA),
            "row_edges": _load(self.spark, row_edges_path(self.root), ROW_EDGES_SCHEMA),
            "purged_rows": _load(self.spark, purged_rows_path(self.root), PURGED_SCHEMA),
            "silver_versions": silver_versions(self.spark, self.root, self.entities),
        }

    def install(self) -> None:
        """Register the relations and the four views as session temp views."""
        for name, df in self.relations().items():
            df.createOrReplaceTempView(relation_name(name))
        for name in VIEWS:
            self.spark.sql(create_view_statement(name))

    def export(self, out_dir: Path) -> dict[str, Path]:
        """Write the relations as Parquet so DuckDB can run the same views."""
        written: dict[str, Path] = {}
        for name, df in self.relations().items():
            target = out_dir / name
            df.coalesce(1).write.mode("overwrite").parquet(str(target))
            written[name] = target
        return written

    # -- the reports --------------------------------------------------------
    def _query(self, view: str, **equals: str) -> DataFrame:
        """A report view filtered on column == value (DataFrame API: no SQL splicing)."""
        df = self.spark.table(view_name(view))
        for column, value in equals.items():
            df = df.filter(F.col(column) == value)
        return df

    def trace_back(self, target_table: str, target_row_id: str) -> DataFrame:
        return self._query(
            "trace_back", target_table=target_table, target_row_id=target_row_id
        ).orderBy("target_row_commit_version", "edge_role", "event_ts")

    def entity_history(self, key: str) -> DataFrame:
        return self.history_for_hash(hash_key(self.spark, self.lineage, key))

    def history_for_hash(self, key_hash_value: str) -> DataFrame:
        return self._query("entity_history", key_hash=key_hash_value).orderBy(
            F.col("ts").asc_nulls_last(), "kind", "target_table", "commit_version"
        )

    def reconciliation(self) -> DataFrame:
        return self.spark.sql(f"SELECT * FROM {view_name('reconciliation')}").orderBy(
            "severity", "check_name", "target_table", "event_id"
        )

    def deletion_proof(self, key: str) -> DataFrame:
        return self.proof_for_hash(hash_key(self.spark, self.lineage, key))

    def proof_for_hash(self, key_hash_value: str) -> DataFrame:
        return self._query("deletion_proof", key_hash=key_hash_value)

    def verify_gold_members(self, target_row_id: str) -> MembersCheck:
        """Recompute a gold row's contributors from silver and check the summary edge.

        A ``summary`` edge stores only count + an order-independent hash of the
        contributing event ids; this lists the members it cannot, and proves
        the recorded hash still describes them (it changes if one is added).
        """
        cfg = self.lineage
        members_df = (
            _contributors(self.spark, self.root)
            .filter(F.col("event_id").isNotNull())
            .withColumn("rid", gold_row_id(cfg, F.col("subscription_id"), F.col("order_date")))
            .filter(F.col("rid") == target_row_id)
        )
        members = sorted(r[0] for r in members_df.select("event_id").collect())
        ids_hash = self.spark.range(1).select(
            F.sha2(F.concat_ws(",", F.array(*[F.lit(m) for m in members])), 256)
        )
        recorded = (
            self.spark.table(relation_name("row_edges"))
            .filter(
                (F.col("target_table") == GOLD_TABLE)
                & (F.col("target_row_id") == target_row_id)
                & F.col("contrib_ids_hash").isNotNull()
            )
            .orderBy(F.col("target_row_commit_version").desc())
            .select("contrib_count", "contrib_ids_hash")
            .first()
        )
        return MembersCheck(
            target_row_id=target_row_id,
            members=members,
            recorded_count=int(recorded[0]) if recorded and recorded[0] is not None else None,
            recorded_hash=str(recorded[1]) if recorded else None,
            ids_hash=str(ids_hash.first()[0]),  # type: ignore[index]
        )


# -- DuckDB side ------------------------------------------------------------
def duckdb_connection(export_dir: Path) -> Any:
    """In-memory DuckDB with the exported relations and the same four views."""
    con = duckdb.connect()
    for name in RELATIONS:
        pattern = (export_dir / name / "*.parquet").as_posix()
        con.execute(
            f"CREATE OR REPLACE TEMP VIEW {relation_name(name)} AS "
            f"SELECT * FROM read_parquet('{pattern}')"
        )
    for name in VIEWS:
        con.execute(create_view_statement(name))
    return con


# -- purge ------------------------------------------------------------------
RETENTION_CHECK = "spark.databricks.delta.retentionDurationCheck.enabled"


@dataclass(frozen=True)
class PurgeResult:
    entity: str
    key_hash: str
    rows_deleted: int
    purges_recorded: int
    vacuumed: bool


def _entity(config: LakehouseConfig, name: str) -> EntityConfig:
    for e in config.silver_entities():
        if e.name == name:
            return e
    raise KeyError(f"unknown entity {name!r}")


def purge_key(
    spark: SparkSession,
    config: LakehouseConfig,
    lineage: LineageConfig,
    entity: str,
    key: str,
    update_id: str,
    retention_hours: float | None = None,
) -> PurgeResult:
    """Physically remove one business key from a silver table, with a record.

    Order matters: edges are built *before* the delete (so audit edges for the
    doomed rows exist) and *after* it but *before* VACUUM, because the purge is
    recorded from the change feed and VACUUM deletes change-data files. With
    ``retention_hours=None`` Delta's default retention applies, so superseded
    files remain on disk until it elapses; the table-level state (no rows, a
    ``purged_rows`` entry) is what the deletion proof reads. Silver only: bronze
    keeps the raw event, and gold is rebuilt by its own job.
    """
    ent = _entity(config, entity)
    root = config.storage.lakehouse_root
    target = f"silver/{entity}"
    path = str(root / target)
    key_col = "business_key" if ent.scd == "type2" else ent.primary_key
    if not DeltaTable.isDeltaTable(spark, path):
        raise FileNotFoundError(f"no silver table for {entity} at {path}")

    def edges() -> int:
        return build_edges(
            spark,
            root,
            target_table=target,
            source_table=f"bronze/{entity}_events",
            pipeline_id=f"silver.{entity}",
            update_id=update_id,
        ).purged_added

    edges()
    table = DeltaTable.forPath(spark, path)
    matching = F.col(key_col) == key
    n_rows = table.toDF().filter(matching).count()
    table.delete(matching)
    recorded = edges()

    vacuumed = False
    previous = spark.conf.get(RETENTION_CHECK, "true") or "true"
    try:
        if retention_hours is not None:
            spark.conf.set(RETENTION_CHECK, "false")
            table.vacuum(retention_hours)
            vacuumed = True
        else:
            table.vacuum()
    finally:
        spark.conf.set(RETENTION_CHECK, previous)
    return PurgeResult(entity, hash_key(spark, lineage, key), n_rows, recorded, vacuumed)


# -- HTML -------------------------------------------------------------------
_STYLE = (
    "body{font-family:system-ui,sans-serif;margin:2rem;color:#222}"
    "table{border-collapse:collapse;margin:1rem 0}"
    "td,th{border:1px solid #ccc;padding:4px 10px;font-size:13px;text-align:left}"
    "th{background:#f3f3f3}tr.error td{background:#fde8e8}tr.warn td{background:#fff6dd}"
    "code{background:#f3f3f3;padding:0 4px}"
)


def _table(rows: list[dict[str, Any]], row_class: str | None = None) -> str:
    if not rows:
        return "<p><em>none</em></p>"
    cols = list(rows[0])
    head = "".join(f"<th>{html.escape(c)}</th>" for c in cols)
    body = "\n".join(
        "<tr{cls}>{cells}</tr>".format(
            cls=f" class='{html.escape(str(r[row_class]))}'" if row_class else "",
            cells="".join(
                f"<td>{html.escape(str(r[c])) if r[c] is not None else '—'}</td>" for c in cols
            ),
        )
        for r in rows[:REPORT_ROW_CAP]
    )
    more = f"<p>… {len(rows) - REPORT_ROW_CAP} more</p>" if len(rows) > REPORT_ROW_CAP else ""
    return f"<table><tr>{head}</tr>\n{body}</table>{more}"


def render_html(reports: LineageReports, key_hash_value: str | None = None) -> tuple[str, int]:
    """Static lineage report; returns ``(html, error_findings)``. Hashes only."""
    spark = reports.spark
    rel = {name: spark.table(relation_name(name)) for name in RELATIONS}
    status = [
        r.asDict() for r in rel["events"].groupBy("status").count().orderBy("status").collect()
    ]
    edges = [
        r.asDict()
        for r in rel["row_edges"]
        .groupBy("target_table", "edge_role")
        .count()
        .orderBy("target_table", "edge_role")
        .collect()
    ]
    findings = [r.asDict() for r in reports.reconciliation().collect()]
    errors = sum(1 for f in findings if f["severity"] == "error")
    sections = [
        "<h1>Row-level lineage report</h1>",
        "<h2>Events by status</h2>",
        _table(status),
        "<h2>Edges by target and role</h2>",
        _table(edges),
        f"<h2>Reconciliation ({errors} error finding(s), {len(findings)} total)</h2>",
        _table(findings, "severity"),
    ]
    if key_hash_value:
        sections += [
            f"<h2>Deletion proof for key hash <code>{html.escape(key_hash_value)}</code></h2>",
            _table([r.asDict() for r in reports.proof_for_hash(key_hash_value).collect()]),
            "<h2>Entity history</h2>",
            _table([r.asDict() for r in reports.history_for_hash(key_hash_value).collect()]),
        ]
    page = (
        f"<!doctype html><html><head><meta charset='utf-8'><title>Lineage report</title>"
        f"<style>{_STYLE}</style></head><body>\n" + "\n".join(sections) + "\n</body></html>\n"
    )
    return page, errors


def write_report(reports: LineageReports, key: str | None = None) -> tuple[Path, int, Path]:
    """Export the relations and write ``lineage.html``; returns (html, errors, export_dir)."""
    reports.install()
    export_dir = reports.config.storage.exports_dir / "lineage"
    reports.export(export_dir)
    key_hash_value = hash_key(reports.spark, reports.lineage, key) if key else None
    page, errors = render_html(reports, key_hash_value)
    out = reports.config.storage.reports_dir / "lineage.html"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(page, encoding="utf-8")
    return out, errors, export_dir
