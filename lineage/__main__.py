"""``python -m lineage``: build edges (edges, gold) and run the audit reports."""

from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import DataFrame

from lineage.config import LineageConfig, LineageConfigError, check_crypto_marker
from lineage.edges import build_all_edges
from lineage.gold import build_gold_edges
from lineage.reports import LineageReports, purge_key, write_report
from observability.metrics.writer import current_run_id, track_step
from pipelines.common.config import LakehouseConfig, load_config
from pipelines.common.session import get_spark


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m lineage")
    parser.add_argument(
        "command", choices=["edges", "gold", "report", "trace", "history", "proof", "purge"]
    )
    parser.add_argument("--key", help="raw business key (hashed before any query or output)")
    parser.add_argument("--entity", help="entity name, for purge")
    parser.add_argument("--table", help="target table for trace, e.g. silver/customers")
    parser.add_argument("--row", help="target_row_id for trace")
    parser.add_argument("--retention-hours", type=float, help="VACUUM retention override (purge)")
    parser.add_argument("--yes", action="store_true", help="confirm a destructive purge")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

    lineage = LineageConfig.from_env()
    if lineage is None:
        raise LineageConfigError("lineage is off: set LAKEHOUSE_LINEAGE=on and LINEAGE_PEPPER")
    config = load_config()
    check_crypto_marker(config.storage.lakehouse_root, lineage)
    if args.command == "gold":
        return _gold(config, lineage)
    if args.command in {"report", "trace", "history", "proof", "purge"}:
        return _report(args, config, lineage)
    spark = get_spark("lineage-edges", config)
    run_id = current_run_id()
    with track_step(
        spark, config, run_id=run_id, pipeline="lineage", step="edges", layer="silver"
    ) as metric:
        results = build_all_edges(
            spark,
            [e.name for e in config.silver_entities()],
            config.storage.lakehouse_root,
            run_id,
        )
        metric.rows_written = sum(r.edges_added for r in results)
        metric.extra = {
            f"{r.target_table}": f"edges+{r.edges_added} purged+{r.purged_added} "
            f"no_lineage={r.rows_without_lineage} v{r.from_version}->{r.to_version}"
            for r in results
        }
    for r in results:
        print(
            f"lineage edges: {r.target_table:24s} +{r.edges_added} edges, "
            f"+{r.purged_added} purged, {r.rows_without_lineage} rows without lineage"
        )
    return 0


def _gold(config: LakehouseConfig, lineage: LineageConfig) -> int:
    spark = get_spark("lineage-gold", config)
    run_id = current_run_id()
    with track_step(
        spark, config, run_id=run_id, pipeline="lineage", step="gold_edges", layer="gold"
    ) as metric:
        result = build_gold_edges(spark, config.storage.lakehouse_root, lineage, run_id)
        metric.rows_read = result.gold_rows
        metric.rows_written = result.edges_added
        metric.extra = {
            "strategy": lineage.agg_strategy,
            "gold_version": str(result.version),
            "skipped": str(result.skipped),
            "contributors_without_lineage": str(result.contributors_without_lineage),
        }
    print(
        f"lineage gold: strategy={lineage.agg_strategy} gold_rows={result.gold_rows} "
        f"+{result.edges_added} edges (version {result.version}"
        f"{', unchanged' if result.skipped else ''})"
    )
    return 0


def _need(value: str | None, flag: str, command: str) -> str:
    if not value:
        raise SystemExit(f"lineage {command}: {flag} is required")
    return value


def _show(df: DataFrame) -> None:
    df.show(200, truncate=False)


def _report(args: argparse.Namespace, config: LakehouseConfig, lineage: LineageConfig) -> int:
    spark = get_spark("lineage-report", config)
    reports = LineageReports(spark, config, lineage)
    command: str = args.command
    if command == "purge":
        if not args.yes:
            raise SystemExit("lineage purge physically deletes silver rows: pass --yes to confirm")
        result = purge_key(
            spark,
            config,
            lineage,
            _need(args.entity, "--entity", command),
            _need(args.key, "--key", command),
            current_run_id(),
            args.retention_hours,
        )
        print(
            f"lineage purge: {result.entity} key_hash={result.key_hash} "
            f"rows_deleted={result.rows_deleted} purges_recorded={result.purges_recorded} "
            f"vacuumed={result.vacuumed}"
        )
        return 0
    if command == "report":
        run_id = current_run_id()
        with track_step(
            spark, config, run_id=run_id, pipeline="lineage", step="report", layer="gold"
        ) as metric:
            out, errors, export_dir = write_report(reports, args.key)
            metric.extra = {"error_findings": str(errors)}
        print(f"lineage report -> {out} (exports: {export_dir}); {errors} error finding(s)")
        _show(reports.reconciliation())
        if errors:
            raise RuntimeError(f"lineage reconciliation found {errors} error finding(s)")
        return 0
    reports.install()
    if command == "trace":
        _show(
            reports.trace_back(
                _need(args.table, "--table", command), _need(args.row, "--row", command)
            )
        )
    elif command == "history":
        _show(reports.entity_history(_need(args.key, "--key", command)))
    else:
        _show(reports.deletion_proof(_need(args.key, "--key", command)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
