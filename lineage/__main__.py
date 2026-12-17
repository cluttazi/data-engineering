"""``python -m lineage edges|gold``: build row edges for silver / gold tables."""

from __future__ import annotations

import argparse
import logging
import sys

from lineage.config import LineageConfig, LineageConfigError
from lineage.edges import build_all_edges
from lineage.gold import build_gold_edges
from observability.metrics.writer import current_run_id, track_step
from pipelines.common.config import LakehouseConfig, load_config
from pipelines.common.session import get_spark


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m lineage")
    parser.add_argument("command", choices=["edges", "gold"])
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

    lineage = LineageConfig.from_env()
    if lineage is None:
        raise LineageConfigError("lineage is off: set LAKEHOUSE_LINEAGE=on and LINEAGE_PEPPER")
    config = load_config()
    if args.command == "gold":
        return _gold(config, lineage)
    spark = get_spark("lineage-edges", config)
    run_id = current_run_id()
    with track_step(
        spark, config, run_id=run_id, pipeline="lineage", step="edges", layer="silver"
    ) as metric:
        results = build_all_edges(
            spark,
            [e.name for e in config.entities],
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


if __name__ == "__main__":
    sys.exit(main())
