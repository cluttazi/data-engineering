"""CLI: ``python -m ingestion.salesforce_simulator``."""

from __future__ import annotations

import argparse
import sys

from ingestion.salesforce_simulator.simulator import SimulationConfig, run_simulation
from pipelines.common.config import load_config


def main(argv: list[str] | None = None) -> int:
    config = load_config()
    if config.salesforce is None:
        print("salesforce_simulator: no `salesforce:` section in config/lakehouse.yaml")
        return 2
    parser = argparse.ArgumentParser(
        prog="salesforce_simulator",
        description="Emit Salesforce Change Data Capture events for a synthetic CRM.",
    )
    parser.add_argument("--events", type=int, default=600)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--corrupt-pct", type=float, default=0.0)
    parser.add_argument("--duplicate-pct", type=float, default=2.0)
    parser.add_argument("--late-pct", type=float, default=3.0)
    args = parser.parse_args(argv)

    summary = run_simulation(
        SimulationConfig(
            events=args.events,
            seed=args.seed,
            corrupt_pct=args.corrupt_pct,
            duplicate_pct=args.duplicate_pct,
            late_pct=args.late_pct,
            landing_dir=config.salesforce.landing_dir,
        )
    )
    print(
        f"salesforce_simulator: committed {summary.events_committed}, "
        f"delivered {summary.events_delivered} "
        f"(duplicates={summary.duplicates}, late={summary.late}, "
        f"corrupt={summary.corrupt_events})"
    )
    for (table, change_type), count in sorted(summary.by_table_type.items()):
        print(f"  {table:18s} {change_type:10s} {count}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
