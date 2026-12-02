#!/usr/bin/env bash
# Run the Scala gold job through the pyspark-shipped spark-submit.
#
# Delta is pulled with --packages using the exact Maven coordinate the Python
# side gets from configure_spark_with_delta_pip (delta-spark_<spark>_<scala>),
# so both languages run against one Delta build. The first run resolves it
# from Maven Central; later runs are served from the local Ivy cache.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

DELTA_PACKAGE="io.delta:delta-spark_4.1_2.13:4.3.1"  # lockstep: pyproject.toml + build.sbt

JAR="$(ls pipelines/gold_scala/target/scala-2.13/gold_2.13-*.jar 2>/dev/null | head -1 || true)"
if [ -z "$JAR" ]; then
    echo "gold jar not found - building with sbt (scripts/sbt package)..." >&2
    # No -batch: with explicit commands sbt is non-interactive anyway, and the
    # flag is rejected when `sbt` is a raw sbt-launch shim (official runner only).
    ./scripts/sbt package >&2
    JAR="$(ls pipelines/gold_scala/target/scala-2.13/gold_2.13-*.jar | head -1)"
fi

RUN_ID="${LAKEHOUSE_RUN_ID:-adhoc-gold}"
# Same storage root as every Python step (config/lakehouse.yaml + LAKEHOUSE_ROOT),
# unless explicitly overridden for this job.
LAKEHOUSE_PATH="${LAKEHOUSE_DATA_ROOT:-$(uv run python -c \
    'from pipelines.common.config import load_config; print(load_config().storage.lakehouse_root)')}"

exec uv run spark-submit \
    --master "local[2]" \
    --driver-memory 3g \
    --conf spark.sql.shuffle.partitions=8 \
    --conf spark.ui.enabled=false \
    --packages "$DELTA_PACKAGE" \
    --class com.lakehouse.gold.DailySubscriptionAggregates \
    "$JAR" \
    --lakehouse-root "$LAKEHOUSE_PATH" \
    --run-id "$RUN_ID"
