"""Bronze must account for every event it reads (ADR 004).

An event can carry a perfectly valid envelope yet belong to a table that is
not declared in ``config/lakehouse.yaml`` (a new upstream table, a typo in a
landing folder). Such events must land in quarantine with a named reason,
never vanish between ``rows_read`` and the per-entity writes.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pipelines.bronze.job import quarantine_table_path, run_bronze_stream
from tests.conftest import make_config

pytestmark = [pytest.mark.spark, pytest.mark.integration]


def _envelope(table: str, key_field: str, key: str, lsn: int) -> str:
    return json.dumps(
        {
            "before": None,
            "after": {key_field: key},
            "op": "c",
            "ts_ms": 1_767_225_600_000 + lsn,
            "source": {"table": table, "lsn": lsn, "connector": "commerce", "db": "commerce"},
        }
    )


def _drop(landing: Path, entity: str, lines: list[str]) -> None:
    out_dir = landing / entity
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "part-00000.ndjson").write_text("\n".join(lines) + "\n", encoding="utf-8")


def test_events_for_unconfigured_entities_are_quarantined(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory
) -> None:
    config = make_config(tmp_path_factory.mktemp("bronze-unknown-entity"))
    landing = config.source.cdc_landing_dir
    _drop(landing, "customers", [_envelope("customers", "customer_id", "CUST-1", 1)])
    _drop(
        landing,
        "refunds",  # valid envelopes, but not a configured entity
        [_envelope("refunds", "refund_id", f"RF-{i}", 10 + i) for i in range(3)],
    )

    counts = run_bronze_stream(config, spark)

    assert counts.rows_read == 4
    assert counts.rows_by_entity == {"customers": 1}
    assert counts.rows_quarantined == 3
    assert counts.rows_written + counts.rows_quarantined == counts.rows_read

    quarantine = spark.read.format("delta").load(quarantine_table_path(config))
    reasons = {(r["entity"], r["error_reason"]) for r in quarantine.collect()}
    assert reasons == {("refunds", "unknown_entity")}
