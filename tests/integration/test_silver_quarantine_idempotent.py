"""Silver quarantine must be re-run safe (AGENTS.md rule 7).

Silver recomputes from the full bronze history on every run, so contract
violations are re-detected each time. Re-detecting must not re-append: the
quarantine table should hold each violating event exactly once no matter
how many times silver runs.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pipelines.bronze.job import run_bronze_stream
from pipelines.silver.job import run_silver, silver_quarantine_path
from tests.conftest import DEFAULT_ENTITIES, make_config

pytestmark = [pytest.mark.spark, pytest.mark.integration]


def _customer(customer_id: str, segment: str, lsn: int) -> str:
    ts = "2026-01-01T00:00:00.000+00:00"
    return json.dumps(
        {
            "before": None,
            "after": {
                "customer_id": customer_id,
                "full_name": "Test Person",
                "email": f"{customer_id.lower()}@example.com",
                "phone": None,
                "address": None,
                "segment": segment,
                "loyalty_tier": "standard",
                "created_at": ts,
                "updated_at": ts,
            },
            "op": "c",
            "ts_ms": 1_767_225_600_000 + lsn,
            "source": {"table": "customers", "lsn": lsn, "connector": "commerce", "db": "commerce"},
        }
    )


def test_rerunning_silver_does_not_duplicate_quarantine(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory
) -> None:
    base = make_config(tmp_path_factory.mktemp("silver-quarantine"))
    # Only customers receive events here; scope the run to that entity.
    config = base.model_copy(
        update={"entities": [e for e in DEFAULT_ENTITIES if e.name == "customers"]}
    )
    out_dir: Path = config.source.cdc_landing_dir / "customers"
    out_dir.mkdir(parents=True)
    (out_dir / "part-00000.ndjson").write_text(
        _customer("CUST-1", "consumer", 1) + "\n" + _customer("CUST-2", "not-a-segment", 2) + "\n",
        encoding="utf-8",
    )
    run_bronze_stream(config, spark)

    first = {r.entity: r for r in run_silver(config, spark)}
    run_silver(config, spark)  # identical bronze input: must be a no-op

    assert first["customers"].rows_quarantined == 1
    quarantine = spark.read.format("delta").load(silver_quarantine_path(config))
    assert quarantine.count() == 1
    row = quarantine.first()
    assert row is not None
    assert list(row["violations"]) == ["enum_violation:segment"]
