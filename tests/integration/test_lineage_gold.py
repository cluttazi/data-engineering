"""Phase 5: gold lineage (full | summary | sampled), parity guard, replay.

Gold is produced by ``tests.gold_reference.aggregate_py``, a tested port of the
Scala job (sbt cannot run in every environment); the same parity guard runs
against the real Scala output in a real demo.
"""

from __future__ import annotations

import hashlib
import shutil
from pathlib import Path

import pytest
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lineage import LineageConfig, LineageParityError, build_gold_edges, gold_row_id
from lineage.config import ENV_PEPPER, ENV_SWITCH
from lineage.edges import row_edges_path, state_path
from lineage.gold import GOLD_TABLE
from pipelines.bronze.job import run_bronze_stream
from pipelines.common.config import LakehouseConfig
from pipelines.silver.job import run_silver
from tests.conftest import DEFAULT_ENTITIES, make_config
from tests.gold_reference import aggregate_py
from tests.lineage_helpers import drop, event, event_id, order_event, subscription_event

pytestmark = [pytest.mark.spark, pytest.mark.integration]

PEPPER = "integration-pepper-0123456789-abcdefghijk"
DAY1, DAY2 = "2026-01-05", "2026-01-06"


def _build_world(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory, name: str
) -> LakehouseConfig:
    """Bronze + silver + fx over a small hand-built world, lineage on."""
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv(ENV_SWITCH, "on")
        mp.setenv(ENV_PEPPER, PEPPER)
        base = make_config(tmp_path_factory.mktemp(name))
        names = {"customers", "subscriptions", "orders"}
        config = base.model_copy(
            update={"entities": [e for e in DEFAULT_ENTITIES if e.name in names]}
        )
        landing = config.source.cdc_landing_dir
        drop(landing, "p0.ndjson", [event("CUST-1", 1)])
        drop(
            landing,
            "p0.ndjson",
            [
                subscription_event("SUB-1", "CUST-1", "basic", 2),
                subscription_event("SUB-1", "CUST-1", "premium", 3, "u"),  # makes v1 stale
            ],
            "subscriptions",
        )
        drop(
            landing,
            "p0.ndjson",
            [
                order_event("ORD-1", "SUB-1", 1000.0, 10),
                order_event("ORD-2", "SUB-1", 400.0, 11, order_type="refund"),
                order_event("ORD-3", "SUB-1", 999999.0, 12, status="cancelled"),
                order_event("ORD-4", "SUB-1", 10.0, 13, currency="USD"),
                order_event(
                    "ORD-5", "SUB-1", 100.0, 14, ordered_at="2026-01-06T09:00:00.000+00:00"
                ),
            ],
            "orders",
        )
        run_bronze_stream(config, spark)
        run_silver(config, spark)
        _write_fx(spark, config)
        return config


@pytest.fixture(scope="module")
def scenario(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> LakehouseConfig:
    """Shared read-mostly world; tests that change silver build their own."""
    return _build_world(spark, tmp_path_factory, "lineage-gold")


def _root(config: LakehouseConfig) -> Path:
    return config.storage.lakehouse_root


def _write_fx(spark: SparkSession, config: LakehouseConfig) -> None:
    fx = spark.createDataFrame(
        [("JPY", "USD", 0.008, "2026-01-01"), ("JPY", "USD", 0.5, "2025-12-31")],
        "base_currency string, quote_currency string, rate double, business_date string",
    )
    fx.write.format("delta").mode("overwrite").save(str(_root(config) / "bronze/batch/fx_rates"))


def _silver(spark: SparkSession, config: LakehouseConfig, name: str) -> DataFrame:
    return spark.read.format("delta").load(str(_root(config) / "silver" / name))


def _write_gold(spark: SparkSession, config: LakehouseConfig, run_id: str = "run-1") -> DataFrame:
    root = _root(config)
    gold = aggregate_py(
        _silver(spark, config, "subscriptions"),
        _silver(spark, config, "customers"),
        _silver(spark, config, "orders"),
        spark.read.format("delta").load(str(root / "bronze/batch/fx_rates")),
        run_id,
    )
    (
        gold.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(root / GOLD_TABLE))
    )
    return spark.read.format("delta").load(str(root / GOLD_TABLE))


def _reset(config: LakehouseConfig) -> None:
    """Drop edge state so each test starts from a clean edge store."""
    for path in (row_edges_path(_root(config)), state_path(_root(config))):
        shutil.rmtree(path, ignore_errors=True)


def _edges(spark: SparkSession, config: LakehouseConfig) -> DataFrame:
    return spark.read.format("delta").load(row_edges_path(_root(config)))


def _cfg(strategy: str, n: int = 5) -> LineageConfig:
    return LineageConfig(pepper=PEPPER, agg_strategy=strategy, sample_n=n)  # type: ignore[arg-type]


def _ids(spark: SparkSession, config: LakehouseConfig, *orders: tuple[str, int]) -> set[str]:
    return {event_id(spark, config, k, lsn, "c", entity="orders") for k, lsn in orders}


def _rid(spark: SparkSession, cfg: LineageConfig, day: str) -> str:
    row = (
        spark.range(1)
        .select(gold_row_id(cfg, F.lit("SUB-1"), F.lit(day).cast("date")).alias("r"))
        .first()
    )
    assert row is not None
    return str(row["r"])


def test_full_strategy_records_every_contributor_and_current_dimensions(
    spark: SparkSession, scenario: LakehouseConfig
) -> None:
    _reset(scenario)
    gold = _write_gold(spark, scenario)
    assert gold.count() == 2
    cfg = _cfg("full")
    result = build_gold_edges(spark, _root(scenario), cfg, "run-1")
    assert result.edges_added == 8 and not result.skipped

    edges = _edges(spark, scenario)
    day1, day2 = _rid(spark, cfg, DAY1), _rid(spark, cfg, DAY2)
    contrib = edges.filter("edge_role = 'contributor'")
    by_day = {
        day: {r["source_event_id"] for r in contrib.filter(F.col("target_row_id") == day).collect()}
        for day in (day1, day2)
    }
    # ORD-3 is cancelled and must not appear; ORD-5 is on the next day.
    assert by_day[day1] == _ids(spark, scenario, ("ORD-1", 10), ("ORD-2", 11), ("ORD-4", 13))
    assert by_day[day2] == _ids(spark, scenario, ("ORD-5", 14))
    assert {r["edge_type"] for r in contrib.collect()} == {"aggregate"}

    # Direct edges point at the CURRENT subscription version (the update), not the stale one.
    sub_edges = edges.filter("edge_role = 'joined_subscription'").collect()
    assert len(sub_edges) == 2
    assert {r["source_event_id"] for r in sub_edges} == {
        event_id(spark, scenario, "SUB-1", 3, "u", entity="subscriptions")
    }
    cust_edges = edges.filter("edge_role = 'joined_customer'").collect()
    assert {r["source_event_id"] for r in cust_edges} == {
        event_id(spark, scenario, "CUST-1", 1, "c")
    }

    # Every source event exists in lineage/events; gold row ids carry no raw key.
    events = spark.read.format("delta").load(str(_root(scenario) / "lineage/events"))
    assert (
        edges.filter("source_event_id is not null")
        .join(events, F.col("source_event_id") == events.event_id, "left_anti")
        .count()
        == 0
    )
    blob = str([r.asDict() for r in edges.collect()])
    assert "SUB-" not in blob and "CUST-" not in blob and "ORD-" not in blob


def test_summary_strategy_is_one_verifiable_edge_per_gold_row(
    spark: SparkSession, scenario: LakehouseConfig
) -> None:
    _reset(scenario)
    _write_gold(spark, scenario)
    cfg = _cfg("summary")
    assert build_gold_edges(spark, _root(scenario), cfg, "run-1").edges_added == 6

    edges = _edges(spark, scenario)
    summaries = {r["target_row_id"]: r for r in edges.filter("edge_role = 'summary'").collect()}
    assert len(summaries) == 2
    day1 = summaries[_rid(spark, cfg, DAY1)]
    assert day1["contrib_count"] == 3 and day1["source_event_id"] is None
    expected = sorted(_ids(spark, scenario, ("ORD-1", 10), ("ORD-2", 11), ("ORD-4", 13)))
    assert day1["contrib_ids_hash"] == hashlib.sha256(",".join(expected).encode()).hexdigest()
    # event times: events carry ts = base + lsn * 1000 ms (lsn 10 .. 13)
    assert (day1["contrib_max_event_ts"] - day1["contrib_min_event_ts"]).total_seconds() == 3
    assert edges.filter("edge_role = 'contributor'").count() == 0


def test_sampled_strategy_is_deterministic_and_states_its_coverage(
    spark: SparkSession, scenario: LakehouseConfig
) -> None:
    _reset(scenario)
    _write_gold(spark, scenario, "run-3")
    cfg = _cfg("sampled", n=2)
    build_gold_edges(spark, _root(scenario), cfg, "run-3")
    day1 = _rid(spark, cfg, DAY1)

    def sample() -> set[str]:
        rows = (
            _edges(spark, scenario)
            .filter((F.col("edge_role") == "contributor") & (F.col("target_row_id") == day1))
            .collect()
        )
        assert {r["edge_type"] for r in rows} == {"sampled"}
        assert {r["contrib_count"] for r in rows} == {3}  # coverage: 2 of 3 recorded
        return {r["source_event_id"] for r in rows}

    first = sample()
    assert len(first) == 2

    _reset(scenario)  # rebuild from scratch: same deterministic sample
    build_gold_edges(spark, _root(scenario), cfg, "run-3b")
    assert sample() == first


def test_parity_guard_blocks_untrustworthy_lineage(
    spark: SparkSession, scenario: LakehouseConfig
) -> None:
    cfg = _cfg("summary")
    gold_path = str(_root(scenario) / GOLD_TABLE)

    def fresh() -> DeltaTable:
        _reset(scenario)
        _write_gold(spark, scenario)
        return DeltaTable.forPath(spark, gold_path)

    # 1. count tampered
    fresh().update(F.col("order_count") == 3, {"order_count": F.lit(4).cast("long")})
    with pytest.raises(LineageParityError, match="1 gold group"):
        build_gold_edges(spark, _root(scenario), cfg, "run-x")
    assert not DeltaTable.isDeltaTable(spark, row_edges_path(_root(scenario)))

    # 2. gold row with no contributors
    fresh()
    spark.createDataFrame(
        [("SUB-9", "2026-01-09", 2)], "subscription_id string, d string, order_count long"
    ).select(
        "subscription_id", F.col("d").cast("date").alias("order_date"), "order_count"
    ).write.format("delta").mode("append").option("mergeSchema", "true").save(gold_path)
    with pytest.raises(LineageParityError):
        build_gold_edges(spark, _root(scenario), cfg, "run-x")

    # 3. contributor group missing from gold
    fresh().delete(F.col("order_date") == F.lit(DAY2).cast("date"))
    with pytest.raises(LineageParityError):
        build_gold_edges(spark, _root(scenario), cfg, "run-x")
    assert not DeltaTable.isDeltaTable(spark, row_edges_path(_root(scenario)))


def test_replay_is_a_noop_and_a_new_gold_run_adds_a_new_version(
    spark: SparkSession, scenario: LakehouseConfig
) -> None:
    _reset(scenario)
    _write_gold(spark, scenario)
    cfg = _cfg("full")
    assert build_gold_edges(spark, _root(scenario), cfg, "run-1").edges_added == 8
    again = build_gold_edges(spark, _root(scenario), cfg, "run-1")
    assert again.skipped and again.edges_added == 0

    # Gold overwritten (identical content, new Delta version): edges re-emitted, history kept.
    _write_gold(spark, scenario, "run-2")
    assert build_gold_edges(spark, _root(scenario), cfg, "run-2").edges_added == 8
    versions = {
        r[0]
        for r in _edges(spark, scenario).select("target_row_commit_version").distinct().collect()
    }
    assert len(versions) == 2

    # Losing the watermark rebuilds the same edge set without duplicating anything.
    before = _edges(spark, scenario).count()
    shutil.rmtree(state_path(_root(scenario)))
    assert build_gold_edges(spark, _root(scenario), cfg, "run-2").edges_added == 0
    assert _edges(spark, scenario).count() == before


def test_new_contributor_changes_the_summary_claim_and_keeps_history(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory
) -> None:
    config = _build_world(spark, tmp_path_factory, "lineage-gold-mutate")
    cfg = _cfg("summary")
    _write_gold(spark, config)
    build_gold_edges(spark, _root(config), cfg, "run-1")
    day1 = _rid(spark, cfg, DAY1)

    def claims() -> list[str]:
        rows = (
            _edges(spark, config)
            .filter((F.col("edge_role") == "summary") & (F.col("target_row_id") == day1))
            .collect()
        )
        return sorted(r["contrib_ids_hash"] for r in rows)

    (old,) = claims()
    drop(
        config.source.cdc_landing_dir,
        "p1.ndjson",
        [order_event("ORD-6", "SUB-1", 5.0, 15)],
        "orders",
    )
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv(ENV_SWITCH, "on")
        mp.setenv(ENV_PEPPER, PEPPER)
        run_bronze_stream(config, spark)
        run_silver(config, spark)
    _write_gold(spark, config, "run-2")
    assert build_gold_edges(spark, _root(config), cfg, "run-2").edges_added == 6
    new = claims()
    assert len(new) == 2 and old in new  # the old claim stays as history
