"""Identifier determinism and key hashing (needs a SparkSession)."""

from __future__ import annotations

import hashlib

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lineage.config import LineageConfig
from lineage.ids import event_id, key_hash, lineage_op, quarantine_event_id

pytestmark = pytest.mark.spark

CFG = LineageConfig(pepper="unit-test-pepper-0123456789-abcdefghijkl")


def _ids(spark: SparkSession, cfg: LineageConfig, rows: list[tuple[str, int, str, str]]):  # type: ignore[no-untyped-def]
    df = spark.createDataFrame(rows, "obj string, lsn long, op string, k string")
    kh = key_hash(F.col("k"), cfg)
    return df.select(
        event_id(cfg, F.col("obj"), F.col("lsn"), lineage_op(F.col("op")), kh).alias("id"),
        kh.alias("kh"),
    ).collect()


def test_event_id_is_deterministic_and_collapses_duplicates(spark: SparkSession) -> None:
    rows = _ids(spark, CFG, [("customers", 1, "c", "CUST-1")] * 2)
    assert rows[0]["id"] == rows[1]["id"]
    assert len(rows[0]["id"]) == 32


def test_event_id_distinguishes_op_position_object_and_key(spark: SparkSession) -> None:
    base = ("customers", 1, "c", "CUST-1")
    variants = [
        base,
        ("customers", 1, "u", "CUST-1"),
        ("customers", 2, "c", "CUST-1"),
        ("orders", 1, "c", "CUST-1"),
        ("customers", 1, "c", "CUST-2"),
    ]
    ids = {r["id"] for r in _ids(spark, CFG, variants)}
    assert len(ids) == len(variants)


def test_snapshot_read_and_create_are_the_same_lineage_op(spark: SparkSession) -> None:
    a, b = _ids(spark, CFG, [("customers", 1, "c", "K"), ("customers", 1, "r", "K")])
    assert a["id"] == b["id"]


def test_key_is_hashed_with_pepper_and_never_plain(spark: SparkSession) -> None:
    (row,) = _ids(spark, CFG, [("customers", 1, "c", "CUST-1")])
    other = LineageConfig(pepper="a-different-pepper-0123456789-abcdefghijk")
    (row2,) = _ids(spark, other, [("customers", 1, "c", "CUST-1")])
    assert "CUST-1" not in row["kh"]
    assert row["kh"] != row2["kh"]  # pepper matters: no unsalted rainbow table


def test_null_key_stays_null(spark: SparkSession) -> None:
    df = spark.createDataFrame([(None,)], "k string")
    assert df.select(key_hash(F.col("k"), CFG)).first()[0] is None  # type: ignore[index]


def test_quarantine_ids_are_prefixed_and_stable(spark: SparkSession) -> None:
    df = spark.createDataFrame([("f1", "{bad"), ("f1", "{bad")], "ref string, raw string")
    ids = [r[0] for r in df.select(quarantine_event_id(F.col("ref"), F.col("raw"))).collect()]
    assert ids[0] == ids[1] and ids[0].startswith("q") and len(ids[0]) == 32


def test_key_hash_matches_golden_sha256_and_algorithm_switch(spark: SparkSession) -> None:
    """Pins today's hash: default policy must reproduce existing key_hash values bit for bit."""
    key = "CUST-000001"
    expected = hashlib.sha256(f"{CFG.pepper}:{key}".encode()).hexdigest()
    df = spark.createDataFrame([(key,)], ["k"])
    assert df.select(key_hash(F.col("k"), CFG)).first()[0] == expected  # type: ignore[index]
    cfg512 = LineageConfig(pepper=CFG.pepper, key_hash_algorithm="sha512")
    expected512 = hashlib.sha512(f"{CFG.pepper}:{key}".encode()).hexdigest()
    assert df.select(key_hash(F.col("k"), cfg512)).first()[0] == expected512  # type: ignore[index]
