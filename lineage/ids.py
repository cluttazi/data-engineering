"""Deterministic identifiers and PII-safe key hashing (pure Column builders).

``event_id`` is a function of *what the source said*, never of when/where we
read it, so a duplicate delivery (Kafka at-least-once, a resent file) maps to
the same id and collapses. It is the same identity silver already dedups on:
``(business_key, lsn, op)`` within an object.

Business keys never reach a lineage table in the clear: they are hashed with a
secret pepper (keyed-prefix SHA-256 — Spark has no native HMAC; the input is a
fixed-format string, so length extension is not a concern here).
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

from lineage.config import LineageConfig

EVENT_ID_HEX_CHARS = 32  # 128 bits: collision-safe at any realistic scale, half the bytes
_SEP = "\x1f"  # unit separator: cannot appear in ids/ops, so fields cannot bleed together

OP_MAP = {"c": "I", "r": "I", "u": "U", "d": "D"}


def key_hash(key: Column, cfg: LineageConfig) -> Column:
    """Pepper-hashed business key; null stays null (nothing to protect)."""
    if not cfg.hash_keys:
        return key.cast("string")
    return F.when(
        key.isNotNull(),
        F.sha2(F.concat_ws(":", F.lit(cfg.pepper), key.cast("string")), cfg.key_hash_bits),
    )


def lineage_op(op: Column) -> Column:
    """Debezium op (c/r/u/d) -> lineage op (I/U/D); anything else -> null."""
    mapping = F.create_map(*[x for k, v in OP_MAP.items() for x in (F.lit(k), F.lit(v))])
    return mapping[op]


def event_id(
    cfg: LineageConfig, source_object: Column, position: Column, op: Column, key_hash_col: Column
) -> Column:
    """Deterministic event id from source identity (system|object|lsn|op|key)."""
    parts = [
        F.lit(cfg.source_system),
        F.coalesce(source_object.cast("string"), F.lit("")),
        F.coalesce(position.cast("string"), F.lit("")),
        F.coalesce(op.cast("string"), F.lit("")),
        F.coalesce(key_hash_col, F.lit("")),
    ]
    return F.substring(F.sha2(F.concat_ws(_SEP, *parts), 256), 1, EVENT_ID_HEX_CHARS)


def quarantine_event_id(source_ref: Column, raw_line: Column) -> Column:
    """Id for an event too broken to identify: derived from where it was read.

    Prefixed ``q`` so it can never collide with a regular (hex) event id.
    """
    digest = F.sha2(
        F.concat_ws(_SEP, F.coalesce(source_ref, F.lit("")), F.coalesce(raw_line, F.lit(""))), 256
    )
    return F.concat(F.lit("q"), F.substring(digest, 1, EVENT_ID_HEX_CHARS - 1))
