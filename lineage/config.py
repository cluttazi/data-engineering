"""Lineage runtime configuration.

Lineage is **opt-in** (``LAKEHOUSE_LINEAGE=on``) so existing pipelines and
their tests are unaffected until a run asks for it. When it is on, the pepper
is mandatory: silently writing un-hashed (or weakly hashed) business keys into
an audit table is worse than failing the run ("bad systems raise", ADR 004).
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from pipelines.common.crypto import KEY_HASH_BITS, load_crypto_config

AggStrategy = Literal["full", "summary", "sampled"]

ENV_SWITCH = "LAKEHOUSE_LINEAGE"
ENV_PEPPER = "LINEAGE_PEPPER"
ENV_STRATEGY = "LINEAGE_AGG_STRATEGY"
ENV_SAMPLE_N = "LINEAGE_SAMPLE_N"

AGG_STRATEGIES = ("full", "summary", "sampled")

# The pepper is the only secret protecting hashed business keys; business keys
# (customer ids etc.) are low-entropy, so a short pepper is brute-forceable.
# 32 characters is a floor, not a recommendation: generate 32+ random bytes.
MIN_PEPPER_LENGTH = 32


class LineageConfigError(RuntimeError):
    """Lineage was requested but cannot be run safely."""


@dataclass(frozen=True)
class LineageConfig:
    """Settings shared by capture, edge building and reports.

    ``pepper`` is a secret: it is excluded from ``repr`` so it cannot leak
    through logs or tracebacks. Note it is embedded as a literal in Spark query
    plans while hashing; keep Spark event logs/UI access-controlled.
    """

    pepper: str = field(default="", repr=False)
    source_system: str = "commerce"
    hash_keys: bool = True
    agg_strategy: AggStrategy = "summary"
    sample_n: int = 5
    key_hash_algorithm: str = "sha256"

    @property
    def key_hash_bits(self) -> int:
        """Digest size for ``sha2`` (from the central crypto policy)."""
        return KEY_HASH_BITS[self.key_hash_algorithm]

    def __post_init__(self) -> None:
        if self.hash_keys and len(self.pepper) < MIN_PEPPER_LENGTH:
            raise LineageConfigError(
                f"hash_keys=True requires a pepper of at least {MIN_PEPPER_LENGTH} characters "
                f"({ENV_PEPPER}); generate one with: python -c 'import secrets; "
                f"print(secrets.token_urlsafe(32))'"
            )
        if self.key_hash_algorithm not in KEY_HASH_BITS:
            raise LineageConfigError(
                f"key_hash_algorithm must be one of {tuple(KEY_HASH_BITS)}, "
                f"got {self.key_hash_algorithm!r}"
            )
        if self.agg_strategy not in AGG_STRATEGIES:
            raise LineageConfigError(
                f"agg_strategy must be one of {AGG_STRATEGIES}, got {self.agg_strategy!r}"
            )
        if self.sample_n < 1:
            raise LineageConfigError("sample_n must be >= 1")

    @classmethod
    def from_env(cls) -> LineageConfig | None:
        """Config from the environment, or ``None`` when lineage is off."""
        if os.environ.get(ENV_SWITCH, "off").lower() not in {"on", "1", "true"}:
            return None
        policy = load_crypto_config()
        pepper = os.environ.get(policy.pepper.name, "")
        if not pepper:
            raise LineageConfigError(f"{ENV_SWITCH}=on requires {policy.pepper.name} to be set")
        strategy = os.environ.get(ENV_STRATEGY, "summary")
        try:
            sample_n = int(os.environ.get(ENV_SAMPLE_N, "5"))
        except ValueError as exc:
            raise LineageConfigError(f"{ENV_SAMPLE_N} must be an integer") from exc
        return cls(
            pepper=pepper,
            agg_strategy=strategy,  # type: ignore[arg-type]
            sample_n=sample_n,
            key_hash_algorithm=policy.key_hash.algorithm,
        )


CRYPTO_MARKER = "_crypto.json"


def check_crypto_marker(lakehouse_root: Path, cfg: LineageConfig) -> None:
    """Refuse to mix key-hash algorithms within one lakehouse.

    The first lineage run records the algorithm in ``lineage/_crypto.json``; later runs
    must match. A silent change would hash one person's key two ways and break
    reconciliation and deletion proof, so this is an error, not a warning ("bad systems
    raise"). Plain-key mode (``hash_keys=False``) records nothing.
    """
    if not cfg.hash_keys:
        return
    marker = lakehouse_root / "lineage" / CRYPTO_MARKER
    if marker.exists():
        recorded = json.loads(marker.read_text()).get("key_hash_algorithm")
        if recorded != cfg.key_hash_algorithm:
            raise LineageConfigError(
                f"lineage data was written with key_hash_algorithm={recorded!r} but config "
                f"says {cfg.key_hash_algorithm!r}; changing it needs a re-key migration "
                "(docs/crypto-agility.md)"
            )
        return
    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.write_text(json.dumps({"key_hash_algorithm": cfg.key_hash_algorithm}) + "\n")
