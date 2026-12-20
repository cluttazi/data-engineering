"""Lineage runtime configuration.

Lineage is **opt-in** (``LAKEHOUSE_LINEAGE=on``) so existing pipelines and
their tests are unaffected until a run asks for it. When it is on, the pepper
is mandatory: silently writing un-hashed (or weakly hashed) business keys into
an audit table is worse than failing the run ("bad systems raise", ADR 004).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Literal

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

    def __post_init__(self) -> None:
        if self.hash_keys and len(self.pepper) < MIN_PEPPER_LENGTH:
            raise LineageConfigError(
                f"hash_keys=True requires a pepper of at least {MIN_PEPPER_LENGTH} characters "
                f"({ENV_PEPPER}); generate one with: python -c 'import secrets; "
                f"print(secrets.token_urlsafe(32))'"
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
        pepper = os.environ.get(ENV_PEPPER, "")
        if not pepper:
            raise LineageConfigError(f"{ENV_SWITCH}=on requires {ENV_PEPPER} to be set")
        strategy = os.environ.get(ENV_STRATEGY, "summary")
        try:
            sample_n = int(os.environ.get(ENV_SAMPLE_N, "5"))
        except ValueError as exc:
            raise LineageConfigError(f"{ENV_SAMPLE_N} must be an integer") from exc
        return cls(pepper=pepper, agg_strategy=strategy, sample_n=sample_n)  # type: ignore[arg-type]
