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
        if self.hash_keys and len(self.pepper) < 8:
            raise LineageConfigError(
                f"hash_keys=True requires a pepper of at least 8 characters ({ENV_PEPPER})"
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
        return cls(pepper=pepper)
