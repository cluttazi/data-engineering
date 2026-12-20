"""Central crypto policy: which algorithms the pipelines may use.

Reads ``config/crypto.yaml`` (override the path with ``LAKEHOUSE_CRYPTO_CONFIG``).
This module never implements a primitive; it only names allowed algorithms and
maps them onto what Spark / ``hashlib`` provide. Anything not on the allow-list
(notably MD5 and SHA-1) is rejected at load time, so a config typo fails at
process start rather than silently weakening a security control.
"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field

from pipelines.common.config import DEFAULT_CONFIG_PATH

DEFAULT_CRYPTO_PATH = DEFAULT_CONFIG_PATH.parent / "crypto.yaml"
ENV_CRYPTO_CONFIG = "LAKEHOUSE_CRYPTO_CONFIG"

# Allowed key-hash algorithms -> digest size in bits (what Spark's ``sha2`` takes).
KEY_HASH_BITS: dict[str, int] = {"sha256": 256, "sha384": 384, "sha512": 512}
SUPPORTED_PEPPER_SOURCES = ("env",)
PAYLOAD_ALGORITHMS = ("aes256gcm", "chacha20poly1305")


class CryptoConfigError(ValueError):
    """The crypto policy is invalid or asks for something not allowed/implemented."""


class KeyHashPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid")
    algorithm: Literal["sha256", "sha384", "sha512"] = "sha256"

    @property
    def bits(self) -> int:
        return KEY_HASH_BITS[self.algorithm]


class PepperPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid")
    source: str = "env"
    name: str = Field(default="LINEAGE_PEPPER", min_length=1)


class PayloadPolicy(BaseModel):
    """Algorithm and key id used to *seal* new payloads (opening follows the header)."""

    model_config = ConfigDict(extra="forbid")
    algorithm: Literal["aes256gcm", "chacha20poly1305"] = "aes256gcm"
    key_id: str = Field(default="k1", pattern=r"^[A-Za-z0-9_-]{1,32}$")


class CryptoConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    version: Literal[1] = 1
    key_hash: KeyHashPolicy = KeyHashPolicy()
    pepper: PepperPolicy = PepperPolicy()
    payload: PayloadPolicy = PayloadPolicy()


def parse_crypto_config(raw: object) -> CryptoConfig:
    """Validate a parsed YAML document, with readable errors for forbidden choices."""
    if not isinstance(raw, dict):
        raise CryptoConfigError("crypto config must be a mapping")
    alg = (raw.get("key_hash") or {}).get("algorithm")
    if isinstance(alg, str) and alg.lower() in {"md5", "sha1", "sha-1"}:
        raise CryptoConfigError(f"key_hash.algorithm {alg!r} is not allowed (broken for security)")
    try:
        cfg = CryptoConfig.model_validate(raw)
    except ValueError as exc:  # pydantic.ValidationError is a ValueError
        raise CryptoConfigError(f"invalid crypto config: {exc}") from exc
    if cfg.pepper.source not in SUPPORTED_PEPPER_SOURCES:
        raise CryptoConfigError(
            f"pepper.source {cfg.pepper.source!r} is not implemented "
            f"(supported: {', '.join(SUPPORTED_PEPPER_SOURCES)})"
        )
    return cfg


@lru_cache(maxsize=1)
def load_crypto_config(path: str | None = None) -> CryptoConfig:
    """Load the policy; falls back to built-in defaults if the file is absent."""
    resolved = Path(path or os.environ.get(ENV_CRYPTO_CONFIG) or DEFAULT_CRYPTO_PATH)
    if not resolved.exists():
        return CryptoConfig()
    return parse_crypto_config(yaml.safe_load(resolved.read_text()) or {})
