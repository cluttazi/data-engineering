"""Central crypto policy and the key-hash algorithm guard (no JVM)."""

from __future__ import annotations

from pathlib import Path

import pytest

from lineage.config import CRYPTO_MARKER, LineageConfig, LineageConfigError, check_crypto_marker
from pipelines.common.crypto import (
    DEFAULT_CRYPTO_PATH,
    CryptoConfig,
    CryptoConfigError,
    load_crypto_config,
    parse_crypto_config,
)

PEPPER = "crypto-test-pepper-0123456789-abcdefghijk"


def test_shipped_policy_is_valid_and_keeps_todays_algorithm() -> None:
    cfg = parse_crypto_config(__import__("yaml").safe_load(DEFAULT_CRYPTO_PATH.read_text()))
    assert cfg.key_hash.algorithm == "sha256" and cfg.key_hash.bits == 256
    assert cfg.pepper.name == "LINEAGE_PEPPER" and cfg.pepper.source == "env"


@pytest.mark.parametrize("alg", ["md5", "sha1", "SHA-1"])
def test_broken_hashes_are_rejected(alg: str) -> None:
    with pytest.raises(CryptoConfigError, match="not allowed"):
        parse_crypto_config({"version": 1, "key_hash": {"algorithm": alg}})


def test_unknown_algorithm_and_keys_are_rejected() -> None:
    with pytest.raises(CryptoConfigError):
        parse_crypto_config({"version": 1, "key_hash": {"algorithm": "whirlpool"}})
    with pytest.raises(CryptoConfigError):
        parse_crypto_config({"version": 1, "surprise": True})


def test_unimplemented_pepper_sources_are_rejected() -> None:
    with pytest.raises(CryptoConfigError, match="not implemented"):
        parse_crypto_config({"version": 1, "pepper": {"source": "kms", "name": "x"}})


def test_missing_file_falls_back_to_defaults(tmp_path: Path) -> None:
    assert load_crypto_config(str(tmp_path / "absent.yaml")) == CryptoConfig()


def test_lineage_config_reads_policy_from_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    policy = tmp_path / "crypto.yaml"
    policy.write_text(
        "version: 1\nkey_hash:\n  algorithm: sha512\npepper:\n  source: env\n  name: MY_PEPPER\n"
    )
    monkeypatch.setenv("LAKEHOUSE_CRYPTO_CONFIG", str(policy))
    monkeypatch.setenv("LAKEHOUSE_LINEAGE", "on")
    monkeypatch.setenv("MY_PEPPER", PEPPER)
    load_crypto_config.cache_clear()
    try:
        cfg = LineageConfig.from_env()
    finally:
        load_crypto_config.cache_clear()
    assert cfg is not None
    assert cfg.key_hash_algorithm == "sha512" and cfg.key_hash_bits == 512


def test_lineage_config_rejects_unknown_algorithm() -> None:
    with pytest.raises(LineageConfigError):
        LineageConfig(pepper=PEPPER, key_hash_algorithm="md5")


def test_marker_records_then_enforces_algorithm(tmp_path: Path) -> None:
    sha256 = LineageConfig(pepper=PEPPER)
    check_crypto_marker(tmp_path, sha256)
    assert (tmp_path / "lineage" / CRYPTO_MARKER).exists()
    check_crypto_marker(tmp_path, sha256)  # same algorithm: fine, idempotent
    with pytest.raises(LineageConfigError, match="re-key"):
        check_crypto_marker(tmp_path, LineageConfig(pepper=PEPPER, key_hash_algorithm="sha512"))


def test_plain_key_mode_records_nothing(tmp_path: Path) -> None:
    check_crypto_marker(tmp_path, LineageConfig(hash_keys=False))
    assert not (tmp_path / "lineage").exists()
