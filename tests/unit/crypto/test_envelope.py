"""Round-trip and coexistence tests for the versioned payload envelope."""

from __future__ import annotations

import base64
import os

import pytest

from pipelines.common.crypto import CryptoConfig, PayloadPolicy
from pipelines.common.envelope import (
    EnvelopeError,
    EnvKeyProvider,
    StaticKeyProvider,
    open_payload,
    seal,
)

KEYS = StaticKeyProvider({"k1": os.urandom(32), "k2": os.urandom(32)})


@pytest.mark.parametrize("alg", ["aes256gcm", "chacha20poly1305"])
def test_round_trip_each_algorithm(alg: str) -> None:
    token = seal(b"hello", KEYS, algorithm=alg, key_id="k1")
    assert token.startswith(f"lce1.{alg}.k1.")
    assert open_payload(token, KEYS) == b"hello"


def test_nonce_is_fresh_each_time() -> None:
    assert seal(b"x", KEYS) != seal(b"x", KEYS)


def test_old_and_new_algorithm_and_key_coexist_during_migration() -> None:
    old = seal(b"legacy", KEYS, algorithm="aes256gcm", key_id="k1")
    new_policy = CryptoConfig(payload=PayloadPolicy(algorithm="chacha20poly1305", key_id="k2"))
    new = seal(b"fresh", KEYS, policy=new_policy)
    assert new.startswith("lce1.chacha20poly1305.k2.")
    # Opening follows each payload's own header, not the current policy.
    assert open_payload(old, KEYS) == b"legacy"
    assert open_payload(new, KEYS) == b"fresh"


def test_default_policy_is_aes256gcm() -> None:
    assert seal(b"x", KEYS).startswith("lce1.aes256gcm.k1.")


def test_header_is_authenticated() -> None:
    token = seal(b"secret", KEYS, algorithm="aes256gcm", key_id="k1")
    tampered = token.replace(".k1.", ".k2.", 1)
    with pytest.raises(EnvelopeError, match="authentication"):
        open_payload(tampered, KEYS)


def test_ciphertext_tamper_and_wrong_key_fail() -> None:
    token = seal(b"secret", KEYS, key_id="k1")
    head, ct = token.rsplit(".", 1)
    flipped = ct[:-2] + ("AA" if ct[-2:] != "AA" else "BB")
    with pytest.raises(EnvelopeError):
        open_payload(f"{head}.{flipped}", KEYS)
    other = StaticKeyProvider({"k1": os.urandom(32)})
    with pytest.raises(EnvelopeError, match="authentication"):
        open_payload(token, other)


@pytest.mark.parametrize("bad", ["", "nope", "lce1.aes256gcm.k1.AAAA", "lce2.aes256gcm.k1.AA.AA"])
def test_malformed_payloads_rejected(bad: str) -> None:
    with pytest.raises(EnvelopeError):
        open_payload(bad, KEYS)


def test_unknown_algorithm_and_short_key_rejected() -> None:
    with pytest.raises(EnvelopeError, match="unsupported"):
        seal(b"x", KEYS, algorithm="des", key_id="k1")
    with pytest.raises(EnvelopeError, match="32 bytes"):
        seal(b"x", StaticKeyProvider({"k1": b"short"}), key_id="k1")


def test_missing_key_id_is_an_error() -> None:
    with pytest.raises(EnvelopeError, match="no key"):
        seal(b"x", KEYS, key_id="nope")


def test_env_key_provider(monkeypatch: pytest.MonkeyPatch) -> None:
    key = base64.urlsafe_b64encode(os.urandom(32)).decode()
    monkeypatch.setenv("LAKEHOUSE_PAYLOAD_KEY_k1", key)
    provider = EnvKeyProvider()
    assert open_payload(seal(b"env", provider, key_id="k1"), provider) == b"env"
    monkeypatch.delenv("LAKEHOUSE_PAYLOAD_KEY_k1")
    with pytest.raises(EnvelopeError, match="unset"):
        provider.get("k1")
