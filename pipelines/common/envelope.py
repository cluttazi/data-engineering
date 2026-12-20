"""Versioned, self-describing encrypted payloads (AEAD) built on ``cryptography``.

Nothing in the pipelines encrypts data today; this is the agility hook for when
something does. No primitive is implemented here: AES-256-GCM and
ChaCha20-Poly1305 come from the ``cryptography`` package (OpenSSL-backed).

Wire format (ASCII, safe in a string column)::

    lce1.<algorithm>.<key_id>.<base64url nonce>.<base64url ciphertext+tag>

The header (``lce1.<algorithm>.<key_id>``) is authenticated as associated data, so it
cannot be altered without detection. ``open_payload`` trusts the header, not the
current policy, so payloads sealed under an old algorithm or key keep decrypting
while new writes use whatever ``config/crypto.yaml`` says: that is how a rotation
or algorithm swap rolls out without a flag day.
"""

from __future__ import annotations

import base64
import binascii
import os
from collections.abc import Mapping
from typing import Protocol

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM, ChaCha20Poly1305

from pipelines.common.crypto import PAYLOAD_ALGORITHMS, CryptoConfig, load_crypto_config

MAGIC = "lce1"
KEY_BYTES = 32
NONCE_BYTES = 12
ENV_KEY_PREFIX = "LAKEHOUSE_PAYLOAD_KEY_"


class EnvelopeError(ValueError):
    """The payload is malformed, uses an unknown algorithm/key, or failed authentication."""


class KeyProvider(Protocol):
    """Source of raw 32-byte keys by id (env vars here; a KMS/secret scope later)."""

    def get(self, key_id: str) -> bytes: ...


class StaticKeyProvider:
    """In-memory keys; for tests and short-lived tools."""

    def __init__(self, keys: Mapping[str, bytes]) -> None:
        self._keys = dict(keys)

    def get(self, key_id: str) -> bytes:
        try:
            return self._keys[key_id]
        except KeyError:
            raise EnvelopeError(f"no key with id {key_id!r}") from None


class EnvKeyProvider:
    """Keys from ``LAKEHOUSE_PAYLOAD_KEY_<ID>`` (base64url, 32 bytes). Never logged."""

    def get(self, key_id: str) -> bytes:
        raw = os.environ.get(f"{ENV_KEY_PREFIX}{key_id}")
        if not raw:
            raise EnvelopeError(f"no key with id {key_id!r} ({ENV_KEY_PREFIX}{key_id} unset)")
        try:
            return base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4))
        except (binascii.Error, ValueError):
            raise EnvelopeError(f"key {key_id!r} is not valid base64url") from None


def _cipher(algorithm: str, key: bytes) -> AESGCM | ChaCha20Poly1305:
    if len(key) != KEY_BYTES:
        raise EnvelopeError(f"keys must be {KEY_BYTES} bytes")
    if algorithm == "aes256gcm":
        return AESGCM(key)
    if algorithm == "chacha20poly1305":
        return ChaCha20Poly1305(key)
    raise EnvelopeError(f"unsupported algorithm {algorithm!r} (allowed: {PAYLOAD_ALGORITHMS})")


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode().rstrip("=")


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def seal(
    plaintext: bytes,
    keys: KeyProvider,
    *,
    policy: CryptoConfig | None = None,
    algorithm: str | None = None,
    key_id: str | None = None,
) -> str:
    """Encrypt under the policy's algorithm/key (or explicit overrides, e.g. in tests)."""
    payload = (policy or load_crypto_config()).payload
    alg = algorithm or payload.algorithm
    kid = key_id or payload.key_id
    header = f"{MAGIC}.{alg}.{kid}"
    nonce = os.urandom(NONCE_BYTES)
    ct = _cipher(alg, keys.get(kid)).encrypt(nonce, plaintext, header.encode())
    return f"{header}.{_b64(nonce)}.{_b64(ct)}"


def open_payload(token: str, keys: KeyProvider) -> bytes:
    """Decrypt a payload using the algorithm and key id in its own header."""
    parts = token.split(".")
    if len(parts) != 5 or parts[0] != MAGIC:
        raise EnvelopeError("not a lce1 payload")
    magic, alg, kid, nonce_b64, ct_b64 = parts
    try:
        nonce, ct = _unb64(nonce_b64), _unb64(ct_b64)
    except (binascii.Error, ValueError):
        raise EnvelopeError("payload is not valid base64url") from None
    try:
        return _cipher(alg, keys.get(kid)).decrypt(nonce, ct, f"{magic}.{alg}.{kid}".encode())
    except InvalidTag:
        raise EnvelopeError("authentication failed (wrong key or tampered payload)") from None
