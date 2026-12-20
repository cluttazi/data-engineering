# Crypto agility: rotating keys and swapping algorithms

All algorithm choices live in `config/crypto.yaml` (override the path with
`LAKEHOUSE_CRYPTO_CONFIG`) and are read through `pipelines/common/crypto.py`, which only
accepts allow-listed algorithms. No cryptographic primitive is implemented in this repo:
hashing is Spark's `sha2`/`hashlib`; encryption is the `cryptography` package.

```yaml
key_hash: {algorithm: sha256}            # sha256 | sha384 | sha512 (MD5/SHA-1 rejected)
pepper:   {source: env, name: LINEAGE_PEPPER}
payload:  {algorithm: aes256gcm, key_id: k1}   # aes256gcm | chacha20poly1305
```

## 1. Rotating a payload key (no data migration)

Applies to `pipelines/common/envelope.py` payloads (`lce1.<alg>.<key_id>.<nonce>.<ct>`).
The header is authenticated and names the algorithm and key id, so old and new payloads
coexist.

1. Provide the new key under a new id (`LAKEHOUSE_PAYLOAD_KEY_k2`, 32 random bytes,
   base64url; or a custom `KeyProvider` backed by a KMS).
2. Set `payload.key_id: k2` in `config/crypto.yaml`. New writes use `k2`.
3. Keep `k1` available until every `lce1.*.k1.*` payload has been re-sealed (read with
   `open_payload`, write with `seal`) or expired. Then remove it.

## 2. Swapping the payload algorithm

Set `payload.algorithm` (e.g. `chacha20poly1305`). New payloads use it; existing ones still
open because the header says how. Adding a new algorithm means adding it to
`PAYLOAD_ALGORITHMS` and `_cipher` in `envelope.py` plus a round-trip test, using a
well-maintained library implementation only.

## 3. Changing the key-hash algorithm or the pepper (needs a migration)

`lineage` hashes business keys with a keyed prefix: `sha2(pepper:key, bits)`. The digest
is stamped into bronze/silver columns (`_lin_key_hash`, `_lin_event_id`) and every
`lineage/*` table. **Changing either the algorithm or the pepper changes every one of
those values**, so it is a data migration, not a config tweak:

- The lineage steps record the algorithm in `lineage/_crypto.json` and **refuse to run** if
  `config/crypto.yaml` disagrees. That is deliberate: mixing algorithms would hash one
  person's key two ways and break reconciliation and deletion proof.
- There is **no in-place re-key tool**. In this reference project the supported path is to
  rebuild from the replayable sources (`make clean`, then re-run the pipeline with the new
  setting). For a deployment that must keep history, write and review a purpose-built
  migration first: re-hash `_lin_key_hash`/`_lin_event_id` in bronze and silver, rebuild
  `lineage/*` from them, and re-run the reconciliation report. Do not do it ad hoc.
- A pepper change has the same effect (and no marker protects against it): treat it as a
  rebuild too. Prefer a long random pepper from the start (>= 32 chars is enforced).

Event ids (`event_id`) intentionally stay SHA-256 regardless of `key_hash.algorithm`:
they are identifiers, not secrets. They still change when the key hash does, because the
hashed key is one of their inputs.

## 4. Adding a new policy knob

Add the field to `CryptoConfig` (with an allow-list), read it through
`load_crypto_config()`, and add a test that the default reproduces today's behaviour bit
for bit. Never read an algorithm name straight from the environment inside pipeline code.

## 5. Secrets

Keys and peppers never go in `config/crypto.yaml` or git; the secret-scan test
(`tests/unit/crypto/test_no_committed_secrets.py`) enforces the obvious cases. Only the
`env` source is implemented; `secret-scope` and `kms` are reserved and rejected today.
