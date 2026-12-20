# Cryptography inventory and post-quantum (PQC) readiness

Audit of every place this repository uses cryptography, ahead of the hybrid-PQC
timelines (Microsoft/NSA target: end of 2027). Scope: Python/PySpark, Scala, SQL/dbt,
Terraform, Docker, config, build scripts and dependency locks. Re-run the audit when a
dependency, transport or secret store changes; `make crypto-doctor` covers the runtime
part.

**Summary.** The repo contains almost no cryptography of its own: no AES/RSA/ECC code,
JWT, PGP, SSH, keystores, KMS calls, Delta/Parquet encryption or encrypt/decrypt UDFs; no
`verify=False`, pinned TLS versions or custom cipher lists; no key or certificate files are
tracked (`tests/unit/crypto/test_no_committed_secrets.py` enforces that). There is **no
quantum-vulnerable asymmetric crypto under our control**. The exposure is transport TLS
performed by libraries and platforms we depend on ("harvest now, decrypt later" applies to
any data sent to a real broker, the Anthropic API or a cloud endpoint over classical TLS).

Controlled by: **us** (code in this repo), **lib** (a dependency we ship), **platform**
(Databricks / AWS / vendor). Risk is after the changes in this audit.

| Location | Primitive | Purpose | Quantum-vulnerable? | Controlled by | Risk | Status |
|---|---|---|---|---|---|---|
| `lineage/ids.py` `key_hash` | SHA-256/384/512, keyed prefix (not true HMAC) | Pseudonymise business keys | No | us | Low | Algorithm now set in `config/crypto.yaml`; pepper minimum raised to 32 chars |
| `lineage/ids.py` `event_id`, `quarantine_event_id` | SHA-256 | Deterministic ids / dedup | No | us | Low | Non-security; unchanged (changing alters every id) |
| `lineage/gold.py`, `lineage/reports.py` | SHA-256 of sorted event ids | Contributor-set integrity (non-adversarial) | No | us | Low | Unchanged |
| `lineage/gold.py` | `xxhash64` | Deterministic sampling | n/a (non-crypto) | us | Low | Unchanged |
| `ai/rag_pipeline/embeddings.py` | BLAKE2b (8 B) | Feature hashing | n/a | us | Low | Non-security; unchanged |
| `lineage/config.py` | Env var `LINEAGE_PEPPER` | Secret for key hashing | n/a | us | Med | Min length 8 -> 32; no KMS/secret-scope yet, no rotation tool (see agility doc) |
| `scripts/bench_lineage.py`, tests | Fixed pepper literals | Synthetic benchmark/test data | n/a | us | Low | Not secrets; guarded by the secret-scan test |
| `ai/agents/incident_reporter/narrative.py` | TLS (stdlib `urllib`, default verifying context) + `ANTHROPIC_API_KEY` env | Optional LLM narration | **Yes** (classical key exchange unless the OpenSSL in use negotiates hybrid) | lib (Python's OpenSSL) | Med | Venv Python links OpenSSL 3.0.13 (no ML-KEM): see `make crypto-doctor` and the next steps |
| `ingestion/cdc_simulator/sinks.py`, `config/lakehouse.yaml` | confluent-kafka producer, plaintext | Local demo Kafka | n/a locally; **yes** if TLS is enabled | us (config) + lib | Low locally / **High** against a real cluster | Unchanged; production needs `security.protocol=SSL` and a PQC-capable client (to verify) |
| `scripts/sbt` | HTTPS download of the sbt launcher | Build bootstrap | TLS yes; real issue was no integrity check | us | Low | **Fixed:** SHA-256 pinned, verified before execution, fail closed |
| `pipelines/common/session.py`, `scripts/run_gold.sh` | Ivy/Maven over HTTPS | Delta/Kafka jars | TLS yes | lib/platform | Low-Med | Unchanged (Ivy trusts TLS + Maven Central) |
| `platform/docker/docker-compose.yml` | Plaintext Postgres/Redpanda/MinIO, default passwords | Local demo | n/a | us | Low | Labelled "local demo only"; scan test requires the label |
| `platform/terraform/*.tf` | S3 buckets use AWS default SSE-S3 (AES-256); no CMK | Lakehouse + workspace storage | AES-256 fine | us (IaC) / platform | Med | **Not changed** (see below) |
| `platform/terraform/providers.tf` | HTTPS to Databricks/AWS; creds via env/AWS chain | IaC auth | TLS yes | platform | Low | Platform-dependent |
| Databricks / AWS endpoints (if deployed) | TLS terminated by vendor | All cloud traffic | **Yes** until vendors ship hybrid | **platform** | n/a | Questions below |
| `uv.lock` | urllib3 2.7.0, certifi 2026.6.17, requests 2.34.2, confluent-kafka 2.15.0, cryptography 50.0.2, duckdb 1.4.5, pyspark 4.1.1, delta-spark 4.3.1 | Dependencies | See doctor output | lib | Med | `cryptography` added (envelope); others watched |

## What changed in this audit

- `scripts/sbt` pins and verifies the launcher's SHA-256 (the only integrity gap found).
  The digest was computed from a jar whose SHA-1 matched the SHA-1 Maven Central
  publishes (Maven Central has no `.sha256` for this artifact).
- Lineage pepper must be at least 32 characters (hash output unchanged).
- `config/crypto.yaml` + `pipelines/common/crypto.py`: central, allow-listed policy;
  MD5/SHA-1 rejected. The lineage steps refuse to run if the key-hash algorithm differs
  from the one recorded in `lineage/_crypto.json`.
- `pipelines/common/envelope.py`: versioned AEAD payloads (AES-256-GCM,
  ChaCha20-Poly1305) for when something needs encrypting; nothing uses it yet.
- `make crypto-doctor`: offline report of which TLS stacks can negotiate ML-KEM.
- `tests/unit/crypto/`: credential scan, checksum, policy, envelope and doctor tests.

## Deliberately not changed

- **SHA-256 / BLAKE2b / xxhash64 for ids, dedup, sampling, embeddings:** non-security or
  quantum-acceptable (Grover only halves effective strength). Data Vault-style hash keys
  would be "flag only" too.
- **Existing `key_hash` / `event_id` values:** changing them alters stored data (see the
  agility doc for the migration this would need).
- **Terraform SSE-KMS (customer-managed keys):** a symmetric key-custody improvement, not
  a PQC fix. A KMS key policy must grant the Databricks cross-account role correctly and
  there is no `terraform` binary in this environment to validate it, so it was left out
  rather than shipped unvalidated. Recommended follow-up: `aws_kms_key` with rotation,
  `aws_s3_bucket_server_side_encryption_configuration` using it, behind a variable that
  defaults to today's behaviour; validate with `terraform validate` and a plan.
- **Local docker demo credentials and plaintext local transport.**
- **Hosted CI / online publication** (repo hard rule 9).

## Platform and vendor questions

- **Databricks:** hybrid PQC TLS (`X25519MLKEM768`) on workspace/control-plane and
  cluster-to-storage traffic; JDK version and JSSE PQC support per runtime; secret-scope
  and KMS integration; customer-managed keys for Delta/Unity Catalog storage.
- **AWS:** ML-KEM hybrid TLS on S3/KMS/STS endpoints; ML-KEM/ML-DSA in KMS and CloudHSM;
  SDK versions that negotiate hybrid by default.
- **Source systems, Kafka and Postgres vendors:** TLS library versions, PQC timeline,
  availability of ML-DSA certificates.
- **Maven Central / PyPI / GitHub:** signed-artifact verification beyond TLS.

## Recommended next steps toward hybrid PQC by end of 2027

1. Run `make crypto-doctor` wherever the pipelines run. Move the project's Python to a
   build linked against OpenSSL >= 3.5 (`ssl.OPENSSL_VERSION`) so `urllib`/`requests`
   can negotiate `X25519MLKEM768`; confirm with a handshake against a hybrid-capable
   endpoint.
2. Before pointing Kafka at a real cluster: enable TLS, and confirm with the vendor which
   OpenSSL the bundled librdkafka uses and whether it supports hybrid groups.
3. Replace the env-var pepper with a secret-scope/KMS reference (`pepper.source` is
   already a policy field; only `env` is implemented) and decide a rotation cadence.
4. Add SSE-KMS to the Terraform (above) and review key policies.
5. Collect the vendor answers above; re-run this inventory when they land.
6. If field-level encryption is ever added, use `pipelines/common/envelope.py` so
   algorithms and keys can be rotated without a flag day.
