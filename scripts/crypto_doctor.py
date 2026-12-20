"""Report whether this environment's TLS stacks can negotiate hybrid PQC (ML-KEM).

Read-only and offline: it inspects versions, it does not connect anywhere and never
prints secrets. OpenSSL >= 3.5 ships ML-KEM and enables the ``X25519MLKEM768`` hybrid
group by default in its TLS client; older OpenSSL cannot. For components where support
cannot be derived from a version number (librdkafka's bundled OpenSSL, the JVM's JSSE)
the answer is "verify", never a guess.

    uv run python -m scripts.crypto_doctor
"""

from __future__ import annotations

import importlib
import re
import shutil
import ssl
import subprocess
import sys
from dataclasses import dataclass

PQC_MIN_OPENSSL = (3, 5)


@dataclass(frozen=True)
class Finding:
    component: str
    detail: str
    status: str  # "ready" | "not-ready" | "verify"

    def render(self) -> str:
        return f"{self.status.upper():9s} {self.component}: {self.detail}"


def parse_openssl(version: str) -> tuple[int, int, int] | None:
    """``'OpenSSL 3.5.9 ...'`` -> ``(3, 5, 9)``; None if it is not OpenSSL 3+ style."""
    match = re.search(r"OpenSSL (\d+)\.(\d+)\.(\d+)", version)
    return (int(match[1]), int(match[2]), int(match[3])) if match else None


def assess_openssl(component: str, version: str) -> Finding:
    parsed = parse_openssl(version)
    if parsed is None:
        return Finding(component, f"unrecognised TLS library {version!r}", "verify")
    if parsed[:2] >= PQC_MIN_OPENSSL:
        return Finding(component, f"{version} (ML-KEM / X25519MLKEM768 available)", "ready")
    return Finding(
        component,
        f"{version} (no ML-KEM; needs OpenSSL >= {'.'.join(map(str, PQC_MIN_OPENSSL))})",
        "not-ready",
    )


def java_findings() -> list[Finding]:
    java = shutil.which("java")
    if java is None:
        return [Finding("JVM (Spark/Kafka-Java)", "java not on PATH", "verify")]
    out = subprocess.run([java, "-version"], capture_output=True, text=True, check=False)
    lines = [ln for ln in (out.stderr or out.stdout).splitlines() if "version" in ln.lower()]
    first = next((ln for ln in lines if "Picked up" not in ln), "unknown version")
    return [
        Finding(
            "JVM (Spark/Kafka-Java)",
            f"{first}; hybrid TLS key exchange in JSSE depends on the JDK build: verify with "
            "the JDK/Databricks vendor, do not assume",
            "verify",
        )
    ]


def _openssl_of_cryptography() -> str:
    backend = importlib.import_module("cryptography.hazmat.backends.openssl.backend").backend
    return str(backend.openssl_version_text())


def collect() -> list[Finding]:
    findings = [assess_openssl("Python ssl (urllib/requests)", ssl.OPENSSL_VERSION)]
    try:
        findings.append(assess_openssl("cryptography wheel", _openssl_of_cryptography()))
    except ImportError:
        findings.append(Finding("cryptography wheel", "not installed", "verify"))
    try:
        confluent_kafka = importlib.import_module("confluent_kafka")
        findings.append(
            Finding(
                "confluent-kafka / librdkafka",
                f"confluent-kafka {confluent_kafka.version()}, librdkafka "
                f"{confluent_kafka.libversion()[0]}: bundled OpenSSL version not exposed; "
                "ask the vendor or inspect the wheel before enabling TLS to a PQC broker",
                "verify",
            )
        )
    except ImportError:
        findings.append(Finding("confluent-kafka / librdkafka", "not installed", "verify"))
    return [*findings, *java_findings()]


def main() -> int:
    findings = collect()
    for f in findings:
        print(f.render())
    # Informational: exit 0 unless the Python TLS stack we control cannot do hybrid PQC
    # and --strict was requested.
    if "--strict" in sys.argv and any(f.status == "not-ready" for f in findings):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
