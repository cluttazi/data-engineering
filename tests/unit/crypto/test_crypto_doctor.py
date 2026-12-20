from __future__ import annotations

from scripts.crypto_doctor import assess_openssl, parse_openssl


def test_parse_openssl() -> None:
    assert parse_openssl("OpenSSL 3.5.9 3 Feb 2026") == (3, 5, 9)
    assert parse_openssl("LibreSSL 4.0.0") is None


def test_assessment_boundaries() -> None:
    assert assess_openssl("x", "OpenSSL 3.0.13 30 Jan 2024").status == "not-ready"
    assert assess_openssl("x", "OpenSSL 3.4.9 1 Jan 2026").status == "not-ready"
    assert assess_openssl("x", "OpenSSL 3.5.0 1 Jan 2026").status == "ready"
    assert assess_openssl("x", "OpenSSL 4.0.1 1 Jan 2027").status == "ready"
    assert assess_openssl("x", "BoringSSL").status == "verify"
