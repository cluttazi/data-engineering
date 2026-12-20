#!/usr/bin/env bash
# Usage: verify_sha256.sh <file> <expected-sha256>
# Exits 0 only when the file's SHA-256 equals the expected digest (fail closed:
# a missing file, missing hashing tool or mismatch all exit non-zero).
set -euo pipefail

file="${1:?usage: verify_sha256.sh <file> <expected-sha256>}"
expected="$(printf '%s' "${2:?usage: verify_sha256.sh <file> <expected-sha256>}" | tr 'A-F' 'a-f')"

if command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "$file" | cut -d' ' -f1)"
elif command -v shasum >/dev/null 2>&1; then
    actual="$(shasum -a 256 "$file" | cut -d' ' -f1)"
else
    echo "verify_sha256: neither sha256sum nor shasum is available" >&2
    exit 2
fi

if [ "$actual" != "$expected" ]; then
    echo "verify_sha256: MISMATCH for $file" >&2
    echo "  expected $expected" >&2
    echo "  actual   $actual" >&2
    exit 1
fi
