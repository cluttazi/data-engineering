"""Guard against committing real credentials.

Deliberately simple and deterministic (no entropy heuristics, no new deps):

1. no private-key blocks or well-known provider token shapes in tracked files;
2. no tracked key/keystore/env files;
3. a literal assigned to a secret-looking name (password, secret, token, api key,
   pepper) in config/IaC/shell files must be marked ``local demo only`` on that line.

Python test files are excluded from (3): they use synthetic values by design.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]

BINARY_SUFFIXES = {".parquet", ".jar", ".png", ".ico", ".gz", ".zip", ".whl", ".lock"}
FORBIDDEN_FILES = re.compile(r"(\.pem|\.key|\.jks|\.p12|\.pfx|\.env|id_rsa|id_ed25519)$")
TOKEN_SHAPES = {
    "private key block": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "AWS access key id": re.compile(r"\b(AKIA|ASIA)[0-9A-Z]{16}\b"),
    "GitHub token": re.compile(r"\bgh[pousr]_[A-Za-z0-9]{36,}\b"),
    "Anthropic/OpenAI key": re.compile(r"\bsk-(ant-)?[A-Za-z0-9_-]{32,}"),
    "Slack token": re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}"),
}
SECRET_ASSIGNMENT = re.compile(
    r"""(?ix)\b[A-Z0-9_]*(password|secret|token|api[_-]?key|pepper)[A-Z0-9_]*\s*[:=]\s*
        ["']?(?!\$|<|\{|\s|["']|null\b|""\b|none\b)[^\s"'#]{3,}""",
)
DEMO_MARKER = "local demo only"
CHECKED_SUFFIXES = {".yml", ".yaml", ".tf", ".sh", ".toml", ".cfg", ".ini", ".json"}


def _tracked() -> list[Path]:
    out = subprocess.run(
        ["git", "ls-files"], cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout.split("\n")
    return [ROOT / p for p in out if p and (ROOT / p).is_file()]


def _text(path: Path) -> str | None:
    if path.suffix in BINARY_SUFFIXES:
        return None
    try:
        return path.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        return None


def test_no_key_or_env_files_tracked() -> None:
    bad = [str(p.relative_to(ROOT)) for p in _tracked() if FORBIDDEN_FILES.search(p.name)]
    assert not bad, f"key/keystore/env files must not be committed: {bad}"


def test_no_private_keys_or_provider_tokens() -> None:
    hits = []
    for path in _tracked():
        if path == Path(__file__).resolve():
            continue
        text = _text(path)
        if text is None:
            continue
        for label, rx in TOKEN_SHAPES.items():
            if rx.search(text):
                hits.append(f"{path.relative_to(ROOT)}: {label}")
    assert not hits, f"possible committed credentials: {hits}"


def test_secret_literals_in_config_are_marked_demo_only() -> None:
    hits = []
    for path in _tracked():
        if path.suffix not in CHECKED_SUFFIXES and path.name != "Makefile":
            continue
        text = _text(path)
        if text is None:
            continue
        for n, line in enumerate(text.splitlines(), 1):
            if SECRET_ASSIGNMENT.search(line) and DEMO_MARKER not in line.lower():
                hits.append(f"{path.relative_to(ROOT)}:{n}")
    assert not hits, f"secret-looking literals must say '{DEMO_MARKER}' or come from env: {hits}"


def test_guard_detects_what_it_claims() -> None:
    assert SECRET_ASSIGNMENT.search("POSTGRES_PASSWORD: hunter2abc")
    assert not SECRET_ASSIGNMENT.search("POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}")
    assert TOKEN_SHAPES["AWS access key id"].search("AKIAABCDEFGHIJKLMNOP")
    assert TOKEN_SHAPES["private key block"].search("-----BEGIN RSA PRIVATE KEY-----")
