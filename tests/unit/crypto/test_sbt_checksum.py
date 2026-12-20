"""The sbt launcher is executed, so its download must be integrity-checked."""

from __future__ import annotations

import hashlib
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
VERIFY = ROOT / "scripts" / "verify_sha256.sh"


def _run(file: Path, digest: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [str(VERIFY), str(file), digest], capture_output=True, text=True, check=False
    )


def test_matching_digest_passes(tmp_path: Path) -> None:
    f = tmp_path / "x.jar"
    f.write_bytes(b"launcher")
    assert _run(f, hashlib.sha256(b"launcher").hexdigest()).returncode == 0


def test_digest_comparison_ignores_case(tmp_path: Path) -> None:
    f = tmp_path / "x.jar"
    f.write_bytes(b"launcher")
    assert _run(f, hashlib.sha256(b"launcher").hexdigest().upper()).returncode == 0


def test_mismatch_fails_closed(tmp_path: Path) -> None:
    f = tmp_path / "x.jar"
    f.write_bytes(b"tampered")
    result = _run(f, hashlib.sha256(b"launcher").hexdigest())
    assert result.returncode == 1
    assert "MISMATCH" in result.stderr


def test_missing_file_fails_closed(tmp_path: Path) -> None:
    assert _run(tmp_path / "absent.jar", "0" * 64).returncode != 0


def test_sbt_wrapper_pins_a_digest_and_verifies_before_exec() -> None:
    script = (ROOT / "scripts" / "sbt").read_text()
    match = re.search(r'SBT_LAUNCH_SHA256="([0-9a-f]{64})"', script)
    assert match, "scripts/sbt must pin a 64-hex SHA-256 for the launcher"
    verify_at = script.index("verify_sha256.sh")
    assert verify_at < script.index("exec java"), "verify must run before the jar is executed"
