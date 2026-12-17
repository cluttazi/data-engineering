"""LineageConfig safety rails (no JVM)."""

from __future__ import annotations

import pytest

from lineage.config import ENV_PEPPER, ENV_SWITCH, LineageConfig, LineageConfigError


def test_pepper_is_not_in_repr() -> None:
    cfg = LineageConfig(pepper="super-secret-pepper")
    assert "super-secret-pepper" not in repr(cfg)


def test_short_pepper_rejected_when_hashing() -> None:
    with pytest.raises(LineageConfigError):
        LineageConfig(pepper="short")


def test_plain_keys_need_no_pepper() -> None:
    assert LineageConfig(hash_keys=False).pepper == ""


def test_off_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(ENV_SWITCH, raising=False)
    assert LineageConfig.from_env() is None


def test_on_without_pepper_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(ENV_SWITCH, "on")
    monkeypatch.delenv(ENV_PEPPER, raising=False)
    with pytest.raises(LineageConfigError):
        LineageConfig.from_env()


def test_on_with_pepper(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(ENV_SWITCH, "on")
    monkeypatch.setenv(ENV_PEPPER, "demo-only-pepper")
    cfg = LineageConfig.from_env()
    assert cfg is not None and cfg.hash_keys
