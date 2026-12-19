"""The installable surface: what the wheel config ships and what the API promises."""

from __future__ import annotations

import inspect
import tomllib
from pathlib import Path

import pytest

import lineage
from lineage.reports import SQL_DIR, VIEWS, view_sql

ROOT = Path(__file__).resolve().parents[3]


@pytest.fixture(scope="module")
def pyproject() -> dict[str, object]:
    return tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))


def test_wheel_config_ships_the_lineage_package(pyproject: dict[str, object]) -> None:
    wheel = pyproject["tool"]["hatch"]["build"]["targets"]["wheel"]  # type: ignore[index]
    assert "lineage" in wheel["packages"]


def test_sql_views_live_inside_the_package_and_load() -> None:
    package_dir = Path(lineage.__file__).parent
    assert SQL_DIR.parent == package_dir  # hatch ships every file under a listed package
    assert sorted(p.stem for p in SQL_DIR.glob("*.sql")) == sorted(VIEWS)
    for name in VIEWS:
        assert view_sql(name).strip()


def test_licence_is_apache_2(pyproject: dict[str, object]) -> None:
    project = pyproject["project"]
    assert project["license"] == "Apache-2.0"  # type: ignore[index]
    assert set(project["license-files"]) >= {"LICENSE", "NOTICE"}  # type: ignore[index]
    text = (ROOT / "LICENSE").read_text(encoding="utf-8")
    assert "Apache License" in text and "Version 2.0, January 2004" in text
    assert (ROOT / "NOTICE").exists()


def test_public_api_resolves_and_is_documented() -> None:
    for name in lineage.__all__:
        obj = getattr(lineage, name)
        assert inspect.getdoc(obj), f"lineage.{name} has no docstring"
