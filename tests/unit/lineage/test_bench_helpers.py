"""Pure helpers of scripts/bench_lineage.py (the benchmark itself runs for minutes)."""

from __future__ import annotations

from pathlib import Path

from scripts.bench_lineage import (
    DOC_MARKER,
    ArmRun,
    GoldResult,
    SizeResult,
    Storage,
    fmt_bytes,
    measure_storage,
    median,
    pct,
    preserved_analysis,
    render_size,
    verdict,
)


def test_median_and_pct() -> None:
    assert median([3.0, 1.0, 2.0]) == 2.0
    assert median([1.0, 2.0, 3.0, 4.0]) == 2.5
    assert pct(100.0, 110.0) == 10.0
    assert pct(0.0, 5.0) == 0.0  # no division by zero


def test_verdict_is_strict_below_target() -> None:
    assert verdict(9.9, 10.0) == "met"
    assert verdict(10.0, 10.0) == "**missed**"
    assert verdict(-3.0, 10.0) == "met"


def test_fmt_bytes() -> None:
    assert fmt_bytes(512) == "512 B"
    assert fmt_bytes(2048) == "2.0 KiB"
    assert fmt_bytes(5 * 1024 * 1024) == "5.0 MiB"


def test_measure_storage_splits_group_and_kind(tmp_path: Path) -> None:
    files = {
        "silver/customers/part-0.parquet": 100,
        "silver/customers/_delta_log/0.json": 10,
        "silver/customers/_change_data/cdc-0.parquet": 5,  # data, not log
        "lineage/row_edges/part-0.parquet": 40,
        "lineage/row_edges/_delta_log/0.json": 4,
    }
    for rel, size in files.items():
        path = tmp_path / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x" * size)
    s = measure_storage(tmp_path)
    assert s == Storage(baseline_data=105, baseline_log=10, lineage_data=40, lineage_log=4)
    assert (s.baseline, s.lineage, s.total, s.data_only) == (115, 44, 159, 145)


def _run(lineage_on: bool, scale: float) -> ArmRun:
    run = ArmRun(events=100, lineage_on=lineage_on, root=Path("."))
    run.durations = {"silver_historize": 10.0 * scale}
    if lineage_on:
        run.durations["lineage_edges"] = 2.0
    run.storage = Storage(baseline_data=1000, lineage_data=100 if lineage_on else 0)
    return run


def test_render_size_reports_overhead_and_verdicts() -> None:
    res = SizeResult(
        events=100,
        off=[_run(False, 1.0)] * 3,
        on=[_run(True, 1.0)] * 3,
        gold=[GoldResult("summary", 3.0, 7, 2048)],
    )
    text = render_size(res)
    assert "| **total** | **10.0** | **12.0** | **+20.0%** |" in text
    assert "Runtime overhead **+20.0%** against a 10% target: **missed**" in text
    assert "Storage overhead **+10.0%** against a 20% target: met" in text
    assert "| summary | 3.0 | 7 | 2.0 KiB |" in text


def test_hand_written_analysis_survives_regeneration(tmp_path: Path) -> None:
    doc = tmp_path / "doc.md"
    assert preserved_analysis(doc) == ""
    doc.write_text(f"generated\n\n{DOC_MARKER}\nmy notes\n", encoding="utf-8")
    assert preserved_analysis(doc) == "my notes\n"
