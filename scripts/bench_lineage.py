"""Measure what row-level lineage costs: runtime and storage, lineage off vs on.

Each arm is a full, throwaway run (own ``LAKEHOUSE_ROOT``) of the demo's real
steps as subprocesses: cdc_simulate, batch_landing, bronze_stream,
bronze_copy_into, silver_historize, plus ``lineage_edges`` when lineage is on.
Arms alternate (off, on, off, on, ...) so cache and thermal drift hit both
equally; the median of ``--repeats`` runs is reported.

Not measured (cannot run in every environment, and identical in both arms):
the Scala gold job, dbt, DQ and the observability report. Gold *lineage* is
measured separately, over gold produced by the tested Python port
(``tests/gold_reference.py``), per aggregation strategy; producing that gold is
untimed and its table is excluded from every storage figure.

Run: ``make bench-lineage`` (``uv run python -m scripts.bench_lineage``).
Wall-clock numbers are indicative, not deterministic; the data is seeded.
"""

from __future__ import annotations

import argparse
import contextlib
import importlib.metadata
import os
import platform
import shutil
import statistics
import sys
import tempfile
import time
import uuid
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from pyspark.sql import functions as F

from lineage.gold import GOLD_TABLE
from orchestration.demo import Step, build_steps, run_step
from pipelines.common.config import load_config
from pipelines.common.session import get_spark
from tests.lineage_helpers import write_gold

SEED = 42
CORRUPT_PCT = "2"
# Throwaway value for synthetic benchmark data; not a secret.
PEPPER = "bench-pepper-0123456789-abcdefghijklmnop"
STRATEGIES = ("summary", "sampled", "full")
BASE_STEPS = (
    "cdc_simulate",
    "batch_landing",
    "bronze_stream",
    "bronze_copy_into",
    "silver_historize",
)
LINEAGE_STEP = "lineage_edges"
DOC_MARKER = "<!-- analysis: hand-written below this line is preserved on regeneration -->"
TARGET_RUNTIME_PCT = 10.0
TARGET_STORAGE_PCT = 20.0


# -- pure helpers (unit-tested) ------------------------------------------------
def median(values: Sequence[float]) -> float:
    return statistics.median(values)


def pct(base: float, other: float) -> float:
    """Percentage change from ``base`` to ``other`` (0 when base is 0)."""
    return 0.0 if base == 0 else (other - base) / base * 100.0


@dataclass(frozen=True)
class Storage:
    """Bytes on disk under a lakehouse root, split by table group and file kind."""

    baseline_data: int = 0
    baseline_log: int = 0
    lineage_data: int = 0
    lineage_log: int = 0

    @property
    def baseline(self) -> int:
        return self.baseline_data + self.baseline_log

    @property
    def lineage(self) -> int:
        return self.lineage_data + self.lineage_log

    @property
    def total(self) -> int:
        return self.baseline + self.lineage

    @property
    def data_only(self) -> int:
        return self.baseline_data + self.lineage_data


def measure_storage(lakehouse_root: Path) -> Storage:
    """Sum file sizes; ``lineage/`` is the lineage group, ``_delta_log`` the log kind."""
    sums = {"baseline_data": 0, "baseline_log": 0, "lineage_data": 0, "lineage_log": 0}
    for path in lakehouse_root.rglob("*"):
        if not path.is_file():
            continue
        parts = path.relative_to(lakehouse_root).parts
        group = "lineage" if parts[0] == "lineage" else "baseline"
        kind = "log" if "_delta_log" in parts else "data"
        sums[f"{group}_{kind}"] += path.stat().st_size
    return Storage(**sums)


def fmt_bytes(n: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB"):
        if abs(n) < 1024 or unit == "GiB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} GiB"


def verdict(value_pct: float, target_pct: float) -> str:
    return "met" if value_pct < target_pct else "**missed**"


# -- running an arm ------------------------------------------------------------
@dataclass
class ArmRun:
    events: int
    lineage_on: bool
    root: Path
    durations: dict[str, float] = field(default_factory=dict)
    storage: Storage = field(default_factory=Storage)

    @property
    def total_s(self) -> float:
        return sum(self.durations.values())


@contextlib.contextmanager
def patched_env(**values: str) -> Iterator[None]:
    old = {k: os.environ.get(k) for k in values}
    os.environ.update(values)
    load_config.cache_clear()  # load_config is cached; the root override must be re-read
    try:
        yield
    finally:
        load_config.cache_clear()
        for key, value in old.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def lakehouse_path(root: Path) -> Path:
    with patched_env(LAKEHOUSE_ROOT=str(root)):
        return load_config().storage.lakehouse_root


def arm_env(root: Path, lineage_on: bool, **extra: str) -> dict[str, str]:
    env = {
        **os.environ,
        "LAKEHOUSE_ROOT": str(root),
        "LAKEHOUSE_RUN_ID": f"bench-{uuid.uuid4().hex[:8]}",
        "LAKEHOUSE_LINEAGE": "on" if lineage_on else "off",
        **extra,
    }
    if lineage_on:
        env["LINEAGE_PEPPER"] = PEPPER
    return env


def run_steps(steps: Sequence[Step], root: Path, env: dict[str, str]) -> dict[str, float]:
    log_dir = root / "bench-logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    durations: dict[str, float] = {}
    for step in steps:
        outcome = run_step(step, log_dir, env)
        if outcome.status != "success":
            raise RuntimeError(f"benchmark step {step.name} failed:\n{outcome.tail}")
        durations[step.name] = outcome.duration_s
    return durations


def select_steps(events: int, names: Sequence[str]) -> list[Step]:
    with patched_env(LAKEHOUSE_LINEAGE="on"):  # build every step, then pick by name
        by_name = {s.name: s for s in build_steps(events, SEED, CORRUPT_PCT)}
    return [by_name[n] for n in names]


def run_arm(events: int, lineage_on: bool, workdir: Path) -> ArmRun:
    root = Path(tempfile.mkdtemp(prefix="arm-", dir=workdir))
    names = [*BASE_STEPS, *([LINEAGE_STEP] if lineage_on else [])]
    run = ArmRun(events=events, lineage_on=lineage_on, root=root)
    run.durations = run_steps(select_steps(events, names), root, arm_env(root, lineage_on))
    run.storage = measure_storage(lakehouse_path(root))
    return run


# -- gold lineage per strategy ---------------------------------------------------
@dataclass(frozen=True)
class GoldResult:
    strategy: str
    seconds: float
    edges: int
    bytes_added: int


def gold_arm(source: ArmRun, strategy: str, workdir: Path) -> GoldResult:
    """Copy a lineage-on arm, build gold with the Python port, time `lineage gold`."""
    root = Path(tempfile.mkdtemp(prefix=f"gold-{strategy}-", dir=workdir))
    shutil.copytree(source.root, root, dirs_exist_ok=True)
    with patched_env(LAKEHOUSE_ROOT=str(root), LAKEHOUSE_LINEAGE="on", LINEAGE_PEPPER=PEPPER):
        config = load_config()
        spark = get_spark("bench-gold", config)
        write_gold(spark, config)
    lake = lakehouse_path(root)
    before = measure_storage(lake).lineage
    env = arm_env(root, True, LINEAGE_AGG_STRATEGY=strategy)
    step = Step("lineage_gold", [sys.executable, "-m", "lineage", "gold"])
    seconds = run_steps([step], root, env)["lineage_gold"]
    after = measure_storage(lake).lineage
    edges = (
        get_spark("bench-gold", load_config())
        .read.format("delta")
        .load(str(lake / "lineage" / "row_edges"))
        .filter(F.col("target_table") == GOLD_TABLE)
        .count()
    )
    shutil.rmtree(root, ignore_errors=True)
    return GoldResult(strategy, seconds, edges, after - before)


# -- reporting -------------------------------------------------------------------
@dataclass
class SizeResult:
    events: int
    off: list[ArmRun]
    on: list[ArmRun]
    gold: list[GoldResult]


def step_medians(runs: Sequence[ArmRun]) -> dict[str, float]:
    names = list(runs[0].durations)
    return {n: median([r.durations[n] for r in runs if n in r.durations]) for n in names}


def render_size(res: SizeResult) -> str:
    off_m, on_m = step_medians(res.off), step_medians(res.on)
    off_total = median([r.total_s for r in res.off])
    on_total = median([r.total_s for r in res.on])
    runtime_pct = pct(off_total, on_total)
    off_s = res.off[len(res.off) // 2].storage
    on_s = res.on[len(res.on) // 2].storage
    store_pct = pct(off_s.total, on_s.total)
    data_pct = pct(off_s.data_only, on_s.data_only)
    lines = [
        f"### {res.events:,} events ({len(res.off)} repeats per arm, median)",
        "",
        "| step | off (s) | on (s) | change |",
        "|---|---:|---:|---:|",
    ]
    for name in off_m:
        lines.append(
            f"| {name} | {off_m[name]:.1f} | {on_m[name]:.1f} | "
            f"{pct(off_m[name], on_m[name]):+.1f}% |"
        )
    lines.append(f"| `{LINEAGE_STEP}` (lineage only) | — | {on_m[LINEAGE_STEP]:.1f} | — |")
    lines += [
        f"| **total** | **{off_total:.1f}** | **{on_total:.1f}** | **{runtime_pct:+.1f}%** |",
        "",
        f"Runtime overhead **{runtime_pct:+.1f}%** against a {TARGET_RUNTIME_PCT:.0f}% target: "
        f"{verdict(runtime_pct, TARGET_RUNTIME_PCT)}. Run-to-run spread of the on arm: "
        f"{min(r.total_s for r in res.on):.1f} to {max(r.total_s for r in res.on):.1f} s.",
        "",
        "| storage | off | on | change |",
        "|---|---:|---:|---:|",
        f"| baseline tables (bronze, silver, observability) | {fmt_bytes(off_s.baseline)} | "
        f"{fmt_bytes(on_s.baseline)} | {pct(off_s.baseline, on_s.baseline):+.1f}% |",
        f"| lineage tables (`lineage/`) | — | {fmt_bytes(on_s.lineage)} | — |",
        f"| **total** | **{fmt_bytes(off_s.total)}** | **{fmt_bytes(on_s.total)}** | "
        f"**{store_pct:+.1f}%** |",
        f"| total, data files only (no `_delta_log`) | {fmt_bytes(off_s.data_only)} | "
        f"{fmt_bytes(on_s.data_only)} | {data_pct:+.1f}% |",
        "",
        f"Storage overhead **{store_pct:+.1f}%** against a {TARGET_STORAGE_PCT:.0f}% target: "
        f"{verdict(store_pct, TARGET_STORAGE_PCT)}.",
        "",
        "Gold lineage (gold built by the Python port; one edge-building run per strategy):",
        "",
        "| strategy | `lineage gold` (s) | gold edges | edge storage added |",
        "|---|---:|---:|---:|",
    ]
    for g in res.gold:
        lines.append(
            f"| {g.strategy} | {g.seconds:.1f} | {g.edges:,} | {fmt_bytes(g.bytes_added)} |"
        )
    return "\n".join(lines)


def environment() -> list[str]:
    def ver(pkg: str) -> str:
        return importlib.metadata.version(pkg)

    return [
        f"- platform: {platform.platform()}, {os.cpu_count()} CPUs, "
        f"Python {platform.python_version()}",
        f"- pyspark {ver('pyspark')}, delta-spark {ver('delta-spark')}, seed {SEED}, "
        f"corrupt {CORRUPT_PCT}%",
        "- Spark runs `local[2]`; every step is its own JVM (as in `make demo`)",
    ]


def render_doc(results: Sequence[SizeResult], repeats: int, preserved: str) -> str:
    head = [
        "# Lineage overhead benchmark",
        "",
        "Generated by `make bench-lineage` (`scripts/bench_lineage.py`). Targets from the brief:",
        f"runtime < {TARGET_RUNTIME_PCT:.0f}% and storage < {TARGET_STORAGE_PCT:.0f}% over the "
        "same pipeline without lineage. Numbers are reported as measured; targets are not tuned.",
        "",
        "## Method",
        "",
        "- Each arm is a fresh run in a throwaway `LAKEHOUSE_ROOT` of the demo's real steps "
        "(`cdc_simulate`, `batch_landing`, `bronze_stream`, `bronze_copy_into`, "
        "`silver_historize`); the lineage arm adds `lineage_edges` and "
        "`LAKEHOUSE_LINEAGE=on`.",
        f"- Arms alternate off/on for {repeats} repeats; the table shows the median.",
        "- Storage is bytes on disk under the lakehouse root (data files, `_change_data` and "
        "`_delta_log`), baseline vs `lineage/`.",
        "- **Excluded:** the Scala gold job, dbt, DQ suites and the observability report "
        "(cannot run in every environment; identical in both arms). Gold lineage is measured "
        "per strategy over gold built by the tested Python port, and its table is excluded "
        "from the storage comparison above.",
        "- Wall-clock times are indicative: the data is seeded, the machine is not.",
        "",
        "## Environment",
        "",
        *environment(),
        "",
        "## Results",
        "",
    ]
    body = "\n\n".join(render_size(r) for r in results)
    return "\n".join(head) + body + f"\n\n{DOC_MARKER}\n{preserved}"


def preserved_analysis(doc: Path) -> str:
    if doc.exists():
        text = doc.read_text(encoding="utf-8")
        if DOC_MARKER in text:
            return text.split(DOC_MARKER, 1)[1].lstrip("\n")
    return ""


# -- main ------------------------------------------------------------------------
def run_size(events: int, repeats: int, workdir: Path) -> SizeResult:
    off: list[ArmRun] = []
    on: list[ArmRun] = []
    for i in range(repeats):
        for lineage_on in (False, True):
            print(
                f"[{events} events] repeat {i + 1}/{repeats} "
                f"lineage={'on' if lineage_on else 'off'}",
                flush=True,
            )
            started = time.monotonic()
            run = run_arm(events, lineage_on, workdir)
            print(
                f"    {run.total_s:.1f}s of steps ({time.monotonic() - started:.0f}s wall)",
                flush=True,
            )
            (on if lineage_on else off).append(run)
            if not lineage_on or i < repeats - 1:
                shutil.rmtree(run.root, ignore_errors=True)
    last_on = on[-1]
    gold = [gold_arm(last_on, s, workdir) for s in STRATEGIES]
    shutil.rmtree(last_on.root, ignore_errors=True)
    return SizeResult(events=events, off=off, on=on, gold=gold)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0] if __doc__ else None)
    parser.add_argument("--events", type=int, nargs="+", default=[2000, 20000])
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--write-doc", type=Path, help="write the markdown report here")
    args = parser.parse_args(argv)

    workdir = Path(tempfile.mkdtemp(prefix="lineage-bench-"))
    try:
        results = [run_size(n, args.repeats, workdir) for n in args.events]
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    doc = render_doc(
        results, args.repeats, preserved_analysis(args.write_doc) if args.write_doc else ""
    )
    print("\n" + doc)
    if args.write_doc:
        args.write_doc.parent.mkdir(parents=True, exist_ok=True)
        args.write_doc.write_text(doc, encoding="utf-8")
        print(f"\nwrote {args.write_doc}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
