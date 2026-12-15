"""Benchmark of the reconciliation modes: full against hierarchical, on DuckDB.

    pulse bench-reconcile --brands 500 --days 730 --repeats 3

Builds the synthetic warehouse once, makes two copies - identical, and with a known set of
corruptions - and runs `pulse reconcile` in a fresh process for each mode and case, so the
wall time and the peak memory (`os.wait4` rusage of that child alone) belong to one run.
An empty child that only imports the same modules is measured too: its numbers are the
fixed cost to subtract.

Both sides are local DuckDB files, so the numbers measure the comparison itself and the
rows a mode moves into Python, not network transfer: on a cloud warehouse the rows fetched
column is the one that scales with the bill and the wait.
"""

from __future__ import annotations

import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb

from pulse.bench import Bench, Prices, environment

# Deterministic corruptions: each names the rows it touches by position in key order, so
# every run of the same size corrupts the same rows.
CORRUPTIONS = (
    ("gold.fct_brand_daily", "update {t} set views = views + 1 where rowid in ({rows})", 3),
    (
        "gold.fct_share_of_attention",
        "update {t} set share_of_attention = share_of_attention * 1.01 where rowid in ({rows})",
        1,
    ),
    ("gold.fct_buzz_events", "delete from {t} where rowid in ({rows})", 1),
    ("config.brands", "update {t} set category = 'other' where rowid in ({rows})", 1),
)
IMPORTS = "import duckdb, pyarrow, pulse.reconcile, pulse.warehouses, pulse.cli"


def build(workdir: Path, brands: int, days: int, end: date) -> Path:
    """The synthetic warehouse, built by dbt in a subprocess so no handle stays open here."""
    bench = Bench("duckdb", brands, days, end, 1, workdir, Prices())
    bench.prepare()
    dbt = str(Path(sys.executable).with_name("dbt"))
    for args in (["seed", "--full-refresh"], ["run", "--full-refresh"]):
        subprocess.run(
            [dbt, *args, "--project-dir", str(bench.project), "--profiles-dir", str(bench.project)],
            check=True,
            capture_output=True,
        )
    return bench.duckdb_path


def corrupt(path: Path) -> list[str]:
    con = duckdb.connect(str(path))
    done = []
    for table, statement, n in CORRUPTIONS:
        (total,) = con.execute(f"select count(*) from {table}").fetchone() or (0,)
        if total == 0:
            continue
        # rows spread over the table: positions total/(n+1), 2*total/(n+1), ...
        positions = [total * (i + 1) // (n + 1) for i in range(n)]
        rowids = [
            r[0]
            for r in con.execute(
                f"select rowid from (select rowid, row_number() over (order by "
                f"{'brand_id' if table == 'config.brands' else 'view_date, brand_id'}) - 1 as pos "
                f"from {table}) where pos in ({', '.join(map(str, positions))})"
            ).fetchall()
        ]
        con.execute(statement.format(t=table, rows=", ".join(map(str, rowids))))
        done.append(f"{table} {statement.split()[0]} x{n}")
    con.close()
    return done


def measure(cmd: list[str]) -> tuple[float, float, int]:
    """Wall seconds, peak RSS in MB and exit code of one child process."""
    started = time.perf_counter()
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    _, status, usage = os.wait4(proc.pid, 0)
    wall = time.perf_counter() - started
    rss = usage.ru_maxrss / (2**20 if platform.system() == "Darwin" else 2**10)
    return wall, rss, os.waitstatus_to_exitcode(status)


def found_keys(report: dict[str, Any]) -> list[str]:
    keys = []
    for t in report["tables"]:
        for c in t["checks"]:
            if c["name"] in ("missing_rows", "values") and not c["ok"]:
                for row in c["sample"]:
                    key = ", ".join(f"{k}={row[k]}" for k in ("brand_id", "view_date") if k in row)
                    keys.append(f"{t['table']} {key}")
    return sorted(set(keys))


def run_bench_reconcile(brands: int, days: int, end: date, repeats: int, out: Path) -> Path:
    workdir = Path(tempfile.mkdtemp(prefix="pulse-bench-reconcile-"))
    try:
        left = build(workdir, brands, days, end)
        same, broken = workdir / "same.duckdb", workdir / "broken.duckdb"
        shutil.copy(left, same)
        shutil.copy(left, broken)
        corruptions = corrupt(broken)
        (rows,) = duckdb.connect(str(left), read_only=True).execute(
            "select count(*) from gold.fct_brand_daily"
        ).fetchone() or (0,)

        baseline = [measure([sys.executable, "-c", IMPORTS]) for _ in range(repeats)]
        runs: list[dict[str, Any]] = []
        for case, right in (("identical", same), ("corrupted", broken)):
            for mode in ("full", "hierarchical"):
                report_path = workdir / f"{case}-{mode}.json"
                cmd = [
                    sys.executable, "-m", "pulse.cli", "reconcile", f"duckdb:{left}",
                    f"duckdb:{right}", "--mode", mode, "--json", str(report_path),
                ]  # fmt: skip
                samples = [measure(cmd) for _ in range(repeats)]
                report = json.loads(report_path.read_text())
                runs.append(
                    {
                        "case": case,
                        "mode": mode,
                        "wall_seconds": [round(s[0], 3) for s in samples],
                        "peak_rss_mb": [round(s[1]) for s in samples],
                        "exit_codes": sorted({s[2] for s in samples}),
                        "ok": report["ok"],
                        "rows_fetched": sum(t["rows_fetched"] for t in report["tables"]),
                        # From the last repeat: where the time goes, table by table
                        "table_seconds": {t["table"]: t["seconds"] for t in report["tables"]},
                        "failing_checks": [
                            f"{t['table']}.{c['name']}"
                            for t in report["tables"]
                            for c in t["checks"]
                            if not c["ok"]
                        ],
                        "found_keys": found_keys(report),
                    }
                )
        result = {
            "measured": True,
            "measured_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "dataset": {"brands": brands, "days": days, "fct_brand_daily_rows": rows},
            "repeats": repeats,
            "environment": environment(),
            "corruptions": corruptions,
            "baseline": {
                "what": "child process that only imports the modules",
                "wall_seconds": statistics.median(b[0] for b in baseline),
                "peak_rss_mb": statistics.median(b[1] for b in baseline),
            },
            "runs": runs,
            "accuracy": accuracy(runs),
        }
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    out.mkdir(parents=True, exist_ok=True)
    stem = out / f"reconcile-duckdb-{brands}b-{days}d"
    stem.with_suffix(".json").write_text(json.dumps(result, indent=2, default=str) + "\n")
    stem.with_suffix(".md").write_text(to_markdown(result))
    return stem.with_suffix(".md")


def accuracy(runs: list[dict[str, Any]]) -> dict[str, bool]:
    """Does hierarchical mode reach full mode's verdict and name the same rows?"""
    by = {(r["case"], r["mode"]): r for r in runs}
    return {
        case: by[(case, "full")]["ok"] == by[(case, "hierarchical")]["ok"]
        and by[(case, "full")]["found_keys"] == by[(case, "hierarchical")]["found_keys"]
        for case in ("identical", "corrupted")
    }


def to_markdown(r: dict[str, Any]) -> str:
    d, b = r["dataset"], r["baseline"]
    lines = [
        f"### reconcile, duckdb: {d['brands']} brands x {d['days']} days "
        f"({d['fct_brand_daily_rows']} rows in fct_brand_daily), {r['repeats']} repeats",
        "",
        f"Measured {r['measured_at']}, git {r['environment']['git_sha']}. Import-only child: "
        f"{b['wall_seconds']:.3f} s, {b['peak_rss_mb']:.0f} MB.",
        "",
        "| case | mode | median s | peak RSS MB | rows fetched | verdict | keys found |",
        "|---|---|---|---|---|---|---|",
    ]
    for run in r["runs"]:
        lines.append(
            f"| {run['case']} | {run['mode']} | {statistics.median(run['wall_seconds']):.3f} | "
            f"{statistics.median(run['peak_rss_mb']):.0f} | {run['rows_fetched']} | "
            f"{'pass' if run['ok'] else 'fail'} | {len(run['found_keys'])} |"
        )
    tables = list(r["runs"][0].get("table_seconds", {}))
    if tables:
        lines += [
            "",
            "Seconds per table (last repeat): " + ", ".join(tables) + ".",
            "",
            "| case | mode | " + " | ".join(t.split(".")[-1] for t in tables) + " |",
            "|---|---|" + "---|" * len(tables),
        ]
        for run in r["runs"]:
            secs = run.get("table_seconds", {})
            lines.append(
                f"| {run['case']} | {run['mode']} | "
                + " | ".join(f"{secs.get(t, 0):.3f}" for t in tables)
                + " |"
            )
    lines += [
        "",
        "Hierarchical matches full (verdict and rows named): "
        + ", ".join(f"{k} {'yes' if v else 'no'}" for k, v in r["accuracy"].items())
        + ". Corruptions: "
        + "; ".join(r["corruptions"])
        + ".",
    ]
    return "\n".join(lines) + "\n"
