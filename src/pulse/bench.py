"""Reproducible benchmark: the same synthetic dataset, the same dbt project, one warehouse.

    pulse bench --warehouse duckdb --brands 15 --days 365 --repeats 5

Phases, in order: full refresh (dbt seed + run --full-refresh), dbt tests, one incremental
day (the lookback restated, then dbt run), representative queries, and reconciliation.
Every number in the output was measured in this run; a metric the engine does not report
is null, never estimated from another engine. Costs are estimates derived from measured
bytes (BigQuery on-demand) or measured execution time (Snowflake credits), with the prices
passed in, and are labelled as such.

Cloud warehouses are billable, so they run only with --allow-cloud. The run replaces bronze,
the registry and the marts of its target with synthetic data and does not put them back, so a
cloud target also has to be named in PULSE_INTEGRATION_CONFIRM, as for `pulse integration`.
The dataset is deterministic: the same --brands, --days and --end give the same rows on every
machine.
"""

from __future__ import annotations

import json
import os
import platform
import resource
import shutil
import statistics
import subprocess
import tempfile
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta
from importlib import metadata
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from pulse import cost
from pulse.config import REPO_ROOT
from pulse.ingest import run as ingest
from pulse.lake import Lake
from pulse.reconcile import Options, reconcile
from pulse.synthetic import SyntheticClient, synthetic_brands, write_registry
from pulse.warehouses import (
    DuckDBSession,
    QueryStats,
    Session,
    SnowflakeSession,
    confirm_target,
    open_session,
    target_identity,
)

CLOUD = ("bigquery", "snowflake")
LOOKBACK_DAYS = 3


@dataclass
class Phase:
    name: str
    wall_seconds: list[float] = field(default_factory=list)
    cpu_seconds: float | None = None  # this process only: meaningful for DuckDB, not clouds
    bytes_scanned: int | None = None
    bytes_billed: int | None = None
    warehouse_seconds: float | None = None  # execution time the warehouse reports
    estimated_usd: float | None = None
    notes: str = ""
    nodes: dict[str, float] = field(default_factory=dict)  # dbt model or test -> execution seconds

    def summary(self) -> dict[str, Any]:
        w = self.wall_seconds
        return asdict(self) | {
            "runs": len(w),
            "first_seconds": w[0] if w else None,
            "median_seconds": statistics.median(w) if w else None,
            "min_seconds": min(w) if w else None,
            "max_seconds": max(w) if w else None,
        }


@dataclass(frozen=True)
class Prices:
    bq_usd_per_tib: float = 6.25  # on-demand, US multi-region list price
    sf_usd_per_credit: float = 3.0  # depends on edition and region: pass your own
    sf_warehouse_size: str = "X-Small"
    sf_auto_suspend_seconds: int = 60  # infra/snowflake sets 60


def representative_queries(session: Session, end: date) -> dict[str, str]:
    """Portable SQL: no date functions that differ between engines, cutoffs as literals."""
    share = session.table_ref("gold", "fct_share_of_attention")
    daily = session.table_ref("gold", "fct_brand_daily")
    buzz = session.table_ref("gold", "fct_buzz_events")
    cutoff = (end - timedelta(days=30)).isoformat()
    return {
        "top_share_last_30_days": (
            f"select category, brand_id, avg(share_of_attention) as avg_share from {share} "
            f"where view_date > cast('{cutoff}' as date) "
            "group by category, brand_id order by category, avg_share desc, brand_id"
        ),
        "monthly_views_by_category": (
            "select category, extract(year from view_date) as y, extract(month from view_date) "
            f"as m, sum(views) as views from {daily} group by 1, 2, 3 order by 1, 2, 3"
        ),
        "buzz_events_per_brand": (
            f"select brand_id, count(*) as events, max(z_score) as max_z from {buzz} "
            "group by brand_id order by events desc, brand_id"
        ),
        "latest_week_over_week": (
            f"select brand_id, views_wow_change from {share} "
            f"where view_date = (select max(view_date) from {share}) order by brand_id"
        ),
    }


class Bench:
    def __init__(
        self,
        warehouse: str,
        brands: int,
        days: int,
        end: date,
        repeats: int,
        workdir: Path,
        prices: Prices,
    ):
        self.kind = warehouse.partition(":")[0]
        self.warehouse = warehouse
        self.brands, self.days, self.end, self.repeats = brands, days, end, repeats
        self.workdir, self.prices = workdir, prices
        self.project = workdir / "transform"
        self.registry = synthetic_brands(brands)
        self.lake_uri = (
            os.environ["PULSE_LAKE_URI"] if self.kind == "bigquery" else str(workdir / "lake")
        )
        self.duckdb_path = workdir / "warehouse.duckdb"
        self.phases: list[Phase] = []
        self.rows = 0
        self.sf_intervals: list[tuple[float, float]] = []
        self.sf_cloud_services = 0.0

    # -- setup -------------------------------------------------------------------------

    def prepare(self) -> None:
        """A private copy of the dbt project whose seed is the synthetic registry."""
        shutil.copytree(
            REPO_ROOT / "transform",
            self.project,
            ignore=shutil.ignore_patterns("target", "logs", "dbt_packages", ".user.yml"),
        )
        write_registry(self.registry, self.project / "seeds" / "brands.csv")
        os.environ.update(
            {
                "DBT_TARGET": self.kind,
                "PULSE_DUCKDB_PATH": str(self.duckdb_path),
                "PULSE_LAKE_URI": self.lake_uri,
            }
        )
        if self.kind == "bigquery":
            # dbt takes the project from the environment: it must be the confirmed one
            os.environ["GCP_PROJECT"] = target_identity(self.warehouse)
        self.ingest(self.end - timedelta(days=self.days), self.end - timedelta(days=1), version=0)

    def ingest(self, start: date, end: date, version: int) -> None:
        # version > 0 restates the last LOOKBACK_DAYS, as the real source does
        restate_from = end - timedelta(days=LOOKBACK_DAYS - 1)

        def adjust(article: str, day: date, views: int) -> int:
            return views + version if day >= restate_from else views

        summary = ingest(
            self.registry,
            SyntheticClient(adjust=adjust),
            Lake(self.lake_uri),
            start,
            end,
            max_workers=8,
            # The clock moves with every version, as _loaded_at does between real runs
            now=datetime(self.end.year, self.end.month, self.end.day, tzinfo=UTC)
            + timedelta(hours=version),
        )
        self.rows = max(self.rows, summary.rows)

    def load_snowflake(self, phase: str) -> None:
        if self.kind != "snowflake":
            return
        from pulse import snowflake_load
        from pulse.warehouses import snowflake_connection

        con = snowflake_connection(os.environ.get("SNOWFLAKE_LOADER_ROLE", "BRAND_PULSE_LOADER"))
        query_ids: list[str] = []
        try:
            timed = self.timed(
                phase,
                lambda: query_ids.extend(snowflake_load.load(con, self.lake_uri).query_ids),
            )
        finally:
            con.close()
        self.snowflake_history(timed, query_ids)

    # -- measurement -------------------------------------------------------------------

    def timed(self, name: str, fn: Callable[[], Any]) -> Phase:
        phase = Phase(name)
        cpu = time.process_time()
        started = time.perf_counter()
        fn()
        phase.wall_seconds.append(time.perf_counter() - started)
        phase.cpu_seconds = time.process_time() - cpu
        self.phases.append(phase)
        return phase

    def dbt(self, name: str, *args: str) -> Phase:
        from dbt.cli.main import dbtRunner

        results: list[Any] = []

        def invoke() -> None:
            res = dbtRunner().invoke(
                [
                    *args,
                    "--project-dir", str(self.project),
                    "--profiles-dir", str(self.project),
                    "--target-path", str(self.workdir / "target"),
                    "--log-path", str(self.workdir / "logs"),
                    "--quiet",
                ]
            )  # fmt: skip
            if not res.success:
                raise RuntimeError(f"dbt {' '.join(args)} failed: {res.exception or res.result}")
            results.extend(getattr(res.result, "results", []) or [])

        phase = self.timed(name, invoke)
        self.attribute_dbt_cost(phase, results)
        return phase

    def attribute_dbt_cost(self, phase: Phase, results: list[Any]) -> None:
        responses = [r.adapter_response or {} for r in results]
        phase.warehouse_seconds = sum(r.execution_time or 0 for r in results)
        phase.nodes = {
            r.node.name: round(r.execution_time or 0, 3)
            for r in results
            if getattr(r.node, "resource_type", None) in ("model", "seed", "test")
        }
        if self.kind == "bigquery":
            phase.bytes_scanned = sum(int(r.get("bytes_processed") or 0) for r in responses)
            phase.bytes_billed = sum(int(r.get("bytes_billed") or 0) for r in responses)
            phase.estimated_usd = self.bigquery_usd(phase.bytes_billed)
        elif self.kind == "snowflake":
            ids = [r["query_id"] for r in responses if r.get("query_id")]
            self.snowflake_history(phase, ids)

    def bigquery_usd(self, bytes_billed: int | None) -> float | None:
        return cost.bigquery_usd(bytes_billed, self.prices.bq_usd_per_tib)

    def snowflake_history(self, phase: Phase, query_ids: list[str]) -> None:
        """Queries as Snowflake recorded them; billed time rebuilt by pulse.cost.

        dbt, the loader and each benchmark query ran in sessions of their own, all as this
        user: query_history_by_session would search only the session asking.
        """
        if not query_ids:
            return
        session = open_session("snowflake")
        quoted = ", ".join(f"'{q}'" for q in query_ids)
        table, _ = session.query(
            "select query_id, date_part(epoch_millisecond, start_time) / 1000 as started, "
            "date_part(epoch_millisecond, end_time) / 1000 as ended, bytes_scanned, "
            "credits_used_cloud_services as cloud_services, warehouse_size "
            "from table(information_schema.query_history_by_user(result_limit => 10000)) "
            f"where query_id in ({quoted})"
        )
        session.close()
        rows = [{k.lower(): v for k, v in r.items()} for r in table.to_pylist()]
        if missing := set(query_ids) - {r["query_id"] for r in rows}:
            # Without this a query Snowflake does not list would simply cost nothing
            raise RuntimeError(
                f"{phase.name}: {len(missing)} of {len(set(query_ids))} queries are not in "
                f"Snowflake's query history, no cost can be estimated: {sorted(missing)[:3]}"
            )
        # Only queries that ran on the warehouse resume it; metadata answers do not
        intervals = [(float(r["started"]), float(r["ended"])) for r in rows if r["warehouse_size"]]
        self.sf_intervals += intervals
        self.sf_cloud_services += sum(float(r["cloud_services"] or 0) for r in rows)
        estimate = cost.snowflake_estimate(
            intervals,
            self.prices.sf_warehouse_size,
            self.prices.sf_usd_per_credit,
            self.prices.sf_auto_suspend_seconds,
            cloud_services_credits=sum(float(r["cloud_services"] or 0) for r in rows),
        )
        phase.bytes_scanned = sum(int(r["bytes_scanned"] or 0) for r in rows)
        phase.warehouse_seconds = estimate.execution_seconds
        phase.estimated_usd = estimate.estimated_usd
        billed = (
            f"billed {estimate.billed_seconds:.0f} s over {estimate.resumes} resume(s) if the "
            "warehouse was suspended when the phase began; the run total is in snowflake_estimate"
        )
        phase.notes = f"{phase.notes}; {billed}" if phase.notes else billed

    def queries(self) -> None:
        probe = open_session_for(self)
        queries = representative_queries(probe, self.end)
        probe.close()
        for name, sql in queries.items():
            phase = Phase(f"query:{name}")
            stats: list[QueryStats] = []
            for _ in range(self.repeats):
                # A fresh session per run, result cache off where the engine has one
                session = open_session_for(self, use_cache=False)
                _, s = session.query(sql)
                session.close()
                stats.append(s)
                phase.wall_seconds.append(s.seconds)
            if self.kind == "bigquery":
                phase.bytes_scanned = stats[-1].bytes_scanned
                phase.bytes_billed = sum(s.bytes_billed or 0 for s in stats)
                phase.estimated_usd = self.bigquery_usd(phase.bytes_billed)
                phase.notes = "bytes_billed and cost summed over all runs"
            elif self.kind == "snowflake":
                self.snowflake_history(phase, [s.query_id for s in stats if s.query_id])
            else:
                phase.notes = "first run reads cold OS caches; later runs are warm"
            self.phases.append(phase)

    def reconciliation(self) -> None:
        query_ids: list[str] = []

        def run_reconcile(mode: str) -> None:
            left, right = open_session_for(self), open_session_for(self)
            report = reconcile(left, right, options=Options(mode=mode))
            left.close()
            right.close()
            query_ids[:] = [
                q for s in (left, right) if isinstance(s, SnowflakeSession) for q in s.query_ids
            ]
            if not report.ok:
                raise RuntimeError(f"self-reconciliation failed: {report.failures()}")

        # reconcile_self keeps its name and full mode, so results stay comparable over time
        phase = self.timed("reconcile_self", lambda: run_reconcile("full"))
        phase.notes = "full mode: all reconciled tables pulled twice and compared locally"
        self.snowflake_history(phase, query_ids)
        phase = self.timed("reconcile_hierarchical", lambda: run_reconcile("hierarchical"))
        phase.notes = "hierarchical mode: partition profiles only, as the tables agree"
        self.snowflake_history(phase, query_ids)

    # -- driver ------------------------------------------------------------------------

    def run(self) -> dict[str, Any]:
        self.prepare()
        self.load_snowflake("load_full")
        self.dbt("seed", "seed", "--full-refresh")
        self.dbt("full_refresh", "run", "--full-refresh")
        self.dbt("tests", "test")
        self.ingest(self.end - timedelta(days=LOOKBACK_DAYS), self.end, version=1)
        self.load_snowflake("load_incremental")
        self.dbt("incremental", "run")
        self.queries()
        self.reconciliation()
        return self.result()

    def result(self) -> dict[str, Any]:
        lake_bytes = rows = None
        if "://" not in self.lake_uri:
            files = list(Path(self.lake_uri).rglob("*.parquet"))
            lake_bytes = sum(f.stat().st_size for f in files)
            rows = sum(pq.read_metadata(f).num_rows for f in files)
        return {
            "measured": True,
            "measured_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "warehouse": self.kind,
            "dataset": {
                "brands": self.brands,
                "days": self.days,
                "end": self.end.isoformat(),
                "rows_in_lake": rows if rows is not None else self.rows,
                "lake_bytes": lake_bytes,
            },
            "repeats": self.repeats,
            "environment": environment(),
            "prices": asdict(self.prices) if self.kind in CLOUD else None,
            "peak_rss_mb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**20
            if platform.system() == "Darwin"
            else resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**10,
            "phases": [p.summary() for p in self.phases],
            "snowflake_estimate": (
                cost.snowflake_estimate(
                    self.sf_intervals,
                    self.prices.sf_warehouse_size,
                    self.prices.sf_usd_per_credit,
                    self.prices.sf_auto_suspend_seconds,
                    cloud_services_credits=self.sf_cloud_services,
                ).as_dict()
                if self.kind == "snowflake"
                else None
            ),
        }


def open_session_for(bench: Bench, use_cache: bool = True) -> Session:
    if bench.kind == "duckdb":
        return DuckDBSession(str(bench.duckdb_path), read_only=False)
    return open_session(bench.warehouse, use_cache=use_cache)


def environment() -> dict[str, Any]:
    def version(pkg: str) -> str | None:
        try:
            return metadata.version(pkg)
        except metadata.PackageNotFoundError:
            return None

    try:
        sha = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        # uncommitted changes make the sha alone an incomplete description of the code
        dirty = bool(
            subprocess.run(
                ["git", "status", "--porcelain", "--", "src", "transform"],
                cwd=REPO_ROOT,
                capture_output=True,
                text=True,
                check=True,
            ).stdout.strip()
        )
    except (OSError, subprocess.CalledProcessError):
        sha, dirty = None, None
    return {
        "git_sha": sha,
        "git_dirty": dirty,
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "python": platform.python_version(),
        "packages": {
            p: version(p)
            for p in ("dbt-core", "dbt-duckdb", "dbt-bigquery", "dbt-snowflake", "duckdb")
        },
    }


def to_markdown(result: dict[str, Any]) -> str:
    d = result["dataset"]
    lines = [
        f"### {result['warehouse']}: {d['brands']} brands x {d['days']} days "
        f"({d['rows_in_lake']} rows), {result['repeats']} query repeats",
        "",
        f"Measured {result['measured_at']} on {result['environment']['platform']}, "
        f"{result['environment']['cpu_count']} CPUs, git {result['environment']['git_sha']}.",
        "",
        "| phase | median s | first s | min s | max s | warehouse s | bytes scanned | est. USD |",
        "|---|---|---|---|---|---|---|---|",
    ]

    def fmt(v: Any, digits: int = 3) -> str:
        if v is None:
            return "n/a"
        return f"{v:.{digits}f}" if isinstance(v, float) else str(v)

    for p in result["phases"]:
        lines.append(
            f"| {p['name']} | {fmt(p['median_seconds'])} | {fmt(p['first_seconds'])} | "
            f"{fmt(p['min_seconds'])} | {fmt(p['max_seconds'])} | {fmt(p['warehouse_seconds'])} | "
            f"{fmt(p['bytes_scanned'])} | {fmt(p['estimated_usd'], 6)} |"
        )
    return "\n".join(lines) + "\n"


def run_bench(
    warehouse: str,
    brands: int,
    days: int,
    end: date,
    repeats: int,
    out_dir: Path,
    allow_cloud: bool,
    prices: Prices,
    keep_workdir: bool = False,
) -> dict[str, Any]:
    kind = warehouse.partition(":")[0]
    if kind not in ("duckdb", *CLOUD):
        raise ValueError(f"unknown warehouse {warehouse!r}")
    if kind in CLOUD and not allow_cloud:
        raise SystemExit(
            f"{kind} is billable: pass --allow-cloud to run it (see docs/benchmarks.md first)"
        )
    if kind == "bigquery" and not os.environ.get("PULSE_LAKE_URI", "").startswith("gs://"):
        raise SystemExit("bigquery bench needs PULSE_LAKE_URI=gs://<bench bucket> (external table)")
    if kind in CLOUD:
        action = "replace bronze, the registry and the marts with synthetic data in"
        if kind == "bigquery":
            action = f"write synthetic files into {os.environ['PULSE_LAKE_URI']} and {action}"
        confirm_target(kind, target_identity(warehouse), action)
    workdir = Path(tempfile.mkdtemp(prefix=f"pulse-bench-{kind}-"))
    try:
        result = Bench(warehouse, brands, days, end, repeats, workdir, prices).run()
    finally:
        if not keep_workdir:
            shutil.rmtree(workdir, ignore_errors=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = f"{kind}-{brands}b-{days}d"
    (out_dir / f"{stem}.json").write_text(json.dumps(result, indent=2, default=str) + "\n")
    (out_dir / f"{stem}.md").write_text(to_markdown(result))
    return result
