"""End-to-end verification of a warehouse against the DuckDB reference build.

    pulse integration --warehouse duckdb                      # rehearsal: free, runs in CI
    PULSE_INTEGRATION_CONFIRM=BRAND_PULSE_DEV pulse integration --warehouse snowflake
    PULSE_INTEGRATION_CONFIRM=<project> PULSE_INTEGRATION_GCS=gs://<bucket>/ci \\
        pulse integration --warehouse bigquery:<project>

A small deterministic synthetic lake (12 brands x 60 days) is built into DuckDB and into the
target, and the two must agree - in full and in hierarchical reconciliation - after each step:

    full_refresh   load the lake, dbt build --full-refresh
    correction     the source restates its last days; load, dbt build (incremental): parity,
                   and the target's profiles change on exactly the restated days
    repeat         load and build again with no new data: parity, profiles unchanged
    failure        a dbt build that fails at its first mart (an impossible lookback) leaves the
                   marts unchanged; on Snowflake also a load that fails before COMMIT leaves
                   bronze unchanged; on BigQuery also a build refused by maximum_bytes_billed
    recovery       the next normal load and build: parity again

The target must be an isolated development database or project: the run drops what it
built when it ends (also after a failure, unless --keep), so it refuses to start unless
PULSE_INTEGRATION_CONFIRM names the target - the Snowflake database, the GCP project, or the
path given as duckdb:<path> when that file already exists.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from pulse import profile as pf
from pulse.bench import LOOKBACK_DAYS, Bench, Prices
from pulse.lake import PAGEVIEWS_SCHEMA
from pulse.reconcile import (
    SPECS,
    Check,
    Options,
    TableSpec,
    _partition_reasons,
    _plans,
    _probe,
    _profiles,
    reconcile,
)
from pulse.warehouses import (
    DuckDBSession,
    Session,
    confirm_target,
    open_session,
    target_identity,
)

log = logging.getLogger(__name__)

BRANDS, DAYS, END = 12, 60, date(2026, 11, 30)
Profile = dict[int, dict[str, Any]]
MARTS = [s for s in SPECS if s.schema == "gold"]
# A lookback no date can hold: a number, so the project still parses and the first mart is
# what fails. The staging test that uses the variable too would fail before it
BROKEN_BUILD = [
    "--vars", '{"lookback_days": 1000000000000}',
    "--exclude", "assert_active_brands_are_current",
]  # fmt: skip
FIRST_MART_ERROR = "ERROR creating sql incremental model gold.fct_brand_daily"
BQ_TYPES = {"string": "STRING", "date32[day]": "DATE", "int64": "INT64"}


@dataclass
class Step:
    name: str
    ok: bool
    seconds: float
    detail: list[str] = field(default_factory=list)


class Target:
    """Where the lake is published and dbt builds, besides the reference."""

    def __init__(self, spec: str, workdir: Path):
        self.spec, self.workdir = spec, workdir
        self.kind, _, location = spec.partition(":")
        self.run_id = uuid.uuid4().hex[:8]
        if self.kind == "duckdb":
            # Absolute: dbt runs from its own project directory
            self.path = Path(location).resolve() if location else workdir / "target.duckdb"
            self.identity = target_identity(spec)
        elif self.kind == "snowflake":
            self.identity = target_identity(spec)
        elif self.kind == "bigquery":
            self.identity = target_identity(spec)
            gcs = os.environ.get("PULSE_INTEGRATION_GCS", "")
            if not gcs.startswith("gs://"):
                raise RuntimeError(
                    "PULSE_INTEGRATION_GCS must name a gs:// prefix for the lake copy"
                )
            self.gcs = f"{gcs.rstrip('/')}/{self.run_id}"
        else:
            raise ValueError(f"unknown warehouse {spec!r}: duckdb, snowflake or bigquery:<project>")

    def guard(self) -> None:
        # A DuckDB file the run creates itself is its own; one that exists is somebody's
        if self.kind != "duckdb" or self.path.exists():
            confirm_target(self.kind, self.identity, "build in and then drop from")

    def dbt_env(self) -> dict[str, str]:
        env = {"DBT_TARGET": self.kind}
        if self.kind == "duckdb":
            env["PULSE_DUCKDB_PATH"] = str(self.path)
        if self.kind == "bigquery":
            env["GCP_PROJECT"] = self.identity
        return env

    def session(self) -> Session:
        if self.kind == "duckdb":
            return DuckDBSession(str(self.path))
        return open_session(self.spec if self.kind == "bigquery" else "snowflake")

    def publish(self, lake: Path, inject_failure: bool = False) -> None:
        if self.kind == "snowflake":
            from pulse import snowflake_load
            from pulse.warehouses import snowflake_connection

            con = snowflake_connection(
                os.environ.get("SNOWFLAKE_LOADER_ROLE", "BRAND_PULSE_LOADER")
            )
            try:
                snowflake_load.load(con, lake, inject_failure_before_commit=inject_failure)
            finally:
                con.close()
        elif self.kind == "bigquery":
            import pyarrow.fs as pafs
            from google.cloud import bigquery

            fs, root = pafs.FileSystem.from_uri(self.gcs)
            fs.delete_dir_contents(f"{root}/pageviews", missing_dir_ok=True)
            pafs.copy_files(f"{lake.resolve()}/pageviews", f"{self.gcs}/pageviews")
            columns = ", ".join(
                f"{f.name} {BQ_TYPES.get(str(f.type), 'TIMESTAMP')}" for f in PAGEVIEWS_SCHEMA
            )
            client = bigquery.Client(project=self.identity)
            client.query(f"create schema if not exists `{self.identity}.bronze`").result()
            client.query(
                f"create or replace external table `{self.identity}.bronze.pageviews` ({columns}) "
                f"options (format = 'PARQUET', uris = ['{self.gcs}/pageviews/*'])"
            ).result()

    def bronze_totals(self) -> tuple[int, int]:
        session = self.session()
        try:
            table, _ = session.query(
                "select count(*) as n, coalesce(sum(views), 0) as v from "
                + session.table_ref("bronze", "pageviews")
            )
        finally:
            session.close()
        row = {k.lower(): v[0] for k, v in table.to_pydict().items()}
        return int(row["n"]), int(row["v"])

    def cleanup(self) -> list[str]:
        done = []
        if self.kind == "snowflake":
            from pulse.warehouses import snowflake_connection

            for role_env, default, schemas in (
                ("SNOWFLAKE_LOADER_ROLE", "BRAND_PULSE_LOADER", ("BRONZE",)),
                ("SNOWFLAKE_ROLE", "BRAND_PULSE_TRANSFORMER", ("SILVER", "GOLD", "CONFIG")),
            ):
                con = snowflake_connection(os.environ.get(role_env, default))
                cur = con.cursor()
                names = ", ".join(f"'{s}'" for s in schemas)
                cur.execute(
                    "select table_schema, table_name, table_type from information_schema.tables "
                    f"where table_schema in ({names})"
                )
                for schema, name, kind in cur.fetchall():
                    cur.execute(
                        f"drop {'view' if kind == 'VIEW' else 'table'} if exists {schema}.{name}"
                    )
                    done.append(f"dropped {schema}.{name}")
                con.close()
        elif self.kind == "bigquery":
            import pyarrow.fs as pafs
            from google.cloud import bigquery

            client = bigquery.Client(project=self.identity)
            for dataset in ("bronze", "silver", "gold", "config"):
                client.delete_dataset(
                    f"{self.identity}.{dataset}", delete_contents=True, not_found_ok=True
                )
                done.append(f"deleted dataset {dataset}")
            fs, root = pafs.FileSystem.from_uri(self.gcs)
            fs.delete_dir(root)
            done.append(f"deleted {self.gcs}")
        elif self.path.exists():
            self.path.unlink()
            done.append(f"deleted {self.path}")
        return done


class Integration:
    def __init__(self, target_spec: str, keep: bool = False):
        self.workdir = Path(tempfile.mkdtemp(prefix="pulse-integration-"))
        self.target = Target(target_spec, self.workdir)
        self.keep = keep
        self.bench = Bench("duckdb", BRANDS, DAYS, END, 1, self.workdir, Prices())
        self.reference = self.workdir / "reference.duckdb"
        self.steps: list[Step] = []
        self.version = 0

    # -- building blocks -------------------------------------------------------------------

    def dbt(self, env: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
        dbt = str(Path(sys.executable).with_name("dbt"))
        project = str(self.bench.project)
        return subprocess.run(
            [dbt, *args, "--project-dir", project, "--profiles-dir", project],
            env={**os.environ, **env},
            capture_output=True,
            text=True,
        )

    def build(
        self, *args: str, reference: bool = True, target_env: dict[str, str] | None = None
    ) -> None:
        """dbt build on the reference and on the target; a failure is loud."""
        if reference:
            ref = self.dbt(
                {"DBT_TARGET": "duckdb", "PULSE_DUCKDB_PATH": str(self.reference)}, "build", *args
            )
            if ref.returncode:
                raise RuntimeError(f"reference dbt build failed:\n{ref.stdout[-3000:]}")
        result = self.dbt({**self.target.dbt_env(), **(target_env or {})}, "build", *args)
        if result.returncode:
            raise RuntimeError(f"{self.target.kind} dbt build failed:\n{result.stdout[-3000:]}")

    def restate(self) -> None:
        """The source restates its last LOOKBACK_DAYS days and adds no new day."""
        self.version += 1
        self.bench.ingest(
            END - timedelta(days=LOOKBACK_DAYS), END - timedelta(days=1), self.version
        )

    def parity(self) -> list[str]:
        ref, target = DuckDBSession(str(self.reference)), self.target.session()
        detail = []
        try:
            for mode in ("full", "hierarchical"):
                report = reconcile(
                    ref, target, SPECS, "duckdb", self.target.spec, Options(mode=mode)
                )
                if not report.ok:
                    raise RuntimeError(f"{mode} reconciliation failed:\n{report.to_markdown()}")
                detail.append(f"{mode} reconciliation: {len(report.tables)} tables agree")
        finally:
            ref.close()
            target.close()
        return detail

    def profiles(self, specs: list[TableSpec]) -> dict[str, tuple[TableSpec, pf.Plan, Profile]]:
        session = self.target.session()
        try:
            out = {}
            for spec in specs:
                planned = _plans(spec, _probe(session, spec), _probe(session, spec))
                if isinstance(planned, Check):
                    raise RuntimeError(f"cannot profile {spec.name}: {planned.message}")
                out[spec.name] = (spec, planned[1], _profiles(session, spec, planned[1]))
            return out
        finally:
            session.close()

    @staticmethod
    def changed(before: dict[str, Any], after: dict[str, Any]) -> list[int]:
        """Partitions whose profile changed, floats within the tables' tolerances: two
        builds of the same input can differ in the last bits of a parallel sum."""
        days = set()
        for name, (spec, plan, rows) in before.items():
            new = after[name][2]
            days |= {
                p
                for p in rows.keys() | new.keys()
                if _partition_reasons(spec, plan, rows.get(p), new.get(p))
            }
        return sorted(days)

    def step(self, name: str, fn: Any) -> None:
        started = time.perf_counter()
        detail = fn() or []
        self.steps.append(Step(name, True, round(time.perf_counter() - started, 1), detail))
        log.info("integration step %s passed", name)

    # -- the scenario ----------------------------------------------------------------------

    def full_refresh(self) -> list[str]:
        self.target.publish(Path(self.bench.lake_uri))
        self.build("--full-refresh")
        return self.parity()

    def correction(self) -> list[str]:
        before = self.profiles(MARTS)
        self.restate()
        self.target.publish(Path(self.bench.lake_uri))
        self.build()
        after = self.profiles(MARTS)
        changed = self.changed(before, after)
        # Every mart depends only on earlier days, so a restatement may change the restated
        # days and later ones - never an earlier day
        restated_from = (END - timedelta(days=LOOKBACK_DAYS) - pf.EPOCH_DAY).days
        if not changed or min(changed) < restated_from:
            raise RuntimeError(f"incremental run changed unexpected days: {changed[:10]}")
        return [f"marts changed on {len(changed)} days, all on or after the restated ones"]

    def repeat(self) -> list[str]:
        before = self.profiles(MARTS)
        self.target.publish(Path(self.bench.lake_uri))
        self.build()
        if changed := self.changed(before, self.profiles(MARTS)):
            raise RuntimeError(f"a repeated run with no new data changed the marts: {changed[:10]}")
        return [
            "profiles unchanged (within tolerance) after a repeated load and build",
            *self.parity(),
        ]

    def failure(self) -> list[str]:
        detail = []
        self.restate()
        if self.target.kind == "snowflake":
            totals = self.target.bronze_totals()
            try:
                self.target.publish(Path(self.bench.lake_uri), inject_failure=True)
            except RuntimeError as e:
                if "injected failure" not in str(e):
                    raise
            else:
                raise RuntimeError("the injected load failure did not fail")
            if self.target.bronze_totals() != totals:
                raise RuntimeError("a load that failed before COMMIT changed bronze")
            detail.append("load failed before COMMIT: bronze rolled back to its previous totals")
        self.target.publish(Path(self.bench.lake_uri))
        before = self.profiles(MARTS)
        broken: list[tuple[str, dict[str, str]]] = [
            ("dbt build failing at its first mart", {}),
        ]
        if self.target.kind == "bigquery":
            broken.append(
                ("dbt build refused by maximum_bytes_billed", {"PULSE_BQ_MAX_BYTES_BILLED": "1"})
            )
        for label, env in broken:
            args = [] if env else BROKEN_BUILD
            result = self.dbt({**self.target.dbt_env(), **env}, "build", *args)
            if result.returncode == 0:
                raise RuntimeError(f"{label}: expected a failure, the build passed")
            if not env and FIRST_MART_ERROR not in result.stdout:
                raise RuntimeError(f"{label}: it failed elsewhere:\n{result.stdout[-3000:]}")
            if changed := self.changed(before, self.profiles(MARTS)):
                raise RuntimeError(f"{label}: the failed build changed the marts: {changed[:10]}")
            detail.append(f"{label}: failed, marts unchanged")
        return detail

    def recovery(self) -> list[str]:
        self.build()
        return self.parity()

    def run(self) -> dict[str, Any]:
        self.target.guard()
        error = None
        try:
            self.bench.prepare()  # project copy, synthetic registry, lake v0
            for name, fn in (
                ("full_refresh", self.full_refresh),
                ("correction", self.correction),
                ("repeat", self.repeat),
                ("failure", self.failure),
                ("recovery", self.recovery),
            ):
                try:
                    self.step(name, fn)
                except Exception as e:
                    self.steps.append(Step(name, False, 0.0, [str(e)[:4000]]))
                    error = e
                    break
        finally:
            cleanup = [] if self.keep else self.target.cleanup()
            if not self.keep:
                shutil.rmtree(self.workdir, ignore_errors=True)
        result = {
            "target": self.target.spec,
            "ok": error is None,
            "dataset": {"brands": BRANDS, "days": DAYS, "end": END.isoformat()},
            "steps": [vars(s) for s in self.steps],
            "cleanup": cleanup if not self.keep else [f"kept {self.workdir}"],
        }
        if error is not None:
            raise IntegrationFailed(result) from error
        return result


class IntegrationFailed(RuntimeError):
    def __init__(self, result: dict[str, Any]):
        super().__init__(json.dumps(result, indent=2))
        self.result = result
