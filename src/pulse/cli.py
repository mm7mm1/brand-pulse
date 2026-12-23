"""`pulse` command line: ingestion, registry check, Snowflake load, reconciliation, benchmark.

pulse ingest [--start YYYY-MM-DD --end YYYY-MM-DD]     daily run or backfill
pulse check-registry                                   titles still canonical
pulse load-snowflake [--lake data/lake]                lake -> Snowflake bronze
pulse reconcile LEFT RIGHT [--table ...]               two builds agree, or where not
pulse bench --warehouse duckdb [--brands --days ...]   measured benchmark run
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import UTC, date, datetime
from pathlib import Path

import requests

from pulse import config
from pulse.ingest import default_window, run
from pulse.lake import Lake
from pulse.logs import setup_logging
from pulse.wiki import RateLimiter, WikiClient, find_redirects

log = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="pulse")
    sub = parser.add_subparsers(dest="command", required=True)

    ingest = sub.add_parser("ingest", help="refetch the lookback window, or a backfill range")
    ingest.add_argument("--start", type=date.fromisoformat)
    ingest.add_argument("--end", type=date.fromisoformat)
    ingest.add_argument("--brand", action="append", help="limit to brand_id (repeatable)")
    ingest.add_argument(
        "--strict",
        action="store_true",
        help="exit non-zero if any brand was skipped or misses the latest day",
    )

    sub.add_parser("check-registry", help="fail if a registry title is a Wikipedia redirect")

    load = sub.add_parser("load-snowflake", help="load the local lake into Snowflake bronze")
    load.add_argument("--lake", default=config.LAKE_URI)

    rec = sub.add_parser("reconcile", help="compare two builds of the same lake")
    rec.add_argument("left")
    rec.add_argument("right")
    rec.add_argument("--table", action="append", help="schema.table or table (repeatable)")
    rec.add_argument("--report", type=Path, help="write the markdown report here")
    rec.add_argument("--json", type=Path, help="write the JSON report here")
    rec.add_argument(
        "--mode",
        choices=("auto", "full", "hierarchical"),
        default="auto",
        help="full: every row; hierarchical: partition profiles, then mismatched partitions",
    )
    rec.add_argument("--exact", action="store_true", help="full comparison, zero tolerances")
    rec.add_argument("--full-threshold-rows", type=int, default=50_000)
    rec.add_argument("--max-drill-partitions", type=int, default=20)

    bench = sub.add_parser("bench", help="measured benchmark on a synthetic dataset")
    bench.add_argument("--warehouse", default="duckdb", help="duckdb, bigquery, snowflake")
    bench.add_argument("--brands", type=int, default=15)
    bench.add_argument("--days", type=int, default=365)
    bench.add_argument("--end", type=date.fromisoformat, default=date(2026, 11, 30))
    bench.add_argument("--repeats", type=int, default=5)
    bench.add_argument("--out", type=Path, default=config.REPO_ROOT / "bench" / "results")
    bench.add_argument("--allow-cloud", action="store_true", help="permit billable warehouses")
    bench.add_argument("--keep-workdir", action="store_true")
    bench.add_argument("--bq-usd-per-tib", type=float, default=6.25)
    bench.add_argument("--sf-usd-per-credit", type=float, default=3.0)
    bench.add_argument("--sf-warehouse-size", default="X-Small")
    bench.add_argument("--sf-auto-suspend-seconds", type=int, default=60)

    brec = sub.add_parser("bench-reconcile", help="full against hierarchical reconciliation")
    brec.add_argument("--brands", type=int, default=150)
    brec.add_argument("--days", type=int, default=730)
    brec.add_argument("--end", type=date.fromisoformat, default=date(2026, 11, 30))
    brec.add_argument("--repeats", type=int, default=3)
    brec.add_argument("--out", type=Path, default=config.REPO_ROOT / "bench" / "results")

    integ = sub.add_parser("integration", help="end-to-end run against the DuckDB reference")
    integ.add_argument(
        "--warehouse", default="duckdb", help="duckdb, snowflake, bigquery:<project>"
    )
    integ.add_argument("--report", type=Path, help="write the JSON result here")
    integ.add_argument("--keep", action="store_true", help="skip cleanup, keep the workdir")

    args = parser.parse_args(argv)

    # Cloud Run sets CLOUD_RUN_JOB; locally the logs stay human-readable
    setup_logging(json_format="CLOUD_RUN_JOB" in os.environ)

    if args.command == "load-snowflake":
        load_snowflake(args.lake)
    elif args.command == "reconcile":
        reconcile_cmd(args)
    elif args.command == "bench":
        bench_cmd(args)
    elif args.command == "bench-reconcile":
        from pulse.bench_reconcile import run_bench_reconcile

        path = run_bench_reconcile(args.brands, args.days, args.end, args.repeats, args.out)
        sys.stdout.write(path.read_text())
    elif args.command == "integration":
        integration_cmd(args)
    elif args.command == "check-registry":
        check_registry(config.load_brands())
    else:
        ingest_cmd(parser, args)


def ingest_cmd(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    brands = config.load_brands()
    if args.brand:
        unknown = set(args.brand) - {b.brand_id for b in brands}
        if unknown:
            parser.error(f"unknown brand_id: {', '.join(sorted(unknown))}")
        brands = [b for b in brands if b.brand_id in args.brand]
    start, end = default_window(datetime.now(UTC).date(), config.LOOKBACK_DAYS)
    start, end = args.start or start, args.end or end

    renamed = renamed_brands(brands)
    brands = [b for b in brands if b.brand_id not in renamed]
    if not brands:
        raise SystemExit(f"nothing to ingest, brand registry: {'; '.join(renamed.values())}")
    client = WikiClient(limiter=RateLimiter(config.REQUESTS_PER_MINUTE))
    summary = run(brands, client, Lake(config.LAKE_URI), start, end, config.MAX_WORKERS)
    if args.strict:
        # A publishing run must not ship a year with a brand missing or a day short; the
        # daily run instead keeps going and lets the retry schedule fill the gap
        problems = list(renamed.values())
        if summary.failed:
            problems.append(f"skipped {summary.describe_failures()}")
        if summary.behind():
            problems.append(f"latest day missing: {summary.describe_behind()}")
        if problems:
            raise SystemExit(f"--strict: {'; '.join(problems)}")


def renamed_brands(brands: list[config.Brand]) -> dict[str, str]:
    """Brands to leave out of a run because their registry titles are out of date.

    A renamed title keeps answering 200 with only its redirect hits, and writing them would
    publish a trickle as the brand's attention. So the brand is skipped like any failed one -
    its files stay - and the ERROR names it, which is what the alert policy fires on.
    """
    try:
        problems = registry_problems(brands)
    except (requests.RequestException, KeyError) as exc:
        # The check is a second API: its outage must not stop the day's data, only be seen
        log.error("registry check did not run, titles not verified: %s", exc)
        return {}
    for problem in problems.values():
        log.error("brand registry: %s - skipped, its previous files kept", problem)
    return problems


def load_snowflake(lake: str) -> None:
    from pulse import snowflake_load
    from pulse.warehouses import snowflake_connection

    con = snowflake_connection(role=os.environ.get("SNOWFLAKE_LOADER_ROLE", "BRAND_PULSE_LOADER"))
    try:
        snapshot = snowflake_load.load(con, lake)
    finally:
        con.close()
    print(f"loaded {snapshot.rows} rows, lake fingerprint {snapshot.fingerprint}")


def reconcile_cmd(args: argparse.Namespace) -> None:
    from pulse.reconcile import Options, reconcile, select_specs
    from pulse.warehouses import open_session

    options = Options(args.mode, args.exact, args.full_threshold_rows, args.max_drill_partitions)
    left, right = open_session(args.left), open_session(args.right)
    try:
        report = reconcile(left, right, select_specs(args.table), args.left, args.right, options)
    finally:
        left.close()
        right.close()
    markdown = report.to_markdown()
    if args.report:
        args.report.write_text(markdown)
    if args.json:
        args.json.write_text(report.to_json())
    sys.stdout.write(markdown)
    if not report.ok:
        raise SystemExit(f"reconciliation failed: {', '.join(report.failures())}")


def integration_cmd(args: argparse.Namespace) -> None:
    import json

    from pulse.integration import Integration, IntegrationFailed

    try:
        result = Integration(args.warehouse, keep=args.keep).run()
    except IntegrationFailed as e:
        result = e.result
    if args.report:
        args.report.write_text(json.dumps(result, indent=2) + "\n")
    for step in result["steps"]:
        sys.stdout.write(
            f"{'pass' if step['ok'] else 'FAIL'} {step['name']} ({step['seconds']} s)\n"
        )
        for line in step["detail"]:
            sys.stdout.write(f"    {line}\n")
    for line in result["cleanup"]:
        sys.stdout.write(f"cleanup: {line}\n")
    if not result["ok"]:
        raise SystemExit(f"integration run on {args.warehouse} failed")


def bench_cmd(args: argparse.Namespace) -> None:
    from pulse.bench import Prices, run_bench, to_markdown

    result = run_bench(
        warehouse=args.warehouse,
        brands=args.brands,
        days=args.days,
        end=args.end,
        repeats=args.repeats,
        out_dir=args.out,
        allow_cloud=args.allow_cloud,
        prices=Prices(
            args.bq_usd_per_tib,
            args.sf_usd_per_credit,
            args.sf_warehouse_size,
            args.sf_auto_suspend_seconds,
        ),
        keep_workdir=args.keep_workdir,
    )
    sys.stdout.write(to_markdown(result))


def registry_problems(brands: list[config.Brand]) -> dict[str, str]:
    """Per brand, what is wrong with its titles. The current title must be a real article
    and every former title must redirect to it - otherwise a rename silently cuts a brand's
    views to a trickle."""
    by_project: dict[str, list[config.Brand]] = {}
    for b in brands:
        by_project.setdefault(b.wiki_project, []).append(b)
    problems = {}
    for project, group in by_project.items():
        redirects = find_redirects([t for b in group for t in b.titles], project)
        for b in group:
            current, *former = b.titles
            found = [
                f"former title {t} does not redirect to {current}"
                for t in former
                if redirects.get(t) != current
            ]
            if current in redirects:
                found.insert(0, f"{current} redirects to {redirects[current]}")
            if found:
                problems[b.brand_id] = f"{b.brand_id}: {', '.join(found)}"
    return problems


def check_registry(brands: list[config.Brand]) -> None:
    if problems := registry_problems(brands):
        raise SystemExit("brand registry: " + "; ".join(problems.values()))
    print(f"registry ok: {len(brands)} brands, current titles canonical, former ones redirect")


if __name__ == "__main__":
    main()
