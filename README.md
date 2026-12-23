# Brand Pulse

[![ci](https://github.com/mm7mm1/brand-pulse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/mm7mm1/brand-pulse/actions/workflows/ci.yml)

Share-of-attention analytics for competing brands. Daily Wikipedia pageviews for a registry
of brands land in a parquet lake; one dbt project builds the same medallion model on
DuckDB, BigQuery and Snowflake; a reconciliation tool compares the builds (so far run DuckDB
to DuckDB only); a dashboard shows which brand owns its category's attention and which days
it spiked.

**Business question.** Wikipedia pageviews are a free, daily, public proxy for public
attention. For a category (sportswear, streaming, AI assistants) the model answers: what
share of the category's attention does each brand get, how is it trending week over week,
and on which days did a brand jump far above its own baseline.

## Status

| | DuckDB | BigQuery | Snowflake |
|---|---|---|---|
| Executed: dbt build and tests | every CI run, on a synthetic lake | the previous version ran daily until the project lost billing (Dec 2026); the current version: no | no |
| Executed: integration scenario | every CI run (`pulse integration --warehouse duckdb`) | ready, not run ([docs/integration.md](docs/integration.md)) | ready, not run |
| Offline only: compiled and parsed | yes | every CI run, no connection | every CI run, no connection |
| Offline only: reconciliation SQL | executed | parsed with sqlglot | parsed with sqlglot |
| Offline only: Snowflake loader | - | - | against a simulated account |
| Benchmarked | measured, [docs/benchmarks.md](docs/benchmarks.md) | not run | not run |

"Offline" means the SQL is generated and checked for syntax without a warehouse; it says
nothing about types, rounding or permissions on that engine.

The hosted dashboard is offline since the GCP project lost its billing account. It runs
locally on the daily snapshot that `refresh.yml` publishes to the `snapshot` branch:
`make setup && make dashboard`.

## Architecture

```mermaid
flowchart LR
    API[Wikimedia<br/>Pageviews API] --> ING[pulse ingest<br/>rate-limited, idempotent]
    REG[[brands.csv<br/>registry = dbt seed]] -.-> ING
    ING -->|brand-month<br/>parquet slices| LAKE[(Parquet lake<br/>local or GCS)]

    LAKE -->|read_parquet glob| DUCK[(DuckDB)]
    LAKE -->|external table| BQ[(BigQuery)]
    LAKE -->|PUT + COPY INTO<br/>pulse load-snowflake| SF[(Snowflake)]

    subgraph DBT[dbt - one set of models]
        BR[bronze source] --> SIL[silver<br/>staging views] --> GOLD[gold<br/>marts]
    end
    DUCK --- DBT
    BQ --- DBT
    SF --- DBT
    REG -.->|seed| DBT

    GOLD --> DASH[Streamlit dashboard]
    GOLD --> REC[pulse reconcile<br/>warehouse vs warehouse]
```

On Google Cloud (`infra/`): Cloud Scheduler starts a Workflow that runs two Cloud Run jobs,
`pulse ingest` and `dbt build && dbt source freshness`; the dashboard is a Cloud Run service
reading `gold`; ERROR logs from either job or the workflow raise one alert policy.
Snowflake objects are a separate Terraform root (`infra/snowflake/`).

## Data flow

1. **Ingest.** One API call per brand title returns the whole date range, widened to whole
   months. Rows are summed over a brand's current and former article titles, quiet days are
   written as 0, and each month's file is replaced whole:
   `pageviews/month=YYYY-MM/<brand>.parquet`. A rerun writes the same files; a brand that
   failed, was renamed, or came back with fewer days than the lake holds keeps its files.
2. **Bronze.** The lake as each warehouse reads it: a glob (DuckDB), an external table
   (BigQuery), a transient table reloaded in one transaction (Snowflake).
3. **Silver.** `stg_wiki__pageviews` types the rows; `stg_brands` is the registry seed.
4. **Gold.** `fct_brand_daily` (incremental, replaces the last 3 days on each run),
   `fct_share_of_attention` (share of the category's daily views, 7-day smoothing,
   week-over-week change; a day an active brand is missing from has no share),
   `fct_buzz_events` (z-score against the previous 28 days, the day itself excluded).
5. **Serve.** The dashboard reads gold from DuckDB, BigQuery or the published snapshot.

## Quick start

Python 3.11. No cloud account, no network after `pip install`:

```bash
make setup              # venv: ingestion, dbt-duckdb, dashboard, dev tools
make sample             # synthetic 120-day lake written by the real ingestion code
make transform          # dbt build on DuckDB: models, unit tests, data tests
make dashboard          # http://localhost:8501
```

Real data: `make backfill START=2025-12-01 END=2026-11-30` (18 rate-limited API calls,
about two minutes), then `make pipeline` daily.

## Tests and checks

```bash
make setup-cloud        # adds the BigQuery and Snowflake adapters (needed by sql-check)
make lint typecheck test
make sql-check          # compile for BigQuery and Snowflake without credentials
make tf-check           # terraform fmt/validate on both roots, checkov
```

| Layer | What | Where |
|---|---|---|
| Ingestion | retries, cut-off responses, Retry-After, rate limiting, idempotent reruns, skip-not-clear, no shrinking files, renamed titles, zero days, `--strict` | `tests/test_ingest.py`, `tests/test_wiki.py`, `tests/test_cli.py` |
| dbt | primary keys, not-null, no missing days, brands current, shares sum to 1, value ranges, three unit tests, freshness of the load and of the newest day | `transform/` |
| Scenarios | incremental vs full refresh, late and corrected data, a late brand, a stalled source, history and registry guards, duplicates, gaps, nulls, added columns, repeated ingestion, empty batches | `tests/test_scenarios.py` |
| Dashboard | the app run headless: a sixth brand, an incomplete last day, a share table behind the daily one, charts that find their columns | `tests/test_dashboard.py` |
| Portability | every model and test compiled for three targets and parsed in that dialect | `tests/test_sql_portability.py` |
| Snowflake loader | statement order, temporary stage per run, overlapping runs, interrupted uploads, COPY failures, rollback, schema drift, reruns (against a simulated account) | `tests/test_snowflake_load.py` |
| Reconciliation | full and hierarchical modes, canonical checksum, self-test, edge cases, seeded random corruptions | `tests/test_reconcile.py`, `tests/test_profile.py` |
| Cost model | resume minimum, idle tail, cloud services; query history across sessions (simulated) | `tests/test_cost.py`, `tests/test_bench.py` |
| Integration | load, full refresh, correction, repeat, controlled failure, recovery, cleanup; no start on an unnamed target | `pulse integration`, CI, `tests/test_integration_guard.py` |
| Infrastructure | fmt, validate, tflint, checkov on both roots | CI `terraform`, `checkov` jobs |

CI (`ci.yml`) needs no secrets. Live warehouse runs are `integration.yml`, started by hand
per warehouse, with secrets in a protected environment; the checklist before the first one
is in [docs/integration.md](docs/integration.md).

## Warehouses

| | DuckDB | BigQuery | Snowflake |
|---|---|---|---|
| Bronze | lake in place | external table over GCS | copy via internal stage |
| Incremental strategy | `delete+insert` of the lookback days | `insert_overwrite` of day partitions | `delete+insert` of the lookback days |
| Environment boundary | file | project | database |
| Auth | none | ADC / Workload Identity | key pair |
| Cost guard | - | `maximum_bytes_billed` per query | resource monitor, auto-suspend, statement timeout |

[docs/warehouses.md](docs/warehouses.md) covers every engine difference (timestamps, time
zones, precision, date functions, casing, nulls, JSON, merge semantics, schema changes) and
how it is handled, plus the Snowflake and BigQuery setup.

## Reconciliation

```bash
make reconcile RIGHT=snowflake                     # or RIGHT=bigquery:<project>
pulse reconcile duckdb:data/a.duckdb duckdb:data/b.duckdb
```

Small tables are pulled and compared whole. Large ones are compared hierarchically: each
warehouse computes per-partition profiles and a checksum over a canonical row text the
project defines (warehouse hash functions disagree), and only mismatched partitions are
pulled and compared row by row. `--exact` forces the full comparison without tolerances.
A failure names the records: the `values` check reports `differ: views (1)` and lists the
row as column, key, left value and right value.
[docs/reconciliation.md](docs/reconciliation.md).

## Benchmarks

`pulse bench` runs full refresh, tests, an incremental day, four representative queries and
reconciliation on a deterministic synthetic dataset of any size, and records only what it
measured. DuckDB results are in [docs/benchmarks.md](docs/benchmarks.md): at 1,500 brands
the incremental model run fell from 87% to 28% of a full refresh. The daily build did not get
faster, because the same change added a test that reads the whole lake: models plus tests took
14.1 s before and 14.5 s after at 1,500 brands, 5.4 s and 8.1 s at 500. `pulse bench-reconcile`
compares the two reconciliation modes
([docs/reconciliation.md](docs/reconciliation.md#accuracy-scale-and-cost)). BigQuery and
Snowflake runs need `--allow-cloud` and the target named in `PULSE_INTEGRATION_CONFIRM`, and
have not been executed.

## Infrastructure

[docs/terraform.md](docs/terraform.md): two roots (`infra/` for Google Cloud,
`infra/snowflake/`), GCS state, provider locking, one identity per job, deletion guards,
drift, cost controls, and the validation that runs without touching real state.

## Technical decisions

Each with its context and cost in [docs/decisions.md](docs/decisions.md). The main ones:

- The unit of work is a brand-month slice, replaced whole: idempotent reruns, restatements
  absorbed, one file per brand-month.
- A failed brand is skipped, never cleared; only a run where every brand fails is an error.
  A day it is missing from has no share for its category, rather than an inflated one.
- One set of models for three warehouses; engine differences are configs and two macros.
- Incremental runs replace whole days on every engine, so they equal a full rebuild inside
  the lookback window (tested); buzz events stay a full rebuild because they are sparse.
- Snowflake gets a copy of the lake through a temporary stage per run, reloaded in one
  verified transaction.
- Reconciliation compares profiles in SQL and pulls only what differs.

## Known limitations

- Snowflake has never run against a real account, and BigQuery has not run since the
  project lost billing: compile, parse and unit tests are the evidence for both. Type and
  rounding behaviour on those engines is unverified until `integration.yml` runs.
- A correction older than the 3-day lookback needs `dbt build --full-refresh`; the build
  fails on `assert_history_matches_the_lake` until it is done. A change to a mart's
  logic needs one too, and no test notices: an incremental run applies it to the last days only.
- The Snowflake loader reloads the whole lake each time and reads a local lake only.
- The hierarchical checksum can in principle collide, and floats are compared by
  statistics; `--exact` is the full comparison.
- `gcloud builds submit` runs as the default compute service account (three roles); a
  dedicated build service account would remove that grant.
- Buzz events use mean and standard deviation: one past spike widens the baseline for the
  next 28 days. A median/MAD score is the next step.

## Cost considerations

At the registry's size (15 brands, about 5,500 rows a year) every warehouse costs close to
nothing; the controls exist so that a mistake stays cheap.

- **BigQuery:** on-demand bytes. The external table reads the whole lake (under 1 MB a
  year) per staging query; marts are tables of a few thousand rows. Each query is capped by
  `maximum_bytes_billed`. The dashboard copies gold into memory hourly instead of querying
  per click, and Cloud Run scales to zero.
- **Snowflake:** warehouse seconds with a 60-second minimum per resume. X-Small,
  auto-suspend after 60 s, 10-minute statement timeout, a monthly credit quota that
  suspends the warehouse, transient bronze, one day of Time Travel, no clustering keys.
- **GCS and Artifact Registry:** noncurrent lake versions expire after 30 days; images older
  than 30 days are deleted, the 10 newest kept.
- **Benchmarks** on cloud warehouses are opt-in (`--allow-cloud`, and the target confirmed by
  name, because its bronze and marts are overwritten) and report estimated cost
  from billed bytes or rebuilt warehouse running periods, with the prices passed in. No
  cloud cost has been measured yet ([docs/benchmarks.md](docs/benchmarks.md#cost-model)).

## Repository layout

```
src/pulse/          ingestion, Snowflake loader, warehouse sessions, reconciliation, benchmark, CLI
transform/          dbt project: seed (registry), staging (silver), marts (gold), macros, tests
infra/              Terraform for Google Cloud; infra/snowflake/ for Snowflake
orchestration/      Cloud Workflows definition
dashboard/          Streamlit app over the gold layer, snapshot exporter
tests/              pytest: unit, dbt scenarios, SQL portability; synthetic lake and offline compiler
bench/results/      measured benchmark results (JSON and Markdown)
docs/               warehouses, Terraform, reconciliation, benchmarks, decisions
```
