# Benchmarks

`pulse bench` measures the pipeline on a deterministic synthetic dataset. It records only
what it measured; a phase it did not run has no row, and a cloud warehouse it was not
allowed to touch has no results file.

## Method

The harness copies `transform/` to a temporary directory, replaces the brand registry with
`--brands` synthetic brands, generates `--days` of page views ending at `--end`
(`SyntheticClient`, seeded, so every run of the same size produces the same rows), and then
times these phases:

| phase | what runs |
|---|---|
| seed | `dbt seed` (the registry) |
| full_refresh | `dbt run --full-refresh` |
| tests | `dbt test` |
| incremental | one new day is ingested and one old day restated, then `dbt run` |
| query:* | four portable queries against the marts, `--repeats` times each, a new session per run |
| reconcile_self | `pulse reconcile` of the warehouse against itself, all five tables |

Columns in the results:

- **wall s** - `time.perf_counter()` around the phase, including the in-process dbt runner
  (project parse, manifest, adapter start). For small datasets this fixed cost dominates.
- **warehouse s** - what the engine reports. For dbt phases it is the sum of node
  execution times; with 4 threads it can exceed wall time (the `tests` phase does).
  BigQuery: job statistics. Snowflake: `query_history_by_user` for the phase's query ids, since
  dbt, the loader and each query run in sessions of their own. An id missing from the history
  fails the run.
- **process CPU s** - `time.process_time()` of the harness process. Meaningful for DuckDB,
  which runs in-process; meaningless for cloud warehouses.
- **peak RSS** - `ru_maxrss` of the whole run, not of one phase.

dbt phases run once per invocation; only queries repeat. Variance of dbt phases was not
measured. Query timings show the first run separately because it reads cold OS caches.

Caching per engine: DuckDB has no result cache. BigQuery queries run with `use_cache=False`.
Snowflake sessions set `USE_CACHED_RESULT = FALSE`; the warehouse's local disk cache cannot
be turned off and is warm after the first repeat.

## Cost model

Every cost the harness prints is an estimate from what the warehouse reported, at list
prices passed as flags (`pulse.cost`). No cloud run has been made, so no cost here is
measured, and no cross-warehouse cost comparison is published.

**BigQuery** (on demand): `bytes_billed / 2^40 * --bq-usd-per-tib` (default 6.25).
`bytes_billed` comes from each job and already includes BigQuery's minimum of 10 MB per
table a query reads, which dominates at this data size. The monthly free tier is not
subtracted. Storage of a few MB is not priced.

**Snowflake**: a warehouse bills per second while it runs, at least 60 seconds per resume,
and runs on for AUTO_SUSPEND seconds after its last query. The estimate rebuilds those
periods from the queries' start and end times (`query_history_by_user`):

| Input | Source | Effect |
|---|---|---|
| queries less than AUTO_SUSPEND apart | start and end times | one running period |
| each period | last end - first start + AUTO_SUSPEND | billed at least 60 s |
| warehouse size | `--sf-warehouse-size` | credits per hour: X-Small 1, Small 2, Medium 4, ... |
| price per credit | `--sf-usd-per-credit` (default 3.0) | depends on edition, region and contract |
| cloud services | `credits_used_cloud_services` | billed only above 10% of the day's warehouse credits; reported, and counted above 10% of this run's |
| storage | bytes left behind | priced only with a price given; the transient bronze table of a few MB is noise |

Summing execution times instead - what the first version of this harness did - undercounts
badly for short queries: three 2-second queries 70 seconds apart bill 186 seconds, not 6.
The estimate is still a model: it assumes a dedicated warehouse, suspended when the run
starts, and Snowflake may suspend later than AUTO_SUSPEND. Each phase is costed as if it
started cold; `snowflake_estimate` in the results covers the whole run - loads, dbt,
queries and reconciliation - where consecutive phases share periods. It knows only the query ids
those report: dbt gives one per model or test, not its metadata queries. The bill is in `SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY`,
up to three hours later:

```sql
select sum(credits_used_compute), sum(credits_used_cloud_services)
from snowflake.account_usage.warehouse_metering_history
where warehouse_name = 'BRAND_PULSE_WH' and start_time >= '<run start>';
```

## DuckDB results

Measured 2026-12-14 on macOS 27.0.1 arm64, 10 CPUs, git `d2fd590`, DuckDB 1.1.3,
dbt-core 1.11.17, 5 query repeats. Full output in `bench/results/`.

| dataset | rows | lake bytes | peak RSS |
|---|---|---|---|
| 15 brands x 365 days | 5,925 | 606,485 | 306 MB |
| 150 brands x 730 days | 114,000 | 11,681,118 | 814 MB |
| 500 brands x 730 days | 380,000 | 38,975,043 | 1,119 MB |

Wall seconds (warehouse seconds in parentheses; process CPU seconds after the slash):

| phase | 15 x 365 | 150 x 730 | 500 x 730 |
|---|---|---|---|
| seed | 1.827 (0.037) / 1.20 | 1.727 (0.030) / 1.19 | 1.727 (0.032) / 1.22 |
| full_refresh | 0.966 (0.207) / 0.47 | 1.370 (0.783) / 4.96 | 2.572 (1.931) / 12.74 |
| tests | 0.950 (0.855) / 0.62 | 1.520 (2.840) / 4.26 | 3.185 (8.259) / 13.38 |
| incremental | 0.813 (0.177) / 0.45 | 1.277 (0.698) / 3.80 | 2.293 (1.610) / 8.46 |
| reconcile_self | 0.177 / 0.82 | 1.709 / 13.60 | 5.025 / 42.60 |

Median query time over 5 runs, seconds:

| query | 15 x 365 | 150 x 730 | 500 x 730 |
|---|---|---|---|
| top_share_last_30_days | 0.001 | 0.002 | 0.002 |
| monthly_views_by_category | 0.001 | 0.003 | 0.003 |
| buzz_events_per_brand | 0.000 | 0.001 | 0.001 |
| latest_week_over_week | 0.000 | 0.001 | 0.001 |

What the numbers show, and only that:

- From 5,925 to 380,000 rows (64x), full-refresh wall time grew 2.7x and dbt node time 9.3x.
  SQL is 21% of full-refresh wall time at 5,925 rows and 75% at 380,000; the rest is dbt's
  fixed cost.
- `seed` is flat at about 1.7-1.8 s: it is almost entirely dbt start-up.
- The incremental run cost 84-93% of a full refresh at every size; see the next section for
  why and what changed.
- Reconciliation grows fastest (28x wall, 52x CPU): it compares every row of every column
  with one join per column. Hierarchical mode, added since, is measured in
  [reconciliation.md](reconciliation.md#accuracy-scale-and-cost).

## Incremental marts: before and after

Same machine, same generator, 730 days, three independent `pulse bench` runs per scale and
version (`bench/results/incremental-before-after.*`). The after runs measured the change before
it was committed: every run records git 52a4099 with uncommitted changes, and the change landed as
e2637f1. Each phase runs once per run, so wall
times are single samples; dbt execution seconds per model are the steadier measure.
Median (range):

| | 500 before | 500 after | 1500 before | 1500 after |
|---|---|---|---|---|
| full refresh, wall | 2.275 (2.118-2.293) | 2.702 (2.345-3.192) | 5.938 (5.748-6.081) | 5.509 (5.463-6.425) |
| incremental, wall | 2.108 (1.767-2.143) | 2.168 (0.979-3.346) | 5.148 (4.570-6.177) | 1.531 (1.470-1.578) |
| incremental, fct_brand_daily | 0.956 (0.818-0.984) | 0.165 (0.139-0.169) | 3.543 (2.993-4.321) | 0.429 (0.420-0.431) |
| incremental, fct_share_of_attention | 0.221 (0.201-0.226) | 0.036 (0.036-0.037) | 0.576 (0.565-0.696) | 0.058 (0.056-0.091) |
| incremental, fct_buzz_events | 0.087 (0.080-0.089) | 0.069 (0.068-0.071) | 0.245 (0.220-0.358) | 0.123 (0.120-0.154) |
| tests, wall | 3.308 (3.206-3.338) | 4.740 (4.701-5.927) | 9.089 (7.968-9.511) | 13.018 (12.105-13.830) |
| tests, assert_history_matches_the_lake | - | 3.163 (3.111-3.233) | - | 10.636 (9.722-11.200) |

- The cost was not the two table marts. With per-model timings, `fct_brand_daily` was 70-76%
  of an incremental run's dbt execution time: its `view_date >= (select max(...) - 3 from this)` filter is
  evaluated after DuckDB has opened every lake file, because a bound computed in a subquery
  cannot prune hive folders. Measured on a 500 x 24-month lake: 0.56 s with no filter or a
  subquery bound, 0.09 s with a literal bound on the month folder.
- After: `fct_brand_daily` reads only the window's folders (8x faster at 1,500 brands),
  `fct_share_of_attention` rewrites only the lookback window, from 13 extra days of input (10x),
  and at 1,500 brands
  the incremental run is 28% of a full refresh instead of 87%. At 500 brands one of three
  runs was slow (3.3 s) with unchanged model times; an earlier batch of the same model code
  measured 1.006-1.024 s, 41% of a full refresh.
- `fct_buzz_events` stays a table. Its output is sparse, so the day-replacement that makes
  the other marts exact would leave stale events behind, and it takes 0.07-0.12 s.
- Full refresh: unchanged at 1,500 brands. At 500 brands the after runs were 0.4 s slower, but
  the only change on that path, reading the month folder as a column, costs nothing
  measurable in isolation (0.771 against 0.778 s on 12,000 files): most likely machine noise.
- The new `assert_history_matches_the_lake` reads the whole lake, so tests take 3.9 s longer at
  1,500 brands and 1.4 s longer at 500. A whole daily `dbt build` is therefore not faster:
  models plus tests, two phases timed separately and added, went from 14.1 to 14.5 s at 1,500
  brands and from 5.4 to 8.1 s at 500. The test detects the backfills and old corrections that incremental runs
  cannot see, which nothing detected before. It is tagged `full_lake_scan`: a large deployment can
  run `dbt build --exclude tag:full_lake_scan` daily and the full build weekly. The other tests are
  dominated by the not-null and relationship tests on the staging view, each of which also
  scans the lake; moving them to `fct_brand_daily` would be the next saving, at the price of
  testing the source less directly. Since these runs `assert_no_missing_days` and
  `assert_active_brands_are_current` have moved the other way, from the mart to staging, so that a
  broken series stops the build before a mart is replaced: two more scans, not measured here.
- Mart queries stay under 5 ms: the marts are one row per brand and day.

## BigQuery and Snowflake

Not executed. Running them needs `--allow-cloud`, credentials and an account that bills,
and the user's approval for each run. The run overwrites its target: bronze, the registry and
the marts are replaced with synthetic data and not restored, and on BigQuery synthetic files are
written into the lake `PULSE_LAKE_URI` names. So the target must be an isolated development
database or project, and the run starts only when `PULSE_INTEGRATION_CONFIRM` names it, as for
[`pulse integration`](integration.md). `tests/test_bench.py` covers the two guards, report
rendering, spec parsing, and the query-history lookup against a simulated history; the cloud
branches (job statistics, `query_history_by_user`, the Snowflake load phases) have not run
against a real account.

## Reproduce

```bash
make bench BRANDS=150 DAYS=730 REPEATS=5
pulse bench-reconcile --brands 1500 --days 730 --repeats 3   # full vs hierarchical reconciliation
PULSE_INTEGRATION_CONFIRM=BRAND_PULSE_DEV \
  pulse bench --warehouse snowflake --brands 150 --days 730 --allow-cloud   # billable, overwrites the target
```
