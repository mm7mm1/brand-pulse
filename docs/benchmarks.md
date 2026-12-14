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
  BigQuery: job statistics. Snowflake: `query_history_by_session` for the phase's query ids.
- **process CPU s** - `time.process_time()` of the harness process. Meaningful for DuckDB,
  which runs in-process; meaningless for cloud warehouses.
- **peak RSS** - `ru_maxrss` of the whole run, not of one phase.

dbt phases run once per invocation; only queries repeat. Variance of dbt phases was not
measured. Query timings show the first run separately because it reads cold OS caches.

Caching per engine: DuckDB has no result cache. BigQuery queries run with `use_cache=False`.
Snowflake sessions set `USE_CACHED_RESULT = FALSE`; the warehouse's local disk cache cannot
be turned off and is warm after the first repeat.

## Cost model

Costs are estimates computed from measured quantities and list prices passed as flags:

- BigQuery on-demand: `bytes_billed / 2^40 * --bq-usd-per-tib` (default 6.25).
- Snowflake: `execution_seconds / 3600 * credits_per_hour(size) * --sf-usd-per-credit`
  (default 3.0, X-Small = 1 credit an hour). This undercounts: it excludes the 60 s minimum
  billed on each resume and the idle time before auto-suspend (60 s in `infra/snowflake`).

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
- The incremental run costs 84-93% of a full refresh at every size. Only `fct_brand_daily`
  is incremental (3-day lookback); `fct_share_of_attention` and `fct_buzz_events` are tables
  rebuilt in full on every run. Per-model timings were not recorded.
- Reconciliation grows fastest (28x wall, 52x CPU): it compares every row of every column
  with one join per column. This is the first component to change for large tables; see
  [reconciliation.md](reconciliation.md#limits).
- Mart queries stay under 5 ms: the marts are one row per brand and day.

## BigQuery and Snowflake

Not executed. Running them needs `--allow-cloud`, credentials and an account that bills,
and the user's approval for each run. `tests/test_bench.py` covers only the opt-in guard,
report rendering and spec parsing; the cloud branches (job statistics,
`query_history_by_session`, the Snowflake load phases) have not run against a real account.

## Reproduce

```bash
make bench BRANDS=150 DAYS=730 REPEATS=5
pulse bench --warehouse snowflake --brands 150 --days 730 --allow-cloud   # billable
```
