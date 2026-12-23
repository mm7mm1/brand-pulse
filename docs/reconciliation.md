# Reconciliation

`pulse reconcile LEFT RIGHT` answers one question: did two builds of the same lake produce
the same tables, and if not, which records differ?

```bash
pulse reconcile duckdb:data/warehouse.duckdb snowflake --report recon.md --json recon.json
pulse reconcile duckdb:data/a.duckdb duckdb:data/b.duckdb --table fct_brand_daily
```

A side is `duckdb:<path>`, `bigquery:<project>` or `snowflake`. The exit code is 1 when any
check fails, so a CI step or the integration workflow fails with the report attached.

## Modes

| Mode | What moves | Use |
|---|---|---|
| `full` | every row of both tables | small tables; the reference behaviour |
| `hierarchical` | one profile row per partition, then the rows of mismatched partitions only | large tables, cross-warehouse |
| `auto` (default) | `full` below `--full-threshold-rows` (50,000) on both sides, else `hierarchical` | |
| `--exact` | `full` with every tolerance at zero | when a difference in the last bit matters |

Hierarchical mode, per table:

1. Each warehouse computes, in one SQL scan, a profile per partition (a day, a month, or one
   of N buckets of the key's hash): rows, distinct keys, null keys, nulls per column, a
   checksum of the exact columns, and count, sum, min, max and a key-weighted sum of every
   float column.
2. Profiles are compared: row count, duplicate and null keys, nulls, then partition by
   partition. A partition differs if any count or checksum differs, or a float statistic
   differs beyond tolerance. The key-weighted sum catches two rows swapping values, which
   leaves the plain sum unchanged.
3. Up to `--max-drill-partitions` (20) mismatched partitions are pulled on both sides and
   compared with the full checks, so the report names keys, columns and values as in full
   mode. Past the limit, the partitions check still lists every mismatched partition and
   fails; only the row-level samples are limited, with a note in the report.

### The checksum

Warehouse hash functions disagree with each other, so none is used. Every warehouse builds
the same canonical text of a row and takes its MD5, which is standardised and identical
everywhere for the same bytes:

| Type | Canonical text |
|---|---|
| null | `~` (a value is `<length>:<text>`, so it can never equal `~`) |
| integer, decimal with scale 0 | decimal digits |
| decimal | the unscaled integer at the larger of the two sides' scales: 12.5 and 12.50 match |
| date | days since 1970-01-01 |
| timestamp | microseconds since the epoch, UTC: time zones and display formats drop out |
| boolean | `true` / `false` |
| string | the exact characters, prefixed with their length in code points; no trimming, case folding or Unicode normalisation |

Columns are joined in name order, so column order does not matter. Floats are not hashed:
their text differs between engines; they are compared by the statistics above. Two 32-bit
slices of each MD5 are summed separately per partition (order-independent), so a partition
checksum is a pair of 64-bit sums. Before it is trusted, every engine hashes a fixed set of
edge-case rows (combining characters, emoji, separators, epoch boundaries, a leap day,
decimal scales, nulls) and must reproduce the Python reference; if it does not, that run
falls back to full mode with a note in the report.

### Accuracy, scale and cost

| | full | hierarchical |
|---|---|---|
| Detects | every difference beyond tolerance | the same, except as below |
| Can miss | nothing | a change that keeps both checksum sums equal (about 2^-64 per partition by chance, more for deliberately crafted input); float changes that keep count, sum, min, max and weighted sum within tolerance |
| Rows moved | both tables | partitions x 2, plus mismatched partitions |
| Memory | grows with the table | grows with the partitions and the mismatches |
| Warehouse cost | one full read of each table | one full read (the profile scan), plus filtered reads of mismatched partitions |

Measured on DuckDB against DuckDB, median of 3, child-process wall time and peak RSS
(`pulse bench-reconcile`, results in `bench/results/reconcile-*`):

| dataset | mode | identical: s / MB / rows moved | corrupted: s / MB / rows moved | staging view, s |
|---|---|---|---|---|
| 15 x 365 (5,910 rows) | full | 0.52 / 182 / 35,590 | 0.52 / 182 / 35,589 | 0.25 |
| 15 x 365 (5,910 rows) | hierarchical | 0.32 / 188 / 2,478 | 0.58 / 237 / 2,602 | 0.08 |
| 150 x 730 (113,850 rows) | full | 2.06 / 502 / 685,630 | 2.01 / 395 / 685,629 | 1.62 |
| 150 x 730 (113,850 rows) | hierarchical | 1.93 / 214 / 5,750 | 2.22 / 255 / 6,982 | 1.35 |
| 500 x 730 (379,500 rows) | full | 5.23 / 592 / 2,285,270 | 5.39 / 746 / 2,285,269 | 4.55 |
| 500 x 730 (379,500 rows) | hierarchical | 5.18 / 268 / 6,040 | 5.46 / 315 / 10,115 | 4.49 |
| 1500 x 730 (1,138,500 rows) | full | 15.14 / 1090 / 6,855,904 | 14.99 / 1201 / 6,855,903 | 14.42 |
| 1500 x 730 (1,138,500 rows) | hierarchical | 14.62 / 439 / 6,048 | 15.98 / 528 / 18,281 | 13.39 |

Git 913634b, macOS arm64, 10 CPUs; an import-only child process takes 0.19 s and 83 MB.

Locally the wall time is about equal: from 150 brands up, 70-95% of it is the staging view,
which opens every lake file in either mode, and moving rows out of a local DuckDB file
costs almost nothing. What changes is what moves: 100-1,100x fewer rows and 1.5-2.5x less
peak memory from 150 brands up, growing with the table. Against a warehouse, those rows cross the network and are held in the
memory of the machine running the comparison, so that is where the difference shows; the
warehouse side reads each table once in both modes. Both modes gave the same verdict and
named the same 6 corrupted keys at every scale.

## Tables

In order, input first: if staging differs, the inputs were not identical and the gold
differences below it follow from that.

| Table | Key | Dimensions | Measures |
|---|---|---|---|
| `silver.stg_wiki__pageviews` | brand_id, view_date | brand_id | views |
| `config.brands` | brand_id | category | |
| `gold.fct_brand_daily` | brand_id, view_date | category, brand_id | views |
| `gold.fct_share_of_attention` | brand_id, view_date | category | views, shares, 7-day averages, WoW |
| `gold.fct_buzz_events` | brand_id, view_date | category | views, baseline, lift, z-score |

`_loaded_at` is compared by value in staging, where equal stamps show that both sides read the
same files. In `fct_brand_daily` only its presence, type and nulls are compared, and the report
says so: ingestion restamps a whole month while an incremental build copies the last days, so a
table built daily and a fresh build of the same lake keep different stamps for the same views.

## Normalisation

Pulled rows are converted to one type system before any comparison: column names to lower
case (Snowflake returns upper case), integers to int64, NUMBER with a scale of 0 to int64,
fractional decimals kept as exact decimals (cast to float only against a float column),
floats to float64, timestamps to UTC microseconds. Snowflake's TIMESTAMP_TZ is converted to UTC in the query, because an Arrow
column has one time zone and TIMESTAMP_TZ has one per row; a naive timestamp is then read
as UTC.

## Checks

| Check | Fails when | Sample in the report |
|---|---|---|
| schema | a column exists on one side only, or its type family differs | column names, types |
| row_count | row counts differ | |
| primary_key_left/right | a key is duplicated or null on that side | duplicated keys with counts |
| nulls | a column's null count differs | column, both counts |
| aggregates | count, sum, min or max of a measure differ beyond tolerance | measure, statistic, both values |
| dimensions | row count or a measure sum differs for a dimension value | value, both counts and sums |
| missing_rows | a key exists on one side only | side and key |
| values | a matched row differs in any column | key, column, both values |

Samples hold up to 10 rows, ordered by key, so the same failure reads the same way on
every run.

## Tolerances

Doubles match when `|a - b| <= abs_tol + 1e-9 * max(|a|, |b|)`. The relative term absorbs
summation order, which differs between engines and thread counts; `abs_tol` is zero except
for columns the model rounds (`lift`, `z_score` to 0.01, `baseline_views` to 1), where two
engines can land on either side of a rounding boundary. Integers, decimals, strings, dates and
timestamps must match exactly, in both modes.

## Edge cases under test

`tests/test_scenarios.py` builds the real project on DuckDB from lakes written by the real
ingestion code and asserts either equality with a clean rebuild or a named failure:

| Case | Expected outcome |
|---|---|
| Late-arriving data, restated days inside the lookback | incremental build equals full refresh |
| Empty batch (incremental run with no new data) | output unchanged |
| Historical correction older than the lookback | build fails on `assert_history_matches_the_lake`; reconciliation names the brand, day and both values; `--full-refresh` restores equality |
| Registry edit (a brand's category) | `assert_marts_match_the_registry` fails until `--full-refresh` |
| Incremental DuckDB run | compiled SQL bounds the lake folders it reads |
| Duplicate records (a second file for one brand-month) | build fails on `unique_key` of staging |
| Missing date inside a brand's series | build fails on `assert_no_missing_days` |
| A brand that stopped loading | build fails on `assert_active_brands_are_current` with every mart untouched; no `--full-refresh` needed when it returns |
| One brand's last day has not arrived | its category has no share for that day, the other categories do; the next run fills it in and equals a full refresh |
| A retired brand (`is_active` false) | its category keeps its shares |
| A source that answers but publishes no new day | `dbt source freshness` fails on `pageviews_days` once the newest day is 4 days back |
| Unexpected NULL views | build fails on `not_null` |
| A column added to a lake file | ignored; output equals the build without it |
| Repeated ingestion of the same window | same lake rows, same marts |

`tests/test_reconcile.py` covers the comparator itself on hand-made tables: Snowflake-style
upper-case decimals against DuckDB types, time zones, tolerances, duplicates, missing rows,
nulls, added columns and type changes. `tests/test_profile.py` covers hierarchical mode:
the self-test on DuckDB, the generated SQL parsed in all three dialects, null against
empty string, time zones, decimal scale, column order, float swaps, duplicates, missing
rows, the fallback to full mode, `--exact`, and 12 seeded random corruptions on which both
modes must give the same verdict and the same keys.

## Limits

- Partitions are days or months of `view_date`, or key-hash buckets for tables without a
  date. A table partitioned by day and spanning decades produces many profile rows; use
  month grain.
- Floats are never hashed; a float change inside tolerance is invisible in both modes, by
  design.
- Duplicate keys fail the key check in both modes, and the drill-down compares
  partitions that have them row for row, but the report cannot say which of two duplicate
  rows is "the" row.
- Live cross-warehouse runs have not been executed: the comparator, the SQL of all three
  dialects (parsed with sqlglot) and the self-test are verified on DuckDB only.
  `pulse integration` ([integration.md](integration.md)) is the first real check.
