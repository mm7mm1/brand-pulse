# Reconciliation

`pulse reconcile LEFT RIGHT` answers one question: did two builds of the same lake produce
the same tables, and if not, which records differ?

```bash
pulse reconcile duckdb:data/warehouse.duckdb snowflake --report recon.md --json recon.json
pulse reconcile duckdb:data/a.duckdb duckdb:data/b.duckdb --table fct_brand_daily
```

A side is `duckdb:<path>`, `bigquery:<project>` or `snowflake`. The exit code is 1 when any
check fails, so a CI step or the integration workflow fails with the report attached.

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

## Normalisation

Both sides are pulled as Arrow and converted to one type system before any comparison:
column names to lower case (Snowflake returns upper case), integers to int64, NUMBER with a
scale of 0 to int64 and with a fraction to float64, floats to float64, timestamps to UTC
microseconds. Snowflake's TIMESTAMP_TZ is converted to UTC in the query, because an Arrow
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
engines can land on either side of a rounding boundary. Integers, strings, dates and
timestamps must match exactly.

## Edge cases under test

`tests/test_scenarios.py` builds the real project on DuckDB from lakes written by the real
ingestion code and asserts either equality with a clean rebuild or a named failure:

| Case | Expected outcome |
|---|---|
| Late-arriving data, restated days inside the lookback | incremental build equals full refresh |
| Empty batch (incremental run with no new data) | output unchanged |
| Historical correction older than the lookback | reconciliation names the brand, day and both values; `--full-refresh` restores equality |
| Duplicate records (a second file for one brand-month) | build fails on `unique_key` of staging |
| Missing date inside a brand's series | build fails on `assert_no_missing_days` |
| A brand that stopped loading | build fails on `assert_active_brands_are_current` |
| Unexpected NULL views | build fails on `not_null` |
| A column added to a lake file | ignored; output equals the build without it |
| Repeated ingestion of the same window | same lake rows, same marts |

`tests/test_reconcile.py` covers the comparator itself on hand-made tables: Snowflake-style
upper-case decimals against DuckDB types, time zones, tolerances, duplicates, missing rows,
nulls, added columns and type changes.

## Limits

- Tables are pulled whole. Right for marts of thousands to a few million rows; beyond that
  the aggregate and dimension checks belong in SQL on each warehouse, with row-level
  comparison on a sample or on hashed key ranges.
- Live cross-warehouse runs (`integration.yml`) have not been executed: the comparator and
  the scenarios are verified on DuckDB only.
