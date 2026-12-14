{#- An incremental run replaces whole days: every row dated inside the lookback window is
    rewritten, on every warehouse. BigQuery does it by overwriting the day partitions (no
    scan of the rest of the table); DuckDB and Snowflake delete the window's days and insert
    them again. unique_key is therefore the day, not the grain - the grain (brand, day) is
    enforced by the unique_key test in _marts.yml. -#}
{{
  config(
    materialized='incremental',
    incremental_strategy=('insert_overwrite' if target.type == 'bigquery' else 'delete+insert'),
    unique_key='view_date',
    partition_by=(
      {'field': 'view_date', 'data_type': 'date', 'granularity': 'day'}
      if target.type == 'bigquery' else none
    ),
    cluster_by=(['category', 'brand_id'] if target.type == 'bigquery' else none),
    on_schema_change='append_new_columns'
  )
}}
{#- Partitioning and clustering are BigQuery-only: dbt-duckdb reads partition_by as a list of
    columns for its own file layouts, and on Snowflake a clustering key turns on automatic
    clustering, billed serverless compute for a table that fits in one micro-partition. -#}

-- The source restates recent days, so an incremental run rebuilds a trailing window
-- instead of only the dates it has not seen. A backfill of older months is a --full-refresh;
-- assert_history_matches_the_lake fails the build until it is done.
{#- DuckDB reads the lake in place, and only a literal bound on the month folder lets it
    skip the folders before the window: with the bound in a subquery it opened every file
    (docs/benchmarks.md). The bound is read from this table at run time; the other
    warehouses read a table and filter on view_date alone. `dbt compile --no-introspect` has
    no connection to ask, and compiles the filter without the bound. -#}
{% set lake_from = none %}
{% if is_incremental() and target.type == 'duckdb' and execute and flags.INTROSPECT is not false %}
    {% set last_day = run_query('select max(view_date) from ' ~ this).columns[0].values()[0] %}
    {% if last_day %}
        {% set lake_from = (last_day - modules.datetime.timedelta(days=var('lookback_days'))).strftime('%Y-%m') %}
    {% endif %}
{% endif %}

with pageviews as (
    select * from {{ ref('stg_wiki__pageviews') }}
    {% if is_incremental() %}
    where view_date >= {{ window_start() }}
        {% if lake_from %}and _lake_month >= '{{ lake_from }}'{% endif %}
    {% endif %}
)

select
    p.brand_id,
    b.brand_name,
    b.category,
    p.view_date,
    p.views,
    p._loaded_at
from pageviews as p
inner join {{ ref('stg_brands') }} as b on b.brand_id = p.brand_id
