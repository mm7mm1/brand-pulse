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
-- instead of only the dates it has not seen. A backfill of older months is a --full-refresh.
with pageviews as (
    select * from {{ ref('stg_wiki__pageviews') }}
    {% if is_incremental() %}
    -- An empty target (max is null) rebuilds everything instead of loading nothing forever
    where view_date >= (
        select coalesce(
            cast({{ dbt.dateadd('day', -var('lookback_days'), 'max(view_date)') }} as date),
            cast('1900-01-01' as date)
        )
        from {{ this }}
    )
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
