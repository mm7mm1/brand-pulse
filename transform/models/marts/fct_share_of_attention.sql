-- Share of attention: a brand's slice of all the views its category got that day - the
-- pageview analogue of share of voice. The 7-day averages count rows, which is safe
-- because assert_no_missing_days fails the build on any gap. Ratios and averages are
-- computed in double precision so the three warehouses agree to the last bits that matter.
{#- Incremental: a run rewrites the days of the lookback window and nothing older. Every
    column of a day depends only on that day and earlier ones - the share on the same day's
    category total, the 7-day averages on the brand's last 7 rows, the week-over-week change
    on rows up to 13 days back - so the window is computed from input that starts 13 days
    before it, and only the window's days are written. -#}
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
{% set history_days = 13 %}

with daily as (
    select * from {{ ref('fct_brand_daily') }}
    {% if is_incremental() %}
    where view_date >= {{ window_start(history_days) }}
    {% endif %}
),

shares as (
    select
        brand_id,
        brand_name,
        category,
        view_date,
        views,
        {{ ratio('views', 'sum(views) over (partition by category, view_date)') }}
            as share_of_attention,
        avg(cast(views as {{ type_double() }})) over (
            partition by brand_id order by view_date rows between 6 preceding and current row
        ) as views_7d_avg
    from daily
),

final as (
    select
        *,
        avg(share_of_attention) over (
            partition by brand_id order by view_date rows between 6 preceding and current row
        ) as share_7d_avg,
        {{ ratio('views_7d_avg', 'lag(views_7d_avg, 7) over (partition by brand_id order by view_date)') }}
            - 1 as views_wow_change
    from shares
)

select * from final
{% if is_incremental() %}
where view_date >= {{ window_start() }}
{% endif %}
