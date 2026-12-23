-- Share of attention: a brand's slice of all the views its category got that day - the
-- pageview analogue of share of voice. The 7-day averages count rows, which is safe
-- because assert_no_missing_days fails the build on any gap. Ratios and averages are
-- computed in double precision so the three warehouses agree to the last bits that matter.
--
-- A day on which an active brand has not arrived yet has no share for anyone in its category:
-- dividing by the brands that did arrive would overstate every one of them. The rows stay,
-- with their views, and a later run fills the shares in. A 7-day average is null until its
-- window holds 7 rows, and the 7-day share also while one of its days is incomplete.
{#- Incremental: a run rewrites the days of the lookback window and nothing older. Every
    column of a day depends only on that day and earlier ones - the share on the same day's
    category total, the 7-day averages on the brand's last 7 rows, the week-over-week change
    on rows up to 13 days back - so the window is computed from input that starts 13 days
    before it, and only the window's days are written. A brand's first day is the exception:
    it is read from the whole daily mart, or a window would mistake its own start for it. -#}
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
{% set last_7_rows = 'partition by brand_id order by view_date rows between 6 preceding and current row' %}

with daily as (
    select * from {{ ref('fct_brand_daily') }}
    {% if is_incremental() %}
    where view_date >= {{ window_start(history_days) }}
    {% endif %}
),

started as (
    select b.brand_id, b.category, min(f.view_date) as first_day
    from {{ ref('fct_brand_daily') }} as f
    inner join {{ ref('stg_brands') }} as b on b.brand_id = f.brand_id
    where b.is_active
    group by b.brand_id, b.category
),

incomplete as (
    select distinct c.category, c.view_date
    from (select distinct category, view_date from daily) as c
    inner join started as s on s.category = c.category and s.first_day <= c.view_date
    left join daily as d on d.brand_id = s.brand_id and d.view_date = c.view_date
    where d.brand_id is null
),

shares as (
    select
        d.brand_id,
        d.brand_name,
        d.category,
        d.view_date,
        d.views,
        case when i.view_date is null then 1 else 0 end as is_complete,
        case
            when i.view_date is null
                then {{ ratio('d.views', 'sum(d.views) over (partition by d.category, d.view_date)') }}
        end as share_of_attention
    from daily as d
    left join incomplete as i on i.category = d.category and i.view_date = d.view_date
),

averages as (
    select
        *,
        case
            when count(*) over ({{ last_7_rows }}) = 7
                then avg(cast(views as {{ type_double() }})) over ({{ last_7_rows }})
        end as views_7d_avg,
        case
            when sum(is_complete) over ({{ last_7_rows }}) = 7
                then avg(share_of_attention) over ({{ last_7_rows }})
        end as share_7d_avg
    from shares
),

final as (
    select
        brand_id,
        brand_name,
        category,
        view_date,
        views,
        share_of_attention,
        views_7d_avg,
        share_7d_avg,
        {{ ratio('views_7d_avg', 'lag(views_7d_avg, 7) over (partition by brand_id order by view_date)') }}
            - 1 as views_wow_change
    from averages
)

select * from final
{% if is_incremental() %}
where view_date >= {{ window_start() }}
{% endif %}
