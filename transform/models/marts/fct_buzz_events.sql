-- A buzz event is a day far above the brand's own baseline: a z-score against the previous
-- N days, with the day itself excluded so a spike does not inflate its own baseline.
-- The window is spelled out in each OVER clause: Snowflake has no named WINDOW clause.
{% set baseline_days = var('buzz_baseline_days') %}
{% set baseline %}
    partition by brand_id order by view_date
    rows between {{ baseline_days }} preceding and 1 preceding
{% endset %}

with daily as (
    select
        brand_id,
        brand_name,
        category,
        view_date,
        views,
        cast(views as {{ type_double() }}) as views_double
    from {{ ref('fct_brand_daily') }}
),

scored as (
    select
        *,
        avg(views_double) over ({{ baseline }}) as baseline_avg,
        stddev_samp(views_double) over ({{ baseline }}) as baseline_std,
        count(*) over ({{ baseline }}) as baseline_rows
    from daily
),

with_score as (
    select
        *,
        {{ ratio('views_double - baseline_avg', 'baseline_std') }} as z_raw
    from scored
)

select
    brand_id,
    brand_name,
    category,
    view_date,
    views,
    round(baseline_avg) as baseline_views,
    round({{ ratio('views', 'baseline_avg') }}, 2) as lift,
    round(z_raw, 2) as z_score
from with_score
where baseline_rows = {{ baseline_days }}
    and z_raw >= {{ var('buzz_z_threshold') }}
