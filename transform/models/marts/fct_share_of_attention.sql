-- Share of attention: a brand's slice of all the views its category got that day - the
-- pageview analogue of share of voice. The 7-day averages count rows, which is safe
-- because assert_no_missing_days fails the build on any gap. Ratios and averages are
-- computed in double precision so the three warehouses agree to the last bits that matter.
with daily as (
    select * from {{ ref('fct_brand_daily') }}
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
)

select
    *,
    avg(share_of_attention) over (
        partition by brand_id order by view_date rows between 6 preceding and current row
    ) as share_7d_avg,
    {{ ratio('views_7d_avg', 'lag(views_7d_avg, 7) over (partition by brand_id order by view_date)') }}
        - 1 as views_wow_change
from shares
