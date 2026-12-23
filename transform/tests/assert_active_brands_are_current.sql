-- Every active brand is loaded through the latest day minus the lookback. A brand that
-- failed ingestion for longer than that has a gap the daily runs no longer reach, and
-- assert_no_missing_days cannot see it because the gap is at the end of the series. It
-- reads staging, so a failure stops the build before any mart is replaced: the marts keep
-- agreeing with each other, and the next good build continues from the day they stopped at.
with last_day as (
    select max(view_date) as max_day from {{ ref('stg_wiki__pageviews') }}
),

per_brand as (
    select brand_id, max(view_date) as brand_last_day
    from {{ ref('stg_wiki__pageviews') }}
    group by brand_id
)

select b.brand_id, p.brand_last_day, l.max_day
from {{ ref('stg_brands') }} as b
cross join last_day as l
left join per_brand as p on p.brand_id = b.brand_id
where b.is_active
    and (
        p.brand_last_day is null
        or p.brand_last_day < cast({{ dbt.dateadd('day', -var('lookback_days'), 'l.max_day') }} as date)
    )
