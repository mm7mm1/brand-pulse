-- An incremental run rewrites only the lookback window. History it never saw - a brand
-- added to the registry and backfilled, a correction older than the window - leaves the
-- marts out of step with the lake; this fails the build until a --full-refresh rebuilds
-- them. Days and views per brand, in every mart with a row per brand and day.
-- Not covered: a brand removed from the registry. Its files are still in the lake, so the
-- relationships test on staging fails first, and a --full-refresh does not help: retire a
-- brand with is_active = false instead (docs/decisions.md, 5).
{#- It reads the whole lake, which on DuckDB opens every file: the one part of a daily
    build that grows with history. Tagged so a large deployment can run it weekly with
    `dbt build --exclude tag:full_lake_scan` (docs/benchmarks.md). -#}
{{ config(tags=['full_lake_scan']) }}
with lake as (
    select brand_id, count(*) as days, sum(views) as views
    from {{ ref('stg_wiki__pageviews') }}
    where brand_id in (select brand_id from {{ ref('stg_brands') }})
    group by brand_id
)

{% for model in ['fct_brand_daily', 'fct_share_of_attention'] %}
select
    '{{ model }}' as model,
    coalesce(l.brand_id, m.brand_id) as brand_id,
    l.days as lake_days,
    m.days as model_days,
    l.views as lake_views,
    m.views as model_views
from lake as l
full outer join (
    select brand_id, count(*) as days, sum(views) as views
    from {{ ref(model) }}
    group by brand_id
) as m on m.brand_id = l.brand_id
where l.days is distinct from m.days or l.views is distinct from m.views
{% if not loop.last %}union all{% endif %}
{% endfor %}
