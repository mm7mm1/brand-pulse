-- A registry edit - a brand's category or display name - reaches only the days an
-- incremental run rewrites; older rows keep the old values until a --full-refresh.
{% for model in ['fct_brand_daily', 'fct_share_of_attention'] %}
select '{{ model }}' as model, m.brand_id, m.view_date, m.category, b.category as registry_category
from {{ ref(model) }} as m
inner join {{ ref('stg_brands') }} as b on b.brand_id = m.brand_id
where m.category != b.category or m.brand_name != b.brand_name
{% if not loop.last %}union all{% endif %}
{% endfor %}
