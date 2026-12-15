{#- Primary-key uniqueness over one or more columns, without a package dependency.
    Fails with one row per duplicated key, so the failure names the offending records. -#}
{% test unique_key(model, columns) %}
select
    {{ columns | join(', ') }},
    count(*) as row_count
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
