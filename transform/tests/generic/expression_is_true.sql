{#- Row-level assertion: returns every row where the expression does not hold. A null result
    counts as a failure, so a check such as `views >= 0` also rejects null views. -#}
{% test expression_is_true(model, expression, column_name=none) %}
select *
from {{ model }}
where not coalesce({{ expression }}, false)
{% endtest %}
