{% macro window_start(history_days=0) -%}
    {#- The first day an incremental run rewrites - the lookback window before the table's
        last day - moved back by the history the model's window functions read. An empty
        target (max is null) rebuilds everything instead of loading nothing forever. -#}
    (
        select coalesce(
            cast({{ dbt.dateadd('day', -(var('lookback_days') + history_days), 'max(view_date)') }} as date),
            cast('1900-01-01' as date)
        )
        from {{ this }}
    )
{%- endmacro %}

