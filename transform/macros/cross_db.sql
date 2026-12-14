{#- Cross-warehouse helpers. Business logic stays in the models; only the spelling of types
    and the one arithmetic rule that differs between engines live here. -#}

{% macro type_double() -%}
    {{ return(adapter.dispatch('type_double', 'brand_pulse')()) }}
{%- endmacro %}

{#- dbt.type_float() is FLOAT on DuckDB, which is single precision there. DOUBLE is 64-bit on
    DuckDB and Snowflake (where every float is double); BigQuery spells it FLOAT64. -#}
{% macro default__type_double() %}double{% endmacro %}
{% macro bigquery__type_double() %}float64{% endmacro %}


{% macro ratio(numerator, denominator) -%}
    {#- Division in double precision, null when the denominator is zero.
        Snowflake divides fixed-point numbers with a limited result scale (1.0 * 3 / 7 keeps
        about seven decimals) and BigQuery raises on division by zero; casting both sides
        to double and guarding with nullif gives the same answer on all three engines. -#}
    cast({{ numerator }} as {{ type_double() }})
        / nullif(cast({{ denominator }} as {{ type_double() }}), 0)
{%- endmacro %}


{% macro month_key(d) -%}
    {{ return(adapter.dispatch('month_key')(d)) }}
{%- endmacro %}

{% macro default__month_key(d) -%}
    to_char({{ d }}, 'YYYY-MM')
{%- endmacro %}

{% macro bigquery__month_key(d) -%}
    format_date('%Y-%m', {{ d }})
{%- endmacro %}

{% macro duckdb__month_key(d) -%}
    strftime({{ d }}, '%Y-%m')
{%- endmacro %}
