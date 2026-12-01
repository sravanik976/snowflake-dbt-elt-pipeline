{# md5 surrogate key over a list of columns, null-safe #}
{% macro surrogate_key(columns) -%}
    {%- set parts = [] -%}
    {%- for col in columns -%}
        {%- do parts.append("coalesce(cast(" ~ col ~ " as " ~ dbt.type_string() ~ "), '_null_')") -%}
    {%- endfor -%}
    {{ dbt.hash(parts | join(" || '|' || ")) }}
{%- endmacro %}


{# yyyymmddhh integer key into dim_time #}
{% macro time_key(ts) -%}
    cast(
        extract(year from {{ ts }}) * 1000000
      + extract(month from {{ ts }}) * 10000
      + extract(day from {{ ts }}) * 100
      + extract(hour from {{ ts }})
    as integer)
{%- endmacro %}


{# ISO day of week, Monday = 1 .. Sunday = 7 #}
{% macro day_of_week_iso(ts) -%}
    {{ return(adapter.dispatch('day_of_week_iso')(ts)) }}
{%- endmacro %}

{% macro default__day_of_week_iso(ts) -%}
    extract(isodow from {{ ts }})
{%- endmacro %}

{% macro snowflake__day_of_week_iso(ts) -%}
    dayofweekiso({{ ts }})
{%- endmacro %}


{% macro end_of_time() -%}
    cast('9999-12-31 00:00:00' as {{ dbt.type_timestamp() }})
{%- endmacro %}
