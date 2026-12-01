{% test not_negative(model, column_name) %}
    select {{ column_name }}
    from {{ model }}
    where {{ column_name }} < 0
{% endtest %}


{% test value_between(model, column_name, min_value, max_value) %}
    select {{ column_name }}
    from {{ model }}
    where {{ column_name }} < {{ min_value }}
       or {{ column_name }} > {{ max_value }}
{% endtest %}


{#
    SCD2 sanity check: for each natural key the validity windows must not
    overlap and there must be exactly one open (current) row.
#}
{% test valid_scd2_windows(model, natural_key, valid_from, valid_to, is_current) %}
    with windows as (
        select
            {{ natural_key }} as nk,
            {{ valid_from }} as vf,
            {{ valid_to }} as vt,
            {{ is_current }} as cur,
            lead({{ valid_from }}) over (partition by {{ natural_key }} order by {{ valid_from }}) as next_vf
        from {{ model }}
    ),
    overlapping as (
        select nk from windows where next_vf is not null and next_vf < vt
    ),
    current_counts as (
        select nk from windows group by nk having sum(case when cur then 1 else 0 end) <> 1
    )
    select nk from overlapping
    union all
    select nk from current_counts
{% endtest %}
