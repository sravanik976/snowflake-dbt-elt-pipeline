-- Type 2 location dimension built from the zone snapshot.
--
-- The first version of each zone is back-dated to 1900-01-01: the snapshot
-- only starts recording when the pipeline was switched on, but trips from
-- before that date still need a zone to join to.

with history as (

    select
        location_id,
        borough,
        zone_name,
        service_zone,
        cast(dbt_valid_from as {{ dbt.type_timestamp() }}) as snapshot_valid_from,
        cast(dbt_valid_to as {{ dbt.type_timestamp() }})   as snapshot_valid_to,
        row_number() over (partition by location_id order by dbt_valid_from) as version_number
    from {{ ref('snap_taxi_zones') }}

),

versions as (

    select
        {{ surrogate_key(['location_id', 'snapshot_valid_from']) }} as location_key,
        location_id,
        borough,
        zone_name,
        service_zone,
        location_id in (1, 132, 138) as is_airport,
        version_number,
        case
            when version_number = 1 then cast('1900-01-01' as {{ dbt.type_timestamp() }})
            else snapshot_valid_from
        end as valid_from,
        coalesce(snapshot_valid_to, {{ end_of_time() }}) as valid_to,
        snapshot_valid_to is null as is_current
    from history

),

unknown_member as (

    select
        '-1'                         as location_key,
        -1                           as location_id,
        'Unknown'                    as borough,
        'Unknown'                    as zone_name,
        cast(null as {{ dbt.type_string() }}) as service_zone,
        false                        as is_airport,
        1                            as version_number,
        cast('1900-01-01' as {{ dbt.type_timestamp() }}) as valid_from,
        {{ end_of_time() }}          as valid_to,
        true                         as is_current

)

select * from versions
union all
select * from unknown_member
