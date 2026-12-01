with source as (

    select * from {{ source('tlc', 'taxi_zones') }}

),

latest as (

    select *
    from source
    qualify row_number() over (
        partition by location_id
        order by updated_at desc, _loaded_at desc
    ) = 1

)

select
    cast(location_id as integer)        as location_id,
    trim(borough)                       as borough,
    trim(zone)                          as zone_name,
    nullif(trim(service_zone), 'N/A')   as service_zone,
    cast(updated_at as {{ dbt.type_timestamp() }}) as updated_at
from latest
