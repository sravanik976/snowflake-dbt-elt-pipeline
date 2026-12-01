-- One row per trip: the latest extracted version of each source row.
-- Raw is append-only and the extractor deliberately re-reads a lookback
-- window, so duplicates and older versions are expected here.

with source as (

    select * from {{ source('tlc', 'trips') }}

),

latest as (

    select *
    from source
    qualify row_number() over (
        partition by trip_id
        order by updated_at desc, _loaded_at desc
    ) = 1

)

select
    cast(trip_id as bigint)                        as trip_id,
    cast(vendor_id as integer)                     as vendor_id,
    cast(pickup_at as {{ dbt.type_timestamp() }})  as pickup_at,
    cast(dropoff_at as {{ dbt.type_timestamp() }}) as dropoff_at,
    cast(passenger_count as integer)               as passenger_count,
    cast(trip_distance as numeric(9, 2))           as trip_distance_miles,
    cast(coalesce(rate_code_id, 99) as integer)    as rate_code_id,
    store_and_fwd_flag = 'Y'                       as is_store_and_forward,
    cast(pu_location_id as integer)                as pickup_location_id,
    cast(do_location_id as integer)                as dropoff_location_id,
    cast(coalesce(payment_type, 5) as integer)     as payment_type_id,

    cast(fare_amount as numeric(10, 2))            as fare_amount,
    cast(extra as numeric(10, 2))                  as extra_amount,
    cast(mta_tax as numeric(10, 2))                as mta_tax_amount,
    cast(tip_amount as numeric(10, 2))             as tip_amount,
    cast(tolls_amount as numeric(10, 2))           as tolls_amount,
    cast(improvement_surcharge as numeric(10, 2))  as improvement_surcharge_amount,
    cast(coalesce(congestion_surcharge, 0) as numeric(10, 2)) as congestion_surcharge_amount,
    cast(coalesce(airport_fee, 0) as numeric(10, 2))          as airport_fee_amount,
    cast(total_amount as numeric(10, 2))           as total_amount,

    updated_at                                     as source_updated_at,
    _batch_id,
    _loaded_at

from latest
