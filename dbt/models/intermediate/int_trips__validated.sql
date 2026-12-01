-- Derived measures plus data quality flags. Nothing is dropped here, so the
-- rejected rows stay queryable; the fact table keeps only is_valid_trip.

with trips as (

    select * from {{ ref('stg_tlc__trips') }}

),

derived as (

    select
        *,
        {{ dbt.datediff('pickup_at', 'dropoff_at', 'second') }} / 60.0 as trip_duration_minutes,
        fare_amount + extra_amount + mta_tax_amount + tip_amount + tolls_amount
            + improvement_surcharge_amount + congestion_surcharge_amount + airport_fee_amount
            as component_total_amount
    from trips

),

flagged as (

    select
        *,
        trip_duration_minutes <= 0                    as dq_non_positive_duration,
        trip_duration_minutes > 24 * 60               as dq_duration_over_24h,
        trip_distance_miles < 0                       as dq_negative_distance,
        trip_distance_miles > 200                     as dq_distance_outlier,
        fare_amount < 0 or total_amount < 0           as dq_negative_amount,
        pickup_location_id is null
            or dropoff_location_id is null            as dq_missing_location,
        pickup_at < cast('{{ var("dim_time_start") }}' as {{ dbt.type_timestamp() }})
            or pickup_at >= cast('{{ var("dim_time_end") }}' as {{ dbt.type_timestamp() }})
                                                      as dq_pickup_out_of_range
    from derived

)

select
    *,
    case
        when trip_duration_minutes > 0 and trip_distance_miles > 0
            then round(trip_distance_miles / (trip_duration_minutes / 60.0), 2)
    end as avg_speed_mph,
    case
        when fare_amount > 0 then round(tip_amount / fare_amount, 4)
    end as tip_pct_of_fare,
    not (
        dq_non_positive_duration
        or dq_duration_over_24h
        or dq_negative_distance
        or dq_distance_outlier
        or dq_negative_amount
        or dq_missing_location
        or dq_pickup_out_of_range
    ) as is_valid_trip
from flagged
