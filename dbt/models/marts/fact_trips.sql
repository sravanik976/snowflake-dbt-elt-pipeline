{{
    config(
        materialized='incremental',
        unique_key='trip_id',
        incremental_strategy=('merge' if target.type == 'snowflake' else 'delete+insert'),
        on_schema_change='append_new_columns',
        cluster_by=(['pickup_date'] if target.type == 'snowflake' else none)
    )
}}

-- Grain: one row per valid trip.
-- Incremental on _loaded_at with a lookback, merged on trip_id, so a trip
-- corrected in the source after it was first loaded is updated in place.

with trips as (

    select *
    from {{ ref('int_trips__validated') }}
    where is_valid_trip

    {% if is_incremental() %}
      and _loaded_at > (
          select {{ dbt.dateadd('hour', -1 * var('incremental_lookback_hours'), 'max(_loaded_at)') }}
          from {{ this }}
      )
    {% endif %}

),

locations as (

    select * from {{ ref('dim_locations') }}

)

select
    t.trip_id,

    {{ time_key('t.pickup_at') }}               as pickup_time_key,
    {{ time_key('t.dropoff_at') }}              as dropoff_time_key,
    coalesce(pu.location_key, '-1')             as pickup_location_key,
    coalesce(dl.location_key, '-1')             as dropoff_location_key,
    t.vendor_id,
    t.payment_type_id,
    t.rate_code_id,

    t.pickup_at,
    t.dropoff_at,
    cast(t.pickup_at as date)                   as pickup_date,
    t.is_store_and_forward,
    coalesce(pu.is_airport, false) or coalesce(dl.is_airport, false) as is_airport_trip,

    t.passenger_count,
    t.trip_distance_miles,
    round(t.trip_duration_minutes, 2)           as trip_duration_minutes,
    t.avg_speed_mph,
    t.fare_amount,
    t.extra_amount,
    t.mta_tax_amount,
    t.tip_amount,
    t.tolls_amount,
    t.improvement_surcharge_amount,
    t.congestion_surcharge_amount,
    t.airport_fee_amount,
    t.total_amount,
    t.tip_pct_of_fare,

    t.source_updated_at,
    t._loaded_at

from trips t
left join locations pu
    on  pu.location_id = t.pickup_location_id
    and t.pickup_at >= pu.valid_from
    and t.pickup_at <  pu.valid_to
left join locations dl
    on  dl.location_id = t.dropoff_location_id
    and t.pickup_at >= dl.valid_from
    and t.pickup_at <  dl.valid_to
