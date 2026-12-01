-- Daily pickups and revenue by pickup zone, using the zone attributes that
-- were in effect at the time of each trip.

select
    f.pickup_date,
    l.location_id                            as pickup_location_id,
    l.borough                                as pickup_borough,
    l.zone_name                              as pickup_zone,
    l.service_zone                           as pickup_service_zone,
    count(*)                                 as trip_count,
    sum(f.passenger_count)                   as passenger_count,
    round(avg(f.trip_distance_miles), 2)     as avg_trip_distance_miles,
    round(avg(f.trip_duration_minutes), 2)   as avg_trip_duration_minutes,
    round(avg(f.avg_speed_mph), 2)           as avg_speed_mph,
    sum(f.fare_amount)                       as fare_amount,
    sum(f.tip_amount)                        as tip_amount,
    sum(f.total_amount)                      as total_amount,
    sum(case when f.is_airport_trip then 1 else 0 end) as airport_trip_count
from {{ ref('fact_trips') }} f
join {{ ref('dim_locations') }} l
    on l.location_key = f.pickup_location_key
group by 1, 2, 3, 4, 5
