select trip_id, pickup_at, dropoff_at
from {{ ref('fact_trips') }}
where dropoff_at <= pickup_at
