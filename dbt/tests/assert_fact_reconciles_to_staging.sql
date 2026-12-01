-- Every valid trip in staging must be in the fact table, and nothing else.

with expected as (
    select trip_id from {{ ref('int_trips__validated') }} where is_valid_trip
),
actual as (
    select trip_id from {{ ref('fact_trips') }}
)
select 'missing_from_fact' as issue, e.trip_id
from expected e left join actual a on a.trip_id = e.trip_id
where a.trip_id is null
union all
select 'unexpected_in_fact' as issue, a.trip_id
from actual a left join expected e on e.trip_id = a.trip_id
where e.trip_id is null
