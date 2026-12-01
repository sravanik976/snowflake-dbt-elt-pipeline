{{ config(severity='warn', warn_if='>100') }}

-- total_amount should equal the sum of its parts. The real feed has a small
-- number of rounding / unlisted-fee differences, so this warns instead of failing.

select trip_id, total_amount, component_total_amount
from {{ ref('int_trips__validated') }}
where is_valid_trip
  and abs(total_amount - component_total_amount) > 0.05
