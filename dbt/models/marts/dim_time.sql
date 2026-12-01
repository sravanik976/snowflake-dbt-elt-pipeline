-- Hour-grain calendar. time_key = yyyymmddhh.

with hours as (

    {{ dbt.date_spine(
        datepart="hour",
        start_date="cast('" ~ var('dim_time_start') ~ "' as " ~ dbt.type_timestamp() ~ ")",
        end_date="cast('" ~ var('dim_time_end') ~ "' as " ~ dbt.type_timestamp() ~ ")"
    ) }}

),

base as (

    select
        cast(date_hour as {{ dbt.type_timestamp() }}) as hour_start
    from hours

)

select
    {{ time_key('hour_start') }}                          as time_key,
    hour_start,
    cast(hour_start as date)                              as calendar_date,
    cast(extract(year from hour_start) as integer)        as year_number,
    cast(extract(quarter from hour_start) as integer)     as quarter_number,
    cast(extract(month from hour_start) as integer)       as month_number,
    case cast(extract(month from hour_start) as integer)
        when 1 then 'January'  when 2 then 'February' when 3 then 'March'
        when 4 then 'April'    when 5 then 'May'      when 6 then 'June'
        when 7 then 'July'     when 8 then 'August'   when 9 then 'September'
        when 10 then 'October' when 11 then 'November' when 12 then 'December'
    end                                                   as month_name,
    cast(extract(day from hour_start) as integer)         as day_of_month,
    cast({{ day_of_week_iso('hour_start') }} as integer)  as day_of_week,
    case cast({{ day_of_week_iso('hour_start') }} as integer)
        when 1 then 'Monday'   when 2 then 'Tuesday' when 3 then 'Wednesday'
        when 4 then 'Thursday' when 5 then 'Friday'  when 6 then 'Saturday'
        when 7 then 'Sunday'
    end                                                   as day_name,
    cast({{ day_of_week_iso('hour_start') }} as integer) in (6, 7) as is_weekend,
    cast(extract(hour from hour_start) as integer)        as hour_of_day,
    case
        when cast({{ day_of_week_iso('hour_start') }} as integer) in (6, 7) then 'Weekend'
        when extract(hour from hour_start) between 6 and 9   then 'AM Peak'
        when extract(hour from hour_start) between 10 and 15 then 'Midday'
        when extract(hour from hour_start) between 16 and 19 then 'PM Peak'
        when extract(hour from hour_start) between 20 and 23 then 'Evening'
        else 'Overnight'
    end                                                   as day_part
from base
