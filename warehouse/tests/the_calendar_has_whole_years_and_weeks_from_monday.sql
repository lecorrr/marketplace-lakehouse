with calendar as (
    select min(day) as first_day, max(day) as last_day, count(*) as days from {{ ref('dim_dates') }}
)

select 'days are missing' as problem, first_day as day
from calendar
where days <> {{ dbt.datediff('first_day', 'last_day', 'day') }} + 1
    or extract(month from first_day) <> 1 or extract(day from first_day) <> 1
    or extract(month from last_day) <> 12 or extract(day from last_day) <> 31
union all
select 'the week does not begin on Monday', day
from {{ ref('dim_dates') }}
where (weekday = 1 and day <> week_begins_on) or (weekday <> 1 and day = week_begins_on)
