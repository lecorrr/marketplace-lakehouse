-- Every day that is over, with the midnight that ended it, from the day of the first order to the
-- last moment at which anything became known.

with days as (
    select day, {{ beginning_of(dbt.dateadd('day', 1, 'day')) }} as known_at
    from {{ ref('dim_dates') }}
    where day >= (select min(day) from {{ ref('orders_by_day') }})
)

select days.day, {{ stored('days.known_at') }} as known_at
from days
inner join ({{ last_moment() }}) as last_moment on days.known_at <= last_moment.known_at
