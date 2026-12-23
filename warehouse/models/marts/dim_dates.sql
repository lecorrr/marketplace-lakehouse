-- The calendar, from the year of the first order to the end of the year after the last.
with digits as (
    {% for digit in range(10) %}select {{ digit }} as n{% if not loop.last %} union all {% endif %}{% endfor %}
),

numbers as (
    select ones.n + 10 * tens.n + 100 * hundreds.n + 1000 * thousands.n as n
    from digits as ones
    cross join digits as tens
    cross join digits as hundreds
    cross join digits as thousands
),

bounds as (
    select
        cast({{ dbt.date_trunc('year', 'min(day)') }} as date) as first_day,
        cast({{ dbt.date_trunc('year', dbt.dateadd('year', 2, 'max(day)')) }} as date) as end_day
    from {{ ref('orders_by_day') }}
),

days as (
    select cast({{ dbt.dateadd('day', 'numbers.n', 'bounds.first_day') }} as date) as day
    from bounds
    cross join numbers
    where {{ dbt.dateadd('day', 'numbers.n', 'bounds.first_day') }} < bounds.end_day
)

select
    day,
    cast({{ dbt.date_trunc('week', 'day') }} as date) as week_begins_on,
    cast({{ dbt.date_trunc('month', 'day') }} as date) as month_begins_on,
    cast(extract(year from day) as integer) as year,
    -- 1 is Monday. The first day of 1900 was one.
    cast(mod({{ dbt.datediff("date '1900-01-01'", 'day', 'day') }}, 7) + 1 as integer) as weekday
from days
