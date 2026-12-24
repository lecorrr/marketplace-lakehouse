{{ config(**grows()) }}
{% set since = last_known() %}

with orders as (
    {{ known('orders') }}
),

steps as (
    {{ steps('orders', day_of('placed_at'), {'placed': 1, 'cancelled': 0}) }}
    union all
    {{ steps('orders', day_of('cancelled_at'), {'placed': 0, 'cancelled': 1}, where='cancelled_at is not null') }}
)

select
    day, {{ stored('known_at') }} as known_at,
    sum(placed) as orders_placed, sum(cancelled) as orders_cancelled
from steps
where known_at >= {{ since }}
group by day, known_at
having sum(placed) <> 0 or sum(cancelled) <> 0
