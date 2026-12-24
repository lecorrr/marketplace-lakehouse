{{ config(**grows()) }}
{% set since = last_known() %}

with parcels as (
    {{ known('parcels') }}
),

steps as (
    {{ steps('parcels', day_of('accepted_at'), {'accepted': 1, 'cost': 'cost', 'delivered': 0}) }}
    union all
    {{ steps(
        'parcels', day_of('delivered_at'), {'accepted': 0, 'cost': 0, 'delivered': 1},
        where='delivered_at is not null'
    ) }}
)

select
    day, {{ stored('known_at') }} as known_at,
    sum(accepted) as parcels_accepted,
    cast(sum(cost) as decimal(18, 2)) as delivery_cost,
    sum(delivered) as parcels_delivered
from steps
where known_at >= {{ since }}
group by day, known_at
having sum(accepted) <> 0 or sum(cost) <> 0 or sum(delivered) <> 0
