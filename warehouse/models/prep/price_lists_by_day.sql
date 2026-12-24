{{ config(**grows()) }}
{% set since = last_known() %}

with lines as (
    select list_date, price, _known_from as known_from, coalesce(_known_to, {{ never() }}) as known_to
    from {{ source('history', 'price_lists') }}
),

steps as (
    {{ steps('lines', 'list_date', {'products_listed': 1, 'prices_listed': 'price'}) }}
)

select
    day, {{ stored('known_at') }} as known_at,
    sum(products_listed) as products_listed,
    cast(sum(prices_listed) as decimal(18, 2)) as prices_listed
from steps
where known_at >= {{ since }}
group by day, known_at
having sum(products_listed) <> 0 or sum(prices_listed) <> 0
