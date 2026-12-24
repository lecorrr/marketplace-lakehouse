{{ config(**grows()) }}
{% set since = last_known() %}

-- What was added to the offers and taken away on each day. Added up over the days until some day
-- it is what there was at that day's end. A version is there at the midnight it begins at, and not
-- at the one it ends at.
with steps as (
    select
        {{ day_until('_valid_from') }} as day, _known_from as known_at,
        1 as offers, case when status = 'active' then 1 else 0 end as on_sale, price
    from {{ source('history', 'offers') }}
    where _known_from >= {{ since }}
    union all
    select
        {{ day_until('_valid_to') }}, _end_known_from,
        -1, case when status = 'active' then -1 else 0 end, -price
    from {{ source('history', 'offers') }}
    where _valid_to is not null and _end_known_from >= {{ since }}
)

select
    day, {{ stored('known_at') }} as known_at,
    sum(offers) as offers, sum(on_sale) as offers_on_sale,
    cast(sum(price) as decimal(18, 2)) as price_total
from steps
group by day, known_at
having sum(offers) <> 0 or sum(on_sale) <> 0 or sum(price) <> 0
