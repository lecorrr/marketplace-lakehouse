{{ config(**grows()) }}
{% set since = last_known() %}

-- An event counts since it was first heard of, and a visitor since the first of his events of the
-- day was. So for the days that something new is known about, all their events are looked at.
with events as (
    select {{ day_of('happened_at') }} as day, visitor_id, "type", _known_from as known_at
    from {{ source('history', 'clicks') }}
    where happened_at >= {{ first_day_with_news(source('history', 'clicks'), 'happened_at', since) }}
),

visitors as (
    select day, visitor_id, min(known_at) as known_at
    from events
    group by day, visitor_id
),

steps as (
    select
        day, known_at, 0 as visitors,
        case when "type" = 'search' then 1 else 0 end as searches,
        case when "type" = 'view_product' then 1 else 0 end as product_views,
        case when "type" = 'add_to_cart' then 1 else 0 end as added_to_cart,
        case when "type" = 'purchase' then 1 else 0 end as purchases
    from events
    union all
    select day, known_at, 1, 0, 0, 0, 0
    from visitors
)

select
    day, {{ stored('known_at') }} as known_at,
    sum(visitors) as visitors, sum(searches) as searches, sum(product_views) as product_views,
    sum(added_to_cart) as added_to_cart, sum(purchases) as purchases
from steps
where known_at >= {{ since }}
group by day, known_at
