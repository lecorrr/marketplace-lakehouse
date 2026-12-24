-- What a visitor did in one go: half an hour without an event ends a session, and so does midnight.
-- Phones report some events days later. Then the sessions of those days are made again, and only of
-- those.
{{ config(**grows(
    unique_key='day', forget='{{ forget_the_days_with_news("clicks", "happened_at") }}'
)) }}
{% if target.type == 'trino' %}{{ config(properties={'partitioning': "ARRAY['day']"}) }}{% endif %}
{% set since = last_known() %}

with news as (
    select distinct {{ day_of('happened_at') }} as day
    from {{ source('history', 'clicks') }}
    where _known_from >= {{ since }}
),

events as (
    select *, {{ day_of('happened_at') }} as day
    from {{ source('history', 'clicks') }}
    where happened_at >= {{ first_day_with_news(source('history', 'clicks'), 'happened_at', since) }}
),

in_order as (
    select
        events.*,
        lag(happened_at) over (
            partition by events.day, visitor_id order by happened_at, event_id
        ) as previous_at
    from events
    inner join news on news.day = events.day
),

numbered as (
    select
        *,
        sum(case when {{ within_minutes('previous_at', 'happened_at', 30) }} then 0 else 1 end)
            over (
                partition by day, visitor_id order by happened_at, event_id
                rows between unbounded preceding and current row
            ) as session_number
    from in_order
)

select
    day, visitor_id, session_number,
    max(device) as device,
    {{ stored('min(happened_at)') }} as began_at, {{ stored('max(happened_at)') }} as ended_at,
    count(*) as events,
    sum(case when "type" = 'search' then 1 else 0 end) as searches,
    sum(case when "type" = 'view_product' then 1 else 0 end) as product_views,
    sum(case when "type" = 'add_to_cart' then 1 else 0 end) as added_to_cart,
    max(order_id) as order_id,
    -- Since when all of it is known.
    {{ stored('max(_known_from)') }} as known_at
from numbered
group by day, visitor_id, session_number
