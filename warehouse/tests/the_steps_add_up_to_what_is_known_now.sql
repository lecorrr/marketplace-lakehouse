-- The tables by day only grow. If a run has ever missed something, they stop adding up to what the
-- history has: then `mlh dbt build --full-refresh` makes them again from the beginning.
with by_steps as (
    {% for table, number in [
        ('orders_by_day', 'orders_placed'), ('orders_by_day', 'orders_cancelled'),
        ('offers_by_day', 'offers'), ('offers_by_day', 'price_total'),
        ('parcels_by_day', 'parcels_accepted'), ('parcels_by_day', 'delivery_cost'),
        ('price_lists_by_day', 'products_listed'), ('price_lists_by_day', 'prices_listed'),
        ('clicks_by_day', 'searches'), ('clicks_by_day', 'purchases'),
    ] -%}
    select '{{ number }}' as number, sum({{ number }}) as amount from {{ ref(table) }}
    {%- if not loop.last %} union all {% endif %}
    {% endfor -%}
),

in_history as (
    select 'orders_placed' as number, count(*) as amount from ({{ present('orders') }}) as orders
    union all
    select 'orders_cancelled', count(cancelled_at) from ({{ present('orders') }}) as orders
    union all
    select 'offers', count(*) from ({{ present('offers') }}) as offers
    union all
    select 'price_total', sum(price) from ({{ present('offers') }}) as offers
    union all
    select 'parcels_accepted', count(accepted_at) from ({{ present('parcels') }}) as parcels
    union all
    select 'delivery_cost', sum(cost) from ({{ present('parcels') }}) as parcels
    union all
    select 'products_listed', count(*) from {{ source('history', 'price_lists') }} where _known_to is null
    union all
    select 'prices_listed', sum(price) from {{ source('history', 'price_lists') }} where _known_to is null
    union all
    select 'searches', count(*) from {{ source('history', 'clicks') }} where "type" = 'search'
    union all
    select 'purchases', count(*) from {{ source('history', 'clicks') }} where "type" = 'purchase'
)

select by_steps.number, by_steps.amount, in_history.amount as in_history
from by_steps
inner join in_history on in_history.number = by_steps.number
where coalesce(by_steps.amount, 0) <> coalesce(in_history.amount, 0)
