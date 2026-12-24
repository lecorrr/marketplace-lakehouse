-- Every item sold, in every state in which the lake has known it: kept or cancelled, and with one
-- commission or another. The state was the known one from `known_from` until just before `known_to`.

with items as (
    {{ known('order_items') }}
),

orders as (
    {{ known('orders') }}
),

products as (
    {{ known('products') }}
),

sold as (
    select
        items.id as item_id, items.order_id, items.offer_id, items.product_id, items.seller_id,
        orders.customer_id, products.category_id,
        orders.placed_at, {{ day_of('orders.placed_at') }} as day,
        items.quantity, items.unit_price,
        cast(items.quantity * items.unit_price as decimal(18, 2)) as turnover,
        orders.cancelled_at,
        greatest(items.known_from, orders.known_from, products.known_from) as known_from,
        least(items.known_to, orders.known_to, products.known_to) as known_to
    from items
    inner join orders on orders.id = items.order_id
    inner join products on products.id = items.product_id
),

rated as (
    select
        sold.item_id, sold.order_id, sold.offer_id, sold.product_id, sold.seller_id,
        sold.customer_id, sold.category_id, sold.placed_at, sold.day, sold.quantity,
        sold.unit_price, sold.turnover, sold.cancelled_at, rates.commission_percent,
        greatest(sold.known_from, rates.known_from) as known_from,
        least(sold.known_to, rates.known_to) as known_to
    from sold
    inner join {{ ref('commission_rates_by_day') }} as rates
        on rates.day = sold.day and rates.category_id = sold.category_id
)

select
    item_id, order_id, offer_id, product_id, seller_id, customer_id, category_id,
    {{ stored('placed_at') }} as placed_at, day, quantity, unit_price, turnover,
    {{ stored('cancelled_at') }} as cancelled_at, commission_percent,
    case when cancelled_at is null then turnover else 0 end as turnover_kept,
    -- Charged for each item, in whole kopecks. A product is exact, and a quotient may not be.
    case when cancelled_at is null
        then cast(round(turnover * commission_percent * 0.01, 2) as decimal(18, 2)) else 0
    end as commission,
    {{ stored('known_from') }} as known_from, {{ stored('known_to') }} as known_to
from rated
where known_from < known_to
