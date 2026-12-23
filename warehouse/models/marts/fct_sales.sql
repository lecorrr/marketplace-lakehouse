-- One row for every item sold, as it is known now. What was known before is in sales_ledger.
with sold as (
    select * from {{ ref('sales_states') }} where known_to = {{ never() }}
),

orders as (
    {{ present('orders') }}
),

returns as (
    {{ present('returns') }}
)

select
    sold.item_id, sold.order_id, sold.day, sold.placed_at,
    sold.product_id, sold.offer_id, sold.seller_id, sold.customer_id,
    orders.status, orders.payment_method, orders.delivery_method, orders.city as delivery_city,
    sold.cancelled_at,
    sold.quantity, sold.unit_price, sold.turnover,
    sold.turnover_kept,
    sold.commission_percent, sold.commission,
    cast(coalesce(returns.refund_amount, 0) as decimal(18, 2)) as refund,
    returns.reason as return_reason
from sold
inner join orders on orders.id = sold.order_id
left join returns on returns.order_item_id = sold.item_id
