-- Whatever order the entries came in, together they say what is known now. This looks only at what
-- the statements are made from, so dbt makes no statement before it has passed.
with entries as (
    select
        item_id, sum(quantity) as quantity, sum(turnover) as turnover,
        sum(turnover_kept) as turnover_kept, sum(commission) as commission, sum(refund) as refund
    from {{ ref('sales_ledger') }}
    group by item_id
),

sold as (
    select item_id, quantity, turnover, turnover_kept, commission
    from {{ ref('sales_states') }}
    where known_to = {{ never() }}
),

returned as (
    select order_item_id as item_id, sum(refund_amount) as refund
    from ({{ present('returns') }}) as returns
    group by order_item_id
)

select coalesce(entries.item_id, sold.item_id) as item_id
from entries
full outer join sold on sold.item_id = entries.item_id
left join returned on returned.item_id = sold.item_id
where coalesce(entries.quantity, 0) <> coalesce(sold.quantity, 0)
    or coalesce(entries.turnover, 0) <> coalesce(sold.turnover, 0)
    or coalesce(entries.turnover_kept, 0) <> coalesce(sold.turnover_kept, 0)
    or coalesce(entries.commission, 0) <> coalesce(sold.commission, 0)
    or coalesce(entries.refund, 0) <> coalesce(returned.refund, 0)
