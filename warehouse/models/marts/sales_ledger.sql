-- One entry for each time an item's money changed: it was sold, cancelled, returned, its commission
-- was corrected, or the shop has removed it from the order. Nothing here is ever changed. A
-- correction is one more entry, and the entries up to some moment add up to what was known then.
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='known_at',
    on_schema_change='fail'
) }}
{% set since = last_known() %}

with states as (
    select * from {{ ref('sales_states') }}
),

steps as (
    {{ steps(
        'states', 'day',
        {
            'quantity': 'quantity', 'turnover': 'turnover', 'turnover_kept': 'turnover_kept',
            'commission': 'commission', 'refund': 0
        },
        columns=['item_id', 'order_id', 'product_id', 'seller_id', 'customer_id']
    ) }}
),

returns as (
    {{ known('returns') }}
),

items as (
    select distinct item_id, order_id, product_id, seller_id, customer_id from states
),

returned as (
    select items.*, returns.created_at, returns.refund_amount, returns.known_from, returns.known_to
    from returns
    inner join items on items.item_id = returns.order_item_id
),

return_steps as (
    {{ steps(
        'returned', day_of('created_at'),
        {'quantity': 0, 'turnover': 0, 'turnover_kept': 0, 'commission': 0, 'refund': 'refund_amount'},
        columns=['item_id', 'order_id', 'product_id', 'seller_id', 'customer_id']
    ) }}
),

every_step as (
    select *, false as is_return from steps
    union all
    select *, true as is_return from return_steps
),

entries as (
    select
        known_at, day, is_return, item_id, order_id, product_id, seller_id, customer_id,
        cast(sum(quantity) as integer) as quantity,
        cast(sum(turnover) as decimal(18, 2)) as turnover,
        cast(sum(turnover_kept) as decimal(18, 2)) as turnover_kept,
        cast(sum(commission) as decimal(18, 2)) as commission,
        cast(sum(refund) as decimal(18, 2)) as refund
    from every_step
    where known_at >= {{ since }}
    group by known_at, day, is_return, item_id, order_id, product_id, seller_id, customer_id
)

select
    known_at,
    -- Of the order, or of the return.
    day,
    case
        when is_return then 'returned'
        when turnover > 0 then 'sold'
        when turnover < 0 then 'removed'
        when turnover_kept <> 0 then 'cancelled'
        else 'commission corrected'
    end as reason,
    item_id, order_id, product_id, seller_id, customer_id,
    quantity, turnover, turnover_kept, commission, refund
from entries
where quantity <> 0 or turnover <> 0 or turnover_kept <> 0 or commission <> 0 or refund <> 0
