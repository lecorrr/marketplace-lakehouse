{{ config(**grows()) }}
{% set since = last_known() %}

select
    day, known_at,
    sum(quantity) as items_sold,
    cast(sum(turnover) as decimal(18, 2)) as turnover,
    cast(sum(turnover_kept) as decimal(18, 2)) as turnover_kept,
    cast(sum(commission) as decimal(18, 2)) as commission,
    cast(sum(refund) as decimal(18, 2)) as refunds
from {{ ref('sales_ledger') }}
where known_at >= {{ since }}
group by day, known_at
