-- All statements of a seller together, against what he has sold as it is known now.
with paid as (
    select seller_id, sum(to_pay) as amount from {{ ref('seller_statements') }} group by seller_id
),

owed as (
    select seller_id, sum(turnover_kept) - sum(commission) - sum(refund) as amount
    from {{ ref('fct_sales') }}
    group by seller_id
)

select paid.seller_id, paid.amount as paid, owed.amount as owed
from paid
full outer join owed on owed.seller_id = paid.seller_id
where coalesce(paid.amount, 0) <> coalesce(owed.amount, 0)
