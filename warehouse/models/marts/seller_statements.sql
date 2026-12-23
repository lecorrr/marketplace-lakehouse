-- What a seller is told at the end of each day, and paid. A statement is never written again: an
-- order that is cancelled later, or a commission corrected later, is in the statement of the day
-- it became known. So everything is paid once, and all statements add up to what is right now.
with entries as (
    select *, {{ day_until('known_at') }} as statement_day from {{ ref('sales_ledger') }}
)

select
    seller_id, statement_day,
    cast(sum(case when day = statement_day then turnover_kept else 0 end) as decimal(18, 2))
        as sold_that_day,
    cast(sum(case when day = statement_day then 0 else turnover_kept end) as decimal(18, 2))
        as earlier_days_corrected,
    cast(sum(refund) as decimal(18, 2)) as refunded,
    cast(sum(commission) as decimal(18, 2)) as commission,
    cast(sum(turnover_kept) - sum(refund) - sum(commission) as decimal(18, 2)) as to_pay
from entries
group by seller_id, statement_day
