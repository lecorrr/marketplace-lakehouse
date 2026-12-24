-- Every offer in every state it has been in, as is known now: a slowly changing dimension of type
-- 2. A view, because the history has these rows already.
{{ config(**view_of_the_lake()) }}

select
    id as offer_id, product_id, seller_id, price, old_price, stock, status,
    {{ stored('_valid_from') }} as valid_from, {{ stored('_valid_to') }} as valid_to,
    case when _valid_to is null then true else false end as is_present
from {{ source('history', 'offers') }}
-- Some changes are replaced in the same moment. Nobody has ever seen those.
where _valid_to is null or _valid_to > _valid_from
