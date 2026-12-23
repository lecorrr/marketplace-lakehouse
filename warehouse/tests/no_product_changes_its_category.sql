-- A sale is charged by the category that its product has now. The shop does not move products from
-- one category to another. If it ever does, their past sales would be charged anew, and
-- `sales_states` has to go by the category on the day of the sale instead.
select id as product_id, count(distinct category_id) as categories
from {{ source('history', 'products') }}
group by id
having count(distinct category_id) > 1
