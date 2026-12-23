select id as seller_id, name, city, status, joined_on
from ({{ present('sellers') }}) as sellers
