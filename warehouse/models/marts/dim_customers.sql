select id as customer_id, city, {{ day_of('created_at') }} as registered_on
from ({{ present('customers') }}) as customers
