select products.id as product_id, products.name, products.brand, products.category_id, categories.name as category
from ({{ present('products') }}) as products
inner join ({{ present('categories') }}) as categories on categories.id = products.category_id
