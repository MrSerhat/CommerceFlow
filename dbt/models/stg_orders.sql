select order_id, customer_id, product_id, placed_at, quantity, unit_price_cents, status, event_id
from {{ source('silver', 'orders') }}
