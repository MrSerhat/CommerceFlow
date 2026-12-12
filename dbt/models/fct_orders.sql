select
    orders.order_id,
    orders.customer_id,
    customer.valid_from as customer_version,
    customer.region,
    orders.product_id,
    product.category,
    orders.placed_at,
    orders.status,
    orders.quantity::bigint * orders.unit_price_cents as gross_cents
from {{ ref('stg_orders') }} as orders
left join {{ source('gold', 'customer_history') }} as customer
    on orders.customer_id = customer.customer_id
    and orders.placed_at >= customer.valid_from
    and (orders.placed_at < customer.valid_to or customer.valid_to is null)
left join {{ source('gold', 'product') }} as product
    on orders.product_id = product.product_id
