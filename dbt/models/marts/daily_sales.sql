select
    (placed_at at time zone 'UTC')::date as sales_day,
    region,
    count(*) as paid_orders,
    sum(gross_cents) as gross_cents
from {{ ref('fct_orders') }}
where status = 'paid'
group by 1, 2
