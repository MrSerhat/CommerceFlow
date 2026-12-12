with actual as (
    select sales_day, region, paid_orders, gross_cents from {{ ref('daily_sales') }}
),
expected as (
    select sales_day, region, paid_orders, gross_cents from {{ source('gold', 'daily_sales') }}
)
(select * from actual except all select * from expected)
union all
(select * from expected except all select * from actual)
