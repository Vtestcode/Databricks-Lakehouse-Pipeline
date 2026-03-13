
select
    category,
    count(order_id) as total_orders,
    sum(total_amount) as revenue,
    avg(total_amount) as avg_order_value
from {{ ref('stg_sales') }}
group by category
