select order_id, payment_amount, refunded_amount
from {{ ref('fct_orders') }}
where refunded_amount > coalesce(payment_amount, 0)