select
    created_date as order_date,
    count(*) as orders_created,
    count(*) filter (where is_paid) as orders_paid,
    count(*) filter (where is_cancelled) as orders_cancelled,
    count(*) filter (where is_refunded) as orders_refunded,
    sum(order_amount) as orders_value,
    coalesce(sum(payment_amount) filter (where is_paid), 0) as gross_revenue,
    sum(refunded_amount) as refunded_amount,
    sum(net_revenue) as net_revenue,
    round(sum(order_amount) / count(*), 2) as avg_order_value,
    round(count(*) filter (where is_cancelled)::numeric / count(*), 4) as cancellation_rate,
    round(
        count(*) filter (where is_refunded)::numeric
        / nullif(count(*) filter (where is_paid), 0),
        4
    ) as refund_rate
from {{ ref('fct_orders') }}
group by created_date