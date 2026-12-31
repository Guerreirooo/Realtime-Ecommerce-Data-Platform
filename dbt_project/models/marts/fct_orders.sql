with lifecycle as (

    select * from {{ ref('int_order_lifecycle') }}

),

items as (

    select
        order_id,
        count(*) as line_count,
        sum(quantity) as unit_count
    from {{ ref('stg_order_items') }}
    group by order_id

)

select
    lifecycle.order_id,
    lifecycle.customer_id,
    lifecycle.currency,
    lifecycle.order_status,
    lifecycle.order_amount,
    lifecycle.created_at,
    lifecycle.created_date,
    lifecycle.payment_method,
    lifecycle.payment_amount,
    lifecycle.paid_at,
    lifecycle.cancellation_reason,
    lifecycle.cancelled_at,
    lifecycle.refund_count,
    lifecycle.refunded_amount,
    lifecycle.last_refunded_at,
    coalesce(items.line_count, 0) as line_count,
    coalesce(items.unit_count, 0) as unit_count,
    lifecycle.paid_at is not null as is_paid,
    lifecycle.cancelled_at is not null as is_cancelled,
    lifecycle.refund_count > 0 as is_refunded,
    case
        when lifecycle.paid_at is not null
            then lifecycle.payment_amount - lifecycle.refunded_amount
        else 0
    end as net_revenue
from lifecycle
left join items on lifecycle.order_id = items.order_id