with orders as (

    select * from {{ ref('stg_order_created') }}

),

payments as (

    select * from {{ ref('stg_payments') }}

),

cancellations as (

    select * from {{ ref('stg_cancellations') }}

),

refunds as (

    select
        order_id,
        count(*) as refund_count,
        sum(refund_amount) as refunded_amount,
        max(refunded_at) as last_refunded_at
    from {{ ref('stg_refunds') }}
    group by order_id

),

joined as (

    select
        orders.order_id,
        orders.customer_id,
        orders.currency,
        orders.order_amount,
        orders.created_at,
        orders.created_date,
        payments.payment_id,
        payments.payment_method,
        payments.payment_amount,
        payments.paid_at,
        payments.paid_date,
        cancellations.cancellation_reason,
        cancellations.cancelled_at,
        cancellations.cancelled_date,
        coalesce(refunds.refund_count, 0) as refund_count,
        coalesce(refunds.refunded_amount, 0) as refunded_amount,
        refunds.last_refunded_at
    from orders
    left join payments on orders.order_id = payments.order_id
    left join cancellations on orders.order_id = cancellations.order_id
    left join refunds on orders.order_id = refunds.order_id

)

select
    *,
    case
        when cancelled_at is not null then 'cancelled'
        when paid_at is null then 'created'
        when refunded_amount = 0 then 'paid'
        when refunded_amount < payment_amount then 'partially_refunded'
        else 'refunded'
    end as order_status
from joined