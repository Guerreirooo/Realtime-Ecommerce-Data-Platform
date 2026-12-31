select *
from (
    select
        (
            select coalesce(sum(payments.payment_amount), 0)
            from {{ ref('stg_payments') }} as payments
            inner join {{ ref('stg_order_created') }} as orders
                on payments.order_id = orders.order_id
        ) as payments_total,
        (select coalesce(sum(gross_revenue), 0) from {{ ref('mart_sales_daily') }}) as daily_total
) as totals
where payments_total <> daily_total