select *
from (
    select
        (select count(*) from {{ ref('stg_order_created') }}) as staged_orders,
        (select count(*) from {{ ref('fct_orders') }}) as fact_orders,
        (select sum(orders_created) from {{ ref('mart_sales_daily') }}) as daily_orders
) as counts
where staged_orders <> fact_orders
    or staged_orders <> daily_orders