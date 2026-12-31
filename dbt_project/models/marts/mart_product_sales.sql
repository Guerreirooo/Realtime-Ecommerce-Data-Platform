with sold as (

    select
        items.product_id,
        items.order_id,
        items.quantity,
        items.line_total
    from {{ ref('stg_order_items') }} as items
    inner join {{ ref('fct_orders') }} as orders
        on items.order_id = orders.order_id
    where orders.is_paid and not orders.is_cancelled

)

select
    product_id,
    count(distinct order_id) as orders,
    sum(quantity) as units_sold,
    sum(line_total) as gross_revenue,
    rank() over (order by sum(quantity) desc) as units_rank
from sold
group by product_id