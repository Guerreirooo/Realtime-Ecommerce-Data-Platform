{{ config(severity='warn') }}

select order_id, paid_at, last_refunded_at
from {{ ref('fct_orders') }}
where last_refunded_at < paid_at