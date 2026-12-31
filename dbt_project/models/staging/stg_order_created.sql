select
    order_id,
    event_id as order_event_id,
    customer_id,
    currency,
    total_amount as order_amount,
    occurred_at as created_at,
    event_date as created_date,
    loaded_at
from {{ source('raw', 'events') }}
where event_type = 'order_created'