select
    payment_id,
    order_id,
    event_id as payment_event_id,
    payment_method,
    amount as payment_amount,
    occurred_at as paid_at,
    event_date as paid_date,
    loaded_at
from {{ source('raw', 'events') }}
where event_type = 'payment_completed'