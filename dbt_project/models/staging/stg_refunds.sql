select
    refund_id,
    order_id,
    event_id as refund_event_id,
    reason as refund_reason,
    amount as refund_amount,
    occurred_at as refunded_at,
    event_date as refunded_date,
    loaded_at
from {{ source('raw', 'events') }}
where event_type = 'order_refunded'