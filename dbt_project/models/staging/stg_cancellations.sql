select
    order_id,
    event_id as cancellation_event_id,
    reason as cancellation_reason,
    occurred_at as cancelled_at,
    event_date as cancelled_date,
    loaded_at
from {{ source('raw', 'events') }}
where event_type = 'order_cancelled'