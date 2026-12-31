select
    items.event_id::text || '-' || items.line_number as order_item_id,
    events.order_id,
    items.line_number,
    items.product_id,
    items.quantity,
    items.unit_price,
    items.quantity * items.unit_price as line_total,
    events.occurred_at as created_at
from {{ source('raw', 'order_items') }} as items
inner join {{ source('raw', 'events') }} as events
    on items.event_id = events.event_id