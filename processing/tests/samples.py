ORDER_CREATED = (
    '{"event_id":"d6645fa9-e8a8-429f-835e-fa259b08923d","schema_version":1,'
    '"occurred_at":"2026-01-01T12:00:00Z","order_id":"21636369-8b52-4b4a-97b7-50923ceb3ffd",'
    '"event_type":"order_created","customer_id":"C-0121","currency":"EUR",'
    '"items":[{"product_id":"SKU-008","quantity":3,"unit_price":"74.00"},'
    '{"product_id":"SKU-006","quantity":1,"unit_price":"249.50"}],"total_amount":"471.50"}'
)
ORDER_CANCELLED = (
    '{"event_id":"221de112-a1d6-456c-96d6-04649da4ef01","schema_version":1,'
    '"occurred_at":"2026-01-01T12:00:29.723751Z","order_id":"6ffc71e4-4d14-475d-afba-436b3cd5b001",'
    '"event_type":"order_cancelled","reason":"out_of_stock"}'
)
PAYMENT_COMPLETED = (
    '{"event_id":"684009e8-e425-40da-b1e0-cfaecd9ba96e","schema_version":1,'
    '"occurred_at":"2026-01-01T12:00:34.580407Z","order_id":"cc568cbb-65fe-40a0-9c09-a981257f2226",'
    '"event_type":"payment_completed","payment_id":"50e1ef69-6215-4050-9083-d4cef306d192",'
    '"amount":"387.00","payment_method":"paypal"}'
)
ORDER_REFUNDED = (
    '{"event_id":"b6c8adab-b414-4b8c-8868-21166861d7f6","schema_version":1,'
    '"occurred_at":"2026-01-01T12:02:20.174494Z","order_id":"24baeb6f-5ea0-4393-887e-807042386a97",'
    '"event_type":"order_refunded","refund_id":"7e450b85-6588-4818-8a04-d118673ee169",'
    '"amount":"45.39","reason":"damaged"}'
)
ALL_EVENTS = {
    "order_created": ORDER_CREATED,
    "order_cancelled": ORDER_CANCELLED,
    "payment_completed": PAYMENT_COMPLETED,
    "order_refunded": ORDER_REFUNDED,
}
