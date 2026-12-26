from pyspark.sql.types import (
    ArrayType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

ITEM_SCHEMA = StructType(
    [
        StructField("product_id", StringType()),
        StructField("quantity", IntegerType()),
        StructField("unit_price", DecimalType(10, 2)),
    ]
)

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("schema_version", IntegerType()),
        StructField("occurred_at", StringType()),
        StructField("order_id", StringType()),
        # order_created
        StructField("customer_id", StringType()),
        StructField("currency", StringType()),
        StructField("items", ArrayType(ITEM_SCHEMA)),
        StructField("total_amount", DecimalType(12, 2)),
        # payment_completed
        StructField("payment_id", StringType()),
        StructField("payment_method", StringType()),
        # order_refunded
        StructField("refund_id", StringType()),
        # payment_completed and order_refunded
        StructField("amount", DecimalType(12, 2)),
        # order_cancelled and order_refunded
        StructField("reason", StringType()),
    ]
)
