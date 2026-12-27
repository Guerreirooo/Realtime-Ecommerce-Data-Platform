from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

UUID_PATTERN = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
EVENT_TYPES = ("order_created", "payment_completed", "order_cancelled", "order_refunded")
PAYMENT_METHODS = ("card", "mbway", "paypal")
CANCEL_REASONS = ("customer_request", "payment_failed", "out_of_stock")
REFUND_REASONS = ("damaged", "not_as_described", "customer_return")


def fails(condition: Column) -> Column:
    return F.coalesce(~condition, F.lit(True))


def is_uuid(column: Column) -> Column:
    return column.rlike(UUID_PATTERN)


def rule(name: str, condition: Column, event_type: str | None = None) -> Column:
    failing = fails(condition)
    if event_type is not None:
        failing = (F.col("event_type") == event_type) & failing
    return F.when(failing, F.lit(name))


def _items_total() -> Column:
    return F.aggregate(
        "items",
        F.lit(0).cast("decimal(18,2)"),
        lambda total, item: (total + item.quantity * item.unit_price).cast("decimal(18,2)"),
    )


def _item_is_valid(item: Column) -> Column:
    return (F.length(F.trim(item.product_id)) > 0) & (item.quantity > 0) & (item.unit_price > 0)


def _rules() -> list[Column]:
    c = F.col
    return [
        rule("invalid_event_id", is_uuid(c("event_id"))),
        rule("invalid_order_id", is_uuid(c("order_id"))),
        rule("unsupported_schema_version", c("schema_version") == 1),
        rule("unknown_event_type", c("event_type").isin(*EVENT_TYPES)),
        # order_created
        rule("invalid_customer_id", F.length(F.trim(c("customer_id"))) > 0, "order_created"),
        rule("invalid_currency", c("currency") == "EUR", "order_created"),
        rule("empty_items", F.size("items") > 0, "order_created"),
        rule("invalid_item", F.forall("items", _item_is_valid), "order_created"),
        rule("invalid_total_amount", c("total_amount") > 0, "order_created"),
        rule("total_mismatch", c("total_amount") == _items_total(), "order_created"),
        # payment_completed
        rule("invalid_payment_id", is_uuid(c("payment_id")), "payment_completed"),
        rule("invalid_amount", c("amount") > 0, "payment_completed"),
        rule(
            "invalid_payment_method",
            c("payment_method").isin(*PAYMENT_METHODS),
            "payment_completed",
        ),
        # order_cancelled
        rule("invalid_reason", c("reason").isin(*CANCEL_REASONS), "order_cancelled"),
        # order_refunded
        rule("invalid_refund_id", is_uuid(c("refund_id")), "order_refunded"),
        rule("invalid_amount", c("amount") > 0, "order_refunded"),
        rule("invalid_reason", c("reason").isin(*REFUND_REASONS), "order_refunded"),
    ]


def validate_events(parsed: DataFrame) -> DataFrame:
    rule_errors = F.array_compact(F.array(*_rules()))
    errors = F.when(~F.col("is_parsed"), F.array(F.lit("malformed_or_incomplete_json"))).otherwise(
        rule_errors
    )
    return parsed.withColumn("validation_errors", errors).withColumn(
        "is_valid", F.size("validation_errors") == 0
    )


def to_dlq_records(invalid: DataFrame) -> DataFrame:
    envelope = F.to_json(
        F.struct(
            F.col("validation_errors").alias("error"),
            F.struct(
                F.col("kafka_topic").alias("topic"),
                F.col("kafka_partition").alias("partition"),
                F.col("kafka_offset").alias("offset"),
            ).alias("source"),
            F.col("raw_value").alias("payload"),
            F.lit("spark").alias("detected_by"),
        )
    )
    return invalid.select(F.col("kafka_key").alias("key"), envelope.alias("value"))
