from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import (
    ArrayType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from processing.parsing import parse_raw_value
from processing.schemas import ITEM_SCHEMA
from processing.sinks import start_parquet_query
from processing.validation import validate_events

SILVER_COLUMNS = [
    "event_id",
    "event_type",
    "schema_version",
    "occurred_at",
    "event_date",
    "order_id",
    "customer_id",
    "currency",
    "items",
    "total_amount",
    "payment_id",
    "payment_method",
    "refund_id",
    "amount",
    "reason",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "ingested_at",
    "processed_at",
]

# The schema of the Silver files, needed to read them as a stream (see gold.py).
SILVER_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("schema_version", IntegerType()),
        StructField("occurred_at", TimestampType()),
        StructField("event_date", DateType()),
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("currency", StringType()),
        StructField("items", ArrayType(ITEM_SCHEMA)),
        StructField("total_amount", DecimalType(12, 2)),
        StructField("payment_id", StringType()),
        StructField("payment_method", StringType()),
        StructField("refund_id", StringType()),
        StructField("amount", DecimalType(12, 2)),
        StructField("reason", StringType()),
        StructField("kafka_topic", StringType()),
        StructField("kafka_partition", IntegerType()),
        StructField("kafka_offset", LongType()),
        StructField("ingested_at", TimestampType()),
        StructField("processed_at", TimestampType()),
    ]
)


def to_silver_events(validated: DataFrame) -> DataFrame:
    # Dropped: the raw text and the parsing/validation helper columns (they stay in Bronze).
    # Kept: where each event came from (topic, partition, offset), for traceability."

    clean_items = F.transform(
        "items",
        lambda item: F.struct(
            F.trim(item.product_id).alias("product_id"),
            item.quantity.alias("quantity"),
            item.unit_price.alias("unit_price"),
        ),
    )
    return validated.filter(F.col("is_valid")).select(
        "event_id",
        "event_type",
        "schema_version",
        "occurred_at",
        F.to_date("occurred_at").alias("event_date"),
        "order_id",
        F.trim("customer_id").alias("customer_id"),
        "currency",
        clean_items.alias("items"),
        "total_amount",
        "payment_id",
        "payment_method",
        "refund_id",
        "amount",
        "reason",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "ingested_at",
        F.current_timestamp().alias("processed_at"),
    )


def deduplicate(events: DataFrame, delay: str = "30 minutes") -> DataFrame:
    return events.withWatermark("occurred_at", delay).dropDuplicatesWithinWatermark(["event_id"])


def bronze_to_silver(bronze: DataFrame, dedup_delay: str | None = None) -> DataFrame:
    events = to_silver_events(validate_events(parse_raw_value(bronze)))
    return events if dedup_delay is None else deduplicate(events, dedup_delay)


def start_silver_query(
    silver: DataFrame,
    path: str,
    checkpoint: str,
    available_now: bool = False,
    interval: str = "10 seconds",
) -> StreamingQuery:
    return start_parquet_query(
        silver, path, checkpoint, "event_date", available_now=available_now, interval=interval
    )
