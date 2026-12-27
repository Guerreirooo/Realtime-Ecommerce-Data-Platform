from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.schemas import EVENT_SCHEMA

REQUIRED_FIELDS = ("event_id", "event_type", "order_id", "occurred_at")


def parse_raw_value(df: DataFrame) -> DataFrame:
    "Parse the JSON text of the `raw_value` column into typed event columns."
    typed = (
        df.withColumn("event", F.from_json("raw_value", EVENT_SCHEMA))
        .select("*", "event.*")
        .drop("event")
        .withColumn("occurred_at", F.try_to_timestamp("occurred_at"))
    )
    has_required_fields = reduce(
        lambda left, right: left & right,
        (F.col(field).isNotNull() for field in REQUIRED_FIELDS),
    )
    return typed.withColumn("is_parsed", has_required_fields)


def parse_kafka_records(raw: DataFrame) -> DataFrame:
    "Turn raw Kafka records (binary key/value) into typed event columns."
    return parse_raw_value(
        raw.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_value"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
    )
