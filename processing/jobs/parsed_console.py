import argparse
import os

from pyspark.sql import SparkSession

from processing.kafka_source import read_kafka_stream
from processing.parsing import parse_kafka_records


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-seconds", type=float, default=30.0)
    parser.add_argument("--starting-offsets", choices=["earliest", "latest"], default="earliest")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("parsed-console").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = read_kafka_stream(
        spark,
        os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092"),
        os.environ.get("KAFKA_EVENTS_TOPIC", "ecommerce.events"),
        args.starting_offsets,
    )
    parsed = parse_kafka_records(raw).select(
        "kafka_partition",
        "kafka_offset",
        "is_parsed",
        "event_type",
        "order_id",
        "occurred_at",
        "total_amount",
        "amount",
    )
    query = (
        parsed.writeStream.format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 25)
        .trigger(processingTime="5 seconds")
        .start()
    )
    query.awaitTermination(args.run_seconds)
    query.stop()


if __name__ == "__main__":
    main()
