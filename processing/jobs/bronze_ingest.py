import argparse
import os

from pyspark.sql import SparkSession

from processing.bronze import start_bronze_query, to_bronze
from processing.kafka_source import read_kafka_stream


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bronze-path", default="/data/bronze/events")
    parser.add_argument("--checkpoint", default="/data/checkpoints/bronze_events")
    parser.add_argument(
        "--available-now", action="store_true", help="process what is there, then stop"
    )
    parser.add_argument("--run-seconds", type=float, default=60.0)
    parser.add_argument("--starting-offsets", choices=["earliest", "latest"], default="earliest")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("bronze-ingest").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = read_kafka_stream(
        spark,
        os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092"),
        os.environ.get("KAFKA_EVENTS_TOPIC", "ecommerce.events"),
        args.starting_offsets,
    )
    query = start_bronze_query(
        to_bronze(raw), args.bronze_path, args.checkpoint, available_now=args.available_now
    )
    if args.available_now:
        query.awaitTermination()
    else:
        query.awaitTermination(args.run_seconds)
        query.stop()


if __name__ == "__main__":
    main()
