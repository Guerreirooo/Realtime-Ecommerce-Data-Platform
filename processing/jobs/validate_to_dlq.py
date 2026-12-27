import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from processing.bronze import BRONZE_SCHEMA
from processing.parsing import parse_raw_value
from processing.validation import to_dlq_records, validate_events


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bronze-path", default="/data/bronze/events")
    parser.add_argument("--checkpoint-dir", default="/data/checkpoints")
    parser.add_argument(
        "--available-now", action="store_true", help="process what is there, then stop"
    )
    parser.add_argument("--run-seconds", type=float, default=60.0)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("validate-to-dlq").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # Bronze is the source: Kafka only keeps messages for 24 hours, Bronze keeps them all.
    bronze = (
        spark.readStream.schema(BRONZE_SCHEMA)
        .option("maxFilesPerTrigger", 20)
        .parquet(args.bronze_path)
    )
    validated = validate_events(parse_raw_value(bronze))

    def with_trigger(writer):
        if args.available_now:
            return writer.trigger(availableNow=True)
        return writer.trigger(processingTime="10 seconds")

    dlq_query = with_trigger(
        to_dlq_records(validated.filter(~F.col("is_valid")))
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092"))
        .option("topic", os.environ.get("KAFKA_DLQ_TOPIC", "ecommerce.events.dlq"))
        .option("checkpointLocation", f"{args.checkpoint_dir}/validation_dlq")
    ).start()

    valid_query = with_trigger(
        validated.filter(F.col("is_valid"))
        .select("kafka_partition", "kafka_offset", "event_type", "order_id", "occurred_at")
        .writeStream.format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 10)
    ).start()

    if args.available_now:
        dlq_query.awaitTermination()
        valid_query.awaitTermination()
    else:
        dlq_query.awaitTermination(args.run_seconds)
        dlq_query.stop()
        valid_query.stop()


if __name__ == "__main__":
    main()
