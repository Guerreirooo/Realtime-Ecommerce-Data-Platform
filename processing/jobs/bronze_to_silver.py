import argparse

from pyspark.sql import SparkSession

from processing.bronze import BRONZE_SCHEMA
from processing.silver import bronze_to_silver, start_silver_query


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bronze-path", default="/data/bronze/events")
    parser.add_argument("--silver-path", default="/data/silver/events")
    parser.add_argument("--checkpoint", default="/data/checkpoints/silver_events")
    parser.add_argument(
        "--available-now", action="store_true", help="process what is there, then stop"
    )
    parser.add_argument("--run-seconds", type=float, default=60.0)
    parser.add_argument(
        "--watermark", default="30 minutes", help="how long Spark remembers event ids"
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("bronze-to-silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    bronze = (
        spark.readStream.schema(BRONZE_SCHEMA)
        .option("maxFilesPerTrigger", 20)
        .parquet(args.bronze_path)
    )
    query = start_silver_query(
        bronze_to_silver(bronze, dedup_delay=args.watermark),
        args.silver_path,
        args.checkpoint,
        available_now=args.available_now,
    )
    if args.available_now:
        query.awaitTermination()
    else:
        query.awaitTermination(args.run_seconds)
        query.stop()


if __name__ == "__main__":
    main()
