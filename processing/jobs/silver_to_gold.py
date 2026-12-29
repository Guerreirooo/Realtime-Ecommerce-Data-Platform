import argparse

from pyspark.sql import SparkSession

from processing.gold import sales_by_window, start_gold_query
from processing.silver import SILVER_SCHEMA


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--silver-path", default="/data/silver/events")
    parser.add_argument("--gold-path", default="/data/gold/sales_by_window")
    parser.add_argument("--checkpoint", default="/data/checkpoints/gold_sales")
    parser.add_argument("--window", default="1 minute", help="size of each time window")
    parser.add_argument(
        "--watermark", default="15 minutes", help="how late an event may arrive and still count"
    )
    parser.add_argument(
        "--available-now", action="store_true", help="process what is there, then stop"
    )
    parser.add_argument("--run-seconds", type=float, default=60.0)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("silver-to-gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    silver = spark.readStream.schema(SILVER_SCHEMA).parquet(args.silver_path)
    query = start_gold_query(
        sales_by_window(silver, args.window, args.watermark),
        args.gold_path,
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
