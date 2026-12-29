import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("path", help="folder with Parquet files, e.g. /data/bronze/events")
    parser.add_argument("--rows", type=int, default=10)
    parser.add_argument(
        "--key",
        help="column(s) that should be unique, e.g. event_id or kafka_partition,kafka_offset",
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("inspect-parquet").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet(args.path)
    df.printSchema()
    print(f"rows: {df.count()}")
    if args.key:
        keys = args.key.split(",")
        duplicated = df.groupBy(*keys).count().filter("count > 1")
        print(f"distinct {args.key}: {df.select(*keys).distinct().count()}")
        print(f"{args.key} that appear more than once: {duplicated.count()}")
    if "ingestion_date" in df.columns:
        df.groupBy("ingestion_date").count().orderBy("ingestion_date").show()
    if "event_date" in df.columns:
        df.groupBy("event_date", "event_type").count().orderBy("event_date", "event_type").show()
    if "kafka_partition" in df.columns:
        df.groupBy("kafka_partition").agg(
            F.count("*").alias("rows"), F.max("kafka_offset").alias("last_offset")
        ).orderBy("kafka_partition").show()
    df.show(args.rows, truncate=50)


if __name__ == "__main__":
    main()
