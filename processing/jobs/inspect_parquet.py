import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("path", help="folder with Parquet files, e.g. /data/bronze/events")
    parser.add_argument("--rows", type=int, default=10)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("inspect-parquet").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet(args.path)
    df.printSchema()
    print(f"rows: {df.count()}")
    if "ingestion_date" in df.columns:
        df.groupBy("ingestion_date").count().orderBy("ingestion_date").show()
    if "kafka_partition" in df.columns:
        df.groupBy("kafka_partition").agg(
            F.count("*").alias("rows"), F.max("kafka_offset").alias("last_offset")
        ).orderBy("kafka_partition").show()
    df.show(args.rows, truncate=50)


if __name__ == "__main__":
    main()
