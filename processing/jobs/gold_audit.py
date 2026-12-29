import argparse

from pyspark.sql import SparkSession

from processing.gold import audit


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--silver-path", default="/data/silver/events")
    parser.add_argument("--gold-path", default="/data/gold/sales_by_window")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("gold-audit").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    rows = audit(spark.read.parquet(args.silver_path), spark.read.parquet(args.gold_path))
    if not rows:
        print("Gold has no closed windows yet: nothing to compare.")
        return
    print(f"{'metric':20} {'from Silver':>14} {'in Gold':>14} {'missing in Gold':>16}")
    for metric, expected, actual in rows:
        print(f"{metric:20} {expected!s:>14} {actual!s:>14} {expected - actual!s:>16}")


if __name__ == "__main__":
    main()
