import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from pyspark.sql import Row, SparkSession

from processing.bronze import BRONZE_SCHEMA, KAFKA_RAW_DDL, start_bronze_query, to_bronze
from samples import ORDER_CANCELLED, ORDER_CREATED


def kafka_row(payload: str, offset: int) -> tuple[bytes, bytes, str, int, int, datetime]:
    return (b"key", payload.encode(), "events", 1, offset, datetime(2026, 1, 1, 12, 0))


class BronzeTest(unittest.TestCase):
    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (
            SparkSession.builder.appName("tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    def raw(self, *payloads: str):
        rows = [kafka_row(payload, offset) for offset, payload in enumerate(payloads)]
        return self.spark.createDataFrame(rows, KAFKA_RAW_DDL)

    def test_bronze_keeps_the_original_text_and_kafka_metadata(self) -> None:
        (row,) = to_bronze(self.raw(ORDER_CREATED)).collect()

        self.assertEqual(row.raw_value, ORDER_CREATED)
        self.assertEqual(row.kafka_key, "key")
        self.assertEqual((row.kafka_topic, row.kafka_partition, row.kafka_offset), ("events", 1, 0))

    def test_bronze_adds_ingestion_time_and_date(self) -> None:
        (row,) = to_bronze(self.raw(ORDER_CREATED)).collect()

        self.assertIsNotNone(row.ingested_at)
        self.assertEqual(row.ingestion_date, row.ingested_at.date())

    def test_bronze_keeps_messages_that_are_not_valid_events(self) -> None:
        rows = to_bronze(self.raw("this is not json", "")).orderBy("kafka_offset").collect()

        self.assertEqual([row.raw_value for row in rows], ["this is not json", ""])

    def test_streaming_writer_creates_partitions_and_resumes_from_checkpoint(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            source = str(Path(tmp, "source"))
            bronze = str(Path(tmp, "bronze"))
            checkpoint = str(Path(tmp, "checkpoint"))

            def run_once() -> None:
                stream = self.spark.readStream.schema(KAFKA_RAW_DDL).parquet(source)
                query = start_bronze_query(
                    to_bronze(stream), bronze, checkpoint, available_now=True
                )
                query.awaitTermination()

            self.raw(ORDER_CREATED, ORDER_CANCELLED).write.mode("append").parquet(source)
            run_once()
            self.assertEqual(self.spark.read.parquet(bronze).count(), 2)
            self.assertTrue(
                any(p.name.startswith("ingestion_date=") for p in Path(bronze).iterdir())
            )

            run_once()
            self.assertEqual(self.spark.read.parquet(bronze).count(), 2)

            self.raw(ORDER_CREATED).write.mode("append").parquet(source)
            run_once()
            self.assertEqual(self.spark.read.parquet(bronze).count(), 3)

    def test_bronze_rows_are_readable_with_the_declared_schema(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp, "bronze"))
            to_bronze(self.raw(ORDER_CREATED)).write.partitionBy("ingestion_date").parquet(path)

            rows: list[Row] = self.spark.read.schema(BRONZE_SCHEMA).parquet(path).collect()

        self.assertEqual(rows[0].raw_value, ORDER_CREATED)


if __name__ == "__main__":
    unittest.main()
