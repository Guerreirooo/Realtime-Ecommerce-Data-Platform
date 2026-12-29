import json
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from processing.bronze import BRONZE_SCHEMA
from processing.silver import SILVER_COLUMNS, SILVER_SCHEMA, bronze_to_silver, start_silver_query
from samples import ALL_EVENTS, ORDER_CREATED, PAYMENT_COMPLETED


def variant(sample: str, **changes: object) -> str:
    return json.dumps({**json.loads(sample), **changes})


class SilverTest(unittest.TestCase):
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

    def bronze(self, *payloads: str) -> DataFrame:
        rows = [
            (
                "key",
                payload,
                "events",
                0,
                offset,
                datetime(2026, 1, 1),
                datetime(2026, 1, 2),
                date(2026, 1, 2),
            )
            for offset, payload in enumerate(payloads)
        ]
        return self.spark.createDataFrame(rows, BRONZE_SCHEMA)

    def silver(self, *payloads: str) -> list:
        return bronze_to_silver(self.bronze(*payloads)).orderBy("kafka_offset").collect()

    def test_only_valid_events_reach_silver(self) -> None:
        rows = self.silver(
            *ALL_EVENTS.values(), "this is not json", variant(ORDER_CREATED, currency="USD")
        )

        self.assertEqual([row.event_type for row in rows], list(ALL_EVENTS))

    def test_silver_has_exactly_the_documented_columns(self) -> None:
        columns = bronze_to_silver(self.bronze(ORDER_CREATED)).columns

        self.assertEqual(columns, SILVER_COLUMNS)
        for helper in ("raw_value", "is_parsed", "validation_errors", "is_valid"):
            self.assertNotIn(helper, columns)

    def test_silver_schema_matches_what_the_pipeline_produces(self) -> None:
        produced = bronze_to_silver(self.bronze(ORDER_CREATED)).dtypes

        self.assertEqual(produced, self.spark.createDataFrame([], SILVER_SCHEMA).dtypes)

    def test_text_fields_are_trimmed(self) -> None:
        items = [{"product_id": "  SKU-1 ", "quantity": 1, "unit_price": "10.00"}]
        payload = variant(ORDER_CREATED, customer_id="  C-0001 ", items=items, total_amount="10.00")

        (row,) = self.silver(payload)

        self.assertEqual(row.customer_id, "C-0001")
        self.assertEqual(row["items"][0].product_id, "SKU-1")

    def test_event_date_is_the_utc_date_of_the_event(self) -> None:
        late_in_the_day = variant(PAYMENT_COMPLETED, occurred_at="2026-01-01T23:59:59Z")

        (row,) = self.silver(late_in_the_day)

        self.assertEqual(row.event_date, date(2026, 1, 1))

    def test_traceability_columns_are_kept(self) -> None:
        (row,) = self.silver(ORDER_CREATED)

        self.assertEqual((row.kafka_topic, row.kafka_partition, row.kafka_offset), ("events", 0, 0))
        self.assertIsNotNone(row.ingested_at)
        self.assertIsNotNone(row.processed_at)

    def test_streaming_writer_creates_event_date_partitions_without_invalid_rows(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            source, silver, checkpoint = (str(Path(tmp, name)) for name in ("src", "silver", "ck"))
            self.bronze(ORDER_CREATED, "this is not json", PAYMENT_COMPLETED).write.parquet(source)

            stream = self.spark.readStream.schema(BRONZE_SCHEMA).parquet(source)
            start_silver_query(
                bronze_to_silver(stream), silver, checkpoint, available_now=True
            ).awaitTermination()

            self.assertEqual(self.spark.read.parquet(silver).count(), 2)
            self.assertTrue(any(p.name.startswith("event_date=") for p in Path(silver).iterdir()))


if __name__ == "__main__":
    unittest.main()
