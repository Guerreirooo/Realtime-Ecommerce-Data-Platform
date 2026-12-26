import unittest
from datetime import datetime
from decimal import Decimal

from pyspark.sql import Row, SparkSession

from processing.parsing import parse_kafka_records
from samples import ALL_EVENTS, ORDER_CREATED, ORDER_REFUNDED

RAW_SCHEMA = (
    "key BINARY, value BINARY, topic STRING, partition INT, offset LONG, timestamp TIMESTAMP"
)


class ParsingTest(unittest.TestCase):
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

    def parse(self, *payloads: str) -> list[Row]:
        rows = [
            (b"key", payload.encode(), "events", 2, offset, datetime(2026, 1, 1))
            for offset, payload in enumerate(payloads)
        ]
        raw = self.spark.createDataFrame(rows, RAW_SCHEMA)
        return parse_kafka_records(raw).orderBy("kafka_offset").collect()

    def test_order_created_is_parsed_with_correct_types(self) -> None:
        (row,) = self.parse(ORDER_CREATED)

        self.assertTrue(row.is_parsed)
        self.assertEqual(row.event_type, "order_created")
        self.assertEqual(row.total_amount, Decimal("471.50"))
        self.assertEqual(len(row["items"]), 2)
        self.assertEqual(row["items"][0].unit_price, Decimal("74.00"))
        expected = datetime.fromisoformat("2026-01-01T12:00:00+00:00").timestamp()
        self.assertEqual(row.occurred_at.timestamp(), expected)

    def test_every_event_type_is_parsed(self) -> None:
        rows = self.parse(*ALL_EVENTS.values())

        self.assertTrue(all(row.is_parsed for row in rows))
        self.assertEqual([row.event_type for row in rows], list(ALL_EVENTS))

    def test_microseconds_are_kept(self) -> None:
        (row,) = self.parse(ORDER_REFUNDED)

        self.assertEqual(row.occurred_at.microsecond, 174494)
        self.assertEqual(row.amount, Decimal("45.39"))

    def test_kafka_metadata_is_kept(self) -> None:
        first, second = self.parse(ORDER_CREATED, ORDER_REFUNDED)

        self.assertEqual((first.kafka_partition, first.kafka_offset), (2, 0))
        self.assertEqual((second.kafka_partition, second.kafka_offset), (2, 1))
        self.assertEqual(first.kafka_key, "key")

    def test_text_that_is_not_json_is_not_parsed_but_is_kept(self) -> None:
        (row,) = self.parse("this is not json")

        self.assertFalse(row.is_parsed)
        self.assertEqual(row.raw_value, "this is not json")

    def test_missing_required_fields_are_not_parsed(self) -> None:
        (row,) = self.parse('{"event_type": "order_created"}')

        self.assertFalse(row.is_parsed)

    def test_bad_date_does_not_crash_and_is_not_parsed(self) -> None:
        payload = '{"event_id":"e","event_type":"order_created","order_id":"o","occurred_at":"not a date"}'

        (row,) = self.parse(payload)

        self.assertIsNone(row.occurred_at)
        self.assertFalse(row.is_parsed)

    def test_wrong_type_in_a_field_becomes_null_but_row_is_still_parsed(self) -> None:
        payload = (
            '{"event_id":"e","event_type":"order_created","order_id":"o",'
            '"occurred_at":"2026-01-01T12:00:00Z",'
            '"items":[{"product_id":"S","quantity":"abc","unit_price":"1.00"}]}'
        )

        (row,) = self.parse(payload)

        self.assertTrue(row.is_parsed)
        self.assertIsNone(row["items"][0].quantity)

    def test_empty_message_is_not_parsed(self) -> None:
        (row,) = self.parse("")

        self.assertFalse(row.is_parsed)


if __name__ == "__main__":
    unittest.main()
