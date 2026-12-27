import json
import unittest
from datetime import datetime

from pyspark.sql import DataFrame, Row, SparkSession

from processing.bronze import KAFKA_RAW_DDL
from processing.parsing import parse_kafka_records
from processing.validation import to_dlq_records, validate_events
from samples import ALL_EVENTS, ORDER_CANCELLED, ORDER_CREATED, ORDER_REFUNDED, PAYMENT_COMPLETED


def variant(sample: str, **changes: object) -> str:
    return json.dumps({**json.loads(sample), **changes})


class ValidationTest(unittest.TestCase):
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

    def validated(self, *payloads: str) -> DataFrame:
        rows = [
            (b"key", payload.encode(), "events", 0, offset, datetime(2026, 1, 1))
            for offset, payload in enumerate(payloads)
        ]
        raw = self.spark.createDataFrame(rows, KAFKA_RAW_DDL)
        return validate_events(parse_kafka_records(raw)).orderBy("kafka_offset")

    def validate(self, *payloads: str) -> list[Row]:
        return self.validated(*payloads).collect()

    def errors_of(self, payload: str) -> list[str]:
        (row,) = self.validate(payload)
        return list(row.validation_errors)

    def test_the_four_sample_events_are_valid(self) -> None:
        rows = self.validate(*ALL_EVENTS.values())

        self.assertTrue(all(row.is_valid for row in rows))
        self.assertTrue(all(row.validation_errors == [] for row in rows))

    def test_text_that_is_not_json_is_invalid(self) -> None:
        self.assertEqual(self.errors_of("this is not json"), ["malformed_or_incomplete_json"])

    def test_unknown_event_type(self) -> None:
        self.assertIn("unknown_event_type", self.errors_of(variant(ORDER_CREATED, event_type="x")))

    def test_ids_must_be_uuids(self) -> None:
        errors = self.errors_of(variant(ORDER_CREATED, order_id="not-a-uuid"))

        self.assertIn("invalid_order_id", errors)
        self.assertNotIn("invalid_event_id", errors)

    def test_unsupported_schema_version(self) -> None:
        self.assertIn(
            "unsupported_schema_version", self.errors_of(variant(ORDER_CREATED, schema_version=2))
        )

    def test_order_total_must_match_the_items(self) -> None:
        errors = self.errors_of(variant(ORDER_CREATED, total_amount="10.00"))

        self.assertEqual(errors, ["total_mismatch"])

    def test_negative_total_is_rejected(self) -> None:
        self.assertIn(
            "invalid_total_amount", self.errors_of(variant(ORDER_CREATED, total_amount="-5.00"))
        )

    def test_only_euro_is_accepted(self) -> None:
        self.assertEqual(
            self.errors_of(variant(ORDER_CREATED, currency="USD")), ["invalid_currency"]
        )

    def test_items_with_zero_or_unreadable_quantity_are_rejected(self) -> None:
        for quantity in (0, "abc"):
            items = [{"product_id": "SKU-1", "quantity": quantity, "unit_price": "10.00"}]
            errors = self.errors_of(variant(ORDER_CREATED, items=items, total_amount="10.00"))

            self.assertIn("invalid_item", errors, f"quantity={quantity!r}")

    def test_order_without_items_is_rejected(self) -> None:
        errors = self.errors_of(variant(ORDER_CREATED, items=[], total_amount="10.00"))

        self.assertIn("empty_items", errors)

    def test_payment_rules(self) -> None:
        self.assertEqual(
            self.errors_of(variant(PAYMENT_COMPLETED, payment_method="cash")),
            ["invalid_payment_method"],
        )
        self.assertEqual(
            self.errors_of(variant(PAYMENT_COMPLETED, amount="0.00")), ["invalid_amount"]
        )

    def test_cancel_reason_must_be_known(self) -> None:
        self.assertEqual(
            self.errors_of(variant(ORDER_CANCELLED, reason="bored")), ["invalid_reason"]
        )

    def test_refund_rules(self) -> None:
        self.assertEqual(
            self.errors_of(variant(ORDER_REFUNDED, amount="-1.00")), ["invalid_amount"]
        )
        self.assertEqual(
            self.errors_of(variant(ORDER_REFUNDED, reason="changed_mind")), ["invalid_reason"]
        )

    def test_a_rule_only_applies_to_its_own_event_type(self) -> None:
        self.assertEqual(self.errors_of(ORDER_CANCELLED), [])

    def test_errors_add_up(self) -> None:
        errors = self.errors_of(variant(ORDER_CANCELLED, order_id="x", reason="bored"))

        self.assertEqual(sorted(errors), ["invalid_order_id", "invalid_reason"])

    def test_dlq_record_has_the_same_shape_as_the_python_consumer(self) -> None:
        invalid = self.validated(ORDER_CREATED, "this is not json").filter("NOT is_valid")

        (record,) = to_dlq_records(invalid).collect()
        envelope = json.loads(record.value)

        self.assertEqual(record.key, "key")
        self.assertEqual(envelope["error"], ["malformed_or_incomplete_json"])
        self.assertEqual(envelope["payload"], "this is not json")
        self.assertEqual(envelope["source"], {"topic": "events", "partition": 0, "offset": 1})
        self.assertEqual(envelope["detected_by"], "spark")


if __name__ == "__main__":
    unittest.main()
