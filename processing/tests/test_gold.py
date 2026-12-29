import tempfile
import unittest
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from pyspark.sql import DataFrame, Row, SparkSession

from processing.gold import GOLD_COLUMNS, audit, sales_by_window

SCHEMA = (
    "event_type STRING, occurred_at TIMESTAMP, total_amount DECIMAL(12,2), amount DECIMAL(12,2)"
)
Event = tuple[str, datetime, Decimal | None, Decimal | None]


def at(hour: int, minute: int, second: int = 0) -> datetime:
    return datetime(2026, 1, 1, hour, minute, second)


def created(when: datetime, total: str) -> Event:
    return ("order_created", when, Decimal(total), None)


def paid(when: datetime, amount: str) -> Event:
    return ("payment_completed", when, None, Decimal(amount))


def cancelled(when: datetime) -> Event:
    return ("order_cancelled", when, None, None)


def refunded(when: datetime, amount: str) -> Event:
    return ("order_refunded", when, None, Decimal(amount))


class GoldTest(unittest.TestCase):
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

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.source, self.output, self.checkpoint = (
            str(root / name) for name in ("source", "output", "checkpoint")
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def events(self, *rows: Event) -> DataFrame:
        return self.spark.createDataFrame(list(rows), SCHEMA)

    def by_start(self, df: DataFrame) -> dict[str, Row]:
        return {row.window_start.strftime("%H:%M"): row for row in df.collect()}

    def add_file(self, *rows: Event) -> None:
        self.events(*rows).coalesce(1).write.mode("append").parquet(self.source)

    def run_query(self, watermark: str = "1 minute") -> dict[str, Row]:
        stream = (
            self.spark.readStream.schema(SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .parquet(self.source)
        )
        query = (
            sales_by_window(stream, "1 minute", watermark)
            .writeStream.format("parquet")
            .option("path", self.output)
            .option("checkpointLocation", self.checkpoint)
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        if not Path(self.output).exists():
            return {}
        return self.by_start(self.spark.read.parquet(self.output))

    def test_metrics_are_counted_and_summed_per_window(self) -> None:
        windows = self.by_start(
            sales_by_window(
                self.events(
                    created(at(12, 0, 10), "10.00"),
                    created(at(12, 0, 50), "20.00"),
                    paid(at(12, 0, 40), "10.00"),
                    cancelled(at(12, 0, 55)),
                    refunded(at(12, 1, 5), "3.00"),
                )
            )
        )

        first, second = windows["12:00"], windows["12:01"]
        self.assertEqual((first.orders_created, first.orders_value), (2, Decimal("30.00")))
        self.assertEqual((first.payments_completed, first.revenue), (1, Decimal("10.00")))
        self.assertEqual((first.orders_cancelled, first.refunds), (1, 0))
        self.assertEqual((second.refunds, second.refunded_amount), (1, Decimal("3.00")))

    def test_windows_without_a_kind_of_event_show_zero_not_null(self) -> None:
        (row,) = sales_by_window(self.events(refunded(at(12, 0, 5), "3.00"))).collect()

        self.assertEqual((row.orders_created, row.orders_value), (0, Decimal("0.00")))
        self.assertEqual((row.payments_completed, row.revenue), (0, Decimal("0.00")))

    def test_an_event_exactly_on_the_boundary_belongs_to_the_next_window(self) -> None:
        windows = self.by_start(
            sales_by_window(
                self.events(created(at(12, 0, 59), "1.00"), created(at(12, 1, 0), "2.00"))
            )
        )

        self.assertEqual(sorted(windows), ["12:00", "12:01"])
        self.assertEqual(windows["12:01"].orders_value, Decimal("2.00"))

    def test_columns_and_partition_date(self) -> None:
        df = sales_by_window(self.events(created(at(12, 0, 10), "1.00")))

        self.assertEqual(df.columns, GOLD_COLUMNS)
        (row,) = df.collect()
        self.assertEqual(row.window_date, row.window_start.date())

    def test_windows_stay_open_until_the_watermark_passes(self) -> None:
        self.add_file(created(at(12, 0, 10), "10.00"))
        self.add_file(created(at(12, 1, 20), "5.00"))
        self.assertEqual(self.run_query(), {})

        self.add_file(created(at(12, 5, 0), "7.00"))
        windows = self.run_query()

        self.assertEqual(sorted(windows), ["12:00", "12:01"])

    def test_event_older_than_the_watermark_is_ignored(self) -> None:
        self.add_file(created(at(12, 0, 10), "10.00"), created(at(12, 0, 50), "20.00"))
        self.add_file(created(at(12, 5, 0), "7.00"))
        self.run_query()

        self.add_file(created(at(12, 0, 30), "99.00"))
        windows = self.run_query()

        self.assertEqual(windows["12:00"].orders_created, 2)
        self.assertEqual(windows["12:00"].orders_value, Decimal("30.00"))

    def test_late_event_inside_the_watermark_is_counted(self) -> None:
        self.add_file(created(at(12, 0, 10), "10.00"))
        self.add_file(created(at(12, 3, 0), "1.00"))
        self.add_file(created(at(12, 0, 30), "20.00"))
        self.add_file(created(at(12, 10, 0), "1.00"))

        windows = self.run_query(watermark="5 minutes")

        self.assertEqual(windows["12:00"].orders_created, 2)
        self.assertEqual(windows["12:00"].orders_value, Decimal("30.00"))

    def test_audit_shows_the_events_that_were_too_late(self) -> None:
        first = [created(at(12, 0, 10), "10.00"), created(at(12, 0, 50), "20.00")]
        self.add_file(*first)
        self.add_file(created(at(12, 5, 0), "7.00"))
        self.run_query()
        late = created(at(12, 0, 30), "99.00")
        self.add_file(late)
        self.run_query()
        silver = self.events(*first, created(at(12, 5, 0), "7.00"), late)

        report = {m: (expected, actual) for m, expected, actual in audit(silver, self.gold())}

        self.assertEqual(report["orders_created"], (3, 2))
        self.assertEqual(report["orders_value"], (Decimal("129.00"), Decimal("30.00")))

    def test_audit_has_no_difference_when_nothing_was_late(self) -> None:
        rows = [created(at(12, 0, 10), "10.00"), paid(at(12, 0, 40), "10.00")]
        self.add_file(*rows)
        self.add_file(created(at(12, 5, 0), "7.00"))
        self.run_query()
        silver = self.events(*rows, created(at(12, 5, 0), "7.00"))

        report = audit(silver, self.gold())

        self.assertTrue(all(expected == actual for _, expected, actual in report))

    def test_audit_has_nothing_to_compare_when_gold_is_empty(self) -> None:
        empty_gold = sales_by_window(self.events())

        self.assertEqual(audit(self.events(created(at(12, 0), "1.00")), empty_gold), [])

    def gold(self) -> DataFrame:
        return self.spark.read.parquet(self.output)


if __name__ == "__main__":
    unittest.main()
