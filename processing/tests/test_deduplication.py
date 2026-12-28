import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path

from pyspark.sql import SparkSession

from processing.bronze import BRONZE_SCHEMA
from processing.silver import bronze_to_silver, deduplicate, start_silver_query
from samples import ORDER_CREATED, PAYMENT_COMPLETED

SCHEMA = "event_id STRING, occurred_at TIMESTAMP, note STRING"


def at(hour: int, minute: int) -> datetime:
    return datetime(2026, 1, 1, hour, minute)


class DeduplicationTest(unittest.TestCase):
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

    def add_file(self, *rows: tuple[str, datetime, str]) -> None:
        self.spark.createDataFrame(list(rows), SCHEMA).coalesce(1).write.mode("append").parquet(
            self.source
        )

    def run_query(self, delay: str = "30 minutes") -> list[tuple[str, str]]:
        stream = (
            self.spark.readStream.schema(SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .parquet(self.source)
        )
        query = (
            deduplicate(stream, delay)
            .writeStream.format("parquet")
            .option("path", self.output)
            .option("checkpointLocation", self.checkpoint)
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        return sorted((r.event_id, r.note) for r in self.spark.read.parquet(self.output).collect())

    def test_duplicates_in_the_same_batch_are_removed(self) -> None:
        self.add_file(
            ("a", at(12, 0), "first"), ("a", at(12, 0), "copy"), ("b", at(12, 1), "other")
        )

        ids = [event_id for event_id, _ in self.run_query()]

        self.assertEqual(ids, ["a", "b"])

    def test_duplicates_in_later_batches_are_removed(self) -> None:
        self.add_file(("a", at(12, 0), "first"))
        self.add_file(("a", at(12, 0), "copy"), ("b", at(12, 1), "other"))

        ids = [event_id for event_id, _ in self.run_query()]

        self.assertEqual(ids, ["a", "b"])

    def test_same_event_id_with_another_timestamp_is_still_a_duplicate(self) -> None:
        self.add_file(("k", at(12, 0), "first run"))
        self.add_file(("k", at(12, 7), "second run"))

        self.assertEqual(self.run_query(), [("k", "first run")])

    def test_state_survives_a_restart_because_it_lives_in_the_checkpoint(self) -> None:
        self.add_file(("m", at(12, 0), "first"), ("n", at(12, 1), "other"))
        self.run_query()

        self.add_file(("m", at(12, 0), "copy after restart"), ("o", at(12, 2), "new"))
        ids = [event_id for event_id, _ in self.run_query()]

        self.assertEqual(ids, ["m", "n", "o"])

    def test_late_events_are_not_dropped(self) -> None:
        self.add_file(("x", at(12, 0), "early"))
        self.add_file(("y", at(15, 0), "moves the watermark forward"))
        self.add_file(("z", at(12, 10), "late but new"))

        ids = [event_id for event_id, _ in self.run_query()]

        self.assertEqual(ids, ["x", "y", "z"])

    def test_bronze_to_silver_removes_repeated_events(self) -> None:
        rows = [
            ("k", payload, "events", 0, offset, at(12, 0), at(12, 5), date(2026, 1, 1))
            for offset, payload in enumerate([ORDER_CREATED, PAYMENT_COMPLETED, ORDER_CREATED])
        ]
        self.spark.createDataFrame(rows, BRONZE_SCHEMA).write.parquet(self.source)
        bronze = self.spark.readStream.schema(BRONZE_SCHEMA).parquet(self.source)

        start_silver_query(
            bronze_to_silver(bronze, dedup_delay="30 minutes"),
            self.output,
            self.checkpoint,
            available_now=True,
        ).awaitTermination()

        silver = self.spark.read.parquet(self.output)
        self.assertEqual(silver.count(), 2)
        self.assertEqual(silver.select("event_id").distinct().count(), 2)


if __name__ == "__main__":
    unittest.main()
