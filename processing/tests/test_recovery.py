import os
import tempfile
import unittest
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from pyspark.errors import StreamingQueryException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.gold import sales_by_window

SCHEMA = "event_id STRING, occurred_at TIMESTAMP, note STRING"
SALES = "event_type STRING, occurred_at TIMESTAMP, total_amount DECIMAL(12,2), amount DECIMAL(12,2)"


def at(hour: int, minute: int, second: int = 0) -> datetime:
    return datetime(2026, 1, 1, hour, minute, second)


def crash_when_flag_exists(flag: str) -> F.Column:

    def check(note: str) -> str:
        if note == "boom" and os.path.exists(flag):
            raise RuntimeError("simulated crash")
        return note

    return F.udf(check, "string")("note")


class RecoveryTest(unittest.TestCase):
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
        self.root = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def write_files(self, folder: Path, schema: str, files: list[list[tuple]]) -> None:
        for rows in files:
            self.spark.createDataFrame(rows, schema).coalesce(1).write.mode("append").parquet(
                str(folder)
            )

    def run_stream(self, df: DataFrame, output: Path, checkpoint: Path) -> None:
        query = (
            df.writeStream.format("parquet")
            .option("path", str(output))
            .option("checkpointLocation", str(checkpoint))
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()

    def test_recovers_after_a_failure_in_the_middle_of_processing(self) -> None:
        source, output, checkpoint = (self.root / n for n in ("source", "output", "checkpoint"))
        flag = self.root / "crash.flag"
        flag.touch()
        self.write_files(
            source,
            SCHEMA,
            [
                [("a", at(12, 0), "ok-1")],
                [("b", at(12, 1), "boom")],
                [("c", at(12, 2), "ok-3")],
            ],
        )

        def stream() -> DataFrame:
            raw = (
                self.spark.readStream.schema(SCHEMA)
                .option("maxFilesPerTrigger", 1)
                .parquet(str(source))
            )
            return raw.withColumn("note", crash_when_flag_exists(str(flag)))

        with self.assertRaises(StreamingQueryException):
            self.run_stream(stream(), output, checkpoint)

        flag.unlink()
        self.run_stream(stream(), output, checkpoint)

        notes = sorted(row.note for row in self.spark.read.parquet(str(output)).collect())
        self.assertEqual(notes, ["boom", "ok-1", "ok-3"])

    def test_windows_after_two_restarts_equal_one_uninterrupted_run(self) -> None:
        def event(kind: str, when: datetime, total: str | None, amount: str | None) -> tuple:
            return (
                kind,
                when,
                Decimal(total) if total else None,
                Decimal(amount) if amount else None,
            )

        part_1 = [
            event("order_created", at(12, 0, 10), "10.00", None),
            event("payment_completed", at(12, 0, 50), None, "10.00"),
        ]
        part_2 = [
            event("order_created", at(12, 1, 10), "5.00", None),
            event("order_created", at(12, 3, 0), "6.00", None),
        ]
        part_3 = [
            event("order_created", at(12, 4, 0), "8.00", None),
            event("order_created", at(12, 9, 0), "9.00", None),
        ]

        def run(folder: str, steps: list[list[list[tuple]]]) -> list[tuple]:
            source, output, checkpoint = (self.root / folder / n for n in ("s", "o", "c"))
            for files in steps:
                self.write_files(source, SALES, files)
                stream = (
                    self.spark.readStream.schema(SALES)
                    .option("maxFilesPerTrigger", 1)
                    .parquet(str(source))
                )
                self.run_stream(sales_by_window(stream, "1 minute", "1 minute"), output, checkpoint)
            return sorted(
                (r.window_start, r.orders_created, r.orders_value, r.revenue)
                for r in self.spark.read.parquet(str(output)).collect()
            )

        restarted = run("restarted", [[part_1], [part_2], [part_3]])
        uninterrupted = run("uninterrupted", [[part_1, part_2, part_3]])

        self.assertGreater(len(restarted), 0)
        self.assertEqual(restarted, uninterrupted)

    def test_the_checkpoint_records_every_batch_it_started_and_finished(self) -> None:
        source, output, checkpoint = (self.root / n for n in ("source", "output", "checkpoint"))
        self.write_files(source, SCHEMA, [[("a", at(12, 0), "x")], [("b", at(12, 1), "y")]])
        stream = (
            self.spark.readStream.schema(SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .parquet(str(source))
        )

        self.run_stream(stream, output, checkpoint)

        offsets = {p.name for p in (checkpoint / "offsets").iterdir() if not p.name.startswith(".")}
        commits = {p.name for p in (checkpoint / "commits").iterdir() if not p.name.startswith(".")}
        self.assertTrue((checkpoint / "metadata").exists())
        self.assertGreaterEqual(len(offsets), 2)
        self.assertEqual(offsets, commits)


if __name__ == "__main__":
    unittest.main()
