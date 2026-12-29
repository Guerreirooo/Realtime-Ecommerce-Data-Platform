from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from processing.sinks import start_parquet_query

METRICS = [
    "orders_created",
    "orders_value",
    "payments_completed",
    "revenue",
    "orders_cancelled",
    "refunds",
    "refunded_amount",
]
GOLD_COLUMNS = ["window_start", "window_end", "window_date", *METRICS]


def _money(value: Column) -> Column:
    return F.coalesce(F.sum(value), F.lit(0)).cast("decimal(18,2)")


def _aggregates() -> list[Column]:
    created = F.col("event_type") == "order_created"
    paid = F.col("event_type") == "payment_completed"
    cancelled = F.col("event_type") == "order_cancelled"
    refunded = F.col("event_type") == "order_refunded"
    return [
        F.count(F.when(created, 1)).alias("orders_created"),
        _money(F.when(created, F.col("total_amount"))).alias("orders_value"),
        F.count(F.when(paid, 1)).alias("payments_completed"),
        _money(F.when(paid, F.col("amount"))).alias("revenue"),
        F.count(F.when(cancelled, 1)).alias("orders_cancelled"),
        F.count(F.when(refunded, 1)).alias("refunds"),
        _money(F.when(refunded, F.col("amount"))).alias("refunded_amount"),
    ]


def sales_by_window(
    events: DataFrame, window: str = "1 minute", watermark: str = "15 minutes"
) -> DataFrame:
    # Sales metrics per time window, from Silver events.
    return (
        events.withWatermark("occurred_at", watermark)
        .groupBy(F.window("occurred_at", window))
        .agg(*_aggregates())
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.to_date("window.start").alias("window_date"),
            *METRICS,
        )
    )


def start_gold_query(
    gold: DataFrame,
    path: str,
    checkpoint: str,
    available_now: bool = False,
    interval: str = "10 seconds",
) -> StreamingQuery:
    return start_parquet_query(
        gold, path, checkpoint, "window_date", available_now=available_now, interval=interval
    )


def audit(silver: DataFrame, gold: DataFrame) -> list[tuple[str, object, object]]:
    last_end = gold.agg(F.max("window_end")).first()[0]
    if last_end is None:
        return []
    closed = silver.filter(F.col("occurred_at") < F.lit(last_end))
    expected = sales_by_window(closed).agg(*(F.sum(m).alias(m) for m in METRICS)).first()
    actual = gold.agg(*(F.sum(m).alias(m) for m in METRICS)).first()
    return [(metric, expected[metric], actual[metric]) for metric in METRICS]
