from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery


def start_parquet_query(
    df: DataFrame,
    path: str,
    checkpoint: str,
    partition_by: str,
    available_now: bool = False,
    interval: str = "10 seconds",
) -> StreamingQuery:
    writer = (
        df.writeStream.format("parquet")
        .outputMode("append")
        .option("path", path)
        .option("checkpointLocation", checkpoint)
        .partitionBy(partition_by)
    )
    if available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=interval)
    return writer.start()
