import logging
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.dataset as ds
from psycopg import Connection, sql

from warehouse.schema import ensure_schema

logger = logging.getLogger(__name__)

EVENT_COLUMNS = (
    "event_id",
    "event_type",
    "schema_version",
    "occurred_at",
    "event_date",
    "order_id",
    "customer_id",
    "currency",
    "total_amount",
    "payment_id",
    "payment_method",
    "refund_id",
    "amount",
    "reason",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "ingested_at",
    "processed_at",
)
ITEM_COLUMNS = ("event_id", "line_number", "product_id", "quantity", "unit_price")
TIMESTAMP_COLUMNS = {"occurred_at", "ingested_at", "processed_at"}

Record = tuple[Any, ...]


@dataclass(frozen=True)
class LoadResult:
    read: int
    inserted: int
    skipped: int
    items_inserted: int


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value


def to_records(rows: Iterable[dict[str, Any]]) -> tuple[list[Record], list[Record]]:
    events: list[Record] = []
    items: list[Record] = []
    for row in rows:
        events.append(
            tuple(
                _as_utc(row[name]) if name in TIMESTAMP_COLUMNS else row[name]
                for name in EVENT_COLUMNS
            )
        )
        for number, item in enumerate(row["items"] or [], start=1):
            items.append(
                (row["event_id"], number, item["product_id"], item["quantity"], item["unit_price"])
            )
    return events, items


def silver_dataset(path: Path) -> ds.Dataset:
    partitioning = ds.partitioning(pa.schema([("event_date", pa.date32())]), flavor="hive")
    return ds.dataset(path, format="parquet", partitioning=partitioning)


def _copy(conn: Connection, table: str, columns: tuple[str, ...], records: list[Record]) -> None:
    statement = sql.SQL("COPY {table} ({columns}) FROM STDIN").format(
        table=sql.Identifier(table),
        columns=sql.SQL(", ").join(sql.Identifier(name) for name in columns),
    )
    with conn.cursor() as cursor, cursor.copy(statement) as copy:
        for record in records:
            copy.write_row(record)


def _insert_new(
    conn: Connection, schema: str, table: str, columns: tuple[str, ...], key: str
) -> int:
    names = sql.SQL(", ").join(sql.Identifier(name) for name in columns)
    statement = sql.SQL(
        "INSERT INTO {target} ({names}) SELECT {names} FROM {staging} ON CONFLICT ({key}) DO NOTHING"
    ).format(
        target=sql.Identifier(schema, table),
        names=names,
        staging=sql.Identifier(f"_{table}_load"),
        key=sql.SQL(key),
    )
    return conn.execute(statement).rowcount


def load_silver(
    conn: Connection, silver_path: Path, schema: str = "raw", batch_size: int = 10_000
) -> LoadResult:
    ensure_schema(conn, schema)
    dataset = silver_dataset(silver_path)
    read = 0
    with conn.transaction():
        for table in ("events", "order_items"):
            conn.execute(
                sql.SQL(
                    "CREATE TEMP TABLE {staging} (LIKE {target} INCLUDING DEFAULTS) ON COMMIT DROP"
                ).format(
                    staging=sql.Identifier(f"_{table}_load"), target=sql.Identifier(schema, table)
                )
            )
        for batch in dataset.to_batches(batch_size=batch_size):
            events, items = to_records(batch.to_pylist())
            _copy(conn, "_events_load", EVENT_COLUMNS, events)
            _copy(conn, "_order_items_load", ITEM_COLUMNS, items)
            read += len(events)
        inserted = _insert_new(conn, schema, "events", EVENT_COLUMNS, "event_id")
        items_inserted = _insert_new(
            conn, schema, "order_items", ITEM_COLUMNS, "event_id, line_number"
        )
    result = LoadResult(read, inserted, read - inserted, items_inserted)
    logger.info(
        "silver loaded",
        extra={"fields": {"schema": schema, **result.__dict__}},
    )
    return result
