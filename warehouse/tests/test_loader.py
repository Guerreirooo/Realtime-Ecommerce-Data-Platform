import uuid
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from psycopg import Connection

from warehouse.cli import main
from warehouse.loader import load_silver, to_records

ITEM = pa.struct(
    [("product_id", pa.string()), ("quantity", pa.int32()), ("unit_price", pa.decimal128(10, 2))]
)
SILVER = pa.schema(
    [
        ("event_id", pa.string()),
        ("event_type", pa.string()),
        ("schema_version", pa.int32()),
        ("occurred_at", pa.timestamp("ns")),
        ("event_date", pa.date32()),
        ("order_id", pa.string()),
        ("customer_id", pa.string()),
        ("currency", pa.string()),
        ("items", pa.list_(ITEM)),
        ("total_amount", pa.decimal128(12, 2)),
        ("payment_id", pa.string()),
        ("payment_method", pa.string()),
        ("refund_id", pa.string()),
        ("amount", pa.decimal128(12, 2)),
        ("reason", pa.string()),
        ("kafka_topic", pa.string()),
        ("kafka_partition", pa.int32()),
        ("kafka_offset", pa.int64()),
        ("ingested_at", pa.timestamp("ns")),
        ("processed_at", pa.timestamp("ns")),
    ]
)
WHEN = datetime(2026, 1, 1, 12, 0, 30)


def new_id() -> str:
    return str(uuid.uuid4())


def silver_row(event_type: str, event_id: str | None = None, **values: Any) -> dict[str, Any]:
    row: dict[str, Any] = {name: None for name in SILVER.names}
    row.update(
        event_id=event_id or new_id(),
        event_type=event_type,
        schema_version=1,
        occurred_at=WHEN,
        event_date=date(2026, 1, 1),
        order_id=new_id(),
        kafka_topic="ecommerce.events",
        kafka_partition=0,
        kafka_offset=1,
        ingested_at=WHEN,
        processed_at=WHEN,
    )
    row.update(values)
    return row


def order_created(event_id: str | None = None, items: int = 2) -> dict[str, Any]:
    lines = [
        {"product_id": f"SKU-{n}", "quantity": n, "unit_price": Decimal("10.00")}
        for n in range(1, items + 1)
    ]
    total = sum(item["quantity"] * item["unit_price"] for item in lines)
    return silver_row(
        "order_created",
        event_id,
        customer_id="C-0001",
        currency="EUR",
        items=lines,
        total_amount=total,
    )


def payment(order_id: str) -> dict[str, Any]:
    return silver_row(
        "payment_completed",
        order_id=order_id,
        payment_id=new_id(),
        payment_method="card",
        amount=Decimal("30.00"),
    )


def write_silver(folder: Path, *rows: dict[str, Any]) -> None:
    pq.write_to_dataset(pa.Table.from_pylist(list(rows), schema=SILVER), folder, ["event_date"])


def count(conn: Connection, schema: str, table: str) -> int:
    row = conn.execute(f"SELECT count(*) FROM {schema}.{table}").fetchone()
    assert row is not None
    return int(row[0])


def test_events_and_items_are_split_into_two_record_lists() -> None:
    created = order_created(items=2)

    events, items = to_records([created, payment(created["order_id"])])

    assert len(events) == 2
    assert [(item[0], item[1]) for item in items] == [
        (created["event_id"], 1),
        (created["event_id"], 2),
    ]


def test_timestamps_without_zone_are_treated_as_utc() -> None:
    events, _ = to_records([order_created()])

    occurred_at = events[0][3]
    assert occurred_at == datetime(2026, 1, 1, 12, 0, 30, tzinfo=UTC)


def test_load_inserts_events_and_items(conn: Connection, schema: str, tmp_path: Path) -> None:
    created = order_created()
    write_silver(tmp_path, created, payment(created["order_id"]))

    result = load_silver(conn, tmp_path, schema)

    assert (result.read, result.inserted, result.skipped) == (2, 2, 0)
    assert result.items_inserted == 2
    assert count(conn, schema, "events") == 2
    assert count(conn, schema, "order_items") == 2


def test_loading_twice_does_not_duplicate_anything(
    conn: Connection, schema: str, tmp_path: Path
) -> None:
    write_silver(tmp_path, order_created(), order_created())

    load_silver(conn, tmp_path, schema)
    second = load_silver(conn, tmp_path, schema)

    assert (second.inserted, second.skipped, second.items_inserted) == (0, 2, 0)
    assert count(conn, schema, "events") == 2
    assert count(conn, schema, "order_items") == 4


def test_the_same_event_id_in_two_files_is_stored_once(
    conn: Connection, schema: str, tmp_path: Path
) -> None:
    event_id = new_id()
    write_silver(tmp_path, order_created(event_id))
    write_silver(tmp_path, order_created(event_id))

    result = load_silver(conn, tmp_path, schema)

    assert (result.read, result.inserted, result.skipped) == (2, 1, 1)
    assert count(conn, schema, "order_items") == 2


def test_only_the_new_events_are_added_on_a_later_load(
    conn: Connection, schema: str, tmp_path: Path
) -> None:
    write_silver(tmp_path, order_created())
    load_silver(conn, tmp_path, schema)
    write_silver(tmp_path, order_created())

    result = load_silver(conn, tmp_path, schema)

    assert (result.read, result.inserted, result.skipped) == (2, 1, 1)
    assert count(conn, schema, "events") == 2


def test_timestamps_are_stored_in_utc(conn: Connection, schema: str, tmp_path: Path) -> None:
    write_silver(tmp_path, order_created())
    load_silver(conn, tmp_path, schema)

    row = conn.execute(f"SELECT occurred_at AT TIME ZONE 'UTC' FROM {schema}.events").fetchone()

    assert row == (datetime(2026, 1, 1, 12, 0, 30),)


def test_the_database_rejects_an_unknown_event_type(
    conn: Connection, schema: str, tmp_path: Path
) -> None:
    write_silver(tmp_path, order_created())
    load_silver(conn, tmp_path, schema)

    with pytest.raises(psycopg.errors.CheckViolation):
        conn.execute(f"UPDATE {schema}.events SET event_type = 'something_else'")


def test_an_empty_silver_folder_loads_nothing(
    conn: Connection, schema: str, tmp_path: Path
) -> None:
    write_silver(tmp_path)

    result = load_silver(conn, tmp_path, schema)

    assert (result.read, result.inserted) == (0, 0)


def test_cli_fails_when_the_silver_folder_does_not_exist(tmp_path: Path) -> None:
    assert main(["--silver-path", str(tmp_path / "missing")]) == 1
