from psycopg import Connection, sql

EVENT_TYPES = ("order_created", "payment_completed", "order_cancelled", "order_refunded")

_STATEMENTS = (
    "CREATE SCHEMA IF NOT EXISTS {schema}",
    """
    CREATE TABLE IF NOT EXISTS {schema}.events (
        event_id        uuid PRIMARY KEY,
        event_type      text        NOT NULL CHECK (event_type IN ({event_types})),
        schema_version  integer     NOT NULL,
        occurred_at     timestamptz NOT NULL,
        event_date      date        NOT NULL,
        order_id        uuid        NOT NULL,
        customer_id     text,
        currency        text,
        total_amount    numeric(12, 2) CHECK (total_amount IS NULL OR total_amount > 0),
        payment_id      uuid,
        payment_method  text,
        refund_id       uuid,
        amount          numeric(12, 2) CHECK (amount IS NULL OR amount > 0),
        reason          text,
        kafka_topic     text        NOT NULL,
        kafka_partition integer     NOT NULL,
        kafka_offset    bigint      NOT NULL,
        ingested_at     timestamptz NOT NULL,
        processed_at    timestamptz NOT NULL,
        loaded_at       timestamptz NOT NULL DEFAULT now()
    )
    """,
    "CREATE INDEX IF NOT EXISTS events_order_id_idx ON {schema}.events (order_id)",
    "CREATE INDEX IF NOT EXISTS events_type_time_idx ON {schema}.events (event_type, occurred_at)",
    """
    CREATE TABLE IF NOT EXISTS {schema}.order_items (
        event_id    uuid    NOT NULL REFERENCES {schema}.events (event_id),
        line_number integer NOT NULL,
        product_id  text    NOT NULL,
        quantity    integer NOT NULL CHECK (quantity > 0),
        unit_price  numeric(10, 2) NOT NULL CHECK (unit_price > 0),
        PRIMARY KEY (event_id, line_number)
    )
    """,
)


def ensure_schema(conn: Connection, schema: str = "raw") -> None:
    event_types = sql.SQL(", ").join(sql.Literal(name) for name in EVENT_TYPES)
    for statement in _STATEMENTS:
        conn.execute(
            sql.SQL(statement).format(schema=sql.Identifier(schema), event_types=event_types)
        )
