import uuid
from collections.abc import Iterator

import psycopg
import pytest
from psycopg import Connection, sql

from warehouse.config import PostgresSettings


@pytest.fixture
def conn() -> Iterator[Connection]:
    try:
        settings = PostgresSettings.from_env()
        connection = psycopg.connect(settings.conninfo(), autocommit=True, connect_timeout=3)
    except (ValueError, psycopg.Error) as error:
        pytest.skip(f"PostgreSQL is not available: {error}")
    yield connection
    connection.close()


@pytest.fixture
def schema(conn: Connection) -> Iterator[str]:
    "A throwaway schema, so the tests never touch the real `raw` tables."
    name = f"test_{uuid.uuid4().hex[:8]}"
    yield name
    conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(name)))
