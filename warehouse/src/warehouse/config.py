import os
from dataclasses import dataclass
from typing import Self

from psycopg.conninfo import make_conninfo


@dataclass(frozen=True)
class PostgresSettings:
    host: str
    port: int
    dbname: str
    user: str
    password: str

    @classmethod
    def from_env(cls) -> Self:
        password = os.environ.get("POSTGRES_PASSWORD")
        if not password:
            raise ValueError(
                "POSTGRES_PASSWORD is not set. Copy .env.example to .env, "
                "then run: . .\\scripts\\load_env.ps1"
            )
        return cls(
            host=os.environ.get("POSTGRES_HOST", "localhost"),
            port=int(os.environ.get("POSTGRES_PORT", "5432")),
            dbname=os.environ.get("POSTGRES_DB", "ecommerce"),
            user=os.environ.get("POSTGRES_USER", "ecommerce"),
            password=password,
        )

    def conninfo(self) -> str:
        return make_conninfo(
            host=self.host,
            port=self.port,
            dbname=self.dbname,
            user=self.user,
            password=self.password,
            options="-c timezone=UTC",
        )
