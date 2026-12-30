import argparse
import logging
from pathlib import Path

import psycopg

from event_generator.logging_config import configure_logging
from warehouse.config import PostgresSettings
from warehouse.loader import load_silver

logger = logging.getLogger(__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="warehouse", description="Load Silver into PostgreSQL")
    parser.add_argument(
        "--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"]
    )
    parser.add_argument("--silver-path", type=Path, default=Path("data/silver/events"))
    parser.add_argument("--schema", default="raw")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging(args.log_level)

    if not args.silver_path.is_dir():
        logger.error("silver folder not found", extra={"fields": {"path": str(args.silver_path)}})
        return 1
    try:
        settings = PostgresSettings.from_env()
        with psycopg.connect(settings.conninfo(), autocommit=True, connect_timeout=5) as conn:
            load_silver(conn, args.silver_path, args.schema)
    except (ValueError, psycopg.Error) as error:
        logger.error("could not load the data", extra={"fields": {"error": str(error)}})
        return 1
    return 0
