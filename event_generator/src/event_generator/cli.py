import argparse
import logging
import sys
from collections import Counter
from pathlib import Path
from typing import TextIO

from event_generator.logging_config import configure_logging
from event_generator.models import Event
from event_generator.schemas import export_schemas
from event_generator.simulator import EcommerceSimulator

logger = logging.getLogger(__name__)


def positive_int(value: str) -> int:
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("must be greater than 0")
    return number


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="event_generator")
    parser.add_argument(
        "--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"]
    )
    commands = parser.add_subparsers(dest="command", required=True)

    generate = commands.add_parser("generate", help="generate e-commerce events as JSON Lines")
    generate.add_argument("--orders", type=positive_int, default=10)
    generate.add_argument("--seed", type=int, default=None)
    generate.add_argument("--output", type=Path, default=None, help="file path (default: stdout)")

    schemas = commands.add_parser("schemas", help="export the JSON Schema of each event")
    schemas.add_argument("--out", type=Path, default=Path("schemas"))
    return parser


def write_events(events: list[Event], stream: TextIO) -> None:
    stream.writelines(event.model_dump_json() + "\n" for event in events)


def run_generate(orders: int, seed: int | None, output: Path | None) -> int:
    events = EcommerceSimulator(seed=seed).generate_events(orders)
    if output is None:
        write_events(events, sys.stdout)
    else:
        output.parent.mkdir(parents=True, exist_ok=True)
        with output.open("w", encoding="utf-8", newline="\n") as stream:
            write_events(events, stream)
    counts = Counter(event.event_type for event in events)
    logger.info(
        "events generated",
        extra={"fields": {"orders": orders, "events": len(events), "by_type": dict(counts)}},
    )
    return 0


def run_schemas(out: Path) -> int:
    paths = export_schemas(out)
    logger.info("schemas exported", extra={"fields": {"directory": str(out), "files": len(paths)}})
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging(args.log_level)
    if args.command == "generate":
        return run_generate(args.orders, args.seed, args.output)
    return run_schemas(args.out)
