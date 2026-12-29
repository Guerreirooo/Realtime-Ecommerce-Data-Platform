import argparse
import logging
from collections import Counter
from datetime import datetime, timedelta

from event_generator.cli import positive_int
from event_generator.logging_config import configure_logging
from event_generator.models import Event, utc_now
from event_generator.simulator import EcommerceSimulator
from ingestion.config import KafkaSettings
from ingestion.producer import EventPublisher, build_producer

logger = logging.getLogger(__name__)


INVALID_PAYLOADS = (
    "this is not json",
    '{"event_type": "order_created", "order_id": "not-a-uuid"}',
    '{"event_type": "unknown_event"}',
)


def non_negative_int(value: str) -> int:
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError("must be 0 or greater")
    return number


def start_time(shift_minutes: float, now: datetime | None = None) -> datetime:
    return (now or utc_now()) + timedelta(minutes=shift_minutes)


def duplicated(events: list[Event], count: int) -> list[Event]:
    return events[:count]


def invalid_payloads(count: int) -> list[str]:
    return [INVALID_PAYLOADS[i % len(INVALID_PAYLOADS)] for i in range(count)]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="ingestion")
    parser.add_argument(
        "--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"]
    )
    parser.add_argument("--orders", type=positive_int, default=10)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument(
        "--invalid",
        type=non_negative_int,
        default=0,
        help="also publish this many invalid messages (to test the dead-letter queue)",
    )
    parser.add_argument(
        "--duplicates",
        type=non_negative_int,
        default=0,
        help="also publish the first N events a second time (to test deduplication)",
    )
    parser.add_argument(
        "--shift-minutes",
        type=float,
        default=0.0,
        help="move all event times forward (or back, if negative) by this many minutes",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging(args.log_level)
    settings = KafkaSettings.from_env()

    events = EcommerceSimulator(seed=args.seed).generate_events(
        args.orders, start=start_time(args.shift_minutes)
    )
    publisher = EventPublisher(build_producer(settings), settings.events_topic)
    for event in events:
        publisher.publish(event)
    for event in duplicated(events, args.duplicates):
        publisher.publish(event)
    for payload in invalid_payloads(args.invalid):
        publisher.publish_raw("invalid", payload)
    not_delivered = publisher.flush()

    logger.info(
        "publish finished",
        extra={
            "fields": {
                "topic": settings.events_topic,
                "events": len(events),
                "invalid": args.invalid,
                "duplicates": args.duplicates,
                "delivered": publisher.delivered,
                "failed": publisher.failed,
                "not_delivered": not_delivered,
                "by_type": dict(Counter(event.event_type for event in events)),
            }
        },
    )
    return 0 if publisher.failed == 0 and not_delivered == 0 else 1
