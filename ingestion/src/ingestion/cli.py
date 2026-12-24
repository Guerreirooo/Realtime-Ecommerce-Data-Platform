import argparse
import logging
from collections import Counter

from event_generator.cli import positive_int
from event_generator.logging_config import configure_logging
from event_generator.simulator import EcommerceSimulator
from ingestion.config import KafkaSettings
from ingestion.producer import EventPublisher, build_producer

logger = logging.getLogger(__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="ingestion")
    parser.add_argument(
        "--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"]
    )
    parser.add_argument("--orders", type=positive_int, default=10)
    parser.add_argument("--seed", type=int, default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging(args.log_level)
    settings = KafkaSettings.from_env()

    events = EcommerceSimulator(seed=args.seed).generate_events(args.orders)
    publisher = EventPublisher(build_producer(settings), settings.events_topic)
    for event in events:
        publisher.publish(event)
    not_delivered = publisher.flush()

    logger.info(
        "publish finished",
        extra={
            "fields": {
                "topic": settings.events_topic,
                "events": len(events),
                "delivered": publisher.delivered,
                "failed": publisher.failed,
                "not_delivered": not_delivered,
                "by_type": dict(Counter(event.event_type for event in events)),
            }
        },
    )
    return 0 if publisher.failed == 0 and not_delivered == 0 else 1
