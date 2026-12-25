import argparse
import logging

from event_generator.cli import positive_int
from event_generator.logging_config import configure_logging
from ingestion.config import KafkaSettings
from ingestion.consumer import EventConsumer, build_consumer, subscribe_with_logging
from ingestion.producer import EventPublisher, build_producer

logger = logging.getLogger(__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="ingestion.consumer_cli")
    parser.add_argument(
        "--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"]
    )
    parser.add_argument("--group", default="ecommerce-demo", help="consumer group id")
    parser.add_argument("--max-messages", type=positive_int, default=None)
    parser.add_argument("--idle-timeout", type=float, default=10.0, help="seconds without messages")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging(args.log_level)
    settings = KafkaSettings.from_env()

    consumer = build_consumer(settings, args.group)
    dlq = EventPublisher(build_producer(settings), settings.dlq_topic)
    event_consumer = EventConsumer(consumer, dlq)
    subscribe_with_logging(consumer, settings.events_topic)
    try:
        event_consumer.run(max_messages=args.max_messages, idle_timeout=args.idle_timeout)
    except KeyboardInterrupt:
        logger.info("interrupted by user")
    finally:
        consumer.close()

    stats = event_consumer.stats
    logger.info(
        "consumer finished",
        extra={
            "fields": {
                "group": args.group,
                "processed": stats.processed,
                "duplicates": stats.duplicates,
                "invalid": stats.invalid,
            }
        },
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
