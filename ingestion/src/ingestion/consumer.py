import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

from confluent_kafka import Consumer, Message, TopicPartition
from pydantic import ValidationError

from event_generator.models import EVENT_ADAPTER, Event
from ingestion.config import KafkaSettings
from ingestion.producer import EventPublisher

logger = logging.getLogger(__name__)


@dataclass
class ConsumerStats:
    processed: int = 0
    duplicates: int = 0
    invalid: int = 0


class SupportsConsume(Protocol):

    def poll(self, timeout: float) -> Message | None: ...

    def commit(self, message: Message, asynchronous: bool) -> object: ...


def build_consumer(settings: KafkaSettings, group_id: str) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": settings.bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )


def subscribe_with_logging(consumer: Consumer, topic: str) -> None:
    def on_assign(_consumer: Consumer, partitions: list[TopicPartition]) -> None:
        logger.info(
            "partitions assigned",
            extra={"fields": {"partitions": sorted(p.partition for p in partitions)}},
        )

    def on_revoke(_consumer: Consumer, partitions: list[TopicPartition]) -> None:
        logger.info(
            "partitions revoked",
            extra={"fields": {"partitions": sorted(p.partition for p in partitions)}},
        )

    consumer.subscribe([topic], on_assign=on_assign, on_revoke=on_revoke)


class EventConsumer:

    def __init__(
        self,
        consumer: SupportsConsume,
        dlq: EventPublisher,
        on_event: Callable[[Event], None] | None = None,
    ) -> None:
        self._consumer = consumer
        self._dlq = dlq
        self._on_event = on_event or (lambda event: None)
        self._seen: set[UUID] = set()
        self.stats = ConsumerStats()

    def _send_to_dlq(self, message: Message, error: ValidationError) -> None:
        reasons = [
            f"{'.'.join(str(part) for part in item['loc']) or '<root>'}: {item['msg']}"
            for item in error.errors()
        ]
        envelope = {
            "error": reasons[:3],
            "source": {
                "topic": message.topic(),
                "partition": message.partition(),
                "offset": message.offset(),
            },
            "payload": (message.value() or b"").decode("utf-8", errors="replace"),
        }
        key = (message.key() or b"unknown").decode("utf-8", errors="replace")
        self._dlq.publish_raw(key, json.dumps(envelope))
        if self._dlq.flush(10.0) > 0 or self._dlq.failed > 0:
            raise RuntimeError("could not write to the dead-letter topic")

    def handle(self, message: Message) -> None:
        try:
            event = EVENT_ADAPTER.validate_json(message.value() or b"")
        except ValidationError as error:
            self._send_to_dlq(message, error)
            self.stats.invalid += 1
            logger.warning(
                "invalid message sent to DLQ",
                extra={"fields": {"partition": message.partition(), "offset": message.offset()}},
            )
            return

        if event.event_id in self._seen:
            self.stats.duplicates += 1
            logger.info("duplicate skipped", extra={"fields": {"event_id": str(event.event_id)}})
            return

        self._seen.add(event.event_id)
        self._on_event(event)
        self.stats.processed += 1
        logger.info(
            "event consumed",
            extra={
                "fields": {
                    "partition": message.partition(),
                    "offset": message.offset(),
                    "event_type": event.event_type,
                    "order_id": str(event.order_id),
                }
            },
        )

    def run(self, max_messages: int | None = None, idle_timeout: float = 10.0) -> None:
        handled = 0
        last_activity = time.monotonic()
        while max_messages is None or handled < max_messages:
            message = self._consumer.poll(1.0)
            if message is None:
                if time.monotonic() - last_activity >= idle_timeout:
                    break
                continue
            error = message.error()
            if error is not None:
                logger.error("consumer error", extra={"fields": {"error": str(error)}})
                continue
            self.handle(message)
            self._consumer.commit(message=message, asynchronous=False)
            handled += 1
            last_activity = time.monotonic()
