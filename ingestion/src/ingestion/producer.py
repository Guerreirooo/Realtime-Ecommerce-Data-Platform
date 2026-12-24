import logging
from collections.abc import Callable
from typing import Protocol

from confluent_kafka import KafkaError, Message, Producer

from event_generator.models import Event
from ingestion.config import KafkaSettings

logger = logging.getLogger(__name__)

DeliveryCallback = Callable[[KafkaError | None, Message], None]


class SupportsProduce(Protocol):
    """The part of confluent_kafka.Producer that we use (makes testing easy)."""

    def produce(self, topic: str, value: str, key: str, on_delivery: DeliveryCallback) -> None: ...

    def poll(self, timeout: float) -> int: ...

    def flush(self, timeout: float) -> int: ...


def build_producer(settings: KafkaSettings) -> Producer:
    return Producer(
        {
            "bootstrap.servers": settings.bootstrap_servers,
            "client.id": "event-generator",
            "enable.idempotence": True,  # retries never create duplicates in the topic
            "linger.ms": 10,  # small wait so messages are sent in batches
            "message.timeout.ms": 15000,  # fail fast when the broker is down
        }
    )


class EventPublisher:
    """Publishes events to a Kafka topic, using the order_id as message key."""

    def __init__(self, producer: SupportsProduce, topic: str) -> None:
        self._producer = producer
        self._topic = topic
        self.delivered = 0
        self.failed = 0

    def _on_delivery(self, error: KafkaError | None, message: Message) -> None:
        if error is not None:
            self.failed += 1
            logger.error(
                "delivery failed",
                extra={"fields": {"error": str(error), "topic": message.topic()}},
            )
            return
        self.delivered += 1
        logger.debug(
            "event delivered",
            extra={"fields": {"partition": message.partition(), "offset": message.offset()}},
        )

    def _send(self, event: Event) -> None:
        self._producer.produce(
            topic=self._topic,
            key=str(event.order_id),
            value=event.model_dump_json(),
            on_delivery=self._on_delivery,
        )

    def publish(self, event: Event) -> None:
        try:
            self._send(event)
        except BufferError:
            # The local queue is full: serve delivery callbacks and try once more.
            self._producer.poll(1.0)
            self._send(event)
        self._producer.poll(0)

    def flush(self, timeout: float = 30.0) -> int:
        """Wait for pending messages. Returns how many were not delivered."""
        return self._producer.flush(timeout)
