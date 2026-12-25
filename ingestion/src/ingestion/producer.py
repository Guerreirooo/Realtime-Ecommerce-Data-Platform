import logging
from collections.abc import Callable
from typing import Protocol

from confluent_kafka import KafkaError, Message, Producer

from event_generator.models import Event
from ingestion.config import KafkaSettings

logger = logging.getLogger(__name__)

DeliveryCallback = Callable[[KafkaError | None, Message], None]


class SupportsProduce(Protocol):

    def produce(self, topic: str, value: str, key: str, on_delivery: DeliveryCallback) -> None: ...

    def poll(self, timeout: float) -> int: ...

    def flush(self, timeout: float) -> int: ...


def build_producer(settings: KafkaSettings) -> Producer:
    return Producer(
        {
            "bootstrap.servers": settings.bootstrap_servers,
            "client.id": "event-generator",
            "enable.idempotence": True,
            "linger.ms": 10,
            "message.timeout.ms": 15000,
        }
    )


class EventPublisher:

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

    def _send(self, key: str, value: str) -> None:
        self._producer.produce(
            topic=self._topic, key=key, value=value, on_delivery=self._on_delivery
        )

    def _publish(self, key: str, value: str) -> None:
        try:
            self._send(key, value)
        except BufferError:
            self._producer.poll(1.0)
            self._send(key, value)
        self._producer.poll(0)

    def publish(self, event: Event) -> None:
        self._publish(str(event.order_id), event.model_dump_json())

    def publish_raw(self, key: str, value: str) -> None:
        """Publish a message without validating it (used for the dead-letter topic)."""
        self._publish(key, value)

    def flush(self, timeout: float = 30.0) -> int:
        return self._producer.flush(timeout)
