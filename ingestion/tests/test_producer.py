from datetime import UTC, datetime
from typing import Any

from event_generator.models import EVENT_ADAPTER
from event_generator.simulator import EcommerceSimulator
from ingestion.producer import DeliveryCallback, EventPublisher

START = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


class FakeMessage:
    def topic(self) -> str:
        return "fake-topic"

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return 0


class FakeProducer:
    """Stands in for confluent_kafka.Producer, so tests need no Kafka."""

    def __init__(self, error: str | None = None, buffer_errors: int = 0) -> None:
        self.sent: list[tuple[str, str, str]] = []
        self.produce_calls = 0
        self.poll_calls = 0
        self._callbacks: list[DeliveryCallback] = []
        self._error = error
        self._buffer_errors = buffer_errors

    def produce(self, topic: str, value: str, key: str, on_delivery: DeliveryCallback) -> None:
        self.produce_calls += 1
        if self._buffer_errors > 0:
            self._buffer_errors -= 1
            raise BufferError("queue full")
        self.sent.append((topic, key, value))
        self._callbacks.append(on_delivery)

    def poll(self, timeout: float) -> int:
        self.poll_calls += 1
        return 0

    def flush(self, timeout: float) -> int:
        error: Any = self._error
        message: Any = FakeMessage()
        for callback in self._callbacks:
            callback(error, message)
        self._callbacks.clear()
        return 0


def test_event_is_published_with_order_id_as_key() -> None:
    producer = FakeProducer()
    event = EcommerceSimulator(seed=1).generate_events(1, start=START)[0]

    EventPublisher(producer, "events").publish(event)

    topic, key, value = producer.sent[0]
    assert topic == "events"
    assert key == str(event.order_id)
    assert EVENT_ADAPTER.validate_json(value) == event


def test_all_events_of_an_order_share_the_same_key() -> None:
    producer = FakeProducer()
    publisher = EventPublisher(producer, "events")

    for event in EcommerceSimulator(seed=1, cancel_rate=0.0).generate_events(5, start=START):
        publisher.publish(event)

    keys_per_order: dict[str, set[str]] = {}
    for _, key, value in producer.sent:
        order_id = str(EVENT_ADAPTER.validate_json(value).order_id)
        keys_per_order.setdefault(order_id, set()).add(key)
    assert all(keys == {order_id} for order_id, keys in keys_per_order.items())


def test_successful_deliveries_are_counted() -> None:
    publisher = EventPublisher(FakeProducer(), "events")
    for event in EcommerceSimulator(seed=1).generate_events(3, start=START):
        publisher.publish(event)

    publisher.flush()

    assert publisher.delivered > 0
    assert publisher.failed == 0


def test_failed_deliveries_are_counted() -> None:
    publisher = EventPublisher(FakeProducer(error="boom"), "events")
    publisher.publish(EcommerceSimulator(seed=1).generate_events(1, start=START)[0])

    publisher.flush()

    assert publisher.failed == 1
    assert publisher.delivered == 0


def test_full_queue_is_retried_once() -> None:
    producer = FakeProducer(buffer_errors=1)

    EventPublisher(producer, "events").publish(
        EcommerceSimulator(seed=1).generate_events(1, start=START)[0]
    )

    assert producer.produce_calls == 2
    assert len(producer.sent) == 1
