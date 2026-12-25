import json
from datetime import UTC, datetime
from typing import Any

import pytest

from event_generator.models import Event
from event_generator.simulator import EcommerceSimulator
from ingestion.consumer import EventConsumer
from ingestion.producer import EventPublisher

START = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


class FakeMessage:
    def __init__(
        self,
        value: bytes | None,
        key: bytes | None = b"key",
        partition: int = 0,
        offset: int = 0,
        error: Any = None,
    ) -> None:
        self._value = value
        self._key = key
        self._partition = partition
        self._offset = offset
        self._error = error

    def value(self) -> bytes | None:
        return self._value

    def key(self) -> bytes | None:
        return self._key

    def topic(self) -> str:
        return "events"

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def error(self) -> Any:
        return self._error


class FakeConsumer:
    def __init__(self, messages: list[FakeMessage]) -> None:
        self._messages = list(messages)
        self.committed: list[FakeMessage] = []

    def poll(self, timeout: float) -> Any:
        return self._messages.pop(0) if self._messages else None

    def commit(self, message: Any, asynchronous: bool) -> None:
        self.committed.append(message)


class FakeProducer:
    def __init__(self, error: str | None = None) -> None:
        self.sent: list[tuple[str, str, str]] = []
        self._callbacks: list[Any] = []
        self._error = error

    def produce(self, topic: str, value: str, key: str, on_delivery: Any) -> None:
        self.sent.append((topic, key, value))
        self._callbacks.append(on_delivery)

    def poll(self, timeout: float) -> int:
        return 0

    def flush(self, timeout: float) -> int:
        for callback in self._callbacks:
            callback(self._error, FakeMessage(None))
        self._callbacks.clear()
        return 0


def valid_message(offset: int = 0) -> FakeMessage:
    event = EcommerceSimulator(seed=1).generate_events(1, start=START)[0]
    return FakeMessage(event.model_dump_json().encode(), offset=offset)


def make_consumer(
    messages: list[FakeMessage], dlq_producer: FakeProducer | None = None
) -> tuple[EventConsumer, FakeConsumer, FakeProducer, list[Event]]:
    fake_consumer = FakeConsumer(messages)
    dlq_producer = dlq_producer or FakeProducer()
    received: list[Event] = []
    consumer = EventConsumer(fake_consumer, EventPublisher(dlq_producer, "dlq"), received.append)
    return consumer, fake_consumer, dlq_producer, received


def test_valid_event_is_processed_and_committed() -> None:
    consumer, fake, dlq, received = make_consumer([valid_message()])

    consumer.run(max_messages=1)

    assert consumer.stats.processed == 1
    assert len(received) == 1
    assert len(fake.committed) == 1
    assert dlq.sent == []


@pytest.mark.parametrize(
    "payload",
    [b"not json", b'{"event_type": "unknown_event"}', b'{"event_type": "order_created"}'],
)
def test_invalid_message_goes_to_dlq_with_reason(payload: bytes) -> None:
    consumer, fake, dlq, received = make_consumer([FakeMessage(payload, partition=2, offset=7)])

    consumer.run(max_messages=1)

    topic, _, value = dlq.sent[0]
    envelope = json.loads(value)
    assert topic == "dlq"
    assert envelope["payload"] == payload.decode()
    assert envelope["source"] == {"topic": "events", "partition": 2, "offset": 7}
    assert envelope["error"]
    assert consumer.stats.invalid == 1
    assert received == []
    assert len(fake.committed) == 1


def test_duplicate_event_is_skipped() -> None:
    consumer, fake, _, received = make_consumer([valid_message(0), valid_message(1)])

    consumer.run(max_messages=2)

    assert consumer.stats.processed == 1
    assert consumer.stats.duplicates == 1
    assert len(received) == 1
    assert len(fake.committed) == 2


def test_message_is_not_committed_if_dlq_write_fails() -> None:
    consumer, fake, _, _ = make_consumer(
        [FakeMessage(b"not json")], dlq_producer=FakeProducer(error="boom")
    )

    with pytest.raises(RuntimeError, match="dead-letter"):
        consumer.run(max_messages=1)

    assert fake.committed == []


def test_kafka_errors_are_skipped_without_commit() -> None:
    consumer, fake, _, _ = make_consumer([FakeMessage(None, error="broker down")])

    consumer.run(max_messages=1, idle_timeout=0.0)

    assert fake.committed == []
    assert consumer.stats.processed == 0


def test_run_stops_when_idle() -> None:
    consumer, _, _, _ = make_consumer([])

    consumer.run(idle_timeout=0.0)

    assert consumer.stats.processed == 0
