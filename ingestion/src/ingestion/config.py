import os
from dataclasses import dataclass
from typing import Self

DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"
DEFAULT_EVENTS_TOPIC = "ecommerce.events"
DEFAULT_DLQ_TOPIC = "ecommerce.events.dlq"


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str = DEFAULT_BOOTSTRAP_SERVERS
    events_topic: str = DEFAULT_EVENTS_TOPIC
    dlq_topic: str = DEFAULT_DLQ_TOPIC

    @classmethod
    def from_env(cls) -> Self:
        return cls(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS),
            events_topic=os.environ.get("KAFKA_EVENTS_TOPIC", DEFAULT_EVENTS_TOPIC),
            dlq_topic=os.environ.get("KAFKA_DLQ_TOPIC", DEFAULT_DLQ_TOPIC),
        )
