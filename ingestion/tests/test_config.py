import pytest

from ingestion.config import KafkaSettings


def test_defaults_when_env_is_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_EVENTS_TOPIC", "KAFKA_DLQ_TOPIC"):
        monkeypatch.delenv(name, raising=False)

    settings = KafkaSettings.from_env()

    assert settings.bootstrap_servers == "localhost:9092"
    assert settings.events_topic == "ecommerce.events"
    assert settings.dlq_topic == "ecommerce.events.dlq"


def test_env_overrides_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")

    assert KafkaSettings.from_env().bootstrap_servers == "kafka:19092"
