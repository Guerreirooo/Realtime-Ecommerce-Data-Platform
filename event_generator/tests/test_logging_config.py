import json
import logging

from event_generator.logging_config import JsonFormatter


def test_json_formatter_outputs_message_and_extra_fields() -> None:
    record = logging.LogRecord("demo", logging.INFO, __file__, 1, "hello %s", ("world",), None)
    record.fields = {"orders": 3}

    data = json.loads(JsonFormatter().format(record))

    assert data["message"] == "hello world"
    assert data["level"] == "INFO"
    assert data["orders"] == 3
