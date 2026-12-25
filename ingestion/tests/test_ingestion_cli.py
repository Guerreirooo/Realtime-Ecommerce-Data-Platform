import pytest
from pydantic import ValidationError

from event_generator.models import EVENT_ADAPTER
from ingestion.cli import invalid_payloads


def test_requested_number_of_payloads_is_returned() -> None:
    assert len(invalid_payloads(0)) == 0
    assert len(invalid_payloads(7)) == 7


def test_every_invalid_payload_is_really_invalid() -> None:
    for payload in invalid_payloads(3):
        with pytest.raises(ValidationError):
            EVENT_ADAPTER.validate_json(payload)
