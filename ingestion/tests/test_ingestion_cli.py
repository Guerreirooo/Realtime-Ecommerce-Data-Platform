import pytest
from pydantic import ValidationError

from event_generator.models import EVENT_ADAPTER
from event_generator.simulator import EcommerceSimulator
from ingestion.cli import duplicated, invalid_payloads


def test_requested_number_of_payloads_is_returned() -> None:
    assert len(invalid_payloads(0)) == 0
    assert len(invalid_payloads(7)) == 7


def test_every_invalid_payload_is_really_invalid() -> None:
    for payload in invalid_payloads(3):
        with pytest.raises(ValidationError):
            EVENT_ADAPTER.validate_json(payload)


def test_duplicates_are_identical_copies_of_the_first_events() -> None:
    events = EcommerceSimulator(seed=1).generate_events(5)

    copies = duplicated(events, 3)

    assert len(copies) == 3
    assert [e.model_dump_json() for e in copies] == [e.model_dump_json() for e in events[:3]]


def test_no_duplicates_by_default_request() -> None:
    assert duplicated(EcommerceSimulator(seed=1).generate_events(2), 0) == []
