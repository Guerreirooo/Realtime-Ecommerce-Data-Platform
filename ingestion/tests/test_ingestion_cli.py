from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from event_generator.models import EVENT_ADAPTER
from event_generator.simulator import EcommerceSimulator
from ingestion.cli import build_parser, duplicated, invalid_payloads, start_time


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


def test_start_time_moves_forward_and_back() -> None:
    now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)

    assert start_time(0, now) == now
    assert start_time(30, now) == now + timedelta(minutes=30)
    assert start_time(-20, now) == now - timedelta(minutes=20)


def test_negative_shift_is_accepted_by_the_parser() -> None:
    assert build_parser().parse_args(["--shift-minutes", "-20"]).shift_minutes == -20
