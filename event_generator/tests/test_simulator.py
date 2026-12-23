from collections import defaultdict
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

from event_generator.models import Event
from event_generator.simulator import EcommerceSimulator

START = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
VALID_LIFECYCLES = {
    ("order_created", "order_cancelled"),
    ("order_created", "payment_completed"),
    ("order_created", "payment_completed", "order_refunded"),
}


def group_by_order(events: list[Event]) -> dict[UUID, list[Event]]:
    groups: dict[UUID, list[Event]] = defaultdict(list)
    for event in events:
        groups[event.order_id].append(event)
    return groups


def test_same_seed_gives_same_events() -> None:
    first = EcommerceSimulator(seed=42).generate_events(20, start=START)
    second = EcommerceSimulator(seed=42).generate_events(20, start=START)

    assert [e.model_dump_json() for e in first] == [e.model_dump_json() for e in second]


def test_events_are_sorted_by_time() -> None:
    events = EcommerceSimulator(seed=1).generate_events(50, start=START)

    times = [event.occurred_at for event in events]
    assert times == sorted(times)


def test_every_order_follows_a_valid_lifecycle() -> None:
    events = EcommerceSimulator(seed=1).generate_events(300, start=START)

    for order_events in group_by_order(events).values():
        assert tuple(e.event_type for e in order_events) in VALID_LIFECYCLES


def test_refund_never_exceeds_payment() -> None:
    events = EcommerceSimulator(seed=7, refund_rate=1.0, cancel_rate=0.0).generate_events(
        100, start=START
    )

    for order_events in group_by_order(events).values():
        payment, refund = order_events[1], order_events[2]
        assert refund.amount <= payment.amount
        assert refund.amount > Decimal(0)


def test_cancel_rate_one_cancels_every_order() -> None:
    events = EcommerceSimulator(seed=3, cancel_rate=1.0).generate_events(20, start=START)

    assert {e.event_type for e in events} == {"order_created", "order_cancelled"}


def test_no_cancel_no_refund_only_created_and_paid() -> None:
    events = EcommerceSimulator(seed=3, cancel_rate=0.0, refund_rate=0.0).generate_events(
        20, start=START
    )

    assert {e.event_type for e in events} == {"order_created", "payment_completed"}
