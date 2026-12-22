from decimal import Decimal
from uuid import uuid4

import pytest
from pydantic import ValidationError

from event_generator.models import OrderCancelled, OrderRefunded


def test_cancelled_order_is_valid() -> None:
    event = OrderCancelled(order_id=uuid4(), reason="out_of_stock")

    assert event.event_type == "order_cancelled"


def test_unknown_cancel_reason_is_rejected() -> None:
    with pytest.raises(ValidationError):
        OrderCancelled.model_validate({"order_id": str(uuid4()), "reason": "bored"})


def test_negative_refund_is_rejected() -> None:
    with pytest.raises(ValidationError):
        OrderRefunded(order_id=uuid4(), amount=Decimal("-1.00"), reason="damaged")
