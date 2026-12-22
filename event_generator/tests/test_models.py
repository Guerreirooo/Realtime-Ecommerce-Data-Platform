from decimal import Decimal
from uuid import uuid4

import pytest
from pydantic import ValidationError

from event_generator.models import OrderCreated, OrderItem


def make_item() -> OrderItem:
    return OrderItem(product_id="SKU-001", quantity=2, unit_price=Decimal("19.99"))


def make_order(total: str = "39.98") -> OrderCreated:
    return OrderCreated(
        order_id=uuid4(),
        customer_id="C-001",
        items=(make_item(),),
        total_amount=Decimal(total),
    )


def test_valid_order_has_defaults() -> None:
    order = make_order()

    assert order.event_type == "order_created"
    assert order.occurred_at.tzinfo is not None


def test_wrong_total_is_rejected() -> None:
    with pytest.raises(ValidationError, match="items total"):
        make_order(total="10.00")


@pytest.mark.parametrize("quantity", [0, -1])
def test_non_positive_quantity_is_rejected(quantity: int) -> None:
    with pytest.raises(ValidationError):
        OrderItem(product_id="SKU-001", quantity=quantity, unit_price=Decimal("5.00"))


def test_json_round_trip() -> None:
    order = make_order()

    assert OrderCreated.model_validate_json(order.model_dump_json()) == order
