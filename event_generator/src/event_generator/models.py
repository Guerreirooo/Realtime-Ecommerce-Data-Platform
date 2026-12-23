from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Literal, Self
from uuid import UUID, uuid4

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, TypeAdapter, model_validator


def utc_now() -> datetime:
    return datetime.now(UTC)


class EventModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class OrderItem(EventModel):
    product_id: str = Field(min_length=1)
    quantity: int = Field(gt=0)
    unit_price: Decimal = Field(gt=0, max_digits=10, decimal_places=2)


class BaseEvent(EventModel):
    event_id: UUID = Field(default_factory=uuid4)
    schema_version: Literal[1] = 1
    occurred_at: AwareDatetime = Field(default_factory=utc_now)
    order_id: UUID


class OrderCreated(BaseEvent):
    event_type: Literal["order_created"] = "order_created"
    customer_id: str = Field(min_length=1)
    currency: Literal["EUR"] = "EUR"
    items: tuple[OrderItem, ...] = Field(min_length=1)
    total_amount: Decimal = Field(gt=0, max_digits=12, decimal_places=2)

    @model_validator(mode="after")
    def check_total(self) -> Self:
        expected = sum((item.unit_price * item.quantity for item in self.items), Decimal(0))
        if self.total_amount != expected:
            raise ValueError(f"total_amount {self.total_amount} != items total {expected}")
        return self


class OrderCancelled(BaseEvent):
    event_type: Literal["order_cancelled"] = "order_cancelled"
    reason: Literal["customer_request", "payment_failed", "out_of_stock"]


class OrderRefunded(BaseEvent):
    event_type: Literal["order_refunded"] = "order_refunded"
    refund_id: UUID = Field(default_factory=uuid4)
    amount: Decimal = Field(gt=0, max_digits=12, decimal_places=2)
    reason: Literal["damaged", "not_as_described", "customer_return"]


class PaymentCompleted(BaseEvent):
    event_type: Literal["payment_completed"] = "payment_completed"
    payment_id: UUID = Field(default_factory=uuid4)
    amount: Decimal = Field(gt=0, max_digits=12, decimal_places=2)
    payment_method: Literal["card", "mbway", "paypal"]


Event = OrderCreated | PaymentCompleted | OrderCancelled | OrderRefunded
EVENT_MODELS = (OrderCreated, PaymentCompleted, OrderCancelled, OrderRefunded)
EVENT_ADAPTER: TypeAdapter[Event] = TypeAdapter(Annotated[Event, Field(discriminator="event_type")])
