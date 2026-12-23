"Simulates the life cycle of online orders and emits business events."

import random
from datetime import datetime, timedelta
from decimal import Decimal
from uuid import UUID

from event_generator.models import (
    Event,
    OrderCancelled,
    OrderCreated,
    OrderItem,
    OrderRefunded,
    PaymentCompleted,
    utc_now,
)

CATALOG: tuple[tuple[str, Decimal], ...] = (
    ("SKU-001", Decimal("19.99")),
    ("SKU-002", Decimal("5.49")),
    ("SKU-003", Decimal("129.00")),
    ("SKU-004", Decimal("39.90")),
    ("SKU-005", Decimal("9.99")),
    ("SKU-006", Decimal("249.50")),
    ("SKU-007", Decimal("14.25")),
    ("SKU-008", Decimal("74.00")),
)
PAYMENT_METHODS = ("card", "mbway", "paypal")
CANCEL_REASONS = ("customer_request", "payment_failed", "out_of_stock")
REFUND_REASONS = ("damaged", "not_as_described", "customer_return")
CENTS = Decimal("0.01")


class EcommerceSimulator:

    def __init__(
        self,
        seed: int | None = None,
        cancel_rate: float = 0.10,
        refund_rate: float = 0.08,
        customers: int = 200,
    ) -> None:
        self._rng = random.Random(seed)
        self._cancel_rate = cancel_rate
        self._refund_rate = refund_rate
        self._customers = customers

    def _uuid(self) -> UUID:
        return UUID(int=self._rng.getrandbits(128), version=4)

    def _later(self, base: datetime, min_seconds: float, max_seconds: float) -> datetime:
        return base + timedelta(seconds=self._rng.uniform(min_seconds, max_seconds))

    def _build_items(self) -> tuple[OrderItem, ...]:
        products = self._rng.sample(CATALOG, k=self._rng.randint(1, 3))
        return tuple(
            OrderItem(product_id=sku, quantity=self._rng.randint(1, 3), unit_price=price)
            for sku, price in products
        )

    def _refund_amount(self, total: Decimal) -> Decimal:
        if self._rng.random() < 0.7:
            return total
        fraction = Decimal(self._rng.randint(10, 90)) / 100
        return (total * fraction).quantize(CENTS)

    def simulate_order(self, created_at: datetime | None = None) -> list[Event]:
        "Return all the events of one order, in chronological order."
        created_at = created_at or utc_now()
        order_id = self._uuid()
        items = self._build_items()
        total = sum((item.unit_price * item.quantity for item in items), Decimal(0))

        events: list[Event] = [
            OrderCreated(
                event_id=self._uuid(),
                occurred_at=created_at,
                order_id=order_id,
                customer_id=f"C-{self._rng.randint(1, self._customers):04d}",
                items=items,
                total_amount=total,
            )
        ]

        if self._rng.random() < self._cancel_rate:
            events.append(
                OrderCancelled(
                    event_id=self._uuid(),
                    occurred_at=self._later(created_at, 5, 300),
                    order_id=order_id,
                    reason=self._rng.choice(CANCEL_REASONS),
                )
            )
            return events

        paid_at = self._later(created_at, 1, 120)
        events.append(
            PaymentCompleted(
                event_id=self._uuid(),
                occurred_at=paid_at,
                order_id=order_id,
                payment_id=self._uuid(),
                amount=total,
                payment_method=self._rng.choice(PAYMENT_METHODS),
            )
        )

        if self._rng.random() < self._refund_rate:
            events.append(
                OrderRefunded(
                    event_id=self._uuid(),
                    occurred_at=self._later(paid_at, 60, 600),
                    order_id=order_id,
                    refund_id=self._uuid(),
                    amount=self._refund_amount(total),
                    reason=self._rng.choice(REFUND_REASONS),
                )
            )
        return events

    def generate_events(
        self,
        n_orders: int,
        start: datetime | None = None,
        spacing_seconds: float = 1.0,
    ) -> list[Event]:
        start = start or utc_now()
        events: list[Event] = []
        for i in range(n_orders):
            events.extend(self.simulate_order(start + timedelta(seconds=i * spacing_seconds)))
        events.sort(key=lambda event: event.occurred_at)
        return events
