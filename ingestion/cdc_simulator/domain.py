"""Stateful synthetic e-commerce domain.

``CommerceDomain`` owns the mutable registries (customers, subscriptions,
return requests) so that update/delete events carry a faithful ``before`` image,
exactly as logical replication would. All randomness flows through a single
seeded ``random.Random`` plus a seeded ``Faker`` instance, and event time comes
from a seeded logical clock — two runs with the same seed produce byte-identical
output, which the tests and the demo's row-count assertions rely on.
"""

from __future__ import annotations

import random
from datetime import UTC, datetime
from typing import Any

from faker import Faker

# Fixed epoch for the logical clock: 2026-01-01T00:00:00Z. Wall time never
# leaks into events, keeping runs reproducible.
CLOCK_EPOCH_MS = 1_767_225_600_000

CUSTOMER_SEGMENTS = ["consumer", "consumer", "consumer", "business", "enterprise"]
LOYALTY_TIERS = ["standard", "standard", "standard", "plus", "plus", "vip"]
PLANS = ["basic", "basic", "standard", "premium"]
SUBSCRIPTION_STATUSES = ["active", "paused", "cancelled"]
CURRENCIES = ["JPY", "JPY", "JPY", "USD", "EUR"]
ORDER_TYPES = ["purchase", "purchase", "renewal", "refund", "add_on", "shipping_fee"]
CHANNELS = ["mobile_app", "mobile_app", "web", "marketplace", "store"]
ORDER_STATUSES = ["completed", "completed", "completed", "pending", "cancelled"]
RETURN_REASONS = ["damaged", "wrong_item", "not_as_described", "changed_mind"]
RETURN_TRANSITIONS: dict[str, list[str]] = {
    "submitted": ["under_review"],
    "under_review": ["approved", "approved", "rejected"],
}

Row = dict[str, Any]


class LogicalClock:
    """Deterministic event-time source advancing by a seeded random stride."""

    def __init__(self, rng: random.Random, epoch_ms: int = CLOCK_EPOCH_MS) -> None:
        self._rng = rng
        self._now_ms = epoch_ms

    def tick(self) -> int:
        """Advance 100ms-5s and return the new timestamp in epoch millis."""
        self._now_ms += self._rng.randint(100, 5_000)
        return self._now_ms

    @property
    def now_ms(self) -> int:
        return self._now_ms


class CommerceDomain:
    """Registries + mutation logic for the four CDC-tracked entities."""

    def __init__(self, seed: int) -> None:
        self.rng = random.Random(seed)
        self.faker = Faker()
        self.faker.seed_instance(seed)
        self.clock = LogicalClock(self.rng)
        self.customers: dict[str, Row] = {}
        self.subscriptions: dict[str, Row] = {}
        self.return_requests: dict[str, Row] = {}
        self._counters = {"customer": 0, "subscription": 0, "order": 0, "return": 0}

    def _next_id(self, kind: str, prefix: str) -> str:
        self._counters[kind] += 1
        return f"{prefix}-{self._counters[kind]:07d}"

    def _iso(self, ts_ms: int) -> str:
        # Debezium emits epoch micros for TIMESTAMPTZ; we keep ISO-8601 strings
        # in payloads for readability and parse them downstream with try_cast.
        return datetime.fromtimestamp(ts_ms / 1000, tz=UTC).isoformat(timespec="milliseconds")

    # -- customers ---------------------------------------------------------

    def insert_customer(self) -> Row:
        ts = self.clock.tick()
        customer_id = self._next_id("customer", "CUST")
        row: Row = {
            "customer_id": customer_id,
            "full_name": self.faker.name(),
            "email": self.faker.email(),
            "phone": self.faker.phone_number(),
            "address": self.faker.address().replace("\n", ", "),
            "segment": self.rng.choice(CUSTOMER_SEGMENTS),
            "loyalty_tier": self.rng.choice(LOYALTY_TIERS),
            "created_at": self._iso(ts),
            "updated_at": self._iso(ts),
        }
        self.customers[customer_id] = row
        return row

    def update_customer(self) -> tuple[Row, Row] | None:
        """Mutate a random customer; returns (before, after) or None if empty."""
        if not self.customers:
            return None
        customer_id = self.rng.choice(sorted(self.customers))
        before = dict(self.customers[customer_id])
        after = dict(before)
        mutation = self.rng.choice(["email", "phone", "address", "segment", "loyalty_tier"])
        if mutation == "email":
            after["email"] = self.faker.email()
        elif mutation == "phone":
            after["phone"] = self.faker.phone_number()
        elif mutation == "address":
            after["address"] = self.faker.address().replace("\n", ", ")
        elif mutation == "segment":
            after["segment"] = self.rng.choice(CUSTOMER_SEGMENTS)
        else:
            after["loyalty_tier"] = self.rng.choice(LOYALTY_TIERS)
        after["updated_at"] = self._iso(self.clock.tick())
        self.customers[customer_id] = after
        return before, after

    # -- subscriptions ----------------------------------------------------------

    def insert_subscription(self) -> Row | None:
        if not self.customers:
            return None
        ts = self.clock.tick()
        subscription_id = self._next_id("subscription", "SUB")
        row: Row = {
            "subscription_id": subscription_id,
            "customer_id": self.rng.choice(sorted(self.customers)),
            "plan": self.rng.choice(PLANS),
            "currency": self.rng.choice(CURRENCIES),
            "store_credit": round(self.rng.uniform(0, 5_000_000), 2),
            "status": "active",
            "started_at": self._iso(ts),
            "updated_at": self._iso(ts),
        }
        self.subscriptions[subscription_id] = row
        return row

    def update_subscription(self) -> tuple[Row, Row] | None:
        if not self.subscriptions:
            return None
        subscription_id = self.rng.choice(sorted(self.subscriptions))
        before = dict(self.subscriptions[subscription_id])
        after = dict(before)
        if self.rng.random() < 0.85:  # store-credit movement is the common case
            delta = round(self.rng.uniform(-200_000, 300_000), 2)
            after["store_credit"] = round(max(0.0, float(before["store_credit"]) + delta), 2)
        else:
            after["status"] = self.rng.choice(SUBSCRIPTION_STATUSES)
        after["updated_at"] = self._iso(self.clock.tick())
        self.subscriptions[subscription_id] = after
        return before, after

    # -- orders (append-only) ---------------------------------------

    def insert_order(self) -> Row | None:
        if not self.subscriptions:
            return None
        ts = self.clock.tick()
        row: Row = {
            "order_id": self._next_id("order", "ORD"),
            "subscription_id": self.rng.choice(sorted(self.subscriptions)),
            "amount": round(self.rng.uniform(100, 800_000), 2),
            "currency": self.rng.choice(CURRENCIES),
            "order_type": self.rng.choice(ORDER_TYPES),
            "ship_to_city": self.faker.city(),
            "channel": self.rng.choice(CHANNELS),
            "status": self.rng.choice(ORDER_STATUSES),
            "ordered_at": self._iso(ts),
        }
        return row

    # -- return requests ---------------------------------------------------

    def insert_return_request(self) -> Row | None:
        if not self.customers:
            return None
        ts = self.clock.tick()
        return_id = self._next_id("return", "RET")
        row: Row = {
            "return_id": return_id,
            "customer_id": self.rng.choice(sorted(self.customers)),
            "reason": self.rng.choice(RETURN_REASONS),
            "amount": round(self.rng.uniform(500, 300_000), 2),
            "item_count": self.rng.choice([1, 1, 1, 2, 2, 3, 5]),
            "status": "submitted",
            "fraud_score": self.rng.randint(0, 100),
            "submitted_at": self._iso(ts),
            "updated_at": self._iso(ts),
        }
        self.return_requests[return_id] = row
        return row

    def advance_return_request(self) -> tuple[Row, Row] | None:
        """Move one non-terminal application through its status workflow."""
        open_apps = sorted(
            app_id
            for app_id, row in self.return_requests.items()
            if row["status"] in RETURN_TRANSITIONS
        )
        if not open_apps:
            return None
        return_id = self.rng.choice(open_apps)
        before = dict(self.return_requests[return_id])
        after = dict(before)
        after["status"] = self.rng.choice(RETURN_TRANSITIONS[str(before["status"])])
        after["updated_at"] = self._iso(self.clock.tick())
        self.return_requests[return_id] = after
        return before, after
