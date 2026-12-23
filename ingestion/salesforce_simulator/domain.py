"""Stateful synthetic CRM: Accounts, Contacts, Opportunities and Leads.

Rows are held under their Salesforce API field names (``Name``,
``Customer_Id__c``, ...) because that is what the change events carry on the
wire; mapping to snake_case silver columns happens downstream. All randomness
flows through one seeded ``random.Random`` and one seeded ``Faker``; event time
comes from a logical clock, so a seed reproduces byte-identical output.

Faker only: no real person or company data (AGENTS.md hard rule 8).
"""

from __future__ import annotations

import random
from datetime import UTC, date, datetime, timedelta
from typing import Any

from faker import Faker

# 2026-01-01T00:00:00Z, same logical epoch as the commerce simulator.
CLOCK_EPOCH_MS = 1_767_225_600_000

# SObject API name -> (record-Id key prefix, silver table name)
SOBJECTS: dict[str, tuple[str, str]] = {
    "Account": ("001", "sf_accounts"),
    "Contact": ("003", "sf_contacts"),
    "Opportunity": ("006", "sf_opportunities"),
    "Lead": ("00Q", "sf_leads"),
}

INDUSTRIES = ["Retail", "Media", "Finance", "Healthcare", "Logistics", "Education"]
ACCOUNT_TYPES = ["customer", "customer", "prospect", "partner"]
STAGES = ["Prospecting", "Qualification", "Proposal", "Negotiation", "Closed Won", "Closed Lost"]
LEAD_STATUSES = ["Open", "Working", "Qualified", "Converted", "Unqualified"]
LEAD_SOURCES = ["Web", "Referral", "Event", "Partner"]

# Commerce ids that a bootstrap run of the commerce simulator creates, so the
# external-id links resolve (and a few deliberately do not).
COMMERCE_CUSTOMERS = 25
COMMERCE_SUBSCRIPTIONS = 40

Row = dict[str, Any]


class LogicalClock:
    """Deterministic commit-time source advancing by a seeded stride."""

    def __init__(self, rng: random.Random, epoch_ms: int = CLOCK_EPOCH_MS) -> None:
        self._rng = rng
        self._now_ms = epoch_ms

    def tick(self) -> int:
        self._now_ms += self._rng.randint(200, 8_000)
        return self._now_ms

    @property
    def now_ms(self) -> int:
        return self._now_ms


def _iso(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000, tz=UTC).isoformat(timespec="milliseconds")


def _wire_fields(row: Row) -> Row:
    """Full-image payload: non-null fields only; the Id travels in the header."""
    return {k: v for k, v in row.items() if v is not None and k != "Id"}


class SalesforceDomain:
    """Registries plus mutation logic; one method per kind of change."""

    def __init__(self, seed: int) -> None:
        self.rng = random.Random(seed)
        self.faker = Faker()
        self.faker.seed_instance(seed)
        self.clock = LogicalClock(self.rng)
        self.records: dict[str, dict[str, Row]] = {name: {} for name in SOBJECTS}
        self.recycle_bin: dict[str, dict[str, Row]] = {name: {} for name in SOBJECTS}
        self._counter = 0

    # -- ids ---------------------------------------------------------------

    def _next_id(self, sobject: str) -> str:
        """18 chars: 3-char key prefix + 12 digits + synthetic 3-char suffix.

        The suffix is NOT Salesforce's real case-safety checksum; it only keeps
        the shape (18 characters) that downstream length checks rely on.
        """
        self._counter += 1
        return f"{SOBJECTS[sobject][0]}{self._counter:012d}AAA"

    # -- row factories -----------------------------------------------------

    def _new_row(self, sobject: str, ts_ms: int) -> Row | None:
        rng, fake = self.rng, self.faker
        stamp = _iso(ts_ms)
        base: Row = {"CreatedDate": stamp, "LastModifiedDate": stamp}
        if sobject == "Account":
            linked = rng.random() < 0.6
            return {
                "Id": self._next_id(sobject),
                "Name": fake.company(),
                "Industry": rng.choice(INDUSTRIES),
                "BillingCity": fake.city(),
                "Phone": fake.phone_number(),
                "Type": rng.choice(ACCOUNT_TYPES),
                "AnnualRevenue": round(rng.uniform(5e4, 5e7), 2),
                # ~1 in 6 links point past the commerce range: deliberate orphans.
                "Customer_Id__c": (
                    f"CUST-{rng.randint(1, COMMERCE_CUSTOMERS + 5):07d}" if linked else None
                ),
                **base,
            }
        if sobject == "Contact":
            if not self.records["Account"]:
                return None
            account = rng.choice(sorted(self.records["Account"]))
            return {
                "Id": self._next_id(sobject),
                "AccountId": account if rng.random() < 0.9 else None,
                "FirstName": fake.first_name(),
                "LastName": fake.last_name(),
                "Email": fake.email(),
                "Phone": fake.phone_number(),
                "Title": fake.job(),
                **base,
            }
        if sobject == "Opportunity":
            if not self.records["Account"]:
                return None
            stage = rng.choice(STAGES)
            won = stage == "Closed Won"
            return {
                "Id": self._next_id(sobject),
                "AccountId": rng.choice(sorted(self.records["Account"])),
                "Name": f"{fake.company()} - {rng.choice(['New', 'Renewal', 'Upsell'])}",
                "StageName": stage,
                "Amount": round(rng.uniform(500, 90_000), 2),
                "CloseDate": (date(2026, 1, 1) + timedelta(days=rng.randint(0, 120))).isoformat(),
                "Subscription_Id__c": (
                    f"SUB-{rng.randint(1, COMMERCE_SUBSCRIPTIONS + 8):07d}" if won else None
                ),
                **base,
            }
        return {  # Lead
            "Id": self._next_id(sobject),
            "FirstName": fake.first_name(),
            "LastName": fake.last_name(),
            "Company": fake.company(),
            "Email": fake.email(),
            "Status": rng.choice(LEAD_STATUSES[:3]),
            "LeadSource": rng.choice(LEAD_SOURCES),
            **base,
        }

    def _mutate(self, sobject: str, row: Row) -> Row:
        """Return the changed fields (value ``None`` means the field was nulled)."""
        rng, fake = self.rng, self.faker
        if sobject == "Account":
            options: dict[str, Any] = {
                "Industry": lambda: rng.choice(INDUSTRIES),
                "BillingCity": lambda: fake.city(),
                "Phone": lambda: None if rng.random() < 0.3 else fake.phone_number(),
                "Type": lambda: rng.choice(ACCOUNT_TYPES),
                "AnnualRevenue": lambda: round(rng.uniform(5e4, 5e7), 2),
            }
        elif sobject == "Contact":
            options = {
                "Email": lambda: fake.email(),
                "Phone": lambda: None if rng.random() < 0.3 else fake.phone_number(),
                "Title": lambda: None if rng.random() < 0.2 else fake.job(),
                "AccountId": lambda: rng.choice(sorted(self.records["Account"])),
            }
        elif sobject == "Opportunity":
            current = STAGES.index(row["StageName"])
            options = {
                "StageName": lambda: STAGES[min(len(STAGES) - 1, current + rng.randint(1, 2))],
                "Amount": lambda: round(rng.uniform(500, 90_000), 2),
                "CloseDate": lambda: (
                    date(2026, 1, 1) + timedelta(days=rng.randint(0, 150))
                ).isoformat(),
            }
        else:
            options = {
                "Status": lambda: rng.choice(LEAD_STATUSES),
                "Email": lambda: fake.email(),
                "LeadSource": lambda: None if rng.random() < 0.3 else rng.choice(LEAD_SOURCES),
            }
        chosen = rng.sample(sorted(options), k=min(len(options), rng.randint(1, 2)))
        changes = {name: options[name]() for name in chosen}
        if sobject == "Opportunity" and changes.get("StageName") == "Closed Won":
            changes["Subscription_Id__c"] = f"SUB-{rng.randint(1, COMMERCE_SUBSCRIPTIONS):07d}"
        return changes

    # -- changes (each returns what the change event must carry) ----------------

    def create(self, sobject: str) -> tuple[str, Row] | None:
        ts = self.clock.tick()
        row = self._new_row(sobject, ts)
        if row is None:
            return None
        self.records[sobject][str(row["Id"])] = row
        return str(row["Id"]), _wire_fields(row)

    def update(self, sobject: str) -> tuple[str, Row, list[str]] | None:
        """Returns (id, changed non-null values, nulled field names)."""
        if not self.records[sobject]:
            return None
        record_id = self.rng.choice(sorted(self.records[sobject]))
        row = self.records[sobject][record_id]
        changes = self._mutate(sobject, row)
        changes["LastModifiedDate"] = _iso(self.clock.tick())
        row.update(changes)
        nulled = sorted(k for k, v in changes.items() if v is None)
        values = {k: v for k, v in changes.items() if v is not None}
        return record_id, values, nulled

    def delete(self, sobject: str) -> str | None:
        if not self.records[sobject]:
            return None
        record_id = self.rng.choice(sorted(self.records[sobject]))
        self.recycle_bin[sobject][record_id] = self.records[sobject].pop(record_id)
        self.clock.tick()
        return record_id

    def undelete(self, sobject: str) -> tuple[str, Row] | None:
        if not self.recycle_bin[sobject]:
            return None
        record_id = self.rng.choice(sorted(self.recycle_bin[sobject]))
        row = self.recycle_bin[sobject].pop(record_id)
        row["LastModifiedDate"] = _iso(self.clock.tick())
        self.records[sobject][record_id] = row
        return record_id, _wire_fields(row)

    def gap(self, sobject: str) -> str | None:
        """The record changed but the event stream lost the diff (GAP_UPDATE)."""
        if not self.records[sobject]:
            return None
        record_id = self.rng.choice(sorted(self.records[sobject]))
        row = self.records[sobject][record_id]
        row.update(self._mutate(sobject, row))
        row["LastModifiedDate"] = _iso(self.clock.tick())
        return record_id
