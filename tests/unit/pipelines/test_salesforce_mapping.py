"""The Salesforce wire->contract field map must match both contracts and simulator."""

from __future__ import annotations

from ingestion.salesforce_simulator.domain import SOBJECTS, SalesforceDomain
from pipelines.silver.salesforce import FIELD_MAP, ID_FIELD
from quality.contracts.loader import load_contracts


def test_every_contract_field_is_mapped_exactly_once() -> None:
    contracts = load_contracts()
    for _, table in SOBJECTS.values():
        mapped = set(FIELD_MAP[table])
        expected = {f.name for f in contracts[table].fields} - {ID_FIELD}
        assert mapped == expected, table


def test_simulator_only_emits_mapped_wire_fields() -> None:
    domain = SalesforceDomain(seed=1)
    for sobject, (_, table) in SOBJECTS.items():
        for _ in range(3):
            made = domain.create(sobject) or domain.create("Account")
            assert made is not None
        wire = set(FIELD_MAP[table].values())
        for row in domain.records[sobject].values():
            assert {k for k in row if k != "Id"} <= wire, (table, set(row) - wire)
