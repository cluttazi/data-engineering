"""Write-back planning, ledger idempotency and the live sink's guard rails."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from pipelines.reverse_etl.salesforce import (
    ALLOWED_FIELDS,
    BATCH_SIZE,
    Ledger,
    LocalSink,
    Record,
    RecordResult,
    build_plan,
    main,
    sync,
)
from pipelines.reverse_etl.salesforce_live import LiveSink, SalesforceError, instance_url


def _total(customer_id: str, net: float = 10.0) -> dict[str, Any]:
    return {
        "customer_id": customer_id,
        "net_sales": net,
        "order_count": 2,
        "last_order_date": date(2026, 1, 1),
        "review_flag": False,
    }


def _records(n: int) -> list[Record]:
    ids = [f"CUST-{i:07d}" for i in range(1, n + 1)]
    return build_plan([_total(i) for i in ids], ids).records


def test_plan_only_updates_unambiguous_existing_accounts() -> None:
    plan = build_plan(
        [_total("CUST-3"), _total("CUST-1", 10.005), _total("CUST-2")],
        ["CUST-1", "CUST-2", "CUST-2"],
    )
    assert [r["Customer_Id__c"] for r in plan.records] == ["CUST-1"]
    assert (plan.unmatched, plan.ambiguous) == (1, 1)
    assert set(plan.records[0]) == ALLOWED_FIELDS


def test_rerun_sends_nothing_and_changes_are_resent(tmp_path: Path) -> None:
    records = _records(3)
    ledger_path = tmp_path / "ledger.json"
    first = sync(records, LocalSink(tmp_path / "run1"), Ledger(ledger_path))
    assert (first.sent, first.unchanged) == (3, 0)
    request = json.loads((tmp_path / "run1" / "request_0001.json").read_text())
    assert request["records"][0]["attributes"] == {"type": "Account"}

    second = sync(records, LocalSink(tmp_path / "run2"), Ledger(ledger_path))
    assert (second.sent, second.unchanged) == (0, 3)
    assert not (tmp_path / "run2").exists()

    records[1] = {**records[1], "Order_Count__c": 9}
    third = sync(records, LocalSink(tmp_path / "run3"), Ledger(ledger_path))
    assert (third.sent, third.unchanged) == (1, 2)


def test_batching_cap_and_deferred(tmp_path: Path) -> None:
    records = _records(BATCH_SIZE * 2 + 50)
    ledger = Ledger(tmp_path / "ledger.json")
    result = sync(records, LocalSink(tmp_path / "out"), ledger, cap=BATCH_SIZE + 10)
    assert (result.sent, result.deferred) == (BATCH_SIZE + 10, BATCH_SIZE + 40)
    sizes = [
        len(json.loads(p.read_text())["records"])
        for p in sorted((tmp_path / "out").glob("request_*.json"))
    ]
    assert sizes == [BATCH_SIZE, 10]


def test_failed_records_are_retried(tmp_path: Path) -> None:
    class Flaky:
        name = "flaky"

        def send(self, batch: Sequence[Record]) -> list[RecordResult]:
            return [RecordResult(success=i != 0, error="BOOM") for i in range(len(batch))]

    ledger_path = tmp_path / "ledger.json"
    result = sync(_records(3), Flaky(), Ledger(ledger_path))
    assert (result.sent, result.failed) == (2, 1) and "BOOM" in result.errors[0]
    retry = sync(_records(3), LocalSink(tmp_path / "out"), Ledger(ledger_path))
    assert (retry.sent, retry.unchanged) == (1, 2)


def test_fields_outside_the_allow_list_never_reach_a_sink(tmp_path: Path) -> None:
    record = {**_records(1)[0], "Email": "a@example.com"}
    with pytest.raises(ValueError, match="not allowed"):
        sync([record], LocalSink(tmp_path / "out"), Ledger(tmp_path / "l.json"))
    assert not (tmp_path / "out").exists()


def test_live_needs_explicit_confirmation() -> None:
    with pytest.raises(SystemExit):
        main(["--live"])


@pytest.mark.parametrize(
    "url",
    [
        "http://org.my.salesforce.com",
        "https://evil.example.com",
        "https://salesforce.com.evil.example.com",
        "https://user@org.my.salesforce.com",
        "https://org.my.salesforce.com:8443",
        "https://org.my.salesforce.com/redirect?x=1",
    ],
)
def test_live_url_guard(url: str) -> None:
    with pytest.raises(SalesforceError):
        instance_url(url)


class FakeTransport:
    def __init__(self, upsert_status: int = 200) -> None:
        self.calls: list[tuple[str, str, Mapping[str, str], bytes]] = []
        self.upsert_status = upsert_status

    def __call__(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes
    ) -> tuple[int, bytes]:
        self.calls.append((method, url, headers, body))
        if url.endswith("/oauth2/token"):
            return 200, b'{"access_token": "tok-123"}'
        if self.upsert_status != 200:
            return self.upsert_status, b'[{"errorCode": "INVALID_SESSION_ID", "message": "x"}]'
        n = len(json.loads(body)["records"])
        items: list[dict[str, Any]] = [{"success": True, "errors": []} for _ in range(n)]
        items[0] = {"success": False, "errors": [{"statusCode": "DUPLICATE_VALUE"}]}
        return 200, json.dumps(items).encode()


def _sink(transport: FakeTransport) -> LiveSink:
    return LiveSink("https://org.my.salesforce.com/", "cid", "s3cret", transport=transport)


def test_live_sink_requests_and_results() -> None:
    transport = FakeTransport()
    sink = _sink(transport)
    results = sink.send(_records(2))
    sink.send(_records(2))
    assert [r.success for r in results] == [False, True]
    assert results[0].error == "DUPLICATE_VALUE"
    methods = [(c[0], c[1].rsplit("/services/", 1)[1]) for c in transport.calls]
    assert methods[0] == ("POST", "oauth2/token")
    assert methods[1] == ("PATCH", "data/v61.0/composite/sobjects/Account/Customer_Id__c")
    assert len(methods) == 3, "the token is fetched once"
    assert transport.calls[1][2]["Authorization"] == "Bearer tok-123"
    assert "s3cret" not in repr(sink) and "tok-123" not in repr(sink)


def test_live_sink_errors_carry_codes_not_secrets() -> None:
    with pytest.raises(SalesforceError, match="HTTP 401 INVALID_SESSION_ID") as caught:
        _sink(FakeTransport(upsert_status=401)).send(_records(1))
    assert "tok-123" not in str(caught.value) and "s3cret" not in str(caught.value)


def test_live_sink_from_env_requires_all_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("SALESFORCE_INSTANCE_URL", "SALESFORCE_CLIENT_ID", "SALESFORCE_CLIENT_SECRET"):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(SalesforceError, match="environment variables"):
        LiveSink.from_env()
