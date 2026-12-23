# reverse_etl: gold back to Salesforce

```
make salesforce-writeback                                   # local sink: writes files, sends nothing
uv run python -m pipelines.reverse_etl.salesforce --live --yes   # real org (read below first)
```

Per customer, gold's net sales (JPY), order count, last order date and one
review flag are upserted onto the Salesforce Account whose `Customer_Id__c`
matches.

| Rule | Why |
|---|---|
| Field allow-list, checked before any sink | Nothing but those five fields can leave, whatever a future query selects. |
| Only existing Accounts | An upsert by external id would otherwise *create* records. |
| Duplicate `customer_id` is skipped | Picking one Account would be a guess. |
| Ledger of accepted payloads, per sink | A rerun sends only what changed; failures retry. |
| Cap per run (default 1000), batches of 200 | Bounded blast radius; 200 is the composite API limit. |

Local output is under `data/outbound/salesforce/<run_id>/`
(`request_*.json`, simulated `response_*.json`).

## Live mode (UNVERIFIED)

Never run against a real org: the OAuth client-credentials flow and composite
upsert endpoint are written from memory and tested with a fake transport only.
It needs `SALESFORCE_INSTANCE_URL` (`https://<org>.my.salesforce.com`),
`SALESFORCE_CLIENT_ID` and `SALESFORCE_CLIENT_SECRET`, a connected app with
the client-credentials flow, the four custom fields on Account, and
`Customer_Id__c` marked as a unique external id.

The data in this repository is synthetic. Point live mode at a Developer
Edition or sandbox org, never at production.
