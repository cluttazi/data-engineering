# salesforce_simulator

Seeded, offline stand-in for a Salesforce org's Change Data Capture (CDC)
stream. It writes decoded Pub/Sub change events as NDJSON, one directory per
silver table, under `salesforce.landing_dir` (default `data/landing/salesforce`).

```
make salesforce-cdc            # SF_EVENTS=600 SEED=42 CORRUPT_PCT=2
```

**Why a simulator.** No Salesforce org is available to this project, and hard
rules 6 and 8 require deterministic, Faker-only data. A real subscriber (Pub/Sub
API over gRPC) would replace the landing directory behind the same bronze reader.

## What it injects

| Fault | Why a subscriber must handle it |
|---|---|
| Partial `UPDATE` images (changed fields only) | Silver must rebuild the full row per record. |
| `nulledFields` | A field set to null is absent from the payload, not `null`. |
| Header-only `DELETE`, `UNDELETE` (full image) | Soft deletes and recycle-bin restores. |
| `GAP_UPDATE` | The diff was lost; the record cannot be reconstructed from events. |
| Duplicate deliveries | Reconnecting from an earlier replay position re-sends events. |
| Late arrival | An event lands after newer ones; order by `replayId`, not file order. |
| Corrupt lines | Exercise the bronze quarantine. |

## Wire shape and mapping

```json
{"replayId": 7, "payload": {"ChangeEventHeader": {"entityName": "Account",
  "recordIds": ["001000000000001AAA"], "changeType": "UPDATE",
  "changedFields": ["LastModifiedDate", "Phone"], "nulledFields": [],
  "commitTimestamp": 1767225601234, "commitNumber": 7, ...},
  "Phone": "...", "LastModifiedDate": "2026-01-01T00:00:01.234+00:00"}}
```

External-id fields link CRM records to the commerce model: `Customer_Id__c`
(`CUST-*`, Account) and `Subscription_Id__c` (`SUB-*`, Opportunity). A fraction
point past the commerce id range on purpose, so the link mart has orphans.

## UNVERIFIED

Salesforce's documentation is not reachable from the build sandbox, so the
event shape above is from memory. Known simplifications: `changedFields` is a
list of names (the real header uses bitmaps), `replayId` is an integer (opaque
bytes on the wire), and record-Id suffixes are not the real checksum. Verify
against a Developer Edition org before relying on any of it.
