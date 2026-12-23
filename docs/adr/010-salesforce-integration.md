# ADR 010: Salesforce as a second, opt-in source and write-back target

Status: accepted · Date: 2026-12

## Context

A CRM is the usual second system beside an operational database. It differs in
ways that test a lakehouse design: change events carry only the changed fields,
delivery can repeat or arrive late, the stream can lose a diff (`GAP_UPDATE`),
record ids are foreign to the commerce model, and teams want results written
back. No Salesforce org is available to this project.

## Decision

1. **Separate entities.** `sf_accounts`, `sf_contacts`, `sf_opportunities` and
   `sf_leads` have their own contracts and SCD2 tables, listed in a `salesforce:`
   config section. They link to commerce through external-id fields in
   `mart_crm_links`. Merging CRM records into `customers` would need survivorship
   rules this project has no basis for.
2. **A seeded simulator** stands in for the Pub/Sub API, emitting decoded events
   as NDJSON. A real subscriber would write the same lines.
3. **Silver rebuilds full records**, then reuses the commerce contract and SCD2
   code. Late events can change later versions, so this path alone rewrites
   matched rows that differ (`merge_scd2(refresh_content=True)`).
4. **Write-back is local by default.** Live mode is the one place repo rule 9
   ("never publish repo content to online services") has an exception: it runs
   only on an explicit `--live --yes` with credentials from the environment,
   sends five non-identifying fields, and is never used by the demo or tests.
5. **Everything is opt-in** (`LAKEHOUSE_SALESFORCE=on`), so the deterministic
   commerce demo is unchanged.

## Consequences

- `GAP_UPDATE` is quarantined, not healed: a real integration must re-fetch the
  record over REST. Until then the record keeps its last known state.
- Two events for one record in one millisecond share an SCD2 version; the higher
  `replayId` wins and the other is named in lineage.
- Silver recomputes from bronze, so a purged record returns on the next silver
  run unless its bronze events are removed too (the same limit as commerce).
- The Salesforce event shape, the OAuth flow and the upsert endpoint are
  **UNVERIFIED** against a real org.
