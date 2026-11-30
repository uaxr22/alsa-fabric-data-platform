# 03 · Dynamics 365 / Dataverse and event integration

## Choosing the pattern per table

| Pattern | Use when | Latency | Notes |
|---|---|---|---|
| **Link to Microsoft Fabric** (Dataverse → OneLake shortcut, Delta) | High-volume tables (`incident` in PROD, more than 2M rows), audit and activity tables | about 15 min to 1 h | No extraction code and no Dataverse API quota used. Deletes arrive as `IsDelete`, which `cdc.normalise_delete_flag` handles. Uses Dataverse storage capacity |
| **Web API + change tracking** (`dataverse_client.py`) | Low- or medium-volume reference data, tables not enabled for the link, DEV/TEST environments | per run | Entity must have **Change Tracking** enabled. Delta link stored in `lh_ops.watermark` |
| **Business events → Event Hubs** | Near-real-time triggers (case resolved, priority escalated) | seconds | Registered as a Dataverse **service endpoint** step (async, post-operation). Validated with the same CloudEvents code |
| Azure Synapse Link for Dataverse (legacy) | Existing estates being migrated | | Same CDC semantics (`IsDelete`, `SinkModifiedOn`), so code is reused |

Decision record: [ADR-002](adr/ADR-002-dataverse-ingestion-pattern.md).

## Web API change tracking, step by step

1. First run: `GET /api/data/v9.2/incidents?$select=...` with `Prefer: odata.track-changes, odata.maxpagesize=5000`.
2. Follow `@odata.nextLink` until the last page, which holds `@odata.deltaLink` (`...&$deltatoken=919042!08/22/2026`).
3. Write the records to bronze, **then** persist the delta link. If the run fails in between, the next run replays the same changes, and silver dedupes on `key + versionnumber`.
4. Next run: GET the delta link. The response holds new or changed rows plus `{"@odata.context": "...$deletedEntity", "id": "...", "reason": "deleted"}` tombstones.
5. **Throttling:** service-protection limits return `429` with `Retry-After`. The client honours it and backs off exponentially otherwise (`max_retries=6`).
6. **Auth:** client credentials (MSAL) as a Dataverse **application user** with a custom read-only security role. The secret comes from Key Vault through the Fabric workspace identity, and nothing is in code or config.

All of this is exercised in `tests/test_dataverse_client.py` against `testing/fake_dataverse.py`.

## Lookups and option sets

* Lookups arrive as `_<name>_value` GUIDs (for example `_customerid_value`). They are mapped to business-friendly FK names in `config/sources/dataverse.yml`.
* `Prefer: odata.include-annotations="OData.Community.Display.V1.FormattedValue"` also returns labels, but these are **localised and can change**. We decode codes from config so reports are stable, and the `UNKNOWN(n)` convention flags drift.
* Polymorphic `customerid` (account or contact) is restricted to accounts by a DQ referential rule (warn).

## Event-driven ingestion

* Envelope is **CloudEvents 1.0**, and types are namespaced (`uk.gov.alsa.asset.moved`).
* Delivery is at least once, so `event_id` dedupe happens in the streaming `foreachBatch` and in batch backfills.
* Invalid events go to `asset_events_deadletter` with the raw body and are never dropped. A weekly DQ review covers dead-letter volume by source.
* The Event Hub consumer group `fabric-eventstream` is dedicated, so other consumers (KQL, archive) don't compete for it.

## Legacy finance (Azure SQL CDC)

Copy activity runs incremental CDC (`cdc.fn_cdc_get_net_changes_*`) into `lh_bronze.fin_case_cost`. `__$operation = 1` is handled as delete by `normalise_delete_flag`. Monthly control totals are reconciled against `fact_support_case.cost_gbp` with `reconcile_count_only` and measures.
