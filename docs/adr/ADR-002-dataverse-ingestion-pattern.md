# ADR-002: Dataverse ingestion - Link to Fabric for volume, Web API change tracking for the rest

**Status:** Accepted · **Date:** 2026-04-02

## Context
D365 tables range from 12 rows (units) to more than 2M (cases and activities). We need incremental loads, delete capture and minimal impact on Dataverse API limits.

## Decision
* Tables over about 500k rows, or with heavy churn, use **Link to Microsoft Fabric** (shortcut).
* Other tables use the **Web API with change tracking** through `alsa_platform.ingestion.dataverse_client`.
* All feeds normalise to one `_is_deleted` contract (`cdc.normalise_delete_flag`) and one version-ordered merge (`cdc.apply_changes`).
* `ingestion_mode` is set per entity in config, so a table can move between patterns without code changes.

## Consequences
+ API consumption stays well within service-protection limits.
+ The same silver code handles both patterns.
− Link to Fabric uses Dataverse storage capacity, which is costed into the D365 licensing forecast.
− Change-tracking tokens expire, so the runbook covers watermark reset.
