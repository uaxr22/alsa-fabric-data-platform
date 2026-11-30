# 01 · Architecture

## Principles
1. **One copy of data in OneLake.** Use shortcuts (Dataverse Link to Fabric) and cross-database queries instead of duplicating data. The only materialised copy outside the lakehouses is `rpt.*` in the warehouse, which exists because the security policies need it.
2. **Medallion with clear contracts.** Bronze is raw and append-only. Silver is conformed, validated, current-state and keyed. Gold is modelled for consumption. Each layer is its own lakehouse, so permissions can be set per layer.
3. **Logic in a tested library, not in notebooks.** Notebooks are 20-line wrappers around the `alsa_platform` wheel. All logic runs locally in CI against Spark.
4. **Metadata-driven.** New Dataverse columns, tables and DQ rules are YAML changes reviewed in a PR.
5. **Never lose data silently.** Bad records are quarantined with reasons, deletes are soft, and every layer is reconciled.
6. **Idempotent and re-runnable.** Watermarks advance only after a successful write. Merges are keyed and version-ordered, and event ingest dedupes on `event_id`.

## Components

| Layer | Fabric item | Content | Written by |
|---|---|---|---|
| Landing | `lh_bronze` | `dv_<entity>` (JSON payload + key/version), `asset_events`, `asset_events_deadletter`, Link-to-Fabric shortcuts | `nb_10`, `sjd_asset_events` |
| Conformed | `lh_silver` | `unit`, `equipment`, `support_case` (+ `quarantine_*`) | `nb_20` |
| Consumption | `lh_gold` | `dim_date`, `dim_unit` (SCD2), `dim_equipment`, `fact_support_case`, `fact_asset_movement`, `dp_case_features` | `nb_30` |
| Operations | `lh_ops` | `watermark`, `pipeline_run_log`, `dq_results`, `reconciliation_log` | all steps |
| Serving | `wh_reporting` | `rpt.*` secured tables and views, `ops.*` health views | warehouse procs |
| Semantic | Direct Lake model | SLA, backlog and cost measures | refresh activity |
| Real-time | Eventstream → Eventhouse | depot movements for live ops dashboards (KQL) | Eventstream |

## Orchestration: `pl_daily_load` (06:00 UK time)

```mermaid
flowchart LR
  A[Bronze_Dataverse] --> B[Silver_Conform] --> C[Gold_Model] --> D[Reconcile_And_Alert] --> E[Refresh_Semantic_Model]
  A & B & C & D -- on failure --> F[Notify_Failure<br/>email + Teams]
```

* Each notebook activity has 2 retries, 120s apart, which covers transient Dataverse throttling and capacity smoothing.
* `@pipeline().RunId` is passed to every step as `run_id`. Silver processes only the bronze rows from *this* run, and all audit rows share the id.
* Streaming (`sjd_asset_events`) runs continuously with checkpointing, so the batch pipeline doesn't depend on it.

## Capacity and performance

* **F64 in PROD** (Direct Lake needs F64+ for P-SKU-equivalent guardrails on large models). DEV/TEST use F8/F16 and are paused out of hours by an Automation runbook.
* Gold is written with **V-Order + Optimised Write**, followed by `OPTIMIZE ... VORDER` on facts. This keeps Direct Lake framing fast and avoids fallback to DirectQuery.
* The Native Execution Engine is enabled in `env_alsa_spark`.
* The window functions in CDC and SCD2 are partitioned by business key. Large dimensions would switch to a Delta `MERGE` using the staged-union pattern (see `scd2.py` docstring).
* Watch Capacity Metrics for background CU smoothing. Notebook concurrency is kept low (sequential entity loop) on purpose to avoid throttling during the business day.

## Non-functional requirements

| NFR | Target | How |
|---|---|---|
| Freshness (reporting) | Daily by 07:00, with SLA data less than 26h old | Freshness DQ rule + pipeline alert |
| Freshness (asset location) | < 2 minutes | Event Hubs → Eventstream → Eventhouse |
| RPO / RTO | 24h / 8h | OneLake BCDR enabled on capacity; repo + IaC rebuild; Delta time travel 7 days |
| Data residency | UK | UK South capacity and Azure resources |
| Auditability | Every run traceable | run log, DQ results, recon log, OpenLineage events, Purview scan |
