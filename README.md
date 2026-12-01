# ALSA Enterprise Data Platform on Microsoft Fabric

[![ci-cd](https://github.com/uaxr22/alsa-fabric-data-platform/actions/workflows/ci-cd.yml/badge.svg)](https://github.com/uaxr22/alsa-fabric-data-platform/actions/workflows/ci-cd.yml)

> **Fictitious organisation.** The Albion Logistics & Support Agency (ALSA), its systems, people and data are
> invented for this reference implementation. Every record is generated synthetically. Nothing here relates to any real
> government body or classified system.

A working reference implementation of a **Microsoft Fabric / OneLake data platform**. It ingests **Dynamics 365 and Dataverse**
data and **event streams**, then runs them through a tested medallion architecture with **data quality, reconciliation, lineage and
CI/CD (Azure DevOps)**. It also produces **data products for reporting and AI**.

```text
32 tests passing · end-to-end local run in ~60s · zero Fabric capacity needed to develop or test
```

---

## 1. The organisation (fictional history)

ALSA's story starts in **1856**. After the Crimean War exposed failures in military supply, a small *Stores Accounting Office*
was set up at a Midlands railway junction to track equipment as it moved between depots. Over the next 170 years it went from
paper ledgers to punched cards (1950s), then a mainframe (1970s), then a 1990s client-server stores system. In **2021** it
moved its case and asset management onto **Dynamics 365 Customer Service**. Today ALSA is an executive agency
of about 3,000 staff. It looks after and moves equipment (vehicles, comms, power generation, medical and shelter kit) for
public-sector field operations across 12 units in all four UK nations.

**The problem this platform solves**

| Pain today | Platform outcome |
|---|---|
| Monthly SLA packs built by hand from D365 exports in Excel, 6 days per month | Daily automated SLA reporting (Direct Lake), reconciled to source |
| No trusted view of where equipment is: depot scanners post events into a black box | Real-time asset movements via Event Hubs + Eventstream, joined to the case model |
| Data issues found by senior leadership in board packs | Declarative DQ rules, quarantine, and DQ trend dashboard *before* publish |
| "Which number is right?" between finance and operations | Reconciliation of counts and control totals at every layer, with an audit log |
| Ad-hoc access to sensitive data | Entra groups, RLS by region, column security on cost, masking, Key Vault-only secrets |
| AI pilots stall for lack of clean features | `dp_case_features` data product for resolution-time prediction |

---

## 2. Architecture

```mermaid
flowchart LR
  subgraph Sources
    D365[Dynamics 365 Customer Service<br/>Dataverse]
    SCN[Depot scanners<br/>CloudEvents]
    FIN[(Legacy finance<br/>Azure SQL - CDC)]
  end

  subgraph Azure
    EH[Event Hubs<br/>eh-asset-movements<br/>eh-dataverse-business-events]
    KV[Key Vault]
  end

  subgraph Fabric["Microsoft Fabric (UK South, F64) - OneLake"]
    LINK[[Link to Fabric<br/>Dataverse shortcut]]
    ES[Eventstream]
    EVH[(Eventhouse / KQL<br/>real-time ops)]
    B[(lh_bronze<br/>raw, append-only)]
    S[(lh_silver<br/>conformed + quarantine)]
    G[(lh_gold<br/>star schema + data products)]
    O[(lh_ops<br/>watermarks · run log · DQ · recon)]
    WH[(wh_reporting<br/>RLS · CLS · masking)]
    SM[[Direct Lake<br/>semantic model]]
    PL{{pl_daily_load}}
  end

  D365 -- Web API change tracking --> B
  D365 -. high-volume tables .-> LINK --> B
  D365 -- business events --> EH
  SCN --> EH --> ES --> EVH
  ES --> B
  FIN -- CDC copy --> B
  B --> S --> G --> WH
  G --> SM --> PBI[Power BI]
  G --> ML[Fabric Data Science<br/>resolution-time model]
  PL -.orchestrates.-> B & S & G
  B & S & G -.audit/lineage.-> O
  KV -.secrets via workspace identity.-> PL
```

More detail: [docs/01-architecture.md](docs/01-architecture.md).

---

## 3. How this repo maps to the role

| Responsibility | Where it's demonstrated |
|---|---|
| Ingestion and transformation pipelines with Fabric, OneLake and Azure | `workspace/` (notebooks, pipeline, lakehouses, environment), `src/alsa_platform/pipeline.py`, `infra/main.bicep` |
| Reusable components and integration patterns | `alsa_platform` wheel: `TableStore`, `cdc`, `conform`, `scd2`, DQ engine, recon, lineage. All config-driven via `config/` |
| Data models and data products for reporting, analytics and AI | `transform/gold.py` (SCD2 dims, PIT fact, FY calendar, `dp_case_features`), [docs/02-data-model.md](docs/02-data-model.md) |
| Integrating D365 and Dataverse | `ingestion/dataverse_client.py` (change tracking, paging, 429 back-off, tombstones), [docs/03](docs/03-dataverse-integration.md) |
| API-based and event-driven integration | Web API client, `ingestion/events.py` (CloudEvents validation, dead-letter, Structured Streaming) |
| CDC | `ingestion/cdc.py`: Web API deltas, Synapse Link/Link to Fabric `IsDelete`, SQL CDC `__$operation`, out-of-order safe |
| Data quality, validation and reconciliation | `quality/engine.py` + `config/dq/silver_rules.yml`, `quality/reconciliation.py`, warehouse self-reconciling refresh proc |
| Monitor, troubleshoot, optimise | `common/audit.py` run log, `sql/warehouse/04,05`, V-Order/OPTIMIZE, [docs/07-runbook.md](docs/07-runbook.md) |
| CI/CD, automated testing, DataOps | `.github/workflows/ci-cd.yml` (runs on every push), `azure-pipelines/` (PR gate → DEV → TEST smoke → PROD approval), `fabric-cicd`, 32 pytest tests, pre-commit |
| Documentation, metadata, lineage | `docs/`, ADRs, OpenLineage events (`lineage/lineage.py`), Purview notes |
| Security and governance controls | `sql/warehouse/03_security.sql`, Key Vault + workspace identity, [docs/06](docs/06-security-and-governance.md) |

---

## 4. Quick start (local, no Fabric needed)

```bash
python -m venv .venv && source .venv/bin/activate
make install          # pyspark, pytest, ruff (needs Java 17)
make test             # 32 unit + integration tests
make run-local        # two simulated days through bronze -> silver -> gold -> reconcile
```

The local run uses the **real** `DataverseClient` against an in-memory fake that implements the Dataverse Web API
change-tracking protocol (paging, delta links, `$deletedEntity`, 429 throttling). Sample output:

```text
 DAY 1 - initial load
  silver.equipment     SUCCEEDED  read=42   written=39   quarantined=3
  silver.support_case  SUCCEEDED  read=305  written=302  quarantined=3
  Data quality: support_case  priority_valid[error]=1, cost_non_negative[error]=1,
                resolved_after_created[error]=1, case_number_format[warn]=1, unit_exists[warn]=1
  [PASS] silver.support_case -> gold.fact_support_case: 302 = 302, cost_gbp diff 0.0
  [PASS] dataverse.incidents -> silver (+quarantine): 305 = 305

 DAY 2 - incremental (delta link)
  bronze.incident      read=26  (10 resolved, 15 new, 1 delete)
  SCD2 history for renamed unit:
    Severn Field Unit          2026-11-30 22:42:35 -> 2026-11-30 22:42:54 current=False
    Severn & Avon Field Unit   2026-11-30 22:42:54 -> 9999-12-31          current=True
```

## 5. Deploying to Fabric

1. `az deployment group create -g rg-alsa-data-dev -f infra/main.bicep -p env=dev capacityAdmins=[...] workspaceIdentityObjectId=...`
2. Create workspaces `ALSA-DataPlatform-{DEV,TEST,PROD}` on the capacity, enable **workspace identity**, and connect DEV to this repo through **Git integration** (`workspace/` folder).
3. Register the deployment service principal as a **Dataverse application user** (least-privilege security role: read on the tables in `config/sources/dataverse.yml`). Store its id and secret in Key Vault.
4. Set up the Azure DevOps service connections (workload identity federation) and the `alsa-test` and `alsa-prod` environments with approvals.
5. Merge to `main`. CD publishes the items and wheel with `fabric-cicd`, applies the warehouse SQL, and runs a smoke test in TEST.

## 6. Repository layout

```text
src/alsa_platform/        reusable engineering components (packaged as a wheel)
  ingestion/              dataverse_client, bronze, cdc, events
  transform/              conform, scd2, gold
  quality/                engine (DQ), reconciliation
  lineage/  common/       OpenLineage emitter, TableStore, audit, spark helpers
  testing/                fake Dataverse API + synthetic data generator
config/                   metadata-driven sources, DQ rules, environment overlays
workspace/                Fabric Git-integration items (lakehouses, notebooks, pipeline, environment, parameter.yml)
sql/warehouse/            DDL, refresh procs, RLS/CLS/DDM, reporting + DataOps views, diagnostics
azure-pipelines/          CI (lint/test/build) and CD (DEV→TEST→PROD) templates
infra/                    Bicep: Fabric capacity, Key Vault, Event Hubs, Log Analytics
scripts/                  local runner, fabric-cicd deploy, job runner (smoke test), item validator
docs/                     architecture, data model, integration, DQ, CI/CD, security, runbook, ADRs
```
