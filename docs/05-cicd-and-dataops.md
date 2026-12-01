# 05 · CI/CD and DataOps

## Branching and environments

```mermaid
flowchart LR
  F[feature/* branch<br/>DEV workspace via Git integration<br/>or personal workspace] -- PR --> M[main]
  M -- CD --> DEV[ALSA-DataPlatform-DEV]
  DEV --> TEST[ALSA-DataPlatform-TEST<br/>smoke test pl_daily_load]
  TEST -- approval + change ref --> PROD[ALSA-DataPlatform-PROD]
```

* **Trunk-based.** Short-lived feature branches; engineers branch out to a personal Fabric workspace from Git integration for isolated development.
* **PR gate (`ci.yml`):** ruff, sqlfluff (T-SQL), Fabric item validator, secret scan, pytest with an 80% coverage threshold, wheel build. Branch policy requires CI to pass plus one reviewer, and CODEOWNERS adds governance or security reviewers for DQ rules and security SQL.
* **CD (`cd.yml`):** one template per stage. `fabric-cicd` publishes Lakehouse, Environment, Notebook and DataPipeline items from Git format, swaps environment-specific ids through `workspace/parameter.yml`, and **removes orphaned items** so each workspace exactly matches `main`.
* **Exact build promotion.** The wheel built and tested in CI is the artifact staged into `env_alsa_spark` in every environment. Nothing is rebuilt per stage.
* **Auth:** Azure DevOps service connections use **workload identity federation**, so there are no stored secrets. The deploying service principal is Contributor on its workspace only.
* **PROD gates:** manual approval by a data platform lead, a change reference (ServiceNow) check, and a deployment window (not Friday afternoon, not during month-end close).

## GitHub Actions mirror

`.github/workflows/ci-cd.yml` runs the same gates on GitHub: lint, item validation, tests, a two-day end-to-end run (the report is published to the job summary) and the wheel build. The `deploy` matrix (DEV → TEST smoke → PROD) switches on when these repository variables are set:

| Variable | Value |
|---|---|
| `AZURE_CLIENT_ID`, `AZURE_TENANT_ID` | Entra app with a federated credential for this repo (OIDC, no secret) |
| `FABRIC_WS_DEV`, `FABRIC_WS_TEST`, `FABRIC_WS_PROD` | Fabric workspace GUIDs |

Set *required reviewers* on the `alsa-prod` GitHub environment to get the PROD approval gate.

## Testing pyramid

| Level | What | Where |
|---|---|---|
| Unit | CDC ordering, tombstones, option-set decoding, SCD2, DQ rules, recon, event validation, FY calendar | `tests/test_*.py` (local Spark) |
| Contract | Every configured column has a type and DQ rules reference real columns | `tests/test_config.py` |
| Integration | Real `DataverseClient` ↔ fake Web API (paging, delta, 429, 404) | `tests/test_dataverse_client.py` |
| End-to-end | Two simulated days, incremental only, SCD2 history, soft delete, idempotent replay, lineage and audit written | `tests/test_end_to_end.py` |
| Post-deploy smoke | Run `pl_daily_load` in TEST through the Fabric Job Scheduler API and assert Completed | `scripts/run_fabric_job.py` |
| In-production | DQ rules, reconciliation and freshness on every run | `lh_ops` |

## DataOps operating rhythm

* **Daily:** check the DataOps report (pipeline health, DQ trend, recon failures) by 07:30. Alerts go to `#alsa-dataops`.
* **Weekly:** review quarantine and dead-letter volume with data stewards, and check capacity CU usage.
* **Per sprint:** review the change-failure rate, MTTR and lead time (DORA metrics from Azure DevOps).
* **Engineering standards:** ADRs for significant decisions, PR template checklist, and a definition of done that includes tests, DQ rules, docs and lineage.
