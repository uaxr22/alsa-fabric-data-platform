# 06 · Security and governance

Context: the data is classified **OFFICIAL-SENSITIVE** and staff are SC-cleared, which is a fictitious but realistic scenario. Controls follow the NCSC Cloud Security Principles and least privilege.

## Identity and access

| Who | Access | Mechanism |
|---|---|---|
| Data engineers | Contributor on **DEV** only. Read on TEST. No standing PROD access | Entra groups + PIM (just-in-time, 4h, approval) for PROD incidents |
| CD service principal | Contributor on its target workspace | Workload identity federation, no secret |
| Notebooks / pipelines | Key Vault Secrets User | **Fabric workspace identity** |
| Dataverse extraction | Custom read-only security role on the listed tables | Dataverse application user |
| Regional analysts | `wh_reporting` read, RLS by region, no cost column, masked case numbers | `03_security.sql`, semantic model RLS/OLS |
| Finance analysts | All columns, all regions | Column grants |

Workspace roles are never assigned to individuals, only to groups managed by the joiner/mover/leaver process.

## Data protection

* **Encryption:** OneLake encrypts at rest by default. A customer-managed key is applied on the PROD capacity workspace where policy requires it. TLS 1.2+ applies everywhere.
* **Network:** PROD Key Vault has public access disabled. Fabric reaches it through a **managed private endpoint**. Tenant setting: *Azure Private Link* considered, *public internet access* restricted for PROD workspaces through workspace-level inbound protection.
* **Purview sensitivity labels** (`OFFICIAL-SENSITIVE`) are applied to lakehouses, the warehouse and the semantic model, and labels flow downstream to exports.
* **Secrets** live only in Key Vault. CI scans for secrets, and pre-commit runs `detect-secrets`.
* **Test data** is synthetic only (`testing/sample_data.py`). Production data is never copied to DEV.

## Governance and metadata

* **Microsoft Purview** scans the Fabric tenant for item-level lineage, sensitivity labels and the catalogue. Gold tables are **endorsed** (Certified) once their data product contract is agreed.
* **Data dictionary** lives in `config/sources/*.yml` (source → silver mapping) and `docs/02-data-model.md` (gold). Column descriptions are published to the semantic model.
* **Lineage:** Fabric/Purview gives item lineage. `lineage/lineage.py` adds dataset-level OpenLineage run events with row counts and DQ outcomes to `Files/_lineage`, which can be exported to Purview through the Atlas API.
* **Audit:** Fabric activity logs are in Purview audit. Key Vault and Event Hubs diagnostics go to Log Analytics (365-day retention in PROD). `lh_ops` holds the run, DQ and recon history.
* **Retention:** bronze is kept for 2 years (Delta `VACUUM` with 7-day time travel). Quarantine is kept for 90 days. Retention follows ALSA's records management schedule.
