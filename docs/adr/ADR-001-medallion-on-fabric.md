# ADR-001: Medallion architecture on Microsoft Fabric with one lakehouse per layer

**Status:** Accepted · **Date:** 2026-03-12 · **Deciders:** Data platform lead, enterprise architect, security architect

## Context
ALSA needs one analytical platform for D365, event and legacy SQL data that supports Power BI, SQL users and data science. Licensing already includes Fabric capacity through the M365 E5 / Power BI Premium migration.

## Options
1. Azure Synapse + ADLS Gen2 + Power BI Premium (existing skills, but more components to run, and Synapse is in maintenance mode)
2. Databricks + Unity Catalog + Power BI (strong engineering, but a second vendor contract and duplicated security model)
3. **Microsoft Fabric with OneLake** (single SaaS, Direct Lake, native Dataverse link, Purview integration)

## Decision
Option 3. Use one lakehouse per medallion layer (`lh_bronze`, `lh_silver`, `lh_gold`) plus `lh_ops`, a warehouse only for secured SQL serving, and business logic in a versioned Python wheel.

## Consequences
+ Permissions can be set per layer, and analysts never see bronze.
+ Direct Lake avoids import refreshes.
+ Dataverse data lands without extraction code.
− Fabric features change quickly, so new GA features are reviewed quarterly and preview features are not used in PROD.
− Capacity is shared, so CU monitoring and smoothing awareness are part of DataOps.
