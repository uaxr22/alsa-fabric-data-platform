# ADR-004: Git-format items + fabric-cicd from Azure DevOps (not deployment pipelines alone)

**Status:** Accepted · **Date:** 2026-05-08

## Context
Fabric deployment pipelines are easy to use but give limited control over gating, testing and parameterisation. ALSA standardises on Azure DevOps for audit and change-management integration.

## Decision
DEV uses workspace Git integration. Promotion to TEST and PROD is done by Azure DevOps YAML using Microsoft's `fabric-cicd` library, with `parameter.yml` for environment substitution, orphan clean-up, and the CI wheel staged into the Spark Environment.

## Consequences
+ The same gates, approvals and audit trail as other ALSA services.
+ PR-level tests run before anything reaches Fabric.
+ The repo is the source of truth.
− Item types not yet supported by `fabric-cicd` (for example some Eventstream properties) are deployed by REST script or configured manually, and documented as such.
