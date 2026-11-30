# ADR-003: Quarantine failing rows; never drop or auto-correct

**Status:** Accepted · **Date:** 2026-04-20

## Decision
Rows that break `error` rules are written to `quarantine_<table>` with reasons and excluded from silver. `warn` rules flag rows without blocking them. A batch quarantine rate above the environment threshold fails the pipeline. Corrections happen at source.

## Rationale
Auto-correcting in the pipeline hides source problems and creates a second version of the truth. Dropping rows silently breaks reconciliation and trust.

## Consequences
+ Each row is traceable from source through quarantine to silver.
+ Stewards have a clear work queue.
− A small number of records are missing from reports until they are fixed at source. Reconciliation reports these explicitly as quarantined, not missing.
