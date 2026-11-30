# 04 · Data quality and reconciliation

## DQ framework

Rules are declared per silver table in `config/dq/silver_rules.yml` and evaluated by `quality/engine.py` in one Spark pass.

| Type | Level | Example |
|---|---|---|
| `not_null`, `unique`, `accepted_values`, `range`, `regex`, `not_like`, `expression` | row | `resolved_on IS NULL OR resolved_on >= created_on` |
| `referential` | row (join) | `support_case.unit_id` exists in `silver.unit` |
| `freshness`, `row_count_min` | dataset | latest `modified_on` < 26h, at least 1 row |

**Severity behaviour**

* `error`: the row goes to `lh_silver.quarantine_<table>` with a `_dq_errors` array and is **not** merged into silver.
* `warn`: the row is published with `_dq_warnings`, so it is visible to stewards without blocking reporting.
* `block: true` on a dataset rule fails the pipeline. A batch quarantine rate above `dq.quarantine_threshold_pct` (PROD 2%) also fails it, because that points to a systemic upstream problem such as a D365 release changing an option set. Here we stop rather than publish half the data.

**Uniqueness policy:** every copy of a duplicated key is quarantined, because the engine can't know which one is right. The data steward resolves it in D365 and the next change-tracking run re-delivers the corrected row automatically.

Results are written to `lh_ops.dq_results` on every run, and `ops.vw_dq_trend` shows the pass-rate trend in the DataOps report.

## Quarantine lifecycle

1. The run quarantines rows and records them in `pipeline_run_log.rows_quarantined`.
2. The DataOps report raises a ticket to the owning data steward (Service Desk or Asset Management).
3. The fix is made **at source** in D365. We never patch silver by hand.
4. The next incremental run picks up the corrected version, which passes DQ and merges. The quarantine row stays for audit, and a 90-day retention job purges it.

## Reconciliation

| Check | Source | Target | Measures |
|---|---|---|---|
| Source → silver | Dataverse record count (`client.count`) | active silver + still-quarantined keys | count |
| Silver → gold | `silver.support_case` (active) | `gold.fact_support_case` | count, keys, `SUM(cost_gbp)` |
| Gold → warehouse | `lh_gold.fact_support_case` | `rpt.fact_support_case` | count, `SUM(cost_gbp)`: proc rolls back on mismatch |
| Finance | legacy GL monthly control total | `fact_support_case.cost_gbp` by month | sum, tolerance £0.01 |

Every result goes to `lh_ops.reconciliation_log`. Any FAIL posts a Teams adaptive card and fails `pl_daily_load`, so the semantic model is **not refreshed** with unreconciled data.
