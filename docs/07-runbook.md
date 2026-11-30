# 07 · Runbook: monitoring and troubleshooting

**First look, every time:** `sql/warehouse/05_troubleshooting_queries.sql` Q1 (what failed and why), then the Fabric **Monitoring hub** for the failed activity's Spark logs.

| Symptom | Likely cause | Diagnose | Fix |
|---|---|---|---|
| `Bronze_Dataverse` fails with `DataverseError ... 401` | SPN secret expired or rotated | Key Vault secret version and expiry | Rotate the secret in Key Vault (no deploy needed) and re-run the pipeline |
| `... 429` after 6 retries | Service-protection limits, often because a bulk D365 job is running at the same time | Dataverse analytics: API calls per user | Re-run after the job finishes. Long term: reduce `page_size`, move the table to Link to Fabric |
| `... 410 Gone` / invalid delta token | Change-tracking token expired (dataverse retention ~90 days) or change tracking disabled | `lh_ops.watermark.updated_at` | Delete the entity's watermark row. The next run takes a full snapshot, and silver merge is idempotent |
| `DataQualityBlockingError: ... exceeds threshold` | Systemic upstream change (new option-set value, D365 release) | `ops.vw_dq_trend` and `quarantine_<table>._dq_errors` | Agree the fix with the D365 team. If it is a new legitimate value, add it to `option_sets` / `accepted_values` in a PR. Re-run |
| Reconciliation FAIL, silver → gold `missing_in_target` | A gold join dropped rows (unexpected inner join, null key) | Q3 trace of a missing key | Fix the join and add a regression test using that key's shape |
| Reconciliation FAIL, source → silver | Rows stuck in quarantine, or a missed delta | Q3 plus `quarantine_support_case` | Steward fixes at source, or reset the watermark for a full resync |
| Facts on unknown member (`-1`) rising | Dimension rows quarantined (for example duplicate asset tags) or late arrival | Q4 | Resolve the dimension DQ issue. Facts re-key on the next gold build |
| Gold step slow | Small files or skew | Q2. Spark UI: task skew. `DESCRIBE DETAIL` numFiles | `OPTIMIZE ... VORDER`. Check that the `incident` volume moved to Link to Fabric |
| Power BI shows DirectQuery fallback | Too many files/row groups, or the model is over guardrails | Capacity Metrics, DAX Studio | OPTIMIZE gold tables, reduce columns, check the F-SKU guardrails |
| Streaming job lag | Event Hub throughput units or checkpoint corruption | Event Hubs metrics (incoming vs outgoing), Spark job logs | Auto-inflate TUs. Restart from the checkpoint. Replay from the Event Hub retention window (dedupe makes this safe) |

## Re-running safely

* Re-running any step with the **same `run_id`** is safe because merges are keyed and version-ordered.
* To backfill: reset the watermark row, run `pl_daily_load`, and check recon passes.
* Never edit silver or gold by hand. Every change goes through source → pipeline or PR → CD.

## Incident communication

P1 (no daily reporting by 09:00): notify the BI service owner and post status in `#alsa-dataops` every hour. After resolution, write a blameless post-incident review within 5 working days, with actions tracked in Azure Boards.
