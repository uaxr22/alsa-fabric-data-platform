/* Diagnostic queries used in the runbook (docs/07-runbook.md). Run against wh_reporting. */

-- Q1. What failed in the last run, and why?
SELECT TOP 20 run_id, step, status, started_at, duration_s, rows_read, rows_written, LEFT(error, 400) AS error
FROM   lh_ops.dbo.pipeline_run_log
WHERE  run_id = (SELECT TOP 1 run_id FROM lh_ops.dbo.pipeline_run_log ORDER BY started_at DESC)
ORDER BY started_at;

-- Q2. Has a step slowed down? Compare today's duration to its trailing 14-day p50 / max.
WITH h AS (
    SELECT step, CAST(LEFT(started_at, 10) AS DATE) AS d, duration_s
    FROM   lh_ops.dbo.pipeline_run_log WHERE status = 'SUCCEEDED')
SELECT  t.step, t.duration_s AS today_s,
        (SELECT AVG(duration_s) FROM h WHERE h.step = t.step AND h.d >= DATEADD(DAY, -14, t.d) AND h.d < t.d) AS avg_14d_s
FROM    h AS t
WHERE   t.d = CAST(SYSUTCDATETIME() AS DATE)
ORDER BY today_s DESC;

-- Q3. Why is a specific case missing from reports? Trace it through every layer.
DECLARE @case VARCHAR(36) = '00000000-0000-0000-0000-000000000000';
SELECT 'bronze'     AS layer, COUNT_BIG(*) AS versions, MAX(versionnumber) AS last_version FROM lh_bronze.dbo.dv_incident WHERE record_id = @case
UNION ALL SELECT 'quarantine', COUNT_BIG(*), NULL FROM lh_silver.dbo.quarantine_support_case WHERE case_id = @case
UNION ALL SELECT 'silver', COUNT_BIG(*), MAX(_source_version) FROM lh_silver.dbo.support_case WHERE case_id = @case AND _is_deleted = 0
UNION ALL SELECT 'gold', COUNT_BIG(*), NULL FROM lh_gold.dbo.fact_support_case WHERE case_id = @case;

-- Q4. Orphaned facts (unknown member) - usually a late-arriving dimension or DQ quarantine upstream.
SELECT  CASE WHEN unit_sk = -1 THEN 'unit' ELSE 'equipment' END AS missing_dimension, COUNT_BIG(*) AS facts
FROM    lh_gold.dbo.fact_support_case
WHERE   unit_sk = -1 OR equipment_key = -1
GROUP BY CASE WHEN unit_sk = -1 THEN 'unit' ELSE 'equipment' END;

-- Q5. Expensive queries on the warehouse in the last 24h (Query Insights).
SELECT TOP 20 distributed_statement_id, total_elapsed_time_ms, row_count, login_name, LEFT(command, 300) AS command
FROM   queryinsights.exec_requests_history
WHERE  start_time >= DATEADD(HOUR, -24, SYSUTCDATETIME())
ORDER BY total_elapsed_time_ms DESC;
