/* Reporting views (business-facing) and DataOps views (platform health). */

CREATE OR ALTER VIEW rpt.vw_sla_monthly
AS
SELECT  d.financial_year,
        d.year, d.month, d.month_name,
        f.unit_region,
        f.priority,
        SUM(f.case_count)                                                   AS cases_raised,
        SUM(CASE WHEN f.resolved_on IS NOT NULL THEN 1 ELSE 0 END)          AS cases_resolved,
        CAST(AVG(f.resolution_hours) AS DECIMAL(10,1))                      AS avg_resolution_hours,
        CAST(100.0 * SUM(CASE WHEN f.sla_met = 1 THEN 1 ELSE 0 END)
             / NULLIF(SUM(CASE WHEN f.sla_met IS NOT NULL THEN 1 ELSE 0 END), 0) AS DECIMAL(5,1)) AS sla_met_pct
FROM    rpt.fact_support_case AS f            -- RLS applies transparently through the view
INNER JOIN lh_gold.dbo.dim_date  AS d ON f.created_date_key = d.date_key
GROUP BY d.financial_year, d.year, d.month, d.month_name, f.unit_region, f.priority;
GO

CREATE OR ALTER VIEW rpt.vw_open_case_backlog
AS
SELECT  f.unit_region, u.unit_name, e.category AS equipment_category, f.priority,
        COUNT_BIG(*)                                             AS open_cases,
        SUM(CASE WHEN DATEDIFF(HOUR, f.created_on, SYSUTCDATETIME()) > f.sla_target_hours
                 THEN 1 ELSE 0 END)                              AS open_breaching_sla
FROM    rpt.fact_support_case        AS f
INNER JOIN lh_gold.dbo.dim_unit         AS u ON f.unit_sk = u.sk
INNER JOIN lh_gold.dbo.dim_equipment    AS e ON f.equipment_key = e.equipment_key
WHERE   f.resolved_on IS NULL AND f.status = 'Active'
GROUP BY f.unit_region, u.unit_name, e.category, f.priority;
GO

/* ---------- DataOps ---------- */

CREATE OR ALTER VIEW ops.vw_pipeline_health_7d
AS
SELECT  CAST(LEFT(started_at, 10) AS DATE)   AS run_date,
        step,
        COUNT_BIG(*)                          AS executions,
        SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS failures,
        CAST(AVG(duration_s) AS DECIMAL(10,1))             AS avg_duration_s,
        CAST(MAX(duration_s) AS DECIMAL(10,1))             AS max_duration_s,
        SUM(rows_written)                     AS rows_written,
        SUM(rows_quarantined)                 AS rows_quarantined
FROM    lh_ops.dbo.pipeline_run_log
WHERE   CAST(LEFT(started_at, 10) AS DATE) >= DATEADD(DAY, -7, CAST(SYSUTCDATETIME() AS DATE))
GROUP BY CAST(LEFT(started_at, 10) AS DATE), step;
GO

CREATE OR ALTER VIEW ops.vw_dq_trend
AS
SELECT  CAST(LEFT(evaluated_at, 10) AS DATE) AS eval_date, table_name, [rule], severity,
        SUM(failed) AS failed_rows, SUM(total) AS evaluated_rows,
        CAST(100.0 * (SUM(total) - SUM(failed)) / NULLIF(SUM(total), 0) AS DECIMAL(6,2)) AS pass_rate_pct
FROM    lh_ops.dbo.dq_results
GROUP BY CAST(LEFT(evaluated_at, 10) AS DATE), table_name, [rule], severity;
GO

CREATE OR ALTER VIEW ops.vw_reconciliation_failures
AS
SELECT  run_id, [check], source_count, target_count, count_diff, measures,
        missing_in_target, unexpected_in_target
FROM    lh_ops.dbo.reconciliation_log
WHERE   status <> 'PASS';
GO
