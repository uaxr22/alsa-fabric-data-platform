/* Refresh the secured reporting copy from lh_gold. Called by pl_daily_load after reconciliation.
   Idempotent, transactional, and self-reconciling: fails if the copy does not match the source. */

CREATE OR ALTER PROCEDURE rpt.usp_refresh_fact_support_case
    @run_id VARCHAR(64)
AS
BEGIN
    SET NOCOUNT ON;

    BEGIN TRANSACTION;

        DELETE FROM rpt.fact_support_case;    -- TRUNCATE is not transactional-safe here; DELETE is

        INSERT INTO rpt.fact_support_case
        SELECT  f.case_key, f.case_id, f.case_number, f.unit_sk,
                COALESCE(u.region_label, 'Unknown') AS unit_region,
                f.equipment_key, f.created_date_key, f.resolved_date_key,
                f.priority, f.case_type, f.status, f.created_on, f.resolved_on,
                f.sla_target_hours, f.resolution_hours, f.sla_met, f.cost_gbp, f.case_count
        FROM    lh_gold.dbo.fact_support_case AS f
        LEFT JOIN lh_gold.dbo.dim_unit       AS u ON u.sk = f.unit_sk;

        DECLARE @src BIGINT = (SELECT COUNT_BIG(*) FROM lh_gold.dbo.fact_support_case);
        DECLARE @tgt BIGINT = (SELECT COUNT_BIG(*) FROM rpt.fact_support_case);
        DECLARE @src_cost DECIMAL(18,2) = (SELECT SUM(cost_gbp) FROM lh_gold.dbo.fact_support_case);
        DECLARE @tgt_cost DECIMAL(18,2) = (SELECT SUM(cost_gbp) FROM rpt.fact_support_case);

        IF @src <> @tgt OR ISNULL(@src_cost, 0) <> ISNULL(@tgt_cost, 0)
        BEGIN
            ROLLBACK TRANSACTION;
            THROW 50001, 'rpt.fact_support_case reconciliation failed - refresh rolled back', 1;
        END;

    COMMIT TRANSACTION;

    SELECT @run_id AS run_id, @tgt AS rows_loaded, @tgt_cost AS control_total_cost_gbp;
END;
GO

/* Keep optimiser statistics current on the join/filter columns used by reports. */
CREATE STATISTICS st_fsc_created_date ON rpt.fact_support_case (created_date_key) WITH FULLSCAN;
CREATE STATISTICS st_fsc_region       ON rpt.fact_support_case (unit_region)      WITH FULLSCAN;
CREATE STATISTICS st_fsc_unit         ON rpt.fact_support_case (unit_sk)          WITH FULLSCAN;
GO
