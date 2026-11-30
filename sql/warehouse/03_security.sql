/* Security controls (least privilege, need-to-know). Entra ID groups only - never individuals.
   Workspace roles: engineers = Contributor in DEV only; TEST/PROD changes arrive via CD pipeline
   service principal. Analysts get item-level Read + SQL permissions below, not workspace roles. */

-- 1) Row-level security: regional analysts only see cases for regions they are entitled to.
CREATE FUNCTION sec.fn_region_predicate (@unit_region VARCHAR(40))
RETURNS TABLE
WITH SCHEMABINDING
AS
RETURN
    SELECT 1 AS allowed
    FROM   sec.user_region_entitlement AS e
    WHERE  e.user_principal_name = USER_NAME()
      AND (e.unit_region = @unit_region OR e.unit_region = '*');
GO

CREATE SECURITY POLICY sec.pol_support_case_region
    ADD FILTER PREDICATE sec.fn_region_predicate(unit_region) ON rpt.fact_support_case
    WITH (STATE = ON);
GO

-- 2) Column-level security: cost data restricted to finance.
GRANT SELECT ON rpt.fact_support_case
    (case_key, case_id, case_number, unit_sk, unit_region, equipment_key, created_date_key,
     resolved_date_key, priority, case_type, status, created_on, resolved_on, sla_target_hours,
     resolution_hours, sla_met, case_count)
    TO [grp-alsa-analysts-regional];
GRANT SELECT ON rpt.fact_support_case TO [grp-alsa-finance-analysts];
GO

-- 3) Dynamic data masking on free-text identifiers for the wider analyst population.
ALTER TABLE rpt.fact_support_case
    ALTER COLUMN case_number ADD MASKED WITH (FUNCTION = 'partial(4, "XXXXX", 0)');
GRANT UNMASK ON rpt.fact_support_case(case_number) TO [grp-alsa-service-desk-leads];
GO

-- 4) Entitlement table is maintained by the IAM joiner/mover/leaver process, not by hand.
DENY INSERT, UPDATE, DELETE ON sec.user_region_entitlement TO [grp-alsa-analysts-regional];
GO
