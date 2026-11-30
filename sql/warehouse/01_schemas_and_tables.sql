/* =====================================================================================
   wh_reporting - governed SQL serving layer for ALSA (fictitious)
   Gold Delta tables live in lh_gold and are read here with three-part names (cross-database
   queries over OneLake - no data copy for ad-hoc views). Tables that need row-level security,
   column-level security or dynamic data masking are materialised into the warehouse (rpt.*),
   because Fabric Warehouse security policies apply to warehouse tables.
   Fabric Warehouse notes: use VARCHAR (UTF-8 collation, no NVARCHAR), DATETIME2(6).
   ===================================================================================== */

CREATE SCHEMA rpt;   -- reporting tables/views exposed to analysts and Power BI (SQL endpoint)
GO
CREATE SCHEMA sec;   -- security predicates and entitlement mapping
GO
CREATE SCHEMA ops;   -- DataOps monitoring views
GO

CREATE TABLE rpt.fact_support_case
(
    case_key            BIGINT        NOT NULL,
    case_id             VARCHAR(36)   NOT NULL,
    case_number         VARCHAR(40)   NULL,
    unit_sk             BIGINT        NOT NULL,
    unit_region         VARCHAR(40)   NOT NULL,   -- denormalised for the RLS predicate
    equipment_key       BIGINT        NOT NULL,
    created_date_key    INT           NOT NULL,
    resolved_date_key   INT           NOT NULL,
    priority            VARCHAR(20)   NULL,
    case_type           VARCHAR(20)   NULL,
    status              VARCHAR(20)   NULL,
    created_on          DATETIME2(6)  NULL,
    resolved_on         DATETIME2(6)  NULL,
    sla_target_hours    INT           NULL,
    resolution_hours    DECIMAL(10,2) NULL,
    sla_met             BIT           NULL,
    cost_gbp            DECIMAL(18,2) NULL,       -- column-level security: finance roles only
    case_count          INT           NOT NULL
);
GO

CREATE TABLE sec.user_region_entitlement
(
    user_principal_name VARCHAR(256) NOT NULL,
    unit_region         VARCHAR(40)  NOT NULL     -- '*' = all regions
);
GO
