# 02 · Data model and data products

## Gold star schema

```mermaid
erDiagram
  dim_date ||--o{ fact_support_case : "created_date_key / resolved_date_key"
  dim_unit ||--o{ fact_support_case : "unit_sk (point-in-time)"
  dim_equipment ||--o{ fact_support_case : equipment_key
  dim_equipment ||--o{ fact_asset_movement : equipment_key
  dim_date ||--o{ fact_asset_movement : movement_date_key

  fact_support_case {
    bigint case_key PK
    string case_id "Dataverse incidentid"
    bigint unit_sk FK
    bigint equipment_key FK
    int created_date_key FK
    int resolved_date_key FK
    string priority
    int sla_target_hours
    decimal resolution_hours
    boolean sla_met
    decimal cost_gbp
  }
  dim_unit {
    bigint sk PK "xxhash64(unit_id, valid_from)"
    string unit_id "business key"
    string unit_name
    string region_label
    timestamp valid_from
    timestamp valid_to
    boolean is_current
  }
  dim_equipment {
    bigint equipment_key PK
    string asset_tag
    string category
    int age_years
  }
  dim_date {
    int date_key PK
    string financial_year "FY2026/27 (Apr-Mar)"
    int financial_quarter
  }
```

### Design decisions

| Decision | Why |
|---|---|
| **SCD2 on `dim_unit`** | Units are renamed, re-regioned and re-parented. SLA by region has to reflect the region *at the time the case was raised*. |
| **Point-in-time join** in the fact build (`created_on` between `valid_from` and `valid_to`), with the first version back-dated to 1900 | Historic cases raised before the platform went live still resolve to a unit |
| **Unknown members (`-1`)** in every dimension | Facts never drop because of late-arriving or quarantined dimension rows. `05_troubleshooting_queries.sql` Q4 reports them |
| **Deterministic surrogate keys** (`xxhash64`) | Re-runs and environment rebuilds produce identical keys, which keeps Direct Lake relationships stable and needs no identity columns |
| **UK government financial year** in `dim_date` | Board reporting is by FY (April to March) |
| **Option sets decoded in silver**; unknown codes become `UNKNOWN(n)` rather than null | A new choice value added in D365 shows up in reports and in the `region_known` DQ warning, instead of disappearing |
| **Soft deletes** in silver, excluded in gold | Keeps the audit trail. Silver-to-gold reconciliation compares active rows only |

## Semantic model (Direct Lake) key measures

```dax
Cases Raised      = SUM ( fact_support_case[case_count] )
Cases Resolved    = CALCULATE ( [Cases Raised], NOT ISBLANK ( fact_support_case[resolved_on] ) )
SLA Met %         = DIVIDE ( CALCULATE ( [Cases Raised], fact_support_case[sla_met] = TRUE () ),
                             CALCULATE ( [Cases Raised], NOT ISBLANK ( fact_support_case[sla_met] ) ) )
Avg Resolution h  = AVERAGE ( fact_support_case[resolution_hours] )
Cost (£)          = SUM ( fact_support_case[cost_gbp] )            -- OLS: hidden from non-finance roles
Open Backlog      = CALCULATE ( [Cases Raised], fact_support_case[status] = "Active" )
SLA Met % FYTD    = CALCULATE ( [SLA Met %], DATESYTD ( dim_date[date], "31/3" ) )
```

RLS in the model mirrors the warehouse: role `Regional Analyst` filters `dim_unit[region_label]` using a `USERPRINCIPALNAME()` lookup.

## Data product: `dp_case_features` (AI)

| Feature | Notes |
|---|---|
| priority, case_type, unit_region, unit_type, equipment_category | categorical |
| equipment_age_years, replacement_value_gbp | numeric |
| created_hour, created_dow | temporal |
| prior_cases_90d_same_equipment | **leakage-safe**: range window over strictly earlier cases |
| label_resolution_hours, is_labelled | target. Only resolved cases are labelled |

**Contract:** published in `lh_gold`. Schema changes need a minor version bump and notice to the Data Science team. Freshness is daily, and the owner is the data platform team. It is consumed by a Fabric Data Science notebook (MLflow-tracked LightGBM regression), which writes predictions back to `lh_gold.case_resolution_predictions` for the service desk triage view.
