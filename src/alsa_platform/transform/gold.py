"""Gold: Kimball star schema for reporting + a feature data product for AI/ML.

    dim_date            conformed calendar incl. UK government financial year (Apr-Mar)
    dim_unit            SCD2 over Dataverse account (units, depots, hubs)
    dim_equipment       SCD1 over custom table alsa_equipment
    fact_support_case   one row per case; point-in-time unit key; SLA measures
    fact_asset_movement one row per depot movement event (from Event Hubs)
    dp_case_features    ML-ready features for case-resolution-time prediction (AI use case)

Gold tables are V-Ordered Delta in ``lh_gold`` and served to Power BI through a Direct Lake
semantic model; ``wh_reporting`` exposes governed SQL views over them (sql/warehouse).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

UNKNOWN_KEY = -1


def build_dim_date(spark: SparkSession, start: str = "2020-01-01", end: str = "2030-12-31") -> DataFrame:
    df = spark.sql(f"SELECT explode(sequence(to_date('{start}'), to_date('{end}'), interval 1 day)) AS date")
    fy_start = F.when(F.month("date") >= 4, F.year("date")).otherwise(F.year("date") - 1)
    return df.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day_of_month"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
        F.concat(F.lit("FY"), fy_start.cast("string"), F.lit("/"),
                 F.substring((fy_start + 1).cast("string"), 3, 2)).alias("financial_year"),
        (((F.month("date") + 8) % 12) / 3 + 1).cast("int").alias("financial_quarter"),
    )


def _date_key(col: str):
    return F.coalesce(F.date_format(F.col(col), "yyyyMMdd").cast("int"), F.lit(UNKNOWN_KEY))


def build_dim_equipment(silver_equipment: DataFrame, as_of: str) -> DataFrame:
    cur = silver_equipment.filter(~F.col("_is_deleted"))
    dim = cur.select(
        F.xxhash64("equipment_id").alias("equipment_key"), "equipment_id", "asset_tag", "equipment_name",
        F.col("category_label").alias("category"), "home_depot", "commissioned_on",
        "replacement_value_gbp", F.col("state_label").alias("state"),
        F.floor(F.datediff(F.lit(as_of).cast("date"), F.col("commissioned_on")) / 365.25)
         .cast("int").alias("age_years"))
    unknown = dim.sparkSession.createDataFrame(
        [(UNKNOWN_KEY, None, "UNKNOWN", "Unknown equipment", "Unknown", None, None, None, "Unknown", None)],
        dim.schema)
    return dim.unionByName(unknown)


def unit_scd_input(silver_unit: DataFrame) -> DataFrame:
    return silver_unit.filter(~F.col("_is_deleted")).select(
        "unit_id", "unit_code", "unit_name", "region_label", "unit_type_label", "parent_unit_id", "state_label")


def build_fact_support_case(cases: DataFrame, dim_unit: DataFrame, dim_equipment: DataFrame) -> DataFrame:
    c = cases.filter(~F.col("_is_deleted")).alias("c")
    u = dim_unit.select("sk", "unit_id", "valid_from", "valid_to")
    # Point-in-time join: the unit's attributes as they were when the case was raised.
    # First SCD version is back-dated so cases raised before the first load still resolve.
    first_from = Window.partitionBy("unit_id").orderBy("valid_from")
    u = u.withColumn("_rn", F.row_number().over(first_from)).withColumn(
        "valid_from", F.when(F.col("_rn") == 1, F.lit("1900-01-01").cast("timestamp"))
        .otherwise(F.col("valid_from"))).alias("u")
    joined = c.join(u, (F.col("c.unit_id") == F.col("u.unit_id"))
                    & (F.col("c.created_on") >= F.col("u.valid_from"))
                    & (F.col("c.created_on") < F.col("u.valid_to")), "left")
    e = dim_equipment.select("equipment_key", F.col("equipment_id").alias("_eq_id"))
    joined = joined.join(e, F.col("c.equipment_id") == F.col("_eq_id"), "left")

    resolution_hours = F.round(
        (F.col("c.resolved_on").cast("long") - F.col("c.created_on").cast("long")) / 3600.0, 2)
    return joined.select(
        F.xxhash64("c.case_id").alias("case_key"),
        F.col("c.case_id"), F.col("c.case_number"),
        F.coalesce(F.col("u.sk"), F.lit(UNKNOWN_KEY)).alias("unit_sk"),
        F.coalesce(F.col("equipment_key"), F.lit(UNKNOWN_KEY)).alias("equipment_key"),
        _date_key("c.created_on").alias("created_date_key"),
        _date_key("c.resolved_on").alias("resolved_date_key"),
        F.col("c.priority_label").alias("priority"), F.col("c.case_type_label").alias("case_type"),
        F.col("c.status_label").alias("status"),
        F.col("c.created_on"), F.col("c.resolved_on"),
        F.col("c.sla_target_hours"),
        resolution_hours.alias("resolution_hours"),
        F.when(F.col("c.resolved_on").isNull(), F.lit(None))
         .otherwise(resolution_hours <= F.col("c.sla_target_hours")).alias("sla_met"),
        F.col("c.cost_gbp"),
        F.lit(1).alias("case_count"),
    )


def build_fact_asset_movement(events: DataFrame, dim_equipment: DataFrame) -> DataFrame:
    e = events.filter(F.col("event_type") == "uk.gov.alsa.asset.moved").dropDuplicates(["event_id"])
    eq = dim_equipment.select("equipment_key", "asset_tag")
    return e.join(eq, "asset_tag", "left").select(
        "event_id", F.coalesce("equipment_key", F.lit(UNKNOWN_KEY)).alias("equipment_key"),
        _date_key("event_time").alias("movement_date_key"), "event_time", "from_depot", "to_depot",
        "distance_km")


def build_case_features(fact_case: DataFrame, dim_unit: DataFrame, dim_equipment: DataFrame) -> DataFrame:
    """Feature table for the case-resolution-time model (Fabric Data Science / Azure ML).

    Only resolved cases carry a label; leakage-safe "prior cases" feature uses strictly earlier cases.
    """
    w_prior = Window.partitionBy("equipment_key").orderBy(F.col("created_on").cast("long")) \
                    .rangeBetween(-90 * 86400, -1)
    f = fact_case.withColumn("prior_cases_90d_same_equipment",
                             F.when(F.col("equipment_key") == UNKNOWN_KEY, F.lit(0))
                              .otherwise(F.count(F.lit(1)).over(w_prior)))
    u = dim_unit.select(F.col("sk").alias("unit_sk"), F.col("region_label").alias("unit_region"),
                        F.col("unit_type_label").alias("unit_type"))
    e = dim_equipment.select("equipment_key", F.col("category").alias("equipment_category"),
                             "age_years", "replacement_value_gbp")
    return (f.join(u, "unit_sk", "left").join(e, "equipment_key", "left")
             .select("case_id", "priority", "case_type", "unit_region", "unit_type", "equipment_category",
                     F.col("age_years").alias("equipment_age_years"), "replacement_value_gbp",
                     F.hour("created_on").alias("created_hour"),
                     F.dayofweek("created_on").alias("created_dow"),
                     "prior_cases_90d_same_equipment", "sla_target_hours",
                     F.col("resolution_hours").alias("label_resolution_hours"),
                     F.col("resolved_on").isNotNull().alias("is_labelled")))
