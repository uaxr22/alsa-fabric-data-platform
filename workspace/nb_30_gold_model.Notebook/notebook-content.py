# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "44444444-4444-4444-4444-444444444444",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     },
# META     "environment": {
# META       "environmentId": "22222222-2222-2222-2222-222222222222",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Gold - dimensional model and data products
# Builds dim_date, dim_unit (SCD2), dim_equipment, fact_support_case, fact_asset_movement and the
# dp_case_features ML data product. Tables are V-Ordered for Direct Lake. Finishes with OPTIMIZE
# on the facts so the semantic model never frames over thousands of small files.

# PARAMETERS CELL ********************

run_id = ""
as_of = ""      # effective timestamp for SCD2 (defaults to pipeline trigger time)
env = "dev"

# CELL ********************

import os
from datetime import datetime, timezone

import notebookutils
from alsa_platform.common.audit import RunContext
from alsa_platform.common.io import TableStore
from alsa_platform.common.spark import apply_fabric_tuning
from alsa_platform.config import load_entities
from alsa_platform.pipeline import PlatformContext, build_gold

os.environ["ALSA_ENV"] = env
apply_fabric_tuning(spark)
as_of = as_of or datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
ctx = PlatformContext(TableStore(spark), RunContext("pl_daily_load", run_id))
build_gold(ctx, load_entities(), as_of)

# CELL ********************

for t in ["fact_support_case", "fact_asset_movement", "dim_unit", "dp_case_features"]:
    spark.sql(f"OPTIMIZE lh_gold.{t} VORDER")
spark.sql("VACUUM lh_gold.fact_support_case RETAIN 168 HOURS")
TableStore(spark).write(ctx.run.to_dataframe(spark), "ops", "pipeline_run_log", mode="append")
notebookutils.notebook.exit("ok")
