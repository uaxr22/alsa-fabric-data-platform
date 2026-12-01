# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# CELL ********************

%%configure -f
{"defaultLakehouse": {"name": "lh_gold"}}

# CELL ********************

# Installs the exact commit on main (CI-tested). In PROD the wheel is attached via env_alsa_spark instead.
%pip install -q "alsa-platform @ git+https://github.com/uaxr22/alsa-fabric-data-platform.git@main"

# MARKDOWN ********************

# # Gold - dimensional model and data products
# dim_date, dim_unit (SCD2), dim_equipment, fact_support_case and the dp_case_features ML data product,
# V-Ordered for Direct Lake, then OPTIMIZE on the facts.

# PARAMETERS CELL ********************

run_id = ""            # @pipeline().RunId when orchestrated
env = "trial"
as_of = ""             # SCD2 effective timestamp; defaults to now (UTC)

# CELL ********************

import os

import notebookutils
from alsa_platform.common.audit import RunContext
from alsa_platform.common.io import TableStore
from alsa_platform.common.spark import apply_fabric_tuning
from alsa_platform.config import load_entities, load_environment

os.environ["ALSA_ENV"] = env
cfg = load_environment(env)
apply_fabric_tuning(spark)
store = TableStore(spark)

# CELL ********************

from datetime import datetime, timezone

from alsa_platform.pipeline import PlatformContext, build_gold

as_of = as_of or datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
ctx = PlatformContext(store, RunContext("pl_daily_load", run_id))
build_gold(ctx, load_entities(), as_of)
for t in ["fact_support_case", "dim_unit", "dp_case_features"]:
    spark.sql(f"OPTIMIZE lh_gold.dbo.{t} VORDER")
store.write(ctx.run.to_dataframe(spark), "ops", "pipeline_run_log", mode="append")
notebookutils.notebook.exit("ok")
