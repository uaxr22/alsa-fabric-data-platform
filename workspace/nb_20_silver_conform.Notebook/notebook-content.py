# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "33333333-3333-3333-3333-333333333333",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     },
# META     "environment": {
# META       "environmentId": "22222222-2222-2222-2222-222222222222",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Silver - conform, validate, merge
# For each entity: promote attributes from bronze JSON -> type/rename/decode option sets -> run
# declarative DQ rules (`config/dq/silver_rules.yml`) -> quarantine failures -> CDC merge valid rows
# and tombstones into the current-state silver table. Fails the run if the quarantine rate breaches
# the environment threshold (systemic upstream issue rather than a few bad records).

# PARAMETERS CELL ********************

run_id = ""
entities = "account,equipment,incident"   # order matters: referential checks need parents first
env = "dev"

# CELL ********************

import os

import notebookutils
from alsa_platform.common.audit import RunContext
from alsa_platform.common.io import TableStore
from alsa_platform.common.spark import apply_fabric_tuning
from alsa_platform.config import load_entities, load_environment
from alsa_platform.pipeline import PlatformContext, build_silver_entity

os.environ["ALSA_ENV"] = env
cfg = load_environment(env)
apply_fabric_tuning(spark)
ctx = PlatformContext(TableStore(spark), RunContext("pl_daily_load", run_id),
                      quarantine_threshold_pct=cfg["dq"]["quarantine_threshold_pct"])

# CELL ********************

all_entities = load_entities()
summary = {}
for name in [e.strip() for e in entities.split(",") if e.strip()]:
    dq = build_silver_entity(ctx, all_entities[name])
    if dq:
        summary[name] = {"rows": dq.total_rows, "quarantined": dq.quarantined_rows,
                         "failed_rules": [s["rule"] for s in dq.summary if s["status"] == "FAIL"]}

TableStore(spark).write(ctx.run.to_dataframe(spark), "ops", "pipeline_run_log", mode="append")
print(summary)
notebookutils.notebook.exit(str(summary))
