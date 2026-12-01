# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# CELL ********************

%%configure -f
{"defaultLakehouse": {"name": "lh_silver"}}

# CELL ********************

# Installs the exact commit on main (CI-tested). In PROD the wheel is attached via env_alsa_spark instead.
%pip install -q "alsa-platform @ git+https://github.com/uaxr22/alsa-fabric-data-platform.git@main"

# MARKDOWN ********************

# # Silver - conform, validate, merge
# Promote attributes from bronze JSON, type/rename/decode choices, run the declarative DQ rules, quarantine
# failures, and CDC-merge valid rows and delete tombstones into current-state silver tables.

# PARAMETERS CELL ********************

run_id = ""            # @pipeline().RunId when orchestrated
env = "trial"
entities = "account,equipment,incident"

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

from alsa_platform.pipeline import PlatformContext, build_silver_entity

ctx = PlatformContext(store, RunContext("pl_daily_load", run_id),
                      quarantine_threshold_pct=cfg["dq"]["quarantine_threshold_pct"])
all_entities = load_entities()
summary = {}
for name in [e.strip() for e in entities.split(",") if e.strip()]:
    dq = build_silver_entity(ctx, all_entities[name])
    if dq:
        summary[name] = {"rows": dq.total_rows, "quarantined": dq.quarantined_rows,
                         "failed_rules": [s["rule"] for s in dq.summary if s["status"] == "FAIL"]}

store.write(ctx.run.to_dataframe(spark), "ops", "pipeline_run_log", mode="append")
print(summary)
notebookutils.notebook.exit(str(summary))
