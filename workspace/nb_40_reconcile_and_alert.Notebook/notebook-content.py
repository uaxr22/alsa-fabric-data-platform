# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# CELL ********************

%%configure -f
{"defaultLakehouse": {"name": "lh_ops"}}

# CELL ********************

# Installs the exact commit on main (CI-tested). In PROD the wheel is attached via env_alsa_spark instead.
%pip install -q "alsa-platform @ git+https://github.com/uaxr22/alsa-fabric-data-platform.git@main"

# MARKDOWN ********************

# # Reconciliation
# Dataverse record count -> silver (+quarantine) -> gold control totals. Any FAIL raises, so the pipeline run
# is marked failed in the Monitoring hub and the CI/CD smoke test goes red. Runbook: docs/07-runbook.md.

# PARAMETERS CELL ********************

run_id = ""            # @pipeline().RunId when orchestrated
env = "trial"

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

from alsa_platform.common.secrets import resolve_dataverse_credentials
from alsa_platform.ingestion.dataverse_client import DataverseClient, DataverseConfig, msal_token_provider

creds = resolve_dataverse_credentials(cfg)
client = DataverseClient(
    DataverseConfig(creds["environment_url"], page_size=cfg["dataverse"]["page_size"]),
    msal_token_provider(creds["tenant_id"], creds["client_id"], creds["client_secret"], creds["environment_url"]))

# CELL ********************

import json

from alsa_platform.pipeline import PlatformContext, reconcile_silver_to_gold

ctx = PlatformContext(store, RunContext("pl_daily_load", run_id))
results = reconcile_silver_to_gold(ctx, source_active_case_count=client.count("incidents"))
store.write(ctx.run.to_dataframe(spark), "ops", "pipeline_run_log", mode="append")
for r in results:
    print(f"[{r.status}] {r.check}: source={r.source_count} target={r.target_count} measures={r.measures}")
failed = [r for r in results if r.status != "PASS"]
if failed:
    raise RuntimeError(json.dumps([r.as_row() for r in failed]))
notebookutils.notebook.exit("reconciled")
