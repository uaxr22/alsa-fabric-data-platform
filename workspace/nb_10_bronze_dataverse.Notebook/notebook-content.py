# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# CELL ********************

%%configure -f
{"defaultLakehouse": {"name": "lh_bronze"}}

# CELL ********************

# Installs the exact commit on main (CI-tested). In PROD the wheel is attached via env_alsa_spark instead.
%pip install -q "alsa-platform @ git+https://github.com/uaxr22/alsa-fabric-data-platform.git@main"

# MARKDOWN ********************

# # Bronze - Dataverse incremental extract
# Web API change tracking per entity in `conf/sources/dataverse.yml`. The first run takes a snapshot and stores
# the delta link in `lh_ops.watermark`; later runs pull only inserts, updates and delete tombstones.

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

from alsa_platform.common.secrets import resolve_dataverse_credentials
from alsa_platform.ingestion.dataverse_client import DataverseClient, DataverseConfig, msal_token_provider

creds = resolve_dataverse_credentials(cfg)
client = DataverseClient(
    DataverseConfig(creds["environment_url"], page_size=cfg["dataverse"]["page_size"]),
    msal_token_provider(creds["tenant_id"], creds["client_id"], creds["client_secret"], creds["environment_url"]))

# CELL ********************

from alsa_platform.pipeline import PlatformContext, ingest_dataverse_entity

ctx = PlatformContext(store, RunContext("pl_daily_load", run_id or None))
all_entities = load_entities()
for name in [e.strip() for e in entities.split(",") if e.strip()]:
    entity = all_entities[name]
    if entity.ingestion_mode == "fabric_link" and env == "prod":
        print(f"{name}: delivered by Link to Fabric shortcut - skipping Web API extract")
        continue
    ingest_dataverse_entity(ctx, client, entity)

store.write(ctx.run.to_dataframe(spark), "ops", "pipeline_run_log", mode="append")
display(ctx.run.to_dataframe(spark))
notebookutils.notebook.exit(ctx.run.run_id)
