# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "11111111-1111-1111-1111-111111111111",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     },
# META     "environment": {
# META       "environmentId": "22222222-2222-2222-2222-222222222222",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Bronze - Dataverse incremental extract
# Pulls changes from Dynamics 365 / Dataverse using Web API change tracking for every entity whose
# `ingestion_mode` is `web_api_delta` in `config/sources/dataverse.yml`. Entities on `fabric_link`
# arrive via the Dataverse "Link to Microsoft Fabric" shortcut and are skipped here.
# Business logic lives in the `alsa_platform` wheel (attached through `env_alsa_spark`).

# PARAMETERS CELL ********************

run_id = ""            # passed by pl_daily_load (@pipeline().RunId)
entities = "account,equipment,incident"
env = "dev"

# CELL ********************

import os

import notebookutils
from alsa_platform.common.audit import RunContext
from alsa_platform.common.io import TableStore
from alsa_platform.common.spark import apply_fabric_tuning
from alsa_platform.config import load_entities, load_environment
from alsa_platform.ingestion.dataverse_client import DataverseClient, DataverseConfig, msal_token_provider
from alsa_platform.pipeline import PlatformContext, ingest_dataverse_entity

os.environ["ALSA_ENV"] = env
cfg = load_environment(env)
apply_fabric_tuning(spark)

kv = cfg["key_vault"]["uri"]
names = cfg["key_vault"]["uri_secret_names"]
secret = lambda n: notebookutils.credentials.getSecret(kv, names[n])  # noqa: E731  (workspace identity -> Key Vault)
env_url = secret("dataverse_env_url")
token = msal_token_provider(tenant_id=notebookutils.runtime.context["tenantId"],
                            client_id=secret("dataverse_client_id"),
                            client_secret=secret("dataverse_client_secret"),
                            environment_url=env_url)
client = DataverseClient(DataverseConfig(env_url, page_size=cfg["dataverse"]["page_size"]), token)

# CELL ********************

ctx = PlatformContext(TableStore(spark), RunContext("pl_daily_load", run_id or None))
all_entities = load_entities()
for name in [e.strip() for e in entities.split(",") if e.strip()]:
    entity = all_entities[name]
    if entity.ingestion_mode == "fabric_link" and env == "prod":
        print(f"{name}: delivered by Link to Fabric shortcut - skipping Web API extract")
        continue
    ingest_dataverse_entity(ctx, client, entity)

TableStore(spark).write(ctx.run.to_dataframe(spark), "ops", "pipeline_run_log", mode="append")
notebookutils.notebook.exit(ctx.run.run_id)
