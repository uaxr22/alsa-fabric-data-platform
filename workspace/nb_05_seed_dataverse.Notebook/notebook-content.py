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

# # Seed Dataverse (DEV / trial only)
# Creates the `alsa_equipment` table, `alsa_*` columns on account/incident, the equipment lookup, enables change
# tracking, then loads synthetic data. `mode=day1` is the initial state; `mode=day2` simulates a working day of
# change (rename, region move, resolutions, a delete, new cases). Idempotent. Refuses to run when env is prod.

# PARAMETERS CELL ********************

mode = "day1"          # schema | day1 | day2
env = "trial"
n_cases = 120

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

from alsa_platform.ingestion.dataverse_seed import provision_schema, seed_day1, seed_day2

assert env != "prod", "Seeding synthetic data into production is not allowed"
result = {"schema": provision_schema(client)}
if mode == "day1":
    result["day1"] = seed_day1(client, int(n_cases))
elif mode == "day2":
    result["day2"] = seed_day2(client, int(n_cases))
print(json.dumps(result, indent=2, default=str))
notebookutils.notebook.exit(json.dumps(result, default=str))
