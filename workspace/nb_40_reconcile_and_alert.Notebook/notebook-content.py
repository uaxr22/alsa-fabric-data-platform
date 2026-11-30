# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "55555555-5555-5555-5555-555555555555",
# META       "default_lakehouse_name": "lh_ops",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     },
# META     "environment": {
# META       "environmentId": "22222222-2222-2222-2222-222222222222",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Reconciliation and alerting
# Source (Dataverse count) -> silver (+quarantine) -> gold control totals. Any FAIL posts an
# adaptive card to the DataOps Teams channel and fails the pipeline so the run is visible in
# the Monitoring hub. Runbook: docs/07-runbook.md.

# PARAMETERS CELL ********************

run_id = ""
env = "dev"

# CELL ********************

import json
import os

import notebookutils
import requests
from alsa_platform.common.audit import RunContext
from alsa_platform.common.io import TableStore
from alsa_platform.config import load_environment
from alsa_platform.ingestion.dataverse_client import DataverseClient, DataverseConfig, msal_token_provider
from alsa_platform.pipeline import PlatformContext, reconcile_silver_to_gold

os.environ["ALSA_ENV"] = env
cfg = load_environment(env)
kv, names = cfg["key_vault"]["uri"], cfg["key_vault"]["uri_secret_names"]
secret = lambda n: notebookutils.credentials.getSecret(kv, n)  # noqa: E731
env_url = secret(names["dataverse_env_url"])
client = DataverseClient(DataverseConfig(env_url), msal_token_provider(
    notebookutils.runtime.context["tenantId"], secret(names["dataverse_client_id"]),
    secret(names["dataverse_client_secret"]), env_url))

ctx = PlatformContext(TableStore(spark), RunContext("pl_daily_load", run_id))
results = reconcile_silver_to_gold(ctx, source_active_case_count=client.count("incidents"))
TableStore(spark).write(ctx.run.to_dataframe(spark), "ops", "pipeline_run_log", mode="append")

# CELL ********************

failed = [r for r in results if r.status != "PASS"]
if failed:
    card = {"type": "message", "attachments": [{"contentType": "application/vnd.microsoft.card.adaptive",
            "content": {"type": "AdaptiveCard", "version": "1.4", "body": [
                {"type": "TextBlock", "weight": "Bolder", "text": f"ALSA {env.upper()} reconciliation FAILED"},
                {"type": "TextBlock", "wrap": True, "text": f"run_id {run_id}"},
                *[{"type": "TextBlock", "wrap": True,
                   "text": f"{r.check}: source={r.source_count} target={r.target_count} "
                           f"missing={r.missing_in_target[:5]}"} for r in failed]]}}]}
    requests.post(secret(cfg["alerts"]["teams_webhook_secret"]), json=card, timeout=30)
    raise RuntimeError(json.dumps([r.as_row() for r in failed]))
notebookutils.notebook.exit("reconciled")
