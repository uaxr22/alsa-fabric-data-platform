"""Resolve the Dataverse service-principal credentials inside Fabric.

Order of precedence:
  1. Azure Key Vault (``key_vault.uri`` set) via the workspace identity - production pattern.
  2. A JSON file in ``lh_ops`` Files (``secrets.onelake_abfss_path``) - for Fabric trials with no
     Azure subscription. The file is uploaded by a workspace admin, never committed to Git, and is
     readable only by workspace members.

    {"tenant_id": "...", "client_id": "...", "client_secret": "..."}
"""

from __future__ import annotations

import json
from typing import Any


def resolve_dataverse_credentials(cfg: dict[str, Any]) -> dict[str, str]:
    import notebookutils  # Fabric runtime only

    env_url = cfg.get("dataverse", {}).get("environment_url")
    kv = (cfg.get("key_vault") or {}).get("uri")
    if kv:
        names = cfg["key_vault"]["uri_secret_names"]

        def get(n: str) -> str:
            return notebookutils.credentials.getSecret(kv, names[n])

        return {"tenant_id": notebookutils.runtime.context.get("tenantId") or get("tenant_id"),
                "client_id": get("dataverse_client_id"), "client_secret": get("dataverse_client_secret"),
                "environment_url": env_url or get("dataverse_env_url")}

    ws = notebookutils.runtime.context["currentWorkspaceName"]
    path = f"abfss://{ws}@onelake.dfs.fabric.microsoft.com/lh_ops.Lakehouse/{cfg['secrets']['onelake_abfss_path']}"
    raw = json.loads(notebookutils.fs.head(path, 65536))
    missing = [k for k in ("tenant_id", "client_id", "client_secret") if not raw.get(k)]
    if missing:
        raise RuntimeError(f"{path} is missing {missing}")
    return {**raw, "environment_url": raw.get("environment_url") or env_url}
