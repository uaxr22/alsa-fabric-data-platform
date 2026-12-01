"""Run a Fabric item on demand and wait for the result (seeding, smoke tests, scheduled demos).

    python scripts/run_fabric_job.py --workspace-id <guid> --item-name pl_daily_load --item-type DataPipeline
    python scripts/run_fabric_job.py --workspace-id <guid> --item-name nb_05_seed_dataverse \
        --item-type Notebook --param mode=day1

Fabric REST Job Scheduler API:
  POST /v1/workspaces/{ws}/items/{item}/jobs/instances?jobType=Pipeline|RunNotebook
  GET  <Location header>  -> status: NotStarted | InProgress | Completed | Failed | Cancelled
"""

from __future__ import annotations

import argparse
import json
import sys
import time

import requests

API = "https://api.fabric.microsoft.com/v1"
JOB_TYPE = {"DataPipeline": "Pipeline", "Notebook": "RunNotebook"}


def token() -> str:
    from azure.identity import DefaultAzureCredential

    return DefaultAzureCredential().get_token("https://api.fabric.microsoft.com/.default").token


def find_item(ws: str, name: str, item_type: str, headers: dict) -> str:
    r = requests.get(f"{API}/workspaces/{ws}/items", params={"type": item_type}, headers=headers, timeout=60)
    r.raise_for_status()
    for item in r.json()["value"]:
        if item["displayName"] == name:
            return item["id"]
    sys.exit(f"{item_type} '{name}' not found in workspace {ws}")


def execution_data(item_type: str, params: dict[str, str]) -> dict:
    if item_type == "Notebook":
        p = {k: {"value": v, "type": "string"} for k, v in params.items()}
        p["_inlineInstallationEnabled"] = {"value": "true", "type": "bool"}   # allow %pip in API runs
        return {"executionData": {"parameters": p}}
    return {"executionData": {"parameters": params}} if params else {}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workspace-id", required=True)
    ap.add_argument("--item-name", required=True)
    ap.add_argument("--item-type", default="DataPipeline", choices=list(JOB_TYPE))
    ap.add_argument("--param", action="append", default=[], help="key=value (repeatable)")
    ap.add_argument("--timeout-min", type=int, default=60)
    args = ap.parse_args()
    params = dict(p.split("=", 1) for p in args.param)

    headers = {"Authorization": f"Bearer {token()}"}
    item_id = find_item(args.workspace_id, args.item_name, args.item_type, headers)
    body = execution_data(args.item_type, params)
    r = requests.post(f"{API}/workspaces/{args.workspace_id}/items/{item_id}/jobs/instances",
                      params={"jobType": JOB_TYPE[args.item_type]}, headers=headers, json=body or None, timeout=60)
    if r.status_code != 202:
        sys.exit(f"Failed to start job: {r.status_code} {r.text}")
    status_url = r.headers["Location"]
    print(f"Started {args.item_type} {args.item_name} with {json.dumps(params)} -> {status_url}")
    deadline = time.time() + args.timeout_min * 60
    last = None
    while time.time() < deadline:
        time.sleep(20)
        s = requests.get(status_url, headers=headers, timeout=60).json()
        if s.get("status") != last:
            print(f"{time.strftime('%H:%M:%S')} {args.item_name}: {s.get('status')}")
            last = s.get("status")
        if s.get("status") == "Completed":
            return
        if s.get("status") in ("Failed", "Cancelled", "Deduped"):
            sys.exit(f"{args.item_name} {s.get('status')}: {json.dumps(s.get('failureReason'), indent=2)}")
    sys.exit(f"{args.item_name} timed out after {args.timeout_min} min")


if __name__ == "__main__":
    main()
