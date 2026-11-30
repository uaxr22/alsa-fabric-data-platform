"""Run a Fabric item on demand and wait for the result (post-deployment smoke test).

Uses the Fabric REST Job Scheduler API:
  POST /v1/workspaces/{ws}/items/{item}/jobs/instances?jobType=Pipeline
  GET  <Location header>  -> status: NotStarted | InProgress | Completed | Failed | Cancelled
"""

from __future__ import annotations

import argparse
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


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workspace-id", required=True)
    ap.add_argument("--item-name", required=True)
    ap.add_argument("--item-type", default="DataPipeline", choices=list(JOB_TYPE))
    ap.add_argument("--timeout-min", type=int, default=60)
    args = ap.parse_args()

    headers = {"Authorization": f"Bearer {token()}"}
    item_id = find_item(args.workspace_id, args.item_name, args.item_type, headers)
    r = requests.post(f"{API}/workspaces/{args.workspace_id}/items/{item_id}/jobs/instances",
                      params={"jobType": JOB_TYPE[args.item_type]}, headers=headers, timeout=60)
    if r.status_code != 202:
        sys.exit(f"Failed to start job: {r.status_code} {r.text}")
    status_url = r.headers["Location"]
    deadline = time.time() + args.timeout_min * 60
    while time.time() < deadline:
        time.sleep(int(r.headers.get("Retry-After", 30)))
        s = requests.get(status_url, headers=headers, timeout=60).json()
        print(f"{args.item_name}: {s.get('status')}")
        if s.get("status") == "Completed":
            return
        if s.get("status") in ("Failed", "Cancelled", "Deduped"):
            sys.exit(f"Smoke test failed: {s.get('failureReason')}")
    sys.exit("Smoke test timed out")


if __name__ == "__main__":
    main()
