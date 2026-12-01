"""Deploy Fabric items from Git to a target workspace using Microsoft's fabric-cicd library.

    python scripts/deploy_fabric.py --workspace-id <guid> --environment TEST \
        --items-dir workspace --wheel-dir dist

* Items are published from the repo folder (Git-integration format), parameterised by
  workspace/parameter.yml (lakehouse ids, environment names).
* Orphaned items (deleted from Git) are removed so the workspace equals the repo.
* The alsa_platform wheel built by CI is staged into the Spark Environment's CustomLibraries
  before publish, so notebooks run exactly the tested build.
Authentication: DefaultAzureCredential -> AzureCLI@2 workload-identity federation in pipelines.
"""

from __future__ import annotations

import argparse
import glob
import os
import shutil
import sys

DEFAULT_ITEM_TYPES = "Lakehouse,Notebook,DataPipeline"   # add Environment where the wheel is attached (PROD)


def stage_wheel(items_dir: str, wheel_dir: str) -> str:
    wheels = sorted(glob.glob(os.path.join(wheel_dir, "alsa_platform-*.whl")))
    if not wheels:
        sys.exit(f"No alsa_platform wheel found in {wheel_dir}")
    target = os.path.join(items_dir, "env_alsa_spark.Environment", "Libraries", "CustomLibraries")
    os.makedirs(target, exist_ok=True)
    for old in glob.glob(os.path.join(target, "*.whl")):
        os.remove(old)
    shutil.copy(wheels[-1], target)
    return os.path.basename(wheels[-1])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workspace-id", required=True)
    ap.add_argument("--environment", required=True, choices=["DEV", "TEST", "PROD"])
    ap.add_argument("--items-dir", default="workspace")
    ap.add_argument("--wheel-dir", default="dist")
    ap.add_argument("--item-types", default=DEFAULT_ITEM_TYPES)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    item_types = [t.strip() for t in args.item_types.split(",") if t.strip()]

    if "Environment" in item_types:
        wheel = stage_wheel(args.items_dir, args.wheel_dir)
        print(f"Staged {wheel} into env_alsa_spark")
    if args.dry_run:
        return

    from azure.identity import DefaultAzureCredential
    from fabric_cicd import FabricWorkspace, publish_all_items, unpublish_all_orphan_items

    ws = FabricWorkspace(
        workspace_id=args.workspace_id,
        environment=args.environment,
        repository_directory=args.items_dir,
        item_type_in_scope=item_types,
        token_credential=DefaultAzureCredential(),
    )
    publish_all_items(ws)
    unpublish_all_orphan_items(ws)   # keeps the workspace an exact image of main
    print(f"Published {item_types} to {args.environment} ({args.workspace_id})")


if __name__ == "__main__":
    main()
